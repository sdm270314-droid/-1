// 익명 성향 랜덤채팅 서버 (Express + Socket.IO)
// 대화 내용은 메모리에만 있고 저장하지 않습니다. 신고 시에만 최근 대화가 reports.jsonl에 기록됩니다.
const express = require('express');
const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;
const SECRET = process.env.SECRET || 'change-this-secret';
const ADMIN_KEY = process.env.ADMIN_KEY || 'change-this-admin-key';
const DATA_DIR = path.join(__dirname, 'data');
fs.mkdirSync(DATA_DIR, { recursive: true });
const REPORTS = path.join(DATA_DIR, 'reports.jsonl');
const APPEALS = path.join(DATA_DIR, 'appeals.jsonl');
const BANS_FILE = path.join(DATA_DIR, 'bans.json');

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 3e6 }); // 사진 최대 약 2MB

// ---------- 상태 ----------
const users = new Map();   // clientId -> user
const waiting = [];        // 대기 중인 clientId
let bans = {};             // clientId -> { until, reason, reportId, appealed }
try { bans = JSON.parse(fs.readFileSync(BANS_FILE, 'utf8')); } catch {}
const saveBans = () => fs.writeFileSync(BANS_FILE, JSON.stringify(bans, null, 2));

const publicId = (cid) => crypto.createHmac('sha256', SECRET).update(cid).digest('hex').slice(0, 16);
const byPublic = new Map(); // publicId -> clientId

const PREFS = ['dom', 'sub', 'switch', 'master', 'slave', 'sadist', 'masochist', 'vanilla', 'etc', 'private'];
const GENDERS = ['m', 'f', 'other', 'private'];
const REGIONS = ['seoul', 'gyeonggi', 'incheon', 'gangwon', 'chungcheong', 'jeolla', 'gyeongsang', 'jeju', 'overseas', 'private'];
const STATUSES = ['taken', 'single', 'private'];

const TOPICS = [
  '처음 지금의 성향을 알게 된 계기는?',
  '상대에게 가장 중요하게 보는 한 가지는?',
  '세이프워드, 꼭 필요하다고 생각해요?',
  '신뢰가 쌓였다고 느끼는 순간은 언제예요?',
  '애프터케어 때 받고 싶은 건 뭐예요?',
  '절대 안 되는 하드리밋 하나만 말해 본다면?',
  '좋아하는 분위기나 롤플레이 장르는?',
  '성향을 주변에 얼마나 오픈하고 있어요?',
  '처음 만나는 사람과 대화할 때 꼭 확인하는 건?',
  '요즘 관심 가는 플레이나 소품이 있어요?',
  '말투나 호칭에 대한 취향이 있어요?',
  '나를 한 단어로 소개한다면?',
  '이상적인 관계의 모습은?',
  '경험해 본 것 중 가장 좋았던 기억은?',
  '대화만 하는 관계, 어떻게 생각해요?',
];

const clean = (s, n) => String(s ?? '').replace(/[\u0000-\u001f]/g, '').trim().slice(0, n);
const pick = (v, allowed, def) => (allowed.includes(v) ? v : def);
const pickList = (arr, allowed) => {
  const list = Array.isArray(arr) ? arr.filter((x) => allowed.includes(x) && x !== 'private') : [];
  return list.length ? [...new Set(list)] : ['any'];
};
const fits = (want, value) => want.includes('any') || (value !== 'private' && want.includes(value));

function compatible(a, b) {
  if (a.id === b.id) return false;
  if (a.lastPartner === b.id || b.lastPartner === a.id) return false; // 직전 상대 재매칭 방지
  return fits(a.want.pref, b.profile.pref) && fits(b.want.pref, a.profile.pref)
    && fits(a.want.gender, b.profile.gender) && fits(b.want.gender, a.profile.gender)
    && fits(a.want.region, b.profile.region) && fits(b.want.region, a.profile.region)
    && fits(a.want.status, b.profile.status) && fits(b.want.status, a.profile.status);
}

const emit = (u, ev, data) => u && u.socketId && io.to(u.socketId).emit(ev, data);
const activeBan = (cid) => {
  const b = bans[cid];
  if (!b) return null;
  if (b.until && b.until < Date.now()) { delete bans[cid]; saveBans(); return null; }
  return b;
};
const removeWaiting = (cid) => { const i = waiting.indexOf(cid); if (i >= 0) waiting.splice(i, 1); };
const partnerView = (u) => ({ nick: u.nick, profile: u.profile, pid: publicId(u.id) });

function startChat(a, b) {
  removeWaiting(a.id); removeWaiting(b.id);
  a.state = b.state = 'chat';
  a.partner = b.id; b.partner = a.id;
  a.log = []; b.log = [];
  emit(a, 'matched', partnerView(b));
  emit(b, 'matched', partnerView(a));
}

function tryMatch(u) {
  // 무작위 순서로 호환되는 상대 탐색
  const pool = waiting.filter((id) => id !== u.id).sort(() => Math.random() - 0.5);
  for (const id of pool) {
    const o = users.get(id);
    if (o && o.state === 'waiting' && o.socketId && compatible(u, o)) { startChat(u, o); return true; }
  }
  return false;
}

function endChat(u, reason = 'left') {
  const p = users.get(u.partner);
  if (u.pauseTimer) { clearTimeout(u.pauseTimer); u.pauseTimer = null; }
  u.lastPartner = u.partner; u.partner = null; u.state = 'idle'; u.log = [];
  if (p && p.partner === u.id) {
    if (p.pauseTimer) { clearTimeout(p.pauseTimer); p.pauseTimer = null; }
    p.lastPartner = u.id; p.partner = null; p.state = 'idle'; p.log = [];
    emit(p, 'partner-left', { reason });
  }
}

function logMsg(u, p, entry) {
  for (const x of [u, p]) { x.log.push(entry); if (x.log.length > 50) x.log.shift(); }
}

// ---------- 소켓 ----------
io.on('connection', (socket) => {
  let me = null;
  const bucket = { t: Date.now(), n: 0 };
  const limited = () => {
    const now = Date.now();
    if (now - bucket.t > 5000) { bucket.t = now; bucket.n = 0; }
    return ++bucket.n > 12;
  };

  socket.on('hello', ({ clientId } = {}) => {
    const cid = /^[a-f0-9-]{20,40}$/.test(clientId || '') ? clientId : crypto.randomUUID();
    let u = users.get(cid);
    if (u && u.socketId && u.socketId !== socket.id) io.sockets.sockets.get(u.socketId)?.disconnect(true);
    if (!u) {
      u = { id: cid, socketId: null, nick: '', profile: {}, want: {}, state: 'idle', partner: null, log: [] };
      users.set(cid, u);
    }
    u.socketId = socket.id; me = u;
    byPublic.set(publicId(cid), cid);
    socket.emit('welcome', { clientId: cid, pid: publicId(cid) });
    const ban = activeBan(cid);
    if (ban) socket.emit('banned', { until: ban.until, reason: ban.reason, appealed: !!ban.appealed });

    // 끊겼던 대화 재연결
    if (u.state === 'paused' && u.partner) {
      const p = users.get(u.partner);
      if (p && p.partner === u.id && p.socketId) {
        emit(p, 'resume-offer', { nick: u.nick });
        socket.emit('resume-pending');
      } else endChat(u, 'gone');
    }
  });

  socket.on('find', (d = {}) => {
    if (!me) return;
    if (activeBan(me.id)) return socket.emit('banned', bans[me.id]);
    if (!d.adult) return socket.emit('toast', '만 19세 이상만 이용할 수 있어요.');
    if (me.state === 'chat') endChat(me, 'next');
    me.nick = clean(d.nick, 12) || '익명';
    me.profile = {
      pref: pick(d.profile?.pref, PREFS, 'private'),
      gender: pick(d.profile?.gender, GENDERS, 'private'),
      region: pick(d.profile?.region, REGIONS, 'private'),
      status: pick(d.profile?.status, STATUSES, 'private'),
    };
    me.want = {
      pref: pickList(d.want?.pref, PREFS),
      gender: pickList(d.want?.gender, GENDERS),
      region: pickList(d.want?.region, REGIONS),
      status: pickList(d.want?.status, STATUSES),
    };
    me.state = 'waiting';
    removeWaiting(me.id);
    if (!tryMatch(me)) { waiting.push(me.id); socket.emit('waiting'); }
  });

  socket.on('stop', () => { if (!me) return; removeWaiting(me.id); if (me.state === 'waiting') me.state = 'idle'; socket.emit('stopped'); });

  socket.on('msg', (d = {}) => {
    if (!me || me.state !== 'chat') return;
    const p = users.get(me.partner);
    if (!p || p.state !== 'chat') return;
    if (limited()) return socket.emit('toast', '너무 빠르게 보내고 있어요.');
    let entry;
    if (d.image) {
      if (typeof d.image !== 'string' || !/^data:image\/(png|jpeg|webp|gif);base64,/.test(d.image) || d.image.length > 2.8e6)
        return socket.emit('toast', '사진은 2MB 이하 이미지만 보낼 수 있어요.');
      entry = { from: me.id, image: d.image, at: Date.now() };
    } else {
      const text = clean(d.text, 500);
      if (!text) return;
      entry = { from: me.id, text, at: Date.now() };
    }
    logMsg(me, p, entry);
    socket.emit('msg', { mine: true, text: entry.text, image: entry.image });
    emit(p, 'msg', { mine: false, text: entry.text, image: entry.image });
  });

  socket.on('typing', () => { if (me?.state === 'chat') emit(users.get(me.partner), 'typing'); });

  socket.on('dice', () => {
    if (!me || me.state !== 'chat') return;
    if (limited()) return;
    const topic = TOPICS[Math.floor(Math.random() * TOPICS.length)];
    const p = users.get(me.partner);
    socket.emit('dice', { topic, by: 'me' }); emit(p, 'dice', { topic, by: 'them' });
  });

  socket.on('leave', () => { if (me && (me.state === 'chat' || me.state === 'paused')) endChat(me, 'left'); socket.emit('left'); });

  socket.on('report', (d = {}) => {
    if (!me || !me.partner) return;
    const target = users.get(me.partner);
    if (!target) return;
    const reasons = ['sexual', 'abuse', 'minor', 'ad', 'etc'];
    const report = {
      id: crypto.randomUUID(), at: new Date().toISOString(),
      reporter: me.id, target: target.id,
      reason: pick(d.reason, reasons, 'etc'), detail: clean(d.detail, 500),
      log: me.log.map((m) => ({ who: m.from === me.id ? 'reporter' : 'target', text: m.text, image: m.image, at: m.at })),
    };
    fs.appendFileSync(REPORTS, JSON.stringify(report) + '\n');
    // 자동 임시 제한: 미성년 의심은 30일, 그 외 24시간 (운영자가 /admin에서 해제 가능)
    bans[target.id] = { until: Date.now() + (report.reason === 'minor' ? 30 : 1) * 864e5, reason: report.reason, reportId: report.id, appealed: false };
    saveBans();
    endChat(me, 'reported');
    emit(target, 'banned', bans[target.id]);
    socket.emit('reported');
  });

  socket.on('appeal', (d = {}) => {
    if (!me) return;
    const b = activeBan(me.id);
    if (!b) return;
    if (b.appealed) return socket.emit('toast', '이의제기는 제한 1건당 한 번만 할 수 있어요.');
    const text = clean(d.text, 1000);
    if (text.length < 5) return socket.emit('toast', '사유를 조금 더 적어 주세요.');
    b.appealed = true; saveBans();
    fs.appendFileSync(APPEALS, JSON.stringify({ at: new Date().toISOString(), clientId: me.id, reportId: b.reportId, text }) + '\n');
    socket.emit('appealed');
  });

  // 또 만나기: 저장한 상대 접속 확인 / 대화 요청
  socket.on('online-check', (pids = []) => {
    if (!Array.isArray(pids)) return;
    const res = {};
    for (const pid of pids.slice(0, 50)) {
      const u = users.get(byPublic.get(pid));
      res[pid] = !!(u && u.socketId) ? (u.state === 'chat' || u.state === 'paused' ? 'busy' : 'online') : 'offline';
    }
    socket.emit('online', res);
  });

  socket.on('request', ({ pid } = {}) => {
    if (!me || activeBan(me.id)) return;
    const t = users.get(byPublic.get(pid));
    if (!t || !t.socketId) return socket.emit('toast', '상대가 지금 접속해 있지 않아요.');
    if (t.state === 'chat' || t.state === 'paused') return socket.emit('toast', '상대가 다른 대화 중이에요.');
    if (activeBan(t.id)) return socket.emit('toast', '지금은 요청할 수 없는 상대예요.');
    emit(t, 'request-in', { pid: publicId(me.id), nick: me.nick || '익명' });
    socket.emit('toast', '대화 요청을 보냈어요.');
  });

  socket.on('request-answer', ({ pid, accept } = {}) => {
    if (!me) return;
    const from = users.get(byPublic.get(pid));
    if (!from || !from.socketId) return socket.emit('toast', '상대가 나갔어요.');
    if (!accept) return emit(from, 'toast', '상대가 대화 요청을 거절했어요.');
    if (from.state === 'chat' || from.state === 'paused') return socket.emit('toast', '상대가 이미 다른 대화 중이에요.');
    if (me.state === 'chat') endChat(me, 'next');
    from.lastPartner = me.lastPartner = null;
    startChat(me, from);
  });

  socket.on('resume-answer', ({ accept } = {}) => {
    if (!me || me.state !== 'chat') return;
    const p = users.get(me.partner);
    if (!p || p.state !== 'paused' || p.partner !== me.id) return;
    if (accept) {
      p.state = 'chat';
      if (p.pauseTimer) { clearTimeout(p.pauseTimer); p.pauseTimer = null; }
      emit(p, 'matched', { ...partnerView(me), resumed: true });
      socket.emit('resumed');
    } else endChat(me, 'left');
  });

  socket.on('disconnect', () => {
    if (!me || me.socketId !== socket.id) return;
    me.socketId = null;
    removeWaiting(me.id);
    if (me.state === 'chat') {
      const p = users.get(me.partner);
      me.state = 'paused';
      emit(p, 'partner-paused');
      // 60초 안에 돌아오지 않으면 대화 종료
      me.pauseTimer = setTimeout(() => { me.pauseTimer = null; if (me.state === 'paused') endChat(me, 'gone'); }, 60000);
    } else if (me.state === 'waiting') me.state = 'idle';
  });
});

// ---------- 운영자 API (?key=ADMIN_KEY) ----------
const admin = (req, res, next) => (req.query.key === ADMIN_KEY ? next() : res.status(403).send('forbidden'));
const readJsonl = (f) => { try { return fs.readFileSync(f, 'utf8').trim().split('\n').filter(Boolean).map((l) => JSON.parse(l)); } catch { return []; } };
app.get('/admin/reports', admin, (req, res) => res.json(readJsonl(REPORTS).slice(-200).reverse()));
app.get('/admin/appeals', admin, (req, res) => res.json(readJsonl(APPEALS).slice(-200).reverse()));
app.get('/admin/bans', admin, (req, res) => res.json(bans));
app.post('/admin/unban', admin, (req, res) => { delete bans[req.body.clientId]; saveBans(); res.json({ ok: true }); });
app.post('/admin/ban', admin, (req, res) => {
  const days = Number(req.body.days) || 1;
  bans[req.body.clientId] = { until: days < 0 ? null : Date.now() + days * 864e5, reason: req.body.reason || 'admin', appealed: false };
  saveBans(); res.json({ ok: true });
});
app.get('/stats', (req, res) => res.json({ online: [...users.values()].filter((u) => u.socketId).length, waiting: waiting.length }));

server.listen(PORT, () => console.log(`listening on http://localhost:${PORT}`));
module.exports = { server, compatible };
