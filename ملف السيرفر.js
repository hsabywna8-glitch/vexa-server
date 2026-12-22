#!/usr/bin/env node
'use strict';
/**
 * VEXA Cloud Server — zero-dependency Node.js (>=18).
 *
 * Same wire protocol as the VEXA Admin device server
 * (~/workspace/vexa-admin Server.java), over two transports:
 *   (a) WebSocket at /ws on the HTTP port (PORT, default 8080).
 *       Each WS text message = one JSON protocol object.
 *       This is the path on Render/Fly/etc: wss://your-app.onrender.com
 *   (b) Raw TCP newline-delimited JSON on TCP_PORT (default 49330),
 *       for Fly/Oracle/local use where the port can be exposed.
 *
 * Protocol:
 *   client -> auth{code,uid,name,phone,frame,photo} / msg{mid,to,type,body,
 *             data,duration,reply} / typing / seen / group_create / ping
 *   server -> welcome{uid,users[],groups[]} / presence / msg / ack / seen /
 *             typing / group / broadcast / error / pong
 *
 * Messages are persisted (DATA_FILE, default ./data.json) and queued per
 * recipient, so offline users receive everything on reconnect.
 *
 * Admin HTTP API (header X-Admin-Password: $ADMIN_PASSWORD):
 *   GET  /admin/stats     GET  /admin/users     GET  /admin/logs
 *   POST /admin/ban       POST /admin/kick      POST /admin/delete
 *   POST /admin/broadcast
 *
 * Environment: PORT, TCP_PORT, ACCESS_CODE, ADMIN_PASSWORD, DATA_FILE.
 */
const http = require('http');
const net = require('net');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

const PORT = parseInt(process.env.PORT || '8080', 10);
const TCP_PORT = parseInt(process.env.TCP_PORT || '49330', 10);
const ACCESS_CODE = process.env.ACCESS_CODE || '123456';
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || '';
const DATA_FILE = process.env.DATA_FILE || path.join(__dirname, 'data.json');
const MAX_MESSAGE_BYTES = 32 * 1024 * 1024; // large base64 photo/voice payloads
const AUTH_TIMEOUT_MS = 20000;
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

if (!process.env.ACCESS_CODE) {
  console.warn('[vexa] WARNING: ACCESS_CODE not set, using default 123456 — set it in production!');
}
if (!ADMIN_PASSWORD) {
  console.warn('[vexa] WARNING: ADMIN_PASSWORD not set — admin API will reject every request (401).');
}

// ---------------- persistence ----------------

let data = freshData();

function freshData() {
  return {
    users: {},        // uid -> {uid,name,phone,frame,banned,lastSeen,created,photo}
    messages: [],     // {id,mid,from,fromName,group,to,type,body,data,duration,reply,ts}
    deliveries: [],   // {id,msgId,recipient,delivered,created}
    groups: {},       // id -> {id,name,creator,created,members[]}
    logs: [],         // {ts,kind,text} newest last, capped at 500
    nextMsgId: 1,
    nextDeliveryId: 1,
  };
}

function loadData() {
  try {
    const raw = fs.readFileSync(DATA_FILE, 'utf8');
    const parsed = JSON.parse(raw);
    data = Object.assign(freshData(), parsed);
    console.log(`[vexa] loaded ${DATA_FILE}: ${Object.keys(data.users).length} users, ` +
      `${data.messages.length} messages, ${Object.keys(data.groups).length} groups`);
  } catch (e) {
    if (e.code !== 'ENOENT') {
      // Corrupt file: keep a backup, start empty rather than crash-loop.
      const backup = DATA_FILE + '.corrupt-' + Date.now();
      try { fs.renameSync(DATA_FILE, backup); } catch (_) {}
      console.error(`[vexa] data file unreadable (${e.message}); backed up to ${backup}, starting empty`);
    }
    data = freshData();
  }
}

let saveTimer = null;
function scheduleSave() {
  if (saveTimer) return;
  saveTimer = setTimeout(() => { saveTimer = null; saveNow(); }, 250);
  if (saveTimer.unref) saveTimer.unref();
}

function saveNow() {
  try {
    const dir = path.dirname(DATA_FILE);
    fs.mkdirSync(dir, { recursive: true });
    const tmp = DATA_FILE + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify(data));
    fs.renameSync(tmp, DATA_FILE); // atomic-ish replace
  } catch (e) {
    console.error('[vexa] save failed:', e.message);
  }
}

function log(kind, text) {
  data.logs.push({ ts: Date.now(), kind, text });
  if (data.logs.length > 500) data.logs = data.logs.slice(-500);
  scheduleSave();
}

// ---------------- store helpers (mirror Db.java) ----------------

function getUser(uid) { return data.users[uid] || null; }
function isBanned(uid) { const u = getUser(uid); return !!(u && u.banned); }
function allUsers() {
  return Object.values(data.users).sort((a, b) => (b.lastSeen || 0) - (a.lastSeen || 0));
}
function allUserUids() {
  return Object.values(data.users).filter(u => !u.banned).map(u => u.uid);
}

function upsertUser(uid, name, phone, frame, photo) {
  const now = Date.now();
  const existing = getUser(uid);
  if (!existing) {
    data.users[uid] = {
      uid,
      name: name && name.length ? name : uid,
      phone: phone || '',
      frame: Number.isFinite(frame) ? frame : -1,
      banned: false,
      lastSeen: now,
      created: now,
      photo: photo || null,
    };
  } else {
    existing.name = name && name.length ? name : uid;
    existing.phone = phone || '';
    existing.frame = Number.isFinite(frame) ? frame : -1;
    existing.lastSeen = now;
    if (photo != null) existing.photo = photo;
    // banned + created preserved, as in Db.upsertUser
  }
  scheduleSave();
  return data.users[uid];
}

function touchLastSeen(uid) {
  const u = getUser(uid);
  if (u) { u.lastSeen = Date.now(); scheduleSave(); }
}

function deleteUser(uid) {
  delete data.users[uid];
  for (const g of Object.values(data.groups)) {
    g.members = g.members.filter(m => m !== uid);
  }
  data.deliveries = data.deliveries.filter(d => d.recipient !== uid);
  scheduleSave();
}

function insertMessage(mid, from, fromName, groupId, toUid, type, body, msgData, duration, reply, ts) {
  const id = data.nextMsgId++;
  data.messages.push({
    id, mid, from, fromName,
    group: groupId || null,
    to: toUid || null,
    type, body: body || '',
    data: msgData != null ? msgData : null,
    duration: duration || 0,
    reply: reply != null ? reply : null,
    ts,
  });
  scheduleSave();
  return id;
}

function insertDelivery(msgId, recipient) {
  const id = data.nextDeliveryId++;
  data.deliveries.push({ id, msgId, recipient, delivered: false, created: Date.now() });
  scheduleSave();
  return id;
}

function markDelivered(deliveryId) {
  const d = data.deliveries.find(x => x.id === deliveryId);
  if (d) { d.delivered = true; scheduleSave(); }
}

function groupName(groupId) {
  const g = data.groups[groupId];
  return g ? g.name : null;
}
function groupMembers(groupId) {
  const g = data.groups[groupId];
  return g ? g.members.slice() : [];
}
function groupsForUser(uid) {
  return Object.values(data.groups)
    .filter(g => g.members.includes(uid))
    .sort((a, b) => a.created - b.created)
    .map(g => ({ id: g.id, name: g.name, members: g.members.slice() }));
}

function messagesSince(fromTs, toTs) {
  let n = 0;
  for (const m of data.messages) {
    if (m.ts >= fromTs && (toTs == null || m.ts < toTs)) n++;
  }
  return n;
}
function startOfToday() {
  const d = new Date();
  d.setHours(0, 0, 0, 0);
  return d.getTime();
}
function dateLabel(ts) {
  const d = new Date(ts);
  const p = n => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}`;
}

// ---------------- sessions ----------------

/** uid -> session. One live session per uid. */
const clients = new Map();

function userJson(u) {
  const o = {
    uid: u.uid,
    name: u.name == null ? u.uid : u.name,
    phone: u.phone == null ? '' : u.phone,
    frame: u.frame,
    online: clients.has(u.uid),
    lastSeen: u.lastSeen || 0,
  };
  if (u.photo) o.photo = u.photo;
  return o;
}

function broadcastPresence(u, online, exceptUid) {
  const o = userJson(u);
  o.t = 'presence';
  o.online = online;
  if (!online) o.lastSeen = Date.now();
  for (const c of clients.values()) {
    if (c.uid && c.uid !== exceptUid) c.send(o);
  }
}

function sendError(session, text) {
  session.send({ t: 'error', msg: text });
}

/** Send queued (offline) messages, marking each delivered only after a good write. */
function flushQueue(session) {
  const byId = new Map(data.messages.map(m => [m.id, m]));
  const pending = data.deliveries
    .filter(d => d.recipient === session.uid && !d.delivered)
    .sort((a, b) => a.id - b.id);
  for (const d of pending) {
    const m = byId.get(d.msgId);
    if (!m) { d.delivered = true; continue; }
    const o = {
      t: 'msg',
      mid: m.mid || '',
      from: m.from || '',
      fromName: m.fromName || '',
      group: m.group || null,
      groupName: m.group ? groupName(m.group) : null,
      type: m.type || 'text',
      body: m.body || '',
      duration: m.duration || 0,
      ts: m.ts || Date.now(),
    };
    if (m.data != null) o.data = m.data;
    if (m.reply != null) o.reply = m.reply;
    if (session.send(o)) {
      d.delivered = true;
      scheduleSave();
    } else {
      break; // connection died; rest stays queued
    }
  }
}

function nameOf(uid) {
  const u = getUser(uid);
  return u && u.name ? u.name : uid;
}

/**
 * A session wraps one connection (TCP or WS).
 * send(obj) -> bool, close() ends it. Feed inbound JSON objects to
 * onObject(), and call onClose() exactly once when the transport dies.
 */
function makeSession(send, close) {
  const session = {
    uid: null,
    name: '',
    authed: false,
    closed: false,
    send,
    close() {
      if (session.closed) return;
      session.closed = true;
      try { close(); } catch (_) {}
    },
    authTimer: null,
  };
  session.authTimer = setTimeout(() => {
    if (!session.authed) {
      sendError(session, 'انتهت مهلة تسجيل الدخول');
      session.close();
    }
  }, AUTH_TIMEOUT_MS);
  if (session.authTimer.unref) session.authTimer.unref();
  return session;
}

function onObject(session, obj) {
  if (session.closed || !obj || typeof obj !== 'object') return;
  if (!session.authed) {
    handleAuth(session, obj);
    return;
  }
  handleMessage(session, obj);
}

function handleAuth(session, auth) {
  if (auth.t !== 'auth') {
    sendError(session, 'يجب تسجيل الدخول أولاً');
    session.close();
    return;
  }
  const code = typeof auth.code === 'string' ? auth.code : '';
  const uid = typeof auth.uid === 'string' ? auth.uid.trim() : '';
  if (!uid) {
    sendError(session, 'معرّف المستخدم مفقود');
    session.close();
    return;
  }
  if (code !== ACCESS_CODE) {
    log('auth', 'رمز دخول خاطئ من ' + uid);
    sendError(session, 'رمز الدخول غير صحيح');
    session.close();
    return;
  }
  if (isBanned(uid)) {
    log('auth', 'محاولة دخول من مستخدم محظور: ' + uid);
    sendError(session, 'تم حظر هذا الحساب من الإدارة');
    session.close();
    return;
  }
  const name = typeof auth.name === 'string' && auth.name.length ? auth.name : uid;
  const phone = typeof auth.phone === 'string' ? auth.phone : '';
  const frame = Number.isFinite(auth.frame) ? Math.trunc(auth.frame) : -1;
  let photo = typeof auth.photo === 'string' ? auth.photo : null;
  if (photo && photo.length > 2000000) photo = null; // ignore oversized, as device server

  const user = upsertUser(uid, name, phone, frame, photo);
  session.uid = uid;
  session.name = user.name;
  session.authed = true;
  clearTimeout(session.authTimer);

  // One live session per uid: replace any older connection.
  const old = clients.get(uid);
  clients.set(uid, session);
  if (old && old !== session) old.close();

  log('auth', 'دخل: ' + user.name + (phone ? ` (${phone})` : ''));

  const users = allUsers()
    .filter(u => u.uid !== uid && !u.banned)
    .map(userJson);
  session.send({ t: 'welcome', uid, users, groups: groupsForUser(uid) });

  broadcastPresence(user, true, uid);
  flushQueue(session);
}

function handleMessage(session, msg) {
  switch (msg.t) {
    case 'ping':
      session.send({ t: 'pong' });
      break;
    case 'msg':
      onChatMessage(session, msg);
      break;
    case 'typing':
      onTyping(session, msg);
      break;
    case 'seen': {
      const target = clients.get(typeof msg.to === 'string' ? msg.to : '');
      if (target) target.send({ t: 'seen', from: session.uid });
      break;
    }
    case 'group_create':
      onGroupCreate(session, msg);
      break;
    default:
      break; // unknown types ignored, connection stays up
  }
}

function onChatMessage(session, msg) {
  let mid = typeof msg.mid === 'string' ? msg.mid : '';
  if (!mid) mid = crypto.randomUUID();
  const to = typeof msg.to === 'string' ? msg.to : '';
  const type = typeof msg.type === 'string' && msg.type ? msg.type : 'text';
  const body = typeof msg.body === 'string' ? msg.body : '';
  const msgData = typeof msg.data === 'string' ? msg.data : null;
  const duration = Number.isFinite(msg.duration) ? Math.trunc(msg.duration) : 0;
  const reply = typeof msg.reply === 'string' ? msg.reply : null;
  const ts = Date.now();

  const isGroup = to.startsWith('group:');
  const groupId = isGroup ? to.slice('group:'.length) : null;
  const gName = isGroup ? groupName(groupId) : null;

  const recipients = [];
  if (isGroup) {
    for (const member of groupMembers(groupId)) {
      if (member !== session.uid) recipients.push(member);
    }
  } else if (to && to !== session.uid) {
    recipients.push(to);
  }

  const msgId = insertMessage(mid, session.uid, session.name, groupId,
    isGroup ? null : to, type, body, msgData, duration, reply, ts);

  const out = {
    t: 'msg', mid,
    from: session.uid,
    fromName: session.name,
    group: groupId,
    groupName: gName,
    type, body,
    duration, ts,
  };
  if (msgData != null) out.data = msgData;
  if (reply != null) out.reply = reply;

  for (const recipient of recipients) {
    const deliveryId = insertDelivery(msgId, recipient);
    const target = clients.get(recipient);
    if (target && target.send(out)) markDelivered(deliveryId);
    // offline (or write failed): stays queued for reconnect
  }

  // accepted + stored (queued if recipient offline)
  session.send({ t: 'ack', mid, delivered: true });

  log('msg', 'رسالة ' + type + ' من ' + session.name +
    (isGroup ? ' إلى مجموعة ' + (gName || groupId) : ' إلى ' + nameOf(to)));
}

function onTyping(session, msg) {
  const to = typeof msg.to === 'string' ? msg.to : '';
  const isGroup = to.startsWith('group:');
  const groupId = isGroup ? to.slice('group:'.length) : null;
  const o = { t: 'typing', from: session.uid, group: groupId };
  if (isGroup) {
    for (const member of groupMembers(groupId)) {
      if (member === session.uid) continue;
      const target = clients.get(member);
      if (target) target.send(o);
    }
  } else {
    const target = clients.get(to);
    if (target) target.send(o);
  }
}

function onGroupCreate(session, msg) {
  let name = typeof msg.name === 'string' ? msg.name : 'مجموعة';
  if (!name.trim()) name = 'مجموعة';
  const members = new Set([session.uid]);
  if (Array.isArray(msg.members)) {
    for (const m of msg.members) {
      if (typeof m === 'string' && m.trim()) members.add(m.trim());
    }
  }
  const id = 'g' + Date.now() + '-' + crypto.randomUUID().slice(0, 8);
  const memberList = Array.from(members);
  data.groups[id] = { id, name, creator: session.uid, created: Date.now(), members: memberList };
  scheduleSave();

  const o = { t: 'group', id, name, members: memberList };
  for (const member of memberList) {
    const target = clients.get(member);
    if (target) target.send(o);
  }
  log('group', `أُنشئت مجموعة «${name}» بواسطة ${session.name} (${memberList.length} أعضاء)`);
}

function onSessionClose(session) {
  clearTimeout(session.authTimer);
  if (session.uid && clients.get(session.uid) === session) {
    // Only the currently-registered session announces departure.
    clients.delete(session.uid);
    touchLastSeen(session.uid);
    const u = getUser(session.uid);
    if (u) broadcastPresence(u, false, session.uid);
    log('auth', 'خرج: ' + session.name);
  }
}

// ---------------- admin actions ----------------

/** Disconnect a user now (they may reconnect unless banned). */
function kick(uid) {
  const c = clients.get(uid);
  if (!c) return false;
  clients.delete(uid);
  touchLastSeen(uid);
  const u = getUser(uid);
  if (u) broadcastPresence(u, false, uid);
  log('kick', 'طُرد من الاتصال: ' + c.name);
  c.close();
  return true;
}

/**
 * Broadcast to everyone: online users get {t:"broadcast"} immediately;
 * every registered (non-banned) user also gets a queued system message
 * (from="__admin__", fromName="VEXA") so offline users see it on reconnect.
 * Online users' queue rows are marked delivered at once (no duplicate).
 * Returns number of online users reached immediately.
 */
function broadcast(body) {
  const ts = Date.now();
  const mid = 'admin-' + ts;
  const msgId = insertMessage(mid, '__admin__', 'VEXA', null, null,
    'text', body, null, 0, null, ts);
  const live = { t: 'broadcast', body, ts };
  let reached = 0;
  for (const uid of allUserUids()) {
    const deliveryId = insertDelivery(msgId, uid);
    const target = clients.get(uid);
    if (target && target.send(live)) {
      markDelivered(deliveryId);
      reached++;
    }
  }
  log('broadcast', 'بثّ للإدارة: ' + body);
  return reached;
}

// ---------------- TCP transport (newline JSON) ----------------

const tcpServer = net.createServer(socket => {
  socket.setNoDelay(true);
  let session;
  session = makeSession(
    obj => {
      if (socket.destroyed || !socket.writable) return false;
      try {
        socket.write(JSON.stringify(obj) + '\n');
        return true;
      } catch (_) { return false; }
    },
    () => { try { socket.end(); } catch (_) {} }
  );

  let buf = Buffer.alloc(0);
  socket.on('data', chunk => {
    buf = buf.length ? Buffer.concat([buf, chunk]) : chunk;
    let idx;
    while ((idx = buf.indexOf(0x0a)) >= 0) {
      const line = buf.slice(0, idx).toString('utf8').trim();
      buf = buf.slice(idx + 1);
      if (!line) continue;
      let obj;
      try { obj = JSON.parse(line); } catch (_) { continue; }
      onObject(session, obj);
      if (session.closed) { buf = Buffer.alloc(0); return; }
    }
    if (buf.length > MAX_MESSAGE_BYTES) socket.destroy();
  });
  socket.on('close', () => { session.closed = true; onSessionClose(session); });
  socket.on('error', () => {});
});

// ---------------- WebSocket transport (RFC 6455, manual) ----------------

function wsAcceptKey(key) {
  return crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
}

function wsEncodeFrame(opcode, payload) {
  const len = payload.length;
  let header;
  if (len < 126) {
    header = Buffer.alloc(2);
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  header[0] = 0x80 | opcode; // FIN + opcode, server frames unmasked
  return Buffer.concat([header, payload]);
}

function handleUpgrade(req, socket, head) {
  const key = req.headers['sec-websocket-key'];
  if (!key) { socket.destroy(); return; }
  socket.setNoDelay(true);
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    'Sec-WebSocket-Accept: ' + wsAcceptKey(key) + '\r\n' +
    '\r\n'
  );

  let session;
  const sendFrame = (opcode, payload) => {
    if (socket.destroyed || !socket.writable) return false;
    try { socket.write(wsEncodeFrame(opcode, payload)); return true; }
    catch (_) { return false; }
  };
  session = makeSession(
    obj => sendFrame(0x1, Buffer.from(JSON.stringify(obj), 'utf8')),
    () => {
      sendFrame(0x8, Buffer.alloc(0)); // close frame
      try { socket.end(); } catch (_) {}
    }
  );

  let buf = head && head.length ? Buffer.from(head) : Buffer.alloc(0);
  let fragOpcode = -1;
  let fragParts = [];
  let fragBytes = 0;

  function deliverMessage(opcode, payload) {
    // text (and binary, treated as text) = one JSON protocol object
    let obj;
    try { obj = JSON.parse(payload.toString('utf8')); } catch (_) { return; }
    onObject(session, obj);
  }

  function processBuffer() {
    for (;;) {
      if (buf.length < 2) return;
      const b0 = buf[0], b1 = buf[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f;
      let offset = 2;
      if (len === 126) {
        if (buf.length < offset + 2) return;
        len = buf.readUInt16BE(offset);
        offset += 2;
      } else if (len === 127) {
        if (buf.length < offset + 8) return;
        const big = buf.readBigUInt64BE(offset);
        if (big > BigInt(MAX_MESSAGE_BYTES)) { socket.destroy(); return; }
        len = Number(big);
        offset += 8;
      }
      if (len > MAX_MESSAGE_BYTES) { socket.destroy(); return; }
      let mask = null;
      if (masked) {
        if (buf.length < offset + 4) return;
        mask = buf.slice(offset, offset + 4);
        offset += 4;
      }
      if (buf.length < offset + len) return; // wait for the rest
      let payload = buf.slice(offset, offset + len);
      buf = buf.slice(offset + len);
      if (mask) {
        payload = Buffer.from(payload);
        for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
      }

      if (opcode === 0x8) {           // close
        sendFrame(0x8, Buffer.alloc(0));
        session.closed = true;
        try { socket.end(); } catch (_) {}
        return;
      } else if (opcode === 0x9) {    // ping -> pong, same payload
        sendFrame(0x0a, payload);
      } else if (opcode === 0x0a) {   // pong: ignore
        continue;
      } else if (opcode === 0x0) {    // continuation fragment
        if (fragOpcode === -1) continue;
        fragParts.push(payload);
        fragBytes += payload.length;
        if (fragBytes > MAX_MESSAGE_BYTES) { socket.destroy(); return; }
        if (fin) {
          const full = Buffer.concat(fragParts);
          const op = fragOpcode;
          fragOpcode = -1; fragParts = []; fragBytes = 0;
          deliverMessage(op, full);
        }
      } else if (opcode === 0x1 || opcode === 0x2) {
        if (fin) {
          deliverMessage(opcode, payload);
        } else {
          fragOpcode = opcode;
          fragParts = [payload];
          fragBytes = payload.length;
        }
      }
      // unknown opcodes ignored
      if (session.closed) return;
    }
  }

  socket.on('data', chunk => {
    buf = buf.length ? Buffer.concat([buf, chunk]) : chunk;
    processBuffer();
  });
  socket.on('close', () => { session.closed = true; onSessionClose(session); });
  socket.on('error', () => {});
  if (buf.length) processBuffer();
}

// ---------------- HTTP: status page, health, admin API ----------------

function statusHtml() {
  const online = clients.size;
  const total = Object.keys(data.users).length;
  const today = messagesSince(startOfToday(), null);
  const groups = Object.keys(data.groups).length;
  return '<!DOCTYPE html><html lang="ar" dir="rtl"><head><meta charset="utf-8">' +
    '<meta name="viewport" content="width=device-width,initial-scale=1">' +
    '<title>VEXA — حالة السيرفر</title><style>' +
    'body{margin:0;font-family:sans-serif;background:#0e1016;color:#fff;' +
    'display:flex;justify-content:center;padding:24px}' +
    '.card{background:#171b28;border:1px solid #262c40;border-radius:20px;' +
    'padding:28px;max-width:420px;width:100%;text-align:center}' +
    'h1{margin:0 0 4px;font-size:28px;letter-spacing:2px}' +
    '.sub{color:#9aa3b8;margin-bottom:20px}' +
    '.dot{display:inline-block;width:12px;height:12px;border-radius:50%;' +
    'background:#2ee6a8;margin-inline-end:8px}' +
    '.grid{display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-top:20px}' +
    '.stat{background:#10131d;border-radius:14px;padding:16px}' +
    '.num{font-size:26px;font-weight:bold;color:#8fa8ff}' +
    '.lbl{color:#9aa3b8;font-size:13px;margin-top:4px}' +
    '</style></head><body><div class="card">' +
    '<h1>VEXA</h1><div class="sub">سيرفر السحابة</div>' +
    '<div><span class="dot"></span>السيرفر يعمل الآن</div>' +
    '<div class="grid">' +
    '<div class="stat"><div class="num">' + online + '</div><div class="lbl">متصل الآن</div></div>' +
    '<div class="stat"><div class="num">' + total + '</div><div class="lbl">مجموع المستخدمين</div></div>' +
    '<div class="stat"><div class="num">' + today + '</div><div class="lbl">رسائل اليوم</div></div>' +
    '<div class="stat"><div class="num">' + groups + '</div><div class="lbl">المجموعات</div></div>' +
    '</div></div></body></html>';
}

function sendJson(res, status, obj) {
  const body = Buffer.from(JSON.stringify(obj), 'utf8');
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': body.length,
  });
  res.end(body);
}

function readJsonBody(req) {
  return new Promise((resolve, reject) => {
    const parts = [];
    let total = 0;
    req.on('data', chunk => {
      total += chunk.length;
      if (total > 1024 * 1024) { reject(new Error('body too large')); req.destroy(); return; }
      parts.push(chunk);
    });
    req.on('end', () => {
      if (!parts.length) { resolve({}); return; }
      try { resolve(JSON.parse(Buffer.concat(parts).toString('utf8'))); }
      catch (e) { reject(e); }
    });
    req.on('error', reject);
  });
}

function adminAuthorized(req) {
  if (!ADMIN_PASSWORD) return false;
  const given = req.headers['x-admin-password'];
  if (typeof given !== 'string') return false;
  const a = Buffer.from(given);
  const b = Buffer.from(ADMIN_PASSWORD);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

async function handleAdmin(req, res, pathname) {
  if (!adminAuthorized(req)) {
    sendJson(res, 401, { error: 'unauthorized' });
    return;
  }
  const method = req.method;

  if (method === 'GET' && pathname === '/admin/stats') {
    const todayStart = startOfToday();
    const last7days = [];
    for (let i = 0; i < 7; i++) {
      const from = todayStart - (6 - i) * 86400000;
      last7days.push({ date: dateLabel(from), count: messagesSince(from, from + 86400000) });
    }
    sendJson(res, 200, {
      online: clients.size,
      totalUsers: Object.keys(data.users).length,
      messagesToday: messagesSince(todayStart, null),
      groups: Object.keys(data.groups).length,
      last7days,
    });
    return;
  }

  if (method === 'GET' && pathname === '/admin/users') {
    sendJson(res, 200, {
      users: allUsers().map(u => ({
        uid: u.uid,
        name: u.name == null ? u.uid : u.name,
        phone: u.phone || '',
        frame: u.frame,
        online: clients.has(u.uid),
        lastSeen: u.lastSeen || 0,
        banned: !!u.banned,
      })),
    });
    return;
  }

  if (method === 'GET' && pathname === '/admin/logs') {
    sendJson(res, 200, { logs: data.logs.slice(-500).reverse() });
    return;
  }

  if (method === 'POST') {
    let body;
    try { body = await readJsonBody(req); }
    catch (_) { sendJson(res, 400, { error: 'invalid JSON body' }); return; }

    if (pathname === '/admin/broadcast') {
      const text = typeof body.body === 'string' ? body.body : '';
      if (!text.trim()) { sendJson(res, 400, { error: 'body required' }); return; }
      const reached = broadcast(text);
      sendJson(res, 200, { ok: true, reached });
      return;
    }

    const uid = typeof body.uid === 'string' ? body.uid.trim() : '';
    if (!uid) { sendJson(res, 400, { error: 'uid required' }); return; }

    if (pathname === '/admin/ban') {
      const u = getUser(uid);
      if (!u) { sendJson(res, 404, { error: 'user not found' }); return; }
      u.banned = body.banned === true;
      scheduleSave();
      log('ban', (u.banned ? 'حُظر: ' : 'رُفع الحظر عن: ') + (u.name || uid));
      if (u.banned) kick(uid);
      sendJson(res, 200, { ok: true, uid, banned: u.banned });
      return;
    }
    if (pathname === '/admin/kick') {
      const kicked = kick(uid);
      sendJson(res, 200, { ok: true, uid, kicked });
      return;
    }
    if (pathname === '/admin/delete') {
      const u = getUser(uid);
      if (!u) { sendJson(res, 404, { error: 'user not found' }); return; }
      const wasOnline = clients.has(uid);
      if (wasOnline) kick(uid);
      deleteUser(uid);
      log('delete', 'حُذف المستخدم: ' + (u.name || uid));
      sendJson(res, 200, { ok: true, uid });
      return;
    }
  }

  sendJson(res, 404, { error: 'not found' });
}

const httpServer = http.createServer((req, res) => {
  let pathname = '/';
  try { pathname = new URL(req.url, 'http://localhost').pathname; } catch (_) {}

  if (pathname === '/' && req.method === 'GET') {
    const body = Buffer.from(statusHtml(), 'utf8');
    res.writeHead(200, {
      'Content-Type': 'text/html; charset=utf-8',
      'Content-Length': body.length,
    });
    res.end(body);
    return;
  }
  if (pathname === '/health' && req.method === 'GET') {
    sendJson(res, 200, { ok: true, online: clients.size, uptime: Math.floor(process.uptime()) });
    return;
  }
  if (pathname.startsWith('/admin/')) {
    handleAdmin(req, res, pathname).catch(e => {
      console.error('[vexa] admin error:', e);
      if (!res.headersSent) sendJson(res, 500, { error: 'internal error' });
    });
    return;
  }
  sendJson(res, 404, { error: 'not found' });
});

// WebSocket upgrade: canonical path /ws; other paths accepted too so a
// client connecting to wss://host (root) still works.
httpServer.on('upgrade', (req, socket, head) => {
  if ((req.headers.upgrade || '').toLowerCase() === 'websocket') {
    handleUpgrade(req, socket, head);
  } else {
    socket.destroy();
  }
});

// ---------------- boot ----------------

loadData();

httpServer.listen(PORT, '0.0.0.0', () => {
  console.log(`[vexa] HTTP + WebSocket (/ws) listening on port ${PORT}`);
  log('start', 'اشتغل سيرفر السحابة على المنفذ ' + PORT);
});
httpServer.on('error', e => console.error('[vexa] HTTP server error:', e.message));

tcpServer.listen(TCP_PORT, '0.0.0.0', () => {
  console.log(`[vexa] raw TCP (newline JSON) listening on port ${TCP_PORT}`);
});
tcpServer.on('error', e => {
  // Harmless on platforms that don't expose raw TCP (e.g. Render).
  console.error(`[vexa] TCP port ${TCP_PORT} unavailable (${e.message}) — WebSocket still works`);
});

function shutdown(signal) {
  console.log(`[vexa] ${signal} — saving and exiting`);
  saveNow();
  process.exit(0);
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
