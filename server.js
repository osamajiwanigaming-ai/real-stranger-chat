const express = require('express');
const http = require('http');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const app = express();
app.use(express.static(path.join(__dirname, 'public')));
app.get('/health', (_req, res) => res.json({ ok: true, online: clients.size }));

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

let nextId = 1;
const clients = new Set(); // all connected sockets
const waiting = { text: [], video: [] }; // queues per mode

function send(ws, obj) {
  if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj));
}
function broadcastOnline() {
  const msg = JSON.stringify({ type: 'online', count: clients.size });
  for (const ws of clients) if (ws.readyState === ws.OPEN) ws.send(msg);
}
function removeFromQueue(ws) {
  for (const mode of Object.keys(waiting)) {
    const i = waiting[mode].indexOf(ws);
    if (i !== -1) waiting[mode].splice(i, 1);
  }
}
function sharedInterest(a, b) {
  const setB = new Set((b.interests || []).map(s => s.toLowerCase()));
  return (a.interests || []).filter(s => setB.has(s.toLowerCase()));
}
// Tag matching: two tagged users pair only on a shared tag. If either side has
// no tags, anyone matches. After 15s of waiting, a tagged user relaxes to anyone
// so a quiet room never leaves people stuck forever.
function canMatch(a, b) {
  if (!a.interests.length || !b.interests.length) return true;
  if (sharedInterest(a, b).length > 0) return true;
  const now = Date.now();
  return now - (a.waitingSince || now) > 15000 || now - (b.waitingSince || now) > 15000;
}
function tryMatch(ws) {
  const queue = waiting[ws.mode];
  // Prefer a partner with a shared tag, otherwise anyone the rules allow
  let idx = queue.findIndex(other => other !== ws && sharedInterest(ws, other).length > 0);
  if (idx === -1) idx = queue.findIndex(other => other !== ws && canMatch(ws, other));
  if (idx === -1) { if (!queue.includes(ws)) { queue.push(ws); ws.waitingSince = ws.waitingSince || Date.now(); } return; }
  const partner = queue.splice(idx, 1)[0];
  removeFromQueue(ws);
  ws.waitingSince = null; partner.waitingSince = null;
  ws.partner = partner; partner.partner = ws;
  const common = sharedInterest(ws, partner);
  // The person who waited longest initiates the WebRTC offer
  send(partner, { type: 'matched', initiator: true, common });
  send(ws, { type: 'matched', initiator: false, common });
}
// Periodic sweep: as waiting users pass the 15s relaxation mark, pair them up.
setInterval(() => {
  for (const mode of Object.keys(waiting)) {
    for (const ws of [...waiting[mode]]) {
      if (waiting[mode].includes(ws) && !ws.partner) tryMatch(ws);
    }
  }
}, 4000);
function endChat(ws, reason = 'partner_left') {
  const partner = ws.partner;
  ws.partner = null;
  ws.waitingSince = null;
  removeFromQueue(ws);
  if (partner) {
    partner.partner = null;
    send(partner, { type: 'partner_left', reason });
  }
}

wss.on('connection', (ws) => {
  ws.id = nextId++;
  ws.partner = null;
  ws.mode = null;
  ws.interests = [];
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  clients.add(ws);
  broadcastOnline();

  ws.on('message', (raw) => {
    let msg; try { msg = JSON.parse(raw); } catch { return; }
    switch (msg.type) {
      case 'join': {
        endChat(ws);
        ws.mode = msg.mode === 'video' ? 'video' : 'text';
        ws.interests = Array.isArray(msg.interests) ? msg.interests.slice(0, 10).map(String) : [];
        tryMatch(ws);
        break;
      }
      case 'next': {
        const mode = ws.mode, interests = ws.interests;
        endChat(ws, 'partner_skipped');
        if (mode) { ws.mode = mode; ws.interests = interests; tryMatch(ws); }
        break;
      }
      case 'stop': endChat(ws); break;
      // Relayed only to the current partner: text chat + WebRTC signaling
      case 'chat':
      case 'signal': {
        if (ws.partner) send(ws.partner, msg);
        break;
      }
    }
  });

  ws.on('close', () => { endChat(ws); clients.delete(ws); broadcastOnline(); });
  ws.on('error', () => { try { ws.close(); } catch {} });
});

// Heartbeat: drop dead connections (closed tabs, lost phones) so ghost users
// never inflate the online count or get stuck in the matching queue.
const heartbeat = setInterval(() => {
  for (const ws of clients) {
    if (ws.isAlive === false) { try { ws.terminate(); } catch {} continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  }
}, 30000);
wss.on('close', () => clearInterval(heartbeat));

server.listen(PORT, () => console.log(`Real Stranger Chat running on http://localhost:${PORT}`));
