// Knockback Arena relay server: static files + WebSocket rooms (one room per private party code).
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000, MAX_ROOM = 16, MAX_ROOMS = 3000;
const rooms = new Map(); // name -> Map(id -> {ws, p})
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.png': 'image/png', '.ico': 'image/x-icon' };
const server = http.createServer((req, res) => {
  if (req.url === '/health') { res.writeHead(200); return res.end('ok'); }
  let f = req.url.split('?')[0]; if (f === '/') f = '/index.html';
  const p = path.join(__dirname, 'public', path.normalize(f).replace(/^(\.\.[\/\\])+/, ''));
  if (!p.startsWith(path.join(__dirname, 'public'))) { res.writeHead(403); return res.end(); }
  fs.readFile(p, (e, d) => {
    if (e) { res.writeHead(404); return res.end('Not found'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(p)] || 'application/octet-stream' }); res.end(d);
  });
});
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 8192 });
const rid = () => Math.random().toString(36).slice(2, 10);
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const merge = (t, patch) => { for (const k in patch) { if (patch[k] === null) delete t[k]; else t[k] = patch[k]; } };
wss.on('connection', ws => {
  let room = null, id = null, n = 0, t0 = Date.now();
  ws.on('message', raw => {
    if (Date.now() - t0 > 1000) { t0 = Date.now(); n = 0; }
    if (++n > 120) return; // per-socket rate limit
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.t === 'join' && !room) {
      if (typeof m.room !== 'string' || !/^knock-[a-z0-9]{6}$/.test(m.room)) return ws.close();
      let r = rooms.get(m.room);
      if (!r) { if (rooms.size >= MAX_ROOMS) return ws.close(); r = new Map(); rooms.set(m.room, r); }
      if (r.size >= MAX_ROOM) { send(ws, { t: 'full' }); return ws.close(); }
      id = rid(); room = m.room;
      const snap = [...r].map(([pid, c]) => ({ id: pid, p: c.p }));
      r.set(id, { ws, p: {} });
      send(ws, { t: 'hi', id, snap });
      r.forEach((c, pid) => { if (pid !== id) send(c.ws, { t: 'j', id }); });
    } else if (m.t === 'pres' && room && m.p && typeof m.p === 'object') {
      const r = rooms.get(room); if (!r) return;
      merge(r.get(id).p, m.p);
      r.forEach((c, pid) => { if (pid !== id) send(c.ws, { t: 'p', id, p: m.p }); });
    }
  });
  ws.on('close', () => {
    if (!room) return;
    const r = rooms.get(room); if (!r) return;
    r.delete(id);
    if (!r.size) rooms.delete(room); else r.forEach(c => send(c.ws, { t: 'l', id }));
  });
  ws.on('error', () => {});
});
server.listen(PORT, () => console.log('Knockback Arena running on port ' + PORT));
