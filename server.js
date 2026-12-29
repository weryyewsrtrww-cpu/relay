// Mobile Studio relay: AI -> POST /mcp/<channel> -> the phone (long polling) -> reply
const http = require('http'), crypto = require('crypto');
const chan = k => crypto.createHash('sha256').update(k).digest('hex').slice(0, 32);
const rooms = new Map(), pending = new Map();
const room = id => rooms.get(id) || rooms.set(id, { queue: [], waiter: null, seen: 0 }).get(id);
const send = (res, code, body) => { if (res.writableEnded) return; res.writeHead(code, body ? { 'Content-Type': 'application/json' } : {}); res.end(body || ''); };
function pump(r) {
  if (!r.waiter || !r.queue.length) return;
  const w = r.waiter; r.waiter = null; clearTimeout(w.timer);
  send(w.res, 200, JSON.stringify(r.queue.shift()));
}
http.createServer((req, res) => {
  let body = '';
  req.setEncoding('utf8');
  req.on('data', d => { body += d; if (body.length > 4e6) req.destroy(); });
  req.on('end', () => {
    const key = req.headers['x-relay-key'] || '';
    const path = req.url.split('?')[0];
    if (path === '/poll' && key.length >= 32) {
      const r = room(chan(key));
      r.seen = Date.now();
      if (r.waiter) { clearTimeout(r.waiter.timer); send(r.waiter.res, 204); }
      const w = { res, timer: setTimeout(() => { r.waiter = null; send(res, 204); }, 25000) };
      r.waiter = w;
      res.on('close', () => { if (r.waiter === w) { clearTimeout(w.timer); r.waiter = null; } });
      return pump(r);
    }
    if (path.startsWith('/reply/')) {
      const p = pending.get(path.slice(7));
      if (!p || p.channel !== chan(key)) return send(res, 404);
      try { const m = JSON.parse(body); p.done(m.status, m.body); send(res, 200); } catch { send(res, 400); }
      return;
    }
    const m = path.match(/^\/mcp\/([0-9a-f]{32})(?:\/([0-9a-f]{32,}))?$/);
    if (!m) return send(res, path === '/' ? 200 : 404);
    if (req.method !== 'POST') return send(res, 405);
    const r = rooms.get(m[1]);
    if (!r || Date.now() - r.seen > 600000 || r.queue.length > 20) return send(res, 503, '{"error":"Mobile Studio is offline"}');
    const rid = crypto.randomUUID();
    const timer = setTimeout(() => { pending.delete(rid); send(res, 504); }, 60000);
    pending.set(rid, { channel: m[1], done: (status, out) => { clearTimeout(timer); pending.delete(rid); send(res, status, out); } });
    r.queue.push({ rid, auth: m[2] ? 'Bearer ' + m[2] : req.headers.authorization || '', body });
    pump(r);
  });
}).listen(process.env.PORT || 3000);
