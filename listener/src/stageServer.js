import crypto from 'node:crypto';
import { WebSocketServer } from 'ws';

const digest = (text) => crypto.createHash('sha256').update(String(text)).digest();

// The bonfire's side: a WebSocket that tells it who is in the call and how loud each is. With a key
// set, a connection hears nothing until its first message is { t: 'auth', key }. (In a message, not
// the address: addresses end up in proxy logs.)
export function createStageServer({ host, port, key, hello, log = console.log, authWait = 5000, maxStages = 10 }) {
  const wss = new WebSocketServer({ host, port, maxPayload: 4096 });
  const stages = new Set();
  const want = key ? digest(key) : null;

  const send = (ws, message) => {
    if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(message));
  };

  wss.on('connection', (ws) => {
    ws.on('error', () => {});
    if (wss.clients.size > maxStages) return ws.close(1013, 'too many stages');
    ws.alive = true;
    ws.on('pong', () => { ws.alive = true; });
    ws.on('close', () => { if (stages.delete(ws)) log('stage disconnected'); });
    const welcome = () => {
      stages.add(ws);
      send(ws, { t: 'hello', ...hello() });
      log('stage connected');
    };
    if (!want) return welcome();
    const timer = setTimeout(() => ws.close(4401, 'no key'), authWait);
    ws.on('close', () => clearTimeout(timer));
    ws.once('message', (data) => {
      clearTimeout(timer);
      let message = null;
      try { message = JSON.parse(data); } catch { /* not ours */ }
      if (message?.t === 'auth' && crypto.timingSafeEqual(digest(message.key), want)) return welcome();
      log('a stage was refused: wrong key');
      ws.close(4401, 'wrong key');
    });
  });

  // (a stage whose computer slept never says goodbye)
  const pulse = setInterval(() => {
    for (const ws of wss.clients) {
      if (!ws.alive) { ws.terminate(); continue; }
      ws.alive = false;
      ws.ping();
    }
  }, 30000);

  return {
    ready: new Promise((resolve, reject) => { wss.once('listening', () => resolve(wss.address())); wss.once('error', reject); }),
    get watched() { return stages.size > 0; },
    broadcast(message) { for (const ws of stages) send(ws, message); },
    close() {
      clearInterval(pulse);
      for (const ws of wss.clients) ws.terminate();
      return new Promise((resolve) => wss.close(resolve));
    },
  };
}
