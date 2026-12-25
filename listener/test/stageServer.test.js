import assert from 'node:assert/strict';
import { once } from 'node:events';
import { test } from 'node:test';
import WebSocket from 'ws';
import { loadConfig } from '../src/config.js';
import { createStageServer } from '../src/stageServer.js';

const KEY = 'k'.repeat(32);
async function serve(t, options = {}) {
  const server = createStageServer({ host: '127.0.0.1', port: 0, hello: () => ({ members: [], moods: {} }), log: () => {}, ...options });
  const { port } = await server.ready;
  t.after(() => server.close());
  return { server, open: () => new WebSocket(`ws://127.0.0.1:${port}`) };
}

test('no key set: hello straight away', async (t) => {
  const { open } = await serve(t);
  const [data] = await once(open(), 'message');
  assert.equal(JSON.parse(data).t, 'hello');
});

test('the right key gets hello, then the voices', async (t) => {
  const { server, open } = await serve(t, { key: KEY });
  const ws = open(); await once(ws, 'open');
  assert.equal(server.watched, false);
  ws.send(JSON.stringify({ t: 'auth', key: KEY }));
  assert.equal(JSON.parse((await once(ws, 'message'))[0]).t, 'hello');
  const next = once(ws, 'message');
  server.broadcast({ t: 'v', id: '1', rms: 0.1 });
  assert.equal(JSON.parse((await next)[0]).t, 'v');
});

for (const [name, first] of [['a wrong key', { t: 'auth', key: 'nope' }], ['no key in it', { t: 'auth' }], ['something else', { t: 'hi' }], ['nothing sent', null]]) {
  test(`refused and told nothing: ${name}`, async (t) => {
    const { server, open } = await serve(t, { key: KEY, authWait: 100 });
    const ws = open(); const heard = [];
    ws.on('message', (d) => heard.push(d));
    await once(ws, 'open');
    if (first) ws.send(JSON.stringify(first));
    server.broadcast({ t: 'v', id: '1' });
    const [code] = await once(ws, 'close');
    assert.equal(code, 4401);
    assert.equal(heard.length, 0);
  });
}

test('won\'t open to the network without a key', () => {
  const env = { LISTENER_TOKEN: 'x', GUILD_ID: '1', VOICE_CHANNEL_ID: '2', STAGE_HOST: '0.0.0.0' };
  assert.throws(() => loadConfig(env), /STAGE_KEY/);
  assert.equal(loadConfig({ ...env, STAGE_KEY: KEY }).host, '0.0.0.0');
});
