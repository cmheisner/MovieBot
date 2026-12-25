import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createAutoJoin } from '../src/autoJoin.js';

function call(t, options = {}) {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
  const s = { home: 0, other: 0, at: null, fail: false, joins: 0 };
  const auto = createAutoJoin({
    homeId: 'home',
    peopleIn: (id) => s[id] ?? 0,
    current: () => s.at,
    join: async (id) => { s.joins++; if (s.fail) throw new Error('no'); s.at = id; },
    leave: () => { s.at = null; },
    log: () => {},
    ...options,
  });
  return { s, auto, wait: (ms) => t.mock.timers.tick(ms) };
}

test('joins when someone does, leaves once empty for a while', async (t) => {
  const { s, auto, wait } = call(t);
  await auto.check();
  assert.equal(s.at, null);
  s.home = 1; await auto.check();
  assert.equal(s.at, 'home');
  s.home = 0; await auto.check(); wait(19000);
  assert.equal(s.at, 'home');
  wait(2000);
  assert.equal(s.at, null);
});

test('someone reconnecting keeps it there', async (t) => {
  const { s, auto, wait } = call(t);
  s.home = 1; await auto.check();
  s.home = 0; await auto.check(); wait(10000);
  s.home = 1; await auto.check(); wait(60000);
  assert.equal(s.at, 'home');
});

test('/leave keeps it out until the channel empties', async (t) => {
  const { s, auto } = call(t);
  s.home = 2; await auto.check(); auto.sendAway();
  await auto.check();
  assert.equal(s.at, null);
  s.home = 0; await auto.check(); s.home = 1; await auto.check();
  assert.equal(s.at, 'home');
});

test('/join elsewhere, then home again when that empties', async (t) => {
  const { s, auto, wait } = call(t);
  s.other = 1; await auto.bring('other');
  assert.equal(s.at, 'other');
  s.home = 1; s.other = 0; await auto.check(); wait(21000);
  await Promise.resolve();
  assert.equal(s.at, 'home');
});

test('a failed join waits before trying again', async (t) => {
  const { s, auto, wait } = call(t);
  s.fail = true; s.home = 1;
  await auto.check(); await auto.check();
  assert.equal(s.joins, 1);
  s.fail = false; wait(31000); await auto.check();
  assert.equal(s.at, 'home');
});
