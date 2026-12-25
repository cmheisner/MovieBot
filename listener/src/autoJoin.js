// Decides when the bot is in the call: joins the home channel when a person is there, leaves once
// the channel it is in has been empty for a while. Knows nothing of Discord, so it can be tested.
//
//   peopleIn(channelId)   how many people (not bots) are there
//   current()             the channel the bot is in, or null
//   join(channelId)       async; throws if it couldn't
//   leave()
export function createAutoJoin({ homeId, peopleIn, current, join, leave, log = console.log, emptyWait = 20000, retryWait = 30000, now = Date.now }) {
  let sentAway = false;
  let joining = false;
  let emptyTimer = null;
  let retryAt = 0;

  function stopWaiting() {
    clearTimeout(emptyTimer);
    emptyTimer = null;
  }

  // Call on every voice change, and now and then in case one was missed.
  async function check() {
    if (joining) return;
    if (!peopleIn(homeId)) sentAway = false;
    const here = current();
    if (here) {
      if (peopleIn(here)) return stopWaiting();
      // (a wait, so someone reconnecting doesn't send it off)
      emptyTimer ??= setTimeout(() => {
        emptyTimer = null;
        const still = current();
        if (!still || peopleIn(still)) return;
        log('Everyone left: leaving too.');
        leave();
        check();
      }, emptyWait);
      return;
    }
    stopWaiting();
    if (sentAway || !peopleIn(homeId) || now() < retryAt) return;
    await go(homeId).catch((e) => {
      retryAt = now() + retryWait;
      log(`Couldn't join (${e.message}): trying again in ${retryWait / 1000} s.`);
    });
  }

  async function go(channelId) {
    joining = true;
    try {
      await join(channelId);
    } finally {
      joining = false;
    }
  }

  return {
    check,
    // /join: to any channel, straight away
    async bring(channelId) {
      stopWaiting();
      await go(channelId);
      sentAway = false;
    },
    // /leave: out, and stays out until the home channel has emptied
    sendAway() {
      stopWaiting();
      sentAway = true;
      leave();
    },
    stop: stopWaiting,
  };
}
