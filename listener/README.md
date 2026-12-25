# Movie night listener

A second bot that runs beside MovieBot, for Brandon's bonfire stage. It joins the movie night voice channel when someone does, leaves 20 seconds after it empties, and tells the stage who is in the call and how loud each person is.

- **Separate from MovieBot:** its own Discord login, its own process. Either can stop or restart without the other.
- **No audio leaves the server.** Each 20 ms of speech is turned into four loudness numbers and thrown away. Nothing is recorded.
- **Node, not Python**, because Discord encrypts calls end to end and the Python add-on for hearing them doesn't list support for that yet.

Commands: `/mood`, `/join`, `/leave`, `/who`.

## Setup

Needs Node 22.12 or newer.

```bash
cd listener
npm ci --omit=dev
cp .env.example .env     # then fill it in; the token is the StreamListener bot's, not MovieBot's
chmod 600 .env
npm start
```

To keep it running:

```bash
sudo cp listener.service /etc/systemd/system/movie-listener.service   # check the paths and user first
sudo systemctl enable --now movie-listener
journalctl -u movie-listener -f
```

MovieBot's `/update` pulls this folder too but only restarts MovieBot. After a listener change: `npm ci --omit=dev && sudo systemctl restart movie-listener`.

**Run one copy at a time.** Two copies on the same login both answer commands and fight over the call.

## Letting the stage connect

The stage runs on Brandon's computer and connects to `STAGE_PORT` (5175). Pick one:

1. **SSH tunnel or a private network such as Tailscale: nothing public.** For a tunnel, leave `STAGE_HOST=127.0.0.1`; Brandon runs `ssh -N -L 5175:127.0.0.1:5175 <user>@<server>`. For Tailscale, set `STAGE_HOST` to the server's Tailscale address and set `STAGE_KEY`.
2. **A public address.** Leave `STAGE_HOST=127.0.0.1`, set `STAGE_KEY`, and put a reverse proxy with a certificate in front. With Caddy: `listener.example.com { reverse_proxy 127.0.0.1:5175 }`. The stage then uses `wss://listener.example.com`.

Don't open port 5175 to the internet directly: without a certificate the key travels unencrypted.

`npm test` checks joining, leaving and the key.
