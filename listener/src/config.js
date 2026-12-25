import path from 'node:path';
import { fileURLToPath } from 'node:url';

const LOOPBACK = new Set(['127.0.0.1', '::1', 'localhost']);

// Settings from listener/.env, with anything already in the environment winning.
export function loadConfig(env = process.env) {
  const file = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', '.env');
  if (env === process.env) {
    try {
      process.loadEnvFile(file);
    } catch (e) {
      if (e.code !== 'ENOENT') throw e;
    }
  }
  const missing = ['LISTENER_TOKEN', 'GUILD_ID', 'VOICE_CHANNEL_ID'].filter((k) => !env[k]);
  if (missing.length) throw new Error(`Set ${missing.join(', ')} in listener/.env (see .env.example).`);
  const host = env.STAGE_HOST || '127.0.0.1';
  const key = env.STAGE_KEY || '';
  if (!LOOPBACK.has(host) && key.length < 24) {
    throw new Error('STAGE_HOST is open to the network, so STAGE_KEY must be set (24 characters or more).');
  }
  return {
    token: env.LISTENER_TOKEN,
    guildId: env.GUILD_ID,
    channelId: env.VOICE_CHANNEL_ID,
    host,
    port: Number(env.STAGE_PORT) || 5175,
    key,
  };
}
