// The movie night listener: a second bot beside MovieBot, for the bonfire stage (RetroCharacterMaker's
// stage.html). It joins the watched voice channel when someone does, leaves when it's empty, and tells
// the stage who is in the call, their mood, and how loud each is, 50 times a second. No audio leaves here.
import { ApplicationCommandOptionType, Client, Events, GatewayIntentBits, MessageFlags } from 'discord.js';
import { EndBehaviorType, VoiceConnectionStatus, entersState, joinVoiceChannel } from '@discordjs/voice';
import prism from 'prism-media';
import { createAutoJoin } from './autoJoin.js';
import { loadConfig } from './config.js';
import { createStageServer } from './stageServer.js';
import { createVoiceMeter } from './voiceMeter.js';

const SAMPLE_RATE = 48000;
const SILENCE_END_MS = 500;
const REJOIN_TRIES = 3;
// (the values are the stage's own names for them)
const MOODS = { neutral: 'Neutral', happy: 'Happy', sad: 'Sad', aggressive: 'Angry', scared: 'Scared', shocked: 'Shocked' };
const COMMANDS = [
  {
    name: 'mood',
    description: 'Your character\'s expression at the bonfire',
    options: [{ name: 'feeling', description: 'How your character looks', type: ApplicationCommandOptionType.String, required: true, choices: Object.entries(MOODS).map(([value, name]) => ({ name, value })) }],
  },
  { name: 'join', description: 'The listener joins the voice channel you\'re in' },
  { name: 'leave', description: 'The listener leaves, and stays out until the channel empties' },
  { name: 'who', description: 'Who the listener can hear' },
];

const log = (...parts) => console.log(new Date().toISOString(), ...parts);

let config;
try {
  config = loadConfig();
} catch (e) {
  console.error(e.message);
  process.exit(1);
}

const client = new Client({ intents: [GatewayIntentBits.Guilds, GatewayIntentBits.GuildVoiceStates] });
const moods = {};
const listening = new Set();
let guild = null;
let connection = null;
let channelId = null;

const voicesIn = (id) => (guild && id ? [...guild.voiceStates.cache.values()].filter((v) => v.channelId === id && v.id !== client.user.id) : []);
const members = () => voicesIn(channelId).map((v) => ({ id: v.id, name: v.member?.displayName ?? v.id, deaf: Boolean(v.selfDeaf || v.serverDeaf) }));

const stage = createStageServer({ host: config.host, port: config.port, key: config.key, log, hello: () => ({ members: members(), moods }) });
const tellMembers = () => stage.broadcast({ t: 'members', members: members() });

function dropConnection() {
  const old = connection;
  connection = null;
  channelId = null;
  listening.clear();
  if (old && old.state.status !== VoiceConnectionStatus.Destroyed) old.destroy();
  tellMembers();
}

async function join(id) {
  const channel = await guild.channels.fetch(id);
  if (!channel?.isVoiceBased()) throw new Error('not a voice channel');
  if (connection) dropConnection();
  // (not deafened, or Discord sends it no audio; muted, since it never speaks)
  const conn = joinVoiceChannel({ channelId: id, guildId: guild.id, adapterCreator: guild.voiceAdapterCreator, selfDeaf: false, selfMute: true });
  connection = conn;
  channelId = id;
  conn.on('error', (e) => log('voice error:', e.message));
  conn.on(VoiceConnectionStatus.Disconnected, () => recover(conn, channel.name));
  conn.on(VoiceConnectionStatus.Destroyed, () => { if (connection === conn) dropConnection(); });
  try {
    await entersState(conn, VoiceConnectionStatus.Ready, 20000);
  } catch (e) {
    if (connection === conn) dropConnection();
    throw e;
  }
  conn.receiver.speaking.on('start', (userId) => listenTo(conn, userId));
  log(`Joined #${channel.name} with ${members().length} there.`);
  tellMembers();
}

// A dropped connection gets 5 s to come back by itself (Discord moving servers), then a few rejoins.
async function recover(conn, name) {
  try {
    await Promise.race([
      entersState(conn, VoiceConnectionStatus.Signalling, 5000),
      entersState(conn, VoiceConnectionStatus.Connecting, 5000),
    ]);
  } catch {
    if (conn.state.status === VoiceConnectionStatus.Destroyed) return;
    if (conn.rejoinAttempts < REJOIN_TRIES) {
      log(`Dropped from #${name}: rejoining.`);
      conn.rejoin();
    } else {
      log(`Lost #${name}.`);
      conn.destroy();
    }
  }
}

// One speaker: each 20 ms packet decoded, measured and thrown away.
function listenTo(conn, userId) {
  if (listening.has(userId) || !stage.watched) return;
  listening.add(userId);
  const opus = conn.receiver.subscribe(userId, { end: { behavior: EndBehaviorType.AfterSilence, duration: SILENCE_END_MS } });
  const decoder = new prism.opus.Decoder({ rate: SAMPLE_RATE, channels: 2, frameSize: 960 });
  const meter = createVoiceMeter(SAMPLE_RATE);
  const done = () => { listening.delete(userId); decoder.destroy(); };
  opus.on('error', (e) => log(`${userId}: audio error`, e.message));
  decoder.on('error', (e) => { log(`${userId}: decode error`, e.message); opus.destroy(); });
  opus.once('close', done);
  opus.pipe(decoder).on('data', (pcm) => {
    meter.feed(pcm);
    const f = meter.take();
    stage.broadcast({ t: 'v', id: userId, rms: +f.rms.toFixed(4), low: f.low, mid: f.mid, hiss: f.hiss });
  });
}

const auto = createAutoJoin({
  homeId: config.channelId,
  peopleIn: (id) => voicesIn(id).filter((v) => !v.member?.user.bot).length,
  current: () => channelId,
  join,
  leave: dropConnection,
  log,
});
const check = () => auto.check().catch((e) => log('auto-join:', e.message));

client.once(Events.ClientReady, async () => {
  log(`Logged in as ${client.user.tag}`);
  guild = await client.guilds.fetch(config.guildId);
  await guild.commands.set(COMMANDS).catch((e) => log(`Couldn't add the slash commands: ${e.message}`));
  await check();
  setInterval(check, 10000);
});

client.on(Events.VoiceStateUpdate, (before, after) => {
  if (channelId && (before.channelId === channelId || after.channelId === channelId)) tellMembers();
  check();
});

const answers = {
  async mood(interaction) {
    const mood = interaction.options.getString('feeling');
    moods[interaction.user.id] = mood;
    stage.broadcast({ t: 'mood', id: interaction.user.id, mood });
    return `Your character looks ${MOODS[mood].toLowerCase()}.`;
  },
  async join(interaction) {
    const voice = interaction.member?.voice?.channel;
    if (!voice) return 'Join a voice channel first, then /join.';
    if (voice.id === channelId) return `Already in #${voice.name}.`;
    await auto.bring(voice.id);
    return `Joined #${voice.name}.`;
  },
  async leave() {
    if (!channelId) return 'Not in a voice channel.';
    auto.sendAway();
    return 'Left. Staying out until the channel empties; /join brings me back sooner.';
  },
  async who() {
    if (!channelId) return 'Not in a voice channel.';
    return members().map((m) => `- ${m.name}${m.deaf ? ' (deafened)' : ''}`).join('\n') || 'Nobody yet.';
  },
};

client.on(Events.InteractionCreate, async (interaction) => {
  if (!interaction.isChatInputCommand() || !answers[interaction.commandName]) return;
  try {
    // (joining can take longer than the 3 s Discord allows for a first answer)
    await interaction.deferReply({ flags: MessageFlags.Ephemeral });
    const text = await answers[interaction.commandName](interaction).catch((e) => `That didn't work: ${e.message}`);
    await interaction.editReply(text);
  } catch (e) {
    log(`/${interaction.commandName}:`, e.message);
  }
});

async function stop() {
  auto.stop();
  dropConnection();
  await stage.close();
  await client.destroy();
  process.exit(0);
}
process.on('SIGINT', stop);
process.on('SIGTERM', stop);

try {
  const at = await stage.ready;
  log(`Stage on ws://${at.address}:${at.port}${config.key ? ' (key needed)' : ''}`);
  await client.login(config.token);
} catch (e) {
  console.error(`Couldn't start: ${e.message}`);
  process.exit(1);
}
