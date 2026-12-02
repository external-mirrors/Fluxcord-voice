import {
  joinVoiceChannel,
  createAudioPlayer,
  createAudioResource,
  AudioPlayerStatus,
  EndBehaviorType,
  StreamType,
  VoiceConnectionStatus,
  entersState,
} from "@discordjs/voice";
import {
  Room,
  RoomEvent,
  AudioSource,
  LocalAudioTrack,
  AudioStream,
  TrackKind,
  TrackPublishOptions,
  TrackSource,
  AudioFrame,
} from "@livekit/rtc-node";
import DiscordOpus from "@discordjs/opus";
import prism from "prism-media";
import { PassThrough } from "node:stream";
import { RecoveryPolicy, isLivekitTokenExpired } from "./recovery.js";
const VERBOSE = process.env.VOICE_VERBOSE === "1";
const FLUXER_ONLY = process.env.FLUXER_ONLY === "1";
const EXIT_STALE_ENDPOINT = 3;
const EXIT_STALE_TOKEN = 7;
const VOICE_RECOVERY_TIMEOUT_MS = 30_000;
const PUBLISH_RETRY_LIMIT = 3;
const HEALTHY_AFTER_MS = 60_000;
function vlog(msg) {
  if (VERBOSE) log(msg);
}
function messageOf(error) {
  if (error instanceof Error) return error.message;
  return String(error);
}
function isStaleEndpointMessage(message) {
  const m = message.toLowerCase();
  return m.includes("enotfound") || m.includes("eai_again") || m.includes("getaddrinfo");
}
function isStaleTokenMessage(message) {
  const m = message.toLowerCase();
  return (
    /\b(401|403)\b/.test(m) ||
    m.includes("unauthorized") ||
    m.includes("expired") ||
    m.includes("invalid token") ||
    m.includes("connection_not_found") ||
    m.includes("participant_not_found") ||
    m.includes("room_not_found") ||
    m.includes("state_mismatch") ||
    m.includes("duplicate_identity") ||
    m.includes("participant_removed") ||
    m.includes("room_deleted")
  );
}
function withExitCode(error, code) {
  if (error instanceof Error) {
    error.exitCode = code;
  }
  return error;
}
function log(msg) {
  const time = new Date().toLocaleTimeString("en-US", { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  console.log(`[${time} VOICE] ${msg}`);
}
function sendIpcAndExit(payload, code) {
  const exit = () => process.exit(code);
  if (typeof process.send !== "function") {
    exit();
    return;
  }
  try {
    process.send(payload, () => exit());
    setTimeout(exit, 250).unref?.();
  } catch {
    exit();
  }
}
function formatError(error) {
  if (error instanceof AggregateError) {
    const parts = [];
    for (const inner of error.errors ?? []) {
      if (inner instanceof Error) {
        parts.push(inner.stack ?? inner.message);
      } else {
        parts.push(String(inner));
      }
    }
    return `AggregateError\n${parts.join("\n---\n")}`;
  }
  if (error instanceof Error) {
    return error.stack ?? error.message;
  }
  return String(error);
}
const {
  DISCORD_ENDPOINT = "",
  DISCORD_TOKEN = "",
  DISCORD_SESSION_ID = "",
  DISCORD_USER_ID = "",
  DISCORD_GUILD_ID = "",
  DISCORD_CHANNEL_ID = "",
  LIVEKIT_URL = "",
  LIVEKIT_TOKEN = "",
  LIVEKIT_ROOMS = "",
} = process.env;
function parseLivekitRooms() {
  if (LIVEKIT_ROOMS) {
    try {
      const parsed = JSON.parse(LIVEKIT_ROOMS);
      if (Array.isArray(parsed)) {
        const rooms = parsed
          .filter(entry => entry && entry.url && entry.token)
          .map((entry, index) => ({
            url: entry.url,
            token: entry.token,
            channelId: entry.channelId || "",
            label: entry.instanceId || String(index + 1),
          }));
        if (rooms.length > 0) return rooms;
      }
    } catch (error) {
      log(`Invalid LIVEKIT_ROOMS: ${messageOf(error)}`);
    }
  }
  return [{ url: LIVEKIT_URL, token: LIVEKIT_TOKEN, channelId: "", label: "default" }];
}
function createStandaloneAdapter(endpoint, token, sessionId, guildId, userId) {
  return (methods) => {
    setImmediate(() => {
      methods.onVoiceStateUpdate({
        channel_id: DISCORD_CHANNEL_ID || null,
        guild_id: guildId,
        deaf: false,
        mute: false,
        self_deaf: false,
        self_mute: false,
        self_video: false,
        session_id: sessionId,
        suppress: false,
        user_id: userId,
        request_to_speak_timestamp: null,
      });
      methods.onVoiceServerUpdate({ token, guild_id: guildId, endpoint });
    });
    return { sendPayload: () => true, destroy: () => {} };
  };
}
const SAMPLE_RATE = 48_000;
const CHANNELS = 2;
const FRAME_SIZE = 960;
const FRAME_SAMPLES = FRAME_SIZE * CHANNELS;
const FRAME_DURATION_MS = 20;
const RECONNECT_TIMEOUT_MS = 45_000;
const MIN_BUFFER_DELAY = 3;
const STARTUP_BUFFER_DELAY = 4;
const MAX_BUFFER_DELAY = 8;
const MAX_BUFFER_DEPTH = 12;
const MAX_CONCEALMENT_FRAMES = 1;
const SPURT_GAP_MS = 100;
function clamp(value, min, max) {
  return Math.max(min, Math.min(max, value));
}
function assertNativeOpusAvailable() {
  const { OpusEncoder } = DiscordOpus;
  if (typeof OpusEncoder !== "function") {
    throw new Error("Native @discordjs/opus bindings are unavailable");
  }
  const encoder = new OpusEncoder(SAMPLE_RATE, CHANNELS);
  if (!encoder) {
    throw new Error("Native @discordjs/opus encoder initialization failed");
  }
  vlog("Using native @discordjs/opus codec");
}
function createMicrophonePublishOptions() {
  const options = new TrackPublishOptions();
  options.source = TrackSource.SOURCE_MICROPHONE;
  return options;
}
async function waitForDiscordReady(connection, timeoutMs, context) {
  try {
    await entersState(connection, VoiceConnectionStatus.Ready, timeoutMs);
  } catch (error) {
    if (
      error instanceof Error &&
      (error.name === "AbortError" || error.message.toLowerCase().includes("abort"))
    ) {
      const stuckAt = connection.state?.status ?? "unknown";
      throw new Error(
        `Timed out waiting for Discord voice Ready (${context}, ${timeoutMs}ms, stuck at ${stuckAt})`,
      );
    }
    throw error;
  }
}
class JitterBuffer {
  constructor(silenceFrame) {
    this.queue = [];
    this.silenceFrame = silenceFrame;
    this.lastFrame = silenceFrame;
    this.started = false;
    this.targetDelay = STARTUP_BUFFER_DELAY;
    this.lastArrivalAt = 0;
    this.jitterMs = 0;
    this.stableTicks = 0;
    this.concealmentFrames = 0;
  }
  push(frame) {
    const now = Date.now();
    if (this.lastArrivalAt !== 0) {
      const gap = now - this.lastArrivalAt;
      if (gap > SPURT_GAP_MS) {
        this.jitterMs = 0;
        this.targetDelay = MIN_BUFFER_DELAY;
        this.stableTicks = 0;
      } else {
        const deviation = Math.abs(gap - FRAME_DURATION_MS);
        this.jitterMs = this.jitterMs === 0 ? deviation : (this.jitterMs * 0.8) + (deviation * 0.2);
        const adaptiveDelay = clamp(
          STARTUP_BUFFER_DELAY + Math.ceil(this.jitterMs / FRAME_DURATION_MS),
          MIN_BUFFER_DELAY,
          MAX_BUFFER_DELAY,
        );
        if (adaptiveDelay > this.targetDelay) {
          this.targetDelay = adaptiveDelay;
          this.stableTicks = 0;
        }
      }
    }
    this.lastArrivalAt = now;
    if (this.queue.length >= MAX_BUFFER_DEPTH) {
      this.queue.shift();
      this.started = true;
      this.stableTicks = 0;
    }
    this.queue.push(frame);
    this.concealmentFrames = 0;
  }
  pull() {
    if (!this.started) {
      if (this.queue.length < this.targetDelay) return null;
      this.started = true;
    }
    const frame = this.queue.shift();
    if (frame) {
      if (this.queue.length > this.targetDelay) {
        this.stableTicks += 1;
        if (this.stableTicks >= 50 && this.targetDelay > MIN_BUFFER_DELAY) {
          this.targetDelay -= 1;
          this.stableTicks = 0;
        }
      } else {
        this.stableTicks = 0;
      }
      this.lastFrame = frame;
      this.concealmentFrames = 0;
      return frame;
    }
    if (this.concealmentFrames < MAX_CONCEALMENT_FRAMES) {
      this.concealmentFrames += 1;
      return concealFrame(this.lastFrame, this.silenceFrame);
    }
    this.started = false;
    this.stableTicks = 0;
    this.concealmentFrames = 0;
    return this.silenceFrame;
  }
}
function concealFrame(frame, silenceFrame) {
  if (frame === silenceFrame) return silenceFrame;
  const concealed = new Int16Array(frame.length);
  const n = frame.length;
  for (let i = 0; i < n; i++) {
    concealed[i] = Math.trunc(frame[i] * (1 - (i + 1) / n));
  }
  return concealed;
}
function mixFrames(frames) {
  const out = new Int16Array(FRAME_SAMPLES);
  const gain = frames.length > 1 ? 1 / frames.length : 1;
  for (const f of frames) {
    for (let i = 0; i < FRAME_SAMPLES; i++) {
      out[i] = Math.max(-32768, Math.min(32767, out[i] + (f[i] ?? 0) * gain));
    }
  }
  return out;
}
async function main() {
  if (!FLUXER_ONLY) assertNativeOpusAvailable();
  const INITIAL_JOIN_ATTEMPTS = 3;
  const INITIAL_JOIN_TIMEOUT_MS = 15_000;
  function createDiscordConnection() {
    return joinVoiceChannel({
      channelId: DISCORD_CHANNEL_ID,
      guildId: DISCORD_GUILD_ID,
      adapterCreator: createStandaloneAdapter(
        DISCORD_ENDPOINT,
        DISCORD_TOKEN,
        DISCORD_SESSION_ID,
        DISCORD_GUILD_ID,
        DISCORD_USER_ID,
      ),
      selfDeaf: false,
      selfMute: false,
    });
  }
  let discordConnection = null;
  let discordRecoveryTimer = null;
  if (!FLUXER_ONLY) {
    discordConnection = createDiscordConnection();
    discordConnection.on("stateChange", (oldState, newState) => {
      if (oldState.status !== newState.status) {
        log(`Discord voice state ${oldState.status} -> ${newState.status}`);
      }
    });
    let joined = false;
    for (let attempt = 1; attempt <= INITIAL_JOIN_ATTEMPTS; attempt += 1) {
      try {
        await waitForDiscordReady(
          discordConnection,
          INITIAL_JOIN_TIMEOUT_MS,
          `initial connect attempt ${attempt}/${INITIAL_JOIN_ATTEMPTS}`,
        );
        joined = true;
        break;
      } catch (error) {
        const message = messageOf(error);
        log(`Discord voice join failed: ${message}`);
        if (isStaleEndpointMessage(message)) throw withExitCode(error, EXIT_STALE_ENDPOINT);
        if (attempt === INITIAL_JOIN_ATTEMPTS) throw error;
        try {
          discordConnection.destroy(false);
        } catch {}
        await new Promise((resolve) => setTimeout(resolve, 1000 * attempt));
        discordConnection.removeAllListeners("stateChange");
        discordConnection = createDiscordConnection();
        discordConnection.on("stateChange", (oldState, newState) => {
          if (oldState.status !== newState.status) {
            log(`Discord voice state ${oldState.status} -> ${newState.status}`);
          }
        });
      }
    }
    if (!joined) throw new Error("Discord voice join exhausted all attempts");
    log("Discord voice connected");
    let reconnectingDiscordVoice = false;
    discordConnection.removeAllListeners("stateChange");
    discordConnection.on("stateChange", async (oldState, newState) => {
      if (oldState.status !== newState.status) {
        log(`Discord voice state ${oldState.status} -> ${newState.status}`);
      }
      if (newState.status === VoiceConnectionStatus.Ready) {
        if (discordRecoveryTimer) {
          clearTimeout(discordRecoveryTimer);
          discordRecoveryTimer = null;
        }
      } else if (
        newState.status === VoiceConnectionStatus.Connecting ||
        newState.status === VoiceConnectionStatus.Signalling ||
        newState.status === VoiceConnectionStatus.Disconnected
      ) {
        if (!discordRecoveryTimer) {
          discordRecoveryTimer = setTimeout(() => {
            log("Discord voice did not recover in time, restarting bridge");
            process.exit(4);
          }, RECONNECT_TIMEOUT_MS);
        }
      }
      if (newState.status !== VoiceConnectionStatus.Disconnected || reconnectingDiscordVoice) return;
      reconnectingDiscordVoice = true;
      const detail = newState.reason ? `: ${newState.reason}` : "";
      log(`Discord voice disconnected${detail}; requesting a fresh voice state`);
      sendIpcAndExit(
        { type: "voice:credentials-required", source: "discord", reason: `discord disconnected${detail}` },
        EXIT_STALE_TOKEN,
      );
    });
  } else {
    log("Running in Fluxer-only mode (no Discord voice connection)");
  }
  const roomConfigs = parseLivekitRooms();
  const roomStates = roomConfigs.map((config, index) => {
    const source = new AudioSource(SAMPLE_RATE, CHANNELS);
    return {
      ...config,
      index,
      room: new Room(),
      source,
      track: LocalAudioTrack.createAudioTrack(`bridge-audio-${index}`, source),
      connected: false,
      trackPublished: false,
      ready: false,
      recoveryTimer: null,
      credentialTimer: null,
      healthTimer: null,
      needsCredentials: false,
      credentialsGeneration: 0,
      requestId: 0,
      awaitingCredentials: false,
      policy: new RecoveryPolicy(),
      publishFailures: 0,
      publishInFlight: null,
      connecting: false,
      captureErrorLogged: false,
      ignoreDisconnectUntil: 0,
      wired: false,
    };
  });
  const anyRoomWithParticipants = () =>
    roomStates.some(state => state.room.remoteParticipants.size > 0);
  const receiver = discordConnection?.receiver ?? null;
  const activeSubscriptions = new Set();
  const subscriptionPipelines = new Map();
  const SILENCE = new Int16Array(FRAME_SAMPLES);
  const discordBuffers = new Map();
  const discordAccum = new Map();
  const subscriptionIdleTimers = new Map();
  function cancelSubscriptionCleanup(userId) {
    const timer = subscriptionIdleTimers.get(userId);
    if (!timer) return;
    clearTimeout(timer);
    subscriptionIdleTimers.delete(userId);
  }
  function ensureDiscordSubscription(userId) {
    if (FLUXER_ONLY || !receiver) return;
    if (!userId || userId === DISCORD_USER_ID) return;
    cancelSubscriptionCleanup(userId);
    if (activeSubscriptions.has(userId)) return;
    activeSubscriptions.add(userId);
    discordBuffers.set(userId, new JitterBuffer(SILENCE));
    log(`Subscribed to Discord audio: ${userId}`);
    const opusStream = receiver.subscribe(userId, {
      end: { behavior: EndBehaviorType.Manual },
    });
    const decoder = new prism.opus.Decoder({
      rate: SAMPLE_RATE,
      channels: CHANNELS,
      frameSize: FRAME_SIZE,
    });
    subscriptionPipelines.set(userId, { opusStream, decoder, cleanedUp: false });
    opusStream.pipe(decoder);
    decoder.on("data", (pcm) => {
      const buffer = discordBuffers.get(userId);
      if (!buffer) return;
      const incoming = new Int16Array(pcm.buffer, pcm.byteOffset, pcm.byteLength / 2);
      let combined = discordAccum.get(userId) ?? new Int16Array(0);
      const merged = new Int16Array(combined.length + incoming.length);
      merged.set(combined);
      merged.set(incoming, combined.length);
      combined = merged;
      while (combined.length >= FRAME_SAMPLES) {
        buffer.push(combined.slice(0, FRAME_SAMPLES));
        combined = combined.slice(FRAME_SAMPLES);
      }
      discordAccum.set(userId, combined);
    });
    const cleanup = () => cleanupDiscordSubscription(userId);
    decoder.once("close", cleanup);
    decoder.once("error", cleanup);
    opusStream.once("close", cleanup);
    opusStream.once("end", cleanup);
    opusStream.once("error", cleanup);
  }
  function hydrateDiscordSpeakingUsers() {
    if (FLUXER_ONLY || !receiver) return;
    for (const userId of receiver.speaking.users.keys()) {
      ensureDiscordSubscription(userId);
    }
  }
  function cleanupDiscordSubscription(userId) {
    const pipeline = subscriptionPipelines.get(userId);
    if (pipeline) {
      if (pipeline.cleanedUp) return;
      pipeline.cleanedUp = true;
      subscriptionPipelines.delete(userId);
      pipeline.opusStream.unpipe(pipeline.decoder);
      pipeline.opusStream.destroy();
      pipeline.decoder.destroy();
    }
    activeSubscriptions.delete(userId);
    discordBuffers.delete(userId);
    cancelSubscriptionCleanup(userId);
    discordAccum.delete(userId);
  }
  let discordPlayer = null;
  let pcmPassthrough = null;
  if (!FLUXER_ONLY) {
    receiver.speaking.on("start", (userId) => {
      ensureDiscordSubscription(userId);
    });
    receiver.speaking.on("end", (userId) => {
      cancelSubscriptionCleanup(userId);
      subscriptionIdleTimers.set(
        userId,
        setTimeout(() => {
          subscriptionIdleTimers.delete(userId);
          if (receiver.speaking.users.has(userId)) return;
          cleanupDiscordSubscription(userId);
        }, 30_000),
      );
    });
    discordPlayer = createAudioPlayer();
    discordConnection.subscribe(discordPlayer);
    const createPcmStream = () => {
      const stream = new PassThrough();
      stream.on("error", error => log(`Discord audio stream error: ${messageOf(error)}`));
      return stream;
    };
    pcmPassthrough = createPcmStream();
    function startPlaying() {
      pcmPassthrough = createPcmStream();
      discordPlayer.play(createAudioResource(pcmPassthrough, { inputType: StreamType.Raw }));
    }
    discordPlayer.on("error", error => {
      log(`Discord audio player error: ${messageOf(error)}`);
    });
    discordPlayer.on("stateChange", (_, next) => {
      if (next.status === AudioPlayerStatus.Idle) startPlaying();
    });
    startPlaying();
  }
  const audioReaders = new Map();
  const fluxerBuffers = new Map();
  const fluxerAccum = new Map();
  function trackKey(state, sid) {
    return `${state.index}:${sid}`;
  }
  function resetFluxerRemoteAudioState(state) {
    const prefix = state ? `${state.index}:` : "";
    for (const [key, reader] of [...audioReaders]) {
      if (!key.startsWith(prefix)) continue;
      try {
        Promise.resolve()
          .then(() => reader.cancel())
          .catch(() => {});
      } catch {}
      audioReaders.delete(key);
      fluxerBuffers.delete(key);
      fluxerAccum.delete(key);
    }
  }
  async function ensureFluxerTrackPublished(state, reason) {
    const participant = state.room.localParticipant;
    if (!participant) {
      state.ready = false;
      log(`[${state.label}] Can't publish Discord audio to Fluxer yet (${reason})`);
      return false;
    }
    if (state.trackPublished) {
      state.ready = true;
      state.publishFailures = 0;
      return true;
    }
    const existingPublications = state.room.localParticipant?.trackPublications;
    if (existingPublications) {
      for (const publication of existingPublications.values()) {
        if (publication.track === state.track) {
          state.trackPublished = true;
          state.ready = true;
          state.publishFailures = 0;
          return true;
        }
      }
    }
    if (state.publishInFlight) return state.publishInFlight;
    const publishGeneration = state.credentialsGeneration;
    state.publishInFlight = (async () => {
      try {
        await participant.publishTrack(state.track, createMicrophonePublishOptions());
        if (!state.connected || state.credentialsGeneration !== publishGeneration) {
          state.trackPublished = false;
          state.ready = false;
          return false;
        }
        state.trackPublished = true;
        state.ready = true;
        state.publishFailures = 0;
        log(`[${state.label}] Published Discord audio to Fluxer (${reason})`);
        return true;
      } catch (error) {
        state.ready = false;
        const message = messageOf(error);
        log(`[${state.label}] Couldn't publish Discord audio to Fluxer (${reason}): ${message}`);
        if (isStaleTokenMessage(message)) {
          requestRoomRecovery(state, `publish rejected (${message})`);
        } else if (state.publishFailures + 1 >= PUBLISH_RETRY_LIMIT) {
          requestRoomRecovery(state, `publish failed ${state.publishFailures + 1} times`);
        } else {
          state.publishFailures += 1;
        }
        return false;
      } finally {
        state.publishInFlight = null;
      }
    })();
    return state.publishInFlight;
  }
  function requestRoomRecovery(state, reason) {
    if (shuttingDown || state.awaitingCredentials) return;
    state.policy.needsCredentials();
    if (state.policy.shouldGiveUp()) {
      log(
        `[${state.label}] Giving up after ${state.policy.failureCount} failed recoveries (${reason})`,
      );
      sendIpcAndExit(
        {
          type: "voice:credentials-timeout",
          roomIndex: state.index,
          instanceId: state.label,
          channelId: state.channelId,
          reason,
          requestId: state.requestId,
        },
        EXIT_STALE_TOKEN,
      );
      return;
    }
    if (state.healthTimer) {
      clearTimeout(state.healthTimer);
      state.healthTimer = null;
    }
    state.ready = false;
    state.connected = false;
    state.trackPublished = false;
    state.needsCredentials = true;
    state.awaitingCredentials = true;
    state.requestId += 1;
    if (state.credentialTimer) clearTimeout(state.credentialTimer);
    state.credentialTimer = setTimeout(() => {
      state.credentialTimer = null;
      if (!state.awaitingCredentials || shuttingDown) return;
      log(`[${state.label}] No fresh Fluxer credentials arrived; restarting bridge`);
      sendIpcAndExit(
        {
          type: "voice:credentials-timeout",
          roomIndex: state.index,
          instanceId: state.label,
          channelId: state.channelId,
          reason,
          requestId: state.requestId,
        },
        EXIT_STALE_TOKEN,
      );
    }, VOICE_RECOVERY_TIMEOUT_MS);
    log(
      `[${state.label}] Asking for fresh Fluxer credentials (${reason}, request ${state.requestId})`,
    );
    process.send?.({
      type: "voice:credentials-required",
      roomIndex: state.index,
      instanceId: state.label,
      channelId: state.channelId,
      reason,
      requestId: state.requestId,
    });
  }
  function scheduleHealthPing(state) {
    if (state.healthTimer) clearTimeout(state.healthTimer);
    state.healthTimer = setTimeout(() => {
      state.healthTimer = null;
      if (shuttingDown || !state.connected) return;
      if (!state.policy.markHealthy()) return;
      log(`[${state.label}] Room healthy for ${HEALTHY_AFTER_MS / 1000}s`);
      process.send?.({ type: "voice:healthy", roomIndex: state.index });
    }, HEALTHY_AFTER_MS);
  }
  function applyRoomCredentials(rooms) {    if (!Array.isArray(rooms)) return;
    for (const entry of rooms) {
      if (!entry?.token || !entry?.url) continue;
      const state =
        roomStates.find(
          candidate =>
            candidate.label === entry.instanceId &&
            (!entry.channelId || candidate.channelId === entry.channelId),
        ) ?? roomStates.find(candidate => candidate.label === entry.instanceId);
      if (!state) continue;
      state.url = entry.url;
      state.token = entry.token;
      state.credentialsGeneration += 1;
      state.policy.credentialsReceived();
      state.needsCredentials = false;
      state.awaitingCredentials = false;
      state.publishFailures = 0;
      if (state.credentialTimer) {
        clearTimeout(state.credentialTimer);
        state.credentialTimer = null;
      }
      log(
        `[${state.label}] Received fresh Fluxer credentials (generation ${state.credentialsGeneration})`,
      );
      void connectRoom(state, "fresh credentials");
    }
  }
  async function connectRoom(state, reason) {
    if (shuttingDown || state.connected || state.connecting) return false;
    if (state.awaitingCredentials || state.needsCredentials) return false;
    state.connecting = true;
    try {
      if (isLivekitTokenExpired(state.token)) {
        requestRoomRecovery(state, `token expired before ${reason}`);
        return false;
      }
      if (state.requestId > 0) {
        state.ignoreDisconnectUntil = Date.now() + 2_000;
        state.wired = false;
        try {
          await state.room.disconnect();
        } catch {}
        state.connected = false;
      }
      try {
        log(`[${state.label}] Connecting to Fluxer (${reason})`);
        await state.room.connect(state.url, state.token, { autoSubscribe: true });
        wireRoom(state);
        state.connected = true;
        state.policy.connected();
        state.needsCredentials = false;
        state.awaitingCredentials = false;
        hydrateFluxerAudioTracks(state, reason);
        if (!(await ensureFluxerTrackPublished(state, reason))) {
          throw new Error("Failed to publish Discord audio track");
        }
        scheduleHealthPing(state);
        return true;
      } catch (error) {
        if (shuttingDown) return false;
        const message = messageOf(error);
        log(`[${state.label}] Fluxer connect failed (${reason}): ${message}`);
        state.connected = false;
        state.ready = false;
        state.trackPublished = false;
        const giveUp = state.policy.connectFailed();
        state.ignoreDisconnectUntil = Date.now() + 2_000;
        state.wired = false;
        try {
          await state.room.disconnect();
        } catch {}
        if (giveUp) {
          log(`[${state.label}] Giving up on this bridge process after ${state.policy.failureCount} failed connects`);
          sendIpcAndExit(
            {
              type: "voice:credentials-timeout",
              roomIndex: state.index,
              instanceId: state.label,
              channelId: state.channelId,
              reason: message,
              requestId: state.requestId,
            },
            EXIT_STALE_TOKEN,
          );
          return false;
        }
        requestRoomRecovery(state, `connect failed: ${message}`);
        return false;
      }
    } finally {
      state.connecting = false;
    }
  }
  function attachFluxerAudioTrack(state, track, participant, source, reason) {
    if (track.kind !== TrackKind.KIND_AUDIO) return;
    if (source === TrackSource.SOURCE_SCREENSHARE_AUDIO || source === TrackSource.SOURCE_SCREENSHARE) return;
    if (!track.sid) return;
    const key = trackKey(state, track.sid);
    if (audioReaders.has(key)) return;
    log(`[${state.label}] Subscribed to audio: ${participant.identity} (${source})`);
    const audioStream = new AudioStream(track, SAMPLE_RATE, CHANNELS);
    const reader = audioStream.getReader();
    audioReaders.set(key, reader);
    fluxerAccum.set(key, new Int16Array(0));
    fluxerBuffers.set(key, new JitterBuffer(SILENCE));
    (async () => {
      try {
        while (true) {
          const { done, value: frame } = await reader.read();
          if (done) break;
          if (!state.fluxerAudioSeen) {
            state.fluxerAudioSeen = true;
            log(`[${state.label}] Receiving Fluxer audio from ${participant.identity}`);
          }
          const incoming = frame.data;
          const prev = fluxerAccum.get(key) ?? new Int16Array(0);
          let combined = new Int16Array(prev.length + incoming.length);
          combined.set(prev);
          combined.set(incoming, prev.length);
          while (combined.length >= FRAME_SAMPLES) {
            const buffer = fluxerBuffers.get(key);
            if (buffer) {
              buffer.push(combined.slice(0, FRAME_SAMPLES));
            }
            combined = combined.slice(FRAME_SAMPLES);
          }
          fluxerAccum.set(key, combined);
        }
      } catch {}
      fluxerBuffers.delete(key);
      fluxerAccum.delete(key);
      audioReaders.delete(key);
    })();
  }
  function hydrateFluxerAudioTracks(state, reason) {
    for (const participant of state.room.remoteParticipants.values()) {
      for (const publication of participant.trackPublications.values()) {
        if (publication.kind !== TrackKind.KIND_AUDIO) continue;
        if (!publication.subscribed) {
          publication.setSubscribed(true);
          vlog(`[${state.label}] Requested audio subscription for ${participant.identity} (${reason})`);
        }
        if (publication.track) {
          attachFluxerAudioTrack(
            state,
            publication.track,
            participant,
            publication.source ?? TrackSource.SOURCE_MICROPHONE,
            reason
          );
        }
      }
    }
  }
  let mixTimer = null;
  let shuttingDown = false;
  let nextMixAt = Date.now() + FRAME_DURATION_MS;
  const discordSpeakingSweep = FLUXER_ONLY ? null : setInterval(hydrateDiscordSpeakingUsers, 1000);
  let discordAudioSeen = false;
  let fluxerPlaybackSeen = false;
  const mixTick = () => {
    const dFrames = [];
    for (const [, buffer] of discordBuffers) {
      const frame = buffer.pull();
      if (frame) dFrames.push(frame);
    }
    if (dFrames.length > 0 && !discordAudioSeen) {
      discordAudioSeen = true;
      log(`Receiving Discord audio from ${dFrames.length} speaker${dFrames.length === 1 ? "" : "s"}`);
    }
    const discordMixed = dFrames.length > 0 ? mixFrames(dFrames) : SILENCE;
    const fluxerFramesByRoom = new Map();
    for (const [key, buffer] of fluxerBuffers) {
      const frame = buffer.pull();
      if (!frame) continue;
      const roomIndex = Number(key.slice(0, key.indexOf(":")));
      let frames = fluxerFramesByRoom.get(roomIndex);
      if (!frames) {
        frames = [];
        fluxerFramesByRoom.set(roomIndex, frames);
      }
      frames.push(frame);
    }
    for (const state of roomStates) {
      if (!state.ready) continue;
      const parts = [];
      if (dFrames.length > 0) parts.push(discordMixed);
      for (const [roomIndex, frames] of fluxerFramesByRoom) {
        if (roomIndex === state.index) continue;
        parts.push(...frames);
      }
      const outgoing = parts.length > 0 ? mixFrames(parts) : SILENCE;
      state.source
        .captureFrame(new AudioFrame(outgoing.slice(), SAMPLE_RATE, CHANNELS, FRAME_SIZE))
        .catch(error => {
          if (state.captureErrorLogged) return;
          state.captureErrorLogged = true;
          log(`[${state.label}] captureFrame failed: ${messageOf(error)}`);
        });
    }
    const allFluxerFrames = [...fluxerFramesByRoom.values()].flat();
    if (allFluxerFrames.length > 0 && !fluxerPlaybackSeen) {
      fluxerPlaybackSeen = true;
      log(`Playing Fluxer audio to Discord (${allFluxerFrames.length} stream${allFluxerFrames.length === 1 ? "" : "s"})`);
    }
    if (!FLUXER_ONLY && pcmPassthrough && anyRoomWithParticipants()) {
      const mixed = allFluxerFrames.length > 0 ? mixFrames(allFluxerFrames) : SILENCE;
      const buf = Buffer.from(mixed.buffer, mixed.byteOffset, mixed.byteLength);
      if (!pcmPassthrough.writableEnded && !pcmPassthrough.destroyed) pcmPassthrough.write(buf);
    }
    nextMixAt += FRAME_DURATION_MS;
    const now = Date.now();
    if (nextMixAt < now - FRAME_DURATION_MS * 2) nextMixAt = now + FRAME_DURATION_MS;
    mixTimer = setTimeout(mixTick, Math.max(0, nextMixAt - now));
  };
  mixTimer = setTimeout(mixTick, FRAME_DURATION_MS);
  function wireRoom(state) {
    if (state.wired) return;
    state.wired = true;
    const room = state.room;
    room.on(RoomEvent.TrackSubscribed, (track, pub, participant) => {
      attachFluxerAudioTrack(state, track, participant, pub.source ?? TrackSource.SOURCE_MICROPHONE, "track event");
    });
    room.on(RoomEvent.TrackUnsubscribed, (track) => {
      if (!track.sid) return;
      const key = trackKey(state, track.sid);
      const reader = audioReaders.get(key);
      if (reader) {
        Promise.resolve()
          .then(() => reader.cancel())
          .catch(() => {});
        audioReaders.delete(key);
      }
      fluxerBuffers.delete(key);
      fluxerAccum.delete(key);
    });
    room.on(RoomEvent.TrackPublished, (publication, participant) => {
      if (publication.kind !== TrackKind.KIND_AUDIO) return;
      if (!publication.subscribed) publication.setSubscribed(true);
      if (publication.track) {
        attachFluxerAudioTrack(
          state,
          publication.track,
          participant,
          publication.source ?? TrackSource.SOURCE_MICROPHONE,
          "track published"
        );
      }
    });
    room.on(RoomEvent.TrackSubscriptionFailed, (trackSid, participant, reason) => {
      log(`[${state.label}] Track subscription failed for ${participant?.identity ?? trackSid}: ${reason ?? "unknown"}`);
    });
    room.on(RoomEvent.LocalTrackPublished, () => {
      if (!state.connected) return;
      state.trackPublished = true;
      state.ready = true;
      state.publishFailures = 0;
      log(`[${state.label}] Fluxer accepted the Discord audio track`);
    });
    room.on(RoomEvent.LocalTrackRepublished, () => {
      if (!state.connected) return;
      state.trackPublished = true;
      state.ready = true;
      state.publishFailures = 0;
      log(`[${state.label}] Fluxer re-published the Discord audio track after reconnect`);
    });
    room.on(RoomEvent.LocalTrackUnpublished, () => {
      state.trackPublished = false;
      state.ready = false;
      log(`[${state.label}] Fluxer unpublished the Discord audio track`);
      if (!shuttingDown) {
        void ensureFluxerTrackPublished(state, "track unpublished");
      }
    });
    room.on(RoomEvent.Connected, () => {
      state.connected = true;
      log(
        `[${state.label}] Fluxer room connected (participants=${room.remoteParticipants.size})`,
      );
    });
    room.on(RoomEvent.Reconnecting, () => {
      state.connected = false;
      state.trackPublished = false;
      state.ready = false;
      if (state.healthTimer) {
        clearTimeout(state.healthTimer);
        state.healthTimer = null;
      }
      resetFluxerRemoteAudioState(state);
      if (state.recoveryTimer) clearTimeout(state.recoveryTimer);
      state.recoveryTimer = setTimeout(() => {
        state.recoveryTimer = null;
        if (shuttingDown) return;
        requestRoomRecovery(state, "LiveKit reconnect timed out");
      }, VOICE_RECOVERY_TIMEOUT_MS);
      log(`[${state.label}] Fluxer room reconnecting`);
    });    room.on(RoomEvent.Reconnected, async () => {
      if (state.recoveryTimer) {
        clearTimeout(state.recoveryTimer);
        state.recoveryTimer = null;
      }
      state.connected = true;
      log(
        `[${state.label}] Fluxer room reconnected (${room.remoteParticipants.size} remote participant${room.remoteParticipants.size === 1 ? "" : "s"})`,
      );
      hydrateFluxerAudioTracks(state, "reconnect");
      if (!(await ensureFluxerTrackPublished(state, "reconnect"))) {
        log(`[${state.label}] Failed to restore Discord audio track after LiveKit reconnect`);
      } else {
        scheduleHealthPing(state);
      }
    });
    room.on(RoomEvent.Disconnected, (reason) => {
      if (state.recoveryTimer) {
        clearTimeout(state.recoveryTimer);
        state.recoveryTimer = null;
      }
      if (state.healthTimer) {
        clearTimeout(state.healthTimer);
        state.healthTimer = null;
      }
      state.connected = false;
      state.trackPublished = false;
      state.ready = false;
      resetFluxerRemoteAudioState(state);
      const detail = reason ? `: ${reason}` : "";
      log(`[${state.label}] Fluxer room disconnected${detail}`);
      if (shuttingDown) return;
      if (Date.now() < state.ignoreDisconnectUntil) {
        return;
      }
      requestRoomRecovery(state, `room disconnected${detail}`);
    });
    room.on(RoomEvent.ParticipantConnected, participant => {
      clearTimeout(startupTimeout);
      log(
        `[${state.label}] Fluxer participant connected: ${participant?.identity ?? "unknown"} (count=${room.remoteParticipants.size})`
      );
      hydrateFluxerAudioTracks(state, "participant connected");
      notifyFluxerPresence();
    });
    room.on(RoomEvent.ParticipantDisconnected, () => {
      if (state.connected) {
        log(`[${state.label}] Fluxer participant count is now ${room.remoteParticipants.size}`);
      }
      notifyFluxerPresence();
    });
  }
  let startupTimeout = null;
  for (const state of roomStates) wireRoom(state);
  process.on("message", message => {
    if (message?.type === "voice:credentials") {
      applyRoomCredentials(message.rooms);
    }
  });
  for (const state of roomStates) log(`Connecting to Fluxer at ${state.url} (${state.label})`);
  try {
    await Promise.all(
      roomStates.map(async state => {
        if (isLivekitTokenExpired(state.token)) {
          throw withExitCode(new Error(`LiveKit token already expired at startup (${state.label})`), EXIT_STALE_TOKEN);
        }
        await state.room.connect(state.url, state.token, { autoSubscribe: true });
        state.connected = true;
      }),
    );
  } catch (error) {
    const message = messageOf(error);
    log(`Fluxer connect failed: ${message}`);
    if (isStaleTokenMessage(message)) throw withExitCode(error, EXIT_STALE_TOKEN);
    throw error;
  }
  for (const state of roomStates) {
    hydrateFluxerAudioTracks(state, "initial connect");
    state.connected = true;
      if (!(await ensureFluxerTrackPublished(state, "initial connect"))) {
      throw new Error(`Failed to publish Discord audio track to Fluxer (${state.label})`);
    }
    state.policy.connected();
  }
  log(`Fluxer connected (${roomStates.length} room${roomStates.length === 1 ? "" : "s"})`);
  process.send?.("bridge-ready");
  const heartbeat = setInterval(() => {
    if (shuttingDown) return;
    process.send?.("bridge-ping");
  }, 15_000);
  async function shutdown() {
    if (shuttingDown) return;
    shuttingDown = true;
    log("Shutting down");
    if (mixTimer) clearTimeout(mixTimer);
    if (heartbeat) clearInterval(heartbeat);
    if (discordRecoveryTimer) clearTimeout(discordRecoveryTimer);
    if (discordSpeakingSweep) clearInterval(discordSpeakingSweep);
    for (const timer of subscriptionIdleTimers.values()) clearTimeout(timer);
    subscriptionIdleTimers.clear();
    if (startupTimeout) clearTimeout(startupTimeout);
    for (const state of roomStates) {
      if (state.recoveryTimer) clearTimeout(state.recoveryTimer);
      if (state.credentialTimer) clearTimeout(state.credentialTimer);
      if (state.healthTimer) clearTimeout(state.healthTimer);
    }
    for (const userId of [...activeSubscriptions]) {
      cleanupDiscordSubscription(userId);
    }
    if (discordConnection) discordConnection.destroy();
    await Promise.all(roomStates.map(state => state.room.disconnect()));
    process.exit(0);
  }
  process.on("SIGTERM", shutdown);
  process.on("SIGINT", shutdown);
  process.on("disconnect", () => {
    if (shuttingDown) return;
    log("Parent process disconnected; shutting down to avoid an orphaned bridge");
    void shutdown();
  });
  function notifyFluxerPresence() {
    if (anyRoomWithParticipants()) process.send?.("fluxer-joined");
    else process.send?.("fluxer-empty");
  }
  startupTimeout = setTimeout(() => {
    if (!anyRoomWithParticipants()) process.send?.("fluxer-empty");
  }, 10_000);
}
main().catch((e) => {
  log(`Fatal: ${formatError(e)}`);
  process.exit(e && typeof e.exitCode === "number" ? e.exitCode : 1);
});
