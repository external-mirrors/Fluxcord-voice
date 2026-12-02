import http from "node:http";
import { WebSocket } from "ws";
import { spawn } from "child_process";
import { fileURLToPath } from "url";
import path from "path";
const CORE_WS_URL = process.env.CORE_WS_URL ?? "ws://localhost:8765";
const SECRET = process.env.RUNNER_SECRET ?? "";
const VOICE_SCRIPT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "index.js");
const MAX_BRIDGES = Number(process.env.MAX_BRIDGES ?? 60) || 60;
const SPAWN_GAP_MS = Number(process.env.SPAWN_GAP_MS ?? 1000) || 1000;
const BACKOFF_BASE_MS = Number(process.env.BACKOFF_BASE_MS ?? 1000) || 1000;
const BACKOFF_MAX_MS = Number(process.env.BACKOFF_MAX_MS ?? 60000) || 60000;
const MAX_CONSECUTIVE_FAILURES = 6;
const FAILURE_COOLDOWN_MS = 15 * 60_000;
const STREAK_RESET_MS = 60_000;
const JOIN_BUDGET_WINDOW_MS = 10_000;
const JOIN_BUDGET_MAX = 10;
const HEARTBEAT_TIMEOUT_MS = 45_000;
const bridgeMeta = new Map();
const spawnQueue = [];
let spawnPumpActive = false;
let lastSpawnAt = 0;
let recentSpawns = [];
function joinBudgetExhausted() {
  const now = Date.now();
  recentSpawns = recentSpawns.filter(at => now - at < JOIN_BUDGET_WINDOW_MS);
  return recentSpawns.length >= JOIN_BUDGET_MAX;
}
function jitter(ms) {
  const spread = ms * 0.2;
  return Math.round(ms - spread + Math.random() * spread * 2);
}
function getMeta(channelId) {
  let meta = bridgeMeta.get(channelId);
  if (!meta) {
    meta = {
      failures: 0,
      notBefore: 0,
      cooldownUntil: 0,
      lastHeartbeatAt: 0,
      needsCredentials: false,
      startedAt: 0,
      readySeen: false,
    };
    bridgeMeta.set(channelId, meta);
  }
  return meta;
}
function shouldSuppressResult(channelId) {
  return bridgeMeta.get(channelId)?.needsCredentials === true;
}
function recordResult(channelId, code) {
  const meta = getMeta(channelId);
  if (code === 0) {
    meta.failures = 0;
    meta.notBefore = 0;
    meta.cooldownUntil = 0;
    return;
  }
  if (meta.startedAt && Date.now() - meta.startedAt >= STREAK_RESET_MS) {
    meta.failures = 0;
  }
  meta.failures += 1;
  const delay = jitter(Math.min(BACKOFF_MAX_MS, BACKOFF_BASE_MS * (2 ** Math.min(meta.failures - 1, 6))));
  meta.notBefore = Date.now() + delay;
  if (meta.failures >= MAX_CONSECUTIVE_FAILURES) {
    meta.cooldownUntil = Date.now() + FAILURE_COOLDOWN_MS;
    meta.failures = 0;
    meta.notBefore = 0;
    log(
      `Channel ${channelId} failed ${MAX_CONSECUTIVE_FAILURES} times in a row; cooling down ${FAILURE_COOLDOWN_MS / 60000} minutes`,
    );
  } else {
    log(`Channel ${channelId} failed (code ${code}); retrying in ${delay}ms (streak ${meta.failures})`);
  }
}
function pumpSpawnQueue(ws) {
  if (spawnPumpActive) return;
  spawnPumpActive = true;
  const tick = async () => {
    if (spawnQueue.length === 0) {
      spawnPumpActive = false;
      return;
    }
    const now = Date.now();
    const gapWait = lastSpawnAt + SPAWN_GAP_MS - now;
    if (gapWait > 0) {
      setTimeout(tick, gapWait);
      return;
    }
    const item = spawnQueue[0];
    const meta = getMeta(item.channelId);
    if (meta.cooldownUntil > now) {
      spawnQueue.shift();
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ type: "exit", channelId: item.channelId, code: 9, generation: item.generation }));
      }
      log(`Refusing spawn for ${item.channelId}: cooling down for ${Math.ceil((meta.cooldownUntil - now) / 1000)}s`);
      setTimeout(tick, 0);
      return;
    }
    if (meta.notBefore > now) {
      spawnQueue.shift();
      spawnQueue.push(item);
      setTimeout(tick, Math.min(meta.notBefore - now, 5000));
      return;
    }
    if (joinBudgetExhausted()) {
      setTimeout(tick, 250);
      return;
    }
    if (procs.size >= MAX_BRIDGES) {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ type: "busy", channelId: item.channelId, generation: item.generation }));
      }
      spawnQueue.shift();
      setTimeout(tick, SPAWN_GAP_MS);
      return;
    }
    spawnQueue.shift();
    lastSpawnAt = Date.now();
    recentSpawns.push(lastSpawnAt);
    await doSpawn(ws, item.channelId, item.env, item.generation);
    setTimeout(tick, 0);
  };
  tick().catch(error => {
    log(`Spawn pump error: ${error.message}`);
    spawnPumpActive = false;
    setTimeout(() => pumpSpawnQueue(ws), 1000);
  });
}
function waitForExit(proc, timeoutMs) {
  return new Promise(resolve => {
    if (proc.exitCode !== null || proc.signalCode !== null) {
      resolve();
      return;
    }
    let settled = false;
    const finish = () => {
      if (settled) return;
      settled = true;
      clearTimeout(hardKill);
      resolve();
    };
    const hardKill = setTimeout(() => {
      try { proc.kill("SIGKILL"); } catch {}
      setTimeout(finish, 2000);
    }, timeoutMs);
    proc.once("exit", finish);
    proc.once("close", finish);
  });
}
async function stopProc(channelId, reason) {
  const proc = procs.get(channelId);
  if (!proc) return;
  log(`Stopping existing bridge for channel ${channelId} (${reason})`);
  if (reason === "replaced by new spawn" || reason === "core disconnected") {
    suppressedExitProcs.add(proc);
  } else if (reason === "kill requested by core") {
    noBackoffExitProcs.add(proc);
  }
  try { proc.kill("SIGTERM"); } catch {}
  await waitForExit(proc, 5000);
  if (procs.get(channelId) === proc) procs.delete(channelId);
}
async function doSpawn(ws, channelId, env, generation) {
  await stopProc(channelId, "replaced by new spawn");
  log(`Spawning bridge for channel ${channelId} (generation ${generation ?? "legacy"})`);
  const proc = spawn("node", [VOICE_SCRIPT], {
    env: { ...process.env, ...env },
    stdio: ["ignore", "inherit", "inherit", "ipc"],
  });
  procs.set(channelId, proc);
  const meta = getMeta(channelId);
  meta.startedAt = Date.now();
  meta.lastHeartbeatAt = Date.now();
  meta.needsCredentials = false;
  meta.readySeen = false;
  const send = (payload) => {
    if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify({ ...payload, channelId, generation }));
  };
  proc.on("message", (ipcMsg) => {
    const childMeta = bridgeMeta.get(channelId);
    if (childMeta) childMeta.lastHeartbeatAt = Date.now();
    if (childMeta && ipcMsg === "bridge-ready") childMeta.readySeen = true;
    if (ipcMsg && typeof ipcMsg === "object" && ipcMsg.type === "voice:credentials-required") {
      if (childMeta && ipcMsg.source !== "discord") childMeta.needsCredentials = true;
    }
    if (ipcMsg && typeof ipcMsg === "object" && ipcMsg.type === "voice:healthy") {
      if (childMeta) {
        childMeta.failures = 0;
        childMeta.notBefore = 0;
        childMeta.cooldownUntil = 0;
        childMeta.needsCredentials = false;
      }
    }
    if (ipcMsg === "bridge-ping") return;
    send({ type: "message", channelId, msg: ipcMsg });
  });
  const heartbeat = setInterval(() => {
    const childMeta = bridgeMeta.get(channelId);
    if (!childMeta || procs.get(channelId) !== proc) return;
    if (!childMeta.readySeen) return;
    if (Date.now() - childMeta.lastHeartbeatAt > HEARTBEAT_TIMEOUT_MS) {
      log(`Bridge ${channelId} missed its heartbeat; killing it`);
      try { proc.kill("SIGKILL"); } catch {}
    }
  }, 15_000);
  proc.on("error", (err) => {
    clearInterval(heartbeat);
    send({ type: "error", channelId, message: err.message });
  });
  proc.on("exit", (code) => {
    clearInterval(heartbeat);
    if (procs.get(channelId) === proc) {
      procs.delete(channelId);
    }
    if (suppressedExitProcs.has(proc)) {
      suppressedExitProcs.delete(proc);
      return;
    }
    if (noBackoffExitProcs.has(proc)) {
      noBackoffExitProcs.delete(proc);
      send({ type: "exit", channelId, code });
      return;
    }
    if (shouldSuppressResult(channelId)) {
      send({ type: "exit", channelId, code });
      return;
    }
    recordResult(channelId, code);
    send({ type: "exit", channelId, code });
  });
}
function log(msg) {
  const time = new Date().toLocaleTimeString("en-US", { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  console.log(`[${time} RUNNER] ${msg}`);
}
const procs = new Map();
const suppressedExitProcs = new WeakSet();
const noBackoffExitProcs = new WeakSet();
let coreWs = null;
function isCoreConnected() {
  return !!coreWs && coreWs.readyState === WebSocket.OPEN;
}
const HEALTHCHECK_ENABLED = !["0", "false", "no", "off"].includes(
  String(process.env.HEALTHCHECK_ENABLED ?? "1").toLowerCase(),
);
const HEALTHCHECK_PORT = Number(process.env.HEALTHCHECK_PORT ?? 8080) || 8080;
const HEALTHCHECK_HOST = process.env.HEALTHCHECK_HOST ?? "0.0.0.0";
if (HEALTHCHECK_ENABLED) {
  const server = http.createServer((req, res) => {
    const url = (req.url || "/").split("?")[0];
    if (req.method !== "GET" || (url !== "/health" && url !== "/live" && url !== "/ready")) {
      res.writeHead(404, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ status: "not_found" }));
      return;
    }
    const connected = isCoreConnected();
    const healthy = url === "/live" ? true : connected;
    res.writeHead(healthy ? 200 : 503, { "Content-Type": "application/json" });
    res.end(
      JSON.stringify({
        status: healthy ? "ok" : "degraded",
        core: connected ? "connected" : "disconnected",
        bridges: procs.size,
        uptime: Math.floor(process.uptime()),
        timestamp: new Date().toISOString(),
      }),
    );
  });
  server.on("error", (err) => log(`Healthcheck failed on ${HEALTHCHECK_HOST}:${HEALTHCHECK_PORT}: ${err.message}`));
  server.listen(HEALTHCHECK_PORT, HEALTHCHECK_HOST, () => {
    log(`Healthcheck listening on ${HEALTHCHECK_HOST}:${HEALTHCHECK_PORT} (/health)`);
  });
}
let reconnectDelay = 1000;
function connect() {
  log(`Connecting to ${CORE_WS_URL}`);
  const ws = new WebSocket(CORE_WS_URL, {
    headers: SECRET ? { "x-runner-secret": SECRET } : {},
  });
  coreWs = ws;
  let alive = true;
  let heartbeat = null;
  ws.on("open", () => {
    log("Connected to core");
    reconnectDelay = 1000;
    ws.send(JSON.stringify({ type: "hello", region: process.env.RUNNER_REGION ?? "" }));
    heartbeat = setInterval(() => {
      if (ws.readyState !== WebSocket.OPEN) return;
      if (!alive) {
        log("Core WebSocket stopped answering pings; terminating");
        ws.terminate();
        return;
      }
      alive = false;
      ws.ping();
    }, 30_000);
  });
  ws.on("pong", () => {
    alive = true;
  });
  ws.on("message", (data) => {
    let msg;
    try { msg = JSON.parse(data.toString()); } catch { return; }
    if (msg.type === "spawn") {
      const { channelId, env, generation } = msg;
      for (let i = spawnQueue.length - 1; i >= 0; i -= 1) {
        if (spawnQueue[i].channelId === channelId) spawnQueue.splice(i, 1);
      }
      spawnQueue.push({ channelId, env, generation });
      pumpSpawnQueue(ws);
    } else if (msg.type === "kill") {
      const meta = getMeta(msg.channelId);
      meta.failures = 0;
      meta.notBefore = 0;
      meta.cooldownUntil = 0;
      for (let i = spawnQueue.length - 1; i >= 0; i -= 1) {
        if (spawnQueue[i].channelId === msg.channelId) spawnQueue.splice(i, 1);
      }
      void stopProc(msg.channelId, "kill requested by core");
    } else if (msg.type === "voice-credentials") {
      const proc = procs.get(msg.channelId);
      const meta = getMeta(msg.channelId);
      if (meta.cooldownUntil > Date.now()) {
        meta.cooldownUntil = 0;
      }
      if (meta) meta.needsCredentials = false;
      if (proc && typeof proc.send === "function") {
        try {
          proc.send({ type: "voice:credentials", rooms: msg.rooms });
        } catch (error) {
          log(`Failed to deliver credentials to ${msg.channelId}: ${error.message}`);
        }
      }
    }
  });
  ws.on("close", () => {
    if (heartbeat) clearInterval(heartbeat);
    const delay = jitter(reconnectDelay);
    reconnectDelay = Math.min(reconnectDelay * 2, 30_000);
    log(`Disconnected from core, keeping bridges alive and reconnecting in ${delay}ms`);
    setTimeout(connect, delay);
  });
  ws.on("error", (err) => log(`Error: ${err.message}`));
}
connect();
