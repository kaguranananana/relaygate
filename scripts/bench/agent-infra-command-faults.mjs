#!/usr/bin/env node
/**
 * 4-Window Reliable Command Delivery Fault Injection Benchmark.
 *
 * Exercises 100% real production code paths across the 3-node Kafka cluster:
 *   Mobile Client (gw-2 / gw-3) <-> Kafka 2-hop <-> LocalAgentDaemon (gw-1)
 * using:
 *   - Deterministic mock native Codex stdio JSON-RPC server (via RELAYGATE_CODEX_BIN)
 *     with shared persisted state file across Daemon SIGKILL & restart.
 *   - Real local Antigravity Sidecar (`scripts/sidecar/relaygate-agy-bridge.mjs`)
 *     + isolated temp transcript.jsonl + mock `agentapi` (via RELAYGATE_AGENTAPI_BIN).
 *   - Zero modification to user's real desktop sessions, ~/.codex, or ~/.gemini.
 *
 * Fault Windows verified:
 *   1) Pre-enqueue disconnect: client drops right after send and retries with same clientRequestId -> 1 execution.
 *   2) Queued, receipt lost before client: native Codex accepts thread/queue/add, mobile WS drops before receipt;
 *      client reconnects on gw-3 and retries/reconciles same clientRequestId -> 0 duplicate thread/queue/add calls,
 *      reconciles to COMPLETED with exact output.
 *   3) Daemon SIGKILL mid-turn & restart: after thread/queue/add starts a turn, SIGKILL Daemon, restart with
 *      same RELAYGATE_STATE_DIR -> Daemon reloads persisted state, reconciles via thread/read, emits COMPLETED
 *      without re-enqueuing -> exactly 1 execution.
 *   4) 5x rapid duplicate clicks + concurrent desktop user turn + Antigravity Sidecar unavailable draft preservation
 *      + Antigravity Sidecar success with sanitized transcript parsing.
 */
import { spawn } from 'node:child_process';
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  renameSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import net from 'node:net';
import { tmpdir } from 'node:os';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { randomUUID } from 'node:crypto';
import { connectWs, sleep } from './common.mjs';

const ROOT_DIR = resolve(dirname(fileURLToPath(import.meta.url)), '../..');
const RESULTS_DIR = resolve(ROOT_DIR, 'scripts/results/agent-infra');
const CONTROL_URL = process.env.RG_CONTROL_URL || 'http://127.0.0.1:18081';
const GW1_HTTP = process.env.RG_GW1_HTTP || 'http://127.0.0.1:18080';
const GW2_HTTP = process.env.RG_GW2_HTTP || 'http://127.0.0.1:18082';
const GW3_HTTP = process.env.RG_GW3_HTTP || 'http://127.0.0.1:18083';
const GW1_WS = process.env.RG_GW1_WS || 'ws://127.0.0.1:18090/ws';
const GW2_WS = process.env.RG_GW2_WS || 'ws://127.0.0.1:18092/ws';
const GW3_WS = process.env.RG_GW3_WS || 'ws://127.0.0.1:18093/ws';
const SIDECAR_SCRIPT = resolve(ROOT_DIR, 'scripts/sidecar/relaygate-agy-bridge.mjs');

function parseArgs() {
  const opts = {
    daemonJar: process.env.RELAYGATE_DAEMON_JAR || resolve(ROOT_DIR, 'relaygate-daemon/target/relaygate-daemon-0.1.0-SNAPSHOT.jar'),
    tag: 'cmd-faults',
    keepTmp: false,
  };
  const argv = process.argv.slice(2);
  for (let i = 0; i < argv.length; i++) {
    const k = argv[i];
    if (k === '--keep-tmp') {
      opts.keepTmp = true;
    } else if (k === '--daemon-jar') {
      opts.daemonJar = resolve(argv[++i]);
    } else if (k === '--tag') {
      opts.tag = argv[++i];
    } else {
      throw new Error(`Unknown flag: ${k}`);
    }
  }
  return opts;
}

async function postJson(url, body, token) {
  const headers = { 'Content-Type': 'application/json' };
  if (token) headers.Authorization = `Bearer ${token}`;
  const res = await fetch(url, { method: 'POST', headers, body: JSON.stringify(body) });
  if (!res.ok) {
    const text = await res.text();
    const err = new Error(`POST ${url} failed: ${res.status} ${text}`);
    err.status = res.status;
    throw err;
  }
  return res.json();
}

async function getJson(url) {
  const res = await fetch(url);
  if (!res.ok) throw new Error(`GET ${url} failed: ${res.status}`);
  return res.json();
}

async function ensureClusterReady(timeoutMs = 60000) {
  const deadline = Date.now() + timeoutMs;
  const urls = [GW1_HTTP, GW2_HTTP, GW3_HTTP];
  while (Date.now() < deadline) {
    try {
      const stats = await Promise.all(urls.map((u) => getJson(`${u}/api/v1/stats`)));
      if (stats.every((s) => s.busMode === 'kafka' && s.slotLeaseHealthy === true)) {
        return stats;
      }
    } catch {
      // retry
    }
    await sleep(500);
  }
  throw new Error(`Cluster not ready within ${timeoutMs}ms`);
}

async function getFreePort() {
  return new Promise((res, rej) => {
    const srv = net.createServer();
    srv.on('error', rej);
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      const port = typeof addr === 'object' && addr ? addr.port : 0;
      srv.close((err) => (err ? rej(err) : res(port)));
    });
  });
}

function writeJsonAtomic(filePath, obj) {
  const tmp = `${filePath}.${process.pid}.${Date.now()}.tmp`;
  writeFileSync(tmp, JSON.stringify(obj, null, 2), 'utf8');
  renameSync(tmp, filePath);
}

function readJsonSafe(filePath, fallback = null) {
  try {
    if (!existsSync(filePath)) return fallback;
    return JSON.parse(readFileSync(filePath, 'utf8'));
  } catch {
    return fallback;
  }
}

function writeMockCodexBin(tmpDir) {
  const binPath = resolve(tmpDir, 'mock-codex.mjs');
  const script = `#!/usr/bin/env node
/**
 * Deterministic mock Codex App Server (--stdio JSON-RPC) for fault injection.
 * Persists all thread/queue/turn state to MOCK_CODEX_STATE_FILE so state survives Daemon SIGKILL.
 */
import readline from 'node:readline';
import { existsSync, readFileSync, writeFileSync, appendFileSync, renameSync } from 'node:fs';

const STATE_FILE = process.env.MOCK_CODEX_STATE_FILE;
const EVENTS_FILE = process.env.MOCK_CODEX_EVENTS_FILE;

function logEvent(evt) {
  if (!EVENTS_FILE) return;
  appendFileSync(EVENTS_FILE, JSON.stringify({ ts: Date.now(), ...evt }) + '\\n', 'utf8');
}

function loadState() {
  if (!existsSync(STATE_FILE)) {
    return { threads: {}, queueAddCalls: 0, queueAddByClientId: {}, queueAddHistory: [] };
  }
  for (let i = 0; i < 10; i++) {
    try {
      return JSON.parse(readFileSync(STATE_FILE, 'utf8'));
    } catch {
      // retry transient concurrent write
    }
  }
  return { threads: {}, queueAddCalls: 0, queueAddByClientId: {}, queueAddHistory: [] };
}

function saveState(state) {
  const tmp = STATE_FILE + '.' + process.pid + '.' + Math.random().toString(36).slice(2) + '.tmp';
  writeFileSync(tmp, JSON.stringify(state, null, 2), 'utf8');
  renameSync(tmp, STATE_FILE);
}

function advanceThread(thread) {
  const now = Date.now();
  if (!thread.queue) thread.queue = [];
  if (!thread.turns) thread.turns = [];

  const remaining = [];
  for (const q of thread.queue) {
    if (q.holdInQueue) {
      remaining.push(q);
      continue;
    }
    if (now >= q.startAtMs) {
      const turnId = q.turnId || ('turn-' + q.clientUserMessageId);
      const existing = thread.turns.find((t) => t.id === turnId);
      if (!existing) {
        const userText = (q.input || []).map((x) => x.text || '').join(' ');
        const outputText = q.outputText || ('MOCK_CODEX_OUTPUT:' + q.clientUserMessageId);
        thread.turns.push({
          id: turnId,
          status: q.holdInRunning ? 'inProgress' : (now >= q.completeAtMs ? 'completed' : 'inProgress'),
          clientUserMessageId: q.clientUserMessageId,
          startedAt: Math.floor(q.startAtMs / 1000),
          completedAt: (!q.holdInRunning && now >= q.completeAtMs) ? Math.floor(now / 1000) : null,
          error: null,
          emitTransientInterruptedUntilMs: q.transientInterruptedUntilMs || 0,
          _holdInRunning: Boolean(q.holdInRunning),
          _completeAtMs: q.completeAtMs,
          _outputText: outputText,
          items: [
            {
              type: 'userMessage',
              id: 'um-' + turnId,
              clientUserMessageId: q.clientUserMessageId,
              content: [{ type: 'text', text: userText }],
            },
            {
              type: 'agentMessage',
              id: 'am-' + turnId,
              text: q.holdInRunning ? 'working...' : (now >= q.completeAtMs ? outputText : 'working...'),
            },
          ],
        });
        logEvent({ event: 'turn_started', threadId: thread.id, turnId, clientUserMessageId: q.clientUserMessageId });
      }
    } else {
      remaining.push(q);
    }
  }
  thread.queue = remaining;

  for (const t of thread.turns) {
    if (t.status === 'inProgress' && !t._holdInRunning && t._completeAtMs && now >= t._completeAtMs) {
      t.status = 'completed';
      t.completedAt = Math.floor(now / 1000);
      const am = (t.items || []).find((i) => i.type === 'agentMessage');
      if (am && t._outputText) am.text = t._outputText;
      logEvent({ event: 'turn_completed', threadId: thread.id, turnId: t.id, clientUserMessageId: t.clientUserMessageId });
    }
  }
  thread.updatedAt = Math.floor(now / 1000);
}

function serializeThread(thread, includeTurns) {
  const now = Date.now();
  const hasRunning = (thread.turns || []).some((t) => t.status === 'inProgress');
  const transient = (thread.turns || []).some((t) => t.status === 'inProgress' && t.emitTransientInterruptedUntilMs > now);
  const out = {
    id: thread.id,
    name: thread.name || thread.id,
    title: thread.name || thread.id,
    cwd: thread.cwd,
    updatedAt: thread.updatedAt || Math.floor(now / 1000),
    status: { type: transient ? 'interrupted' : (hasRunning ? 'active' : 'idle') },
  };
  if (includeTurns) {
    out.turns = (thread.turns || []).map((t) => ({
      id: t.id,
      status: (t.status === 'inProgress' && t.emitTransientInterruptedUntilMs > now) ? 'interrupted' : t.status,
      clientUserMessageId: t.clientUserMessageId || null,
      startedAt: t.startedAt,
      completedAt: t.completedAt,
      error: t.error || null,
      items: t.items || [],
    }));
  }
  return out;
}

function send(obj) {
  process.stdout.write(JSON.stringify(obj) + '\\n');
}

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on('line', (line) => {
  const trimmed = line.trim();
  if (!trimmed) return;
  let req;
  try {
    req = JSON.parse(trimmed);
  } catch {
    return;
  }
  if (req.method === 'initialized') return;
  const id = req.id;
  const params = req.params || {};

  if (req.method === 'initialize') {
    const exp = Boolean(params?.capabilities?.experimentalApi);
    send({
      id,
      result: {
        serverInfo: { name: 'mock-codex-app-server', version: '0.172.0-mock' },
        capabilities: { experimentalApi: exp },
      },
    });
    return;
  }

  const state = loadState();
  for (const t of Object.values(state.threads)) advanceThread(t);

  if (req.method === 'thread/list') {
    const data = Object.values(state.threads).map((t) => serializeThread(t, false));
    saveState(state);
    send({ id, result: { data, threads: data } });
    return;
  }

  if (req.method === 'thread/read') {
    const thread = state.threads[params.threadId];
    if (!thread) {
      send({ id, error: { code: -32004, message: 'thread not found: ' + params.threadId } });
      return;
    }
    saveState(state);
    send({ id, result: { thread: serializeThread(thread, Boolean(params.includeTurns)) } });
    return;
  }

  if (req.method === 'thread/queue/list') {
    const thread = state.threads[params.threadId];
    const items = thread ? (thread.queue || []).map((q) => ({
      id: q.id,
      threadId: thread.id,
      clientUserMessageId: q.clientUserMessageId,
      input: q.input,
      createdAt: q.createdAt,
    })) : [];
    saveState(state);
    send({ id, result: { data: items, queuedSubmissions: items } });
    return;
  }

  if (req.method === 'thread/queue/add') {
    const thread = state.threads[params.threadId];
    if (!thread) {
      send({ id, error: { code: -32004, message: 'thread not found: ' + params.threadId } });
      return;
    }
    const clientMsgId = String(params.clientUserMessageId || '');
    const rule = (thread.rules && thread.rules[clientMsgId]) || thread.defaultRule || {};
    const queuedId = 'qs-' + Date.now().toString(36) + '-' + (++state.queueAddCalls);
    const now = Date.now();
    const item = {
      id: queuedId,
      threadId: thread.id,
      clientUserMessageId: clientMsgId,
      input: params.input || [],
      createdAt: Math.floor(now / 1000),
      holdInQueue: Boolean(rule.holdInQueue),
      holdInRunning: Boolean(rule.holdInRunning),
      startAtMs: now + (rule.startDelayMs ?? 120),
      completeAtMs: now + (rule.startDelayMs ?? 120) + (rule.runDurationMs ?? 180),
      transientInterruptedUntilMs: rule.transientInterruptedMs ? now + (rule.startDelayMs ?? 120) + rule.transientInterruptedMs : 0,
      outputText: rule.outputText || ('MOCK_CODEX_OK:' + clientMsgId),
    };
    thread.queue.push(item);
    state.queueAddByClientId[clientMsgId] = (state.queueAddByClientId[clientMsgId] || 0) + 1;
    state.queueAddHistory.push({ ts: now, threadId: thread.id, clientUserMessageId: clientMsgId, queuedId });
    saveState(state);
    logEvent({ event: 'queue_add', threadId: thread.id, clientUserMessageId: clientMsgId, queuedId, count: state.queueAddByClientId[clientMsgId] });
    send({
      id,
      result: {
        queuedSubmission: {
          id: queuedId,
          threadId: thread.id,
          clientUserMessageId: clientMsgId,
        },
      },
    });
    return;
  }

  send({ id, error: { code: -32601, message: 'Method not found: ' + req.method } });
});
`;
  writeFileSync(binPath, script, 'utf8');
  chmodSync(binPath, 0o755);
  return binPath;
}

function writeMockAgentApiBin(tmpDir, brainDir) {
  const binPath = resolve(tmpDir, 'mock-agentapi.mjs');
  const script = `#!/usr/bin/env node
import { mkdirSync, appendFileSync } from 'node:fs';
import { resolve } from 'node:path';

const [, , cmd, conversationId, text] = process.argv;
if (cmd !== 'send-message' || !conversationId) {
  process.stderr.write('invalid args\\n');
  process.exit(2);
}

const logDir = resolve(${JSON.stringify(brainDir)}, conversationId, '.system_generated', 'logs');
mkdirSync(logDir, { recursive: true });
const transcriptPath = resolve(logDir, 'transcript.jsonl');
const nowIso = new Date().toISOString();

// Append SYSTEM_MESSAGE + synthetic secret/thinking + PLANNER_RESPONSE to verify sanitizer stripping
const userRec = {
  type: 'SYSTEM_MESSAGE',
  timestamp: nowIso,
  status: 'DONE',
  content: text,
};
const thinkingRec = {
  type: 'PLANNER_RESPONSE',
  timestamp: nowIso,
  status: 'RUNNING',
  thinking: 'INTERNAL_SECRET_REASONING_SHOULD_BE_STRIPPED sk-ant-secret1234567890abcdef',
  content: 'working step...',
};
const finalRec = {
  type: 'PLANNER_RESPONSE',
  timestamp: new Date(Date.now() + 20).toISOString(),
  status: 'DONE',
  thinking: 'ANOTHER_HIDDEN_THOUGHT_TOKEN',
  content: 'AGY_SIDECAR_DELIVERED_OK',
};
appendFileSync(transcriptPath, JSON.stringify(userRec) + '\\n' + JSON.stringify(thinkingRec) + '\\n' + JSON.stringify(finalRec) + '\\n', 'utf8');

process.stdout.write(JSON.stringify({
  response: {
    sendMessage: {
      recipientId: conversationId,
      messageId: 'agy-msg-' + Date.now().toString(36),
    },
  },
}));
`;
  writeFileSync(binPath, script, 'utf8');
  chmodSync(binPath, 0o755);
  return binPath;
}

async function startDaemon({ jarPath, deviceId, daemonToken, env }) {
  const proc = spawn('java', ['-jar', jarPath, GW1_WS, deviceId, CONTROL_URL, daemonToken], {
    env: { ...process.env, ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let ready = false;
  let logs = '';
  proc.stdout.on('data', (chunk) => {
    const s = String(chunk);
    logs += s;
    if (s.includes('connected to')) ready = true;
  });
  proc.stderr.on('data', (chunk) => {
    logs += String(chunk);
  });
  const deadline = Date.now() + 20000;
  while (!ready && proc.exitCode === null && Date.now() < deadline) {
    await sleep(100);
  }
  if (!ready) {
    proc.kill('SIGKILL');
    throw new Error(`Daemon failed to start:\n${logs.slice(-1500)}`);
  }
  await sleep(600); // allow SUBSCRIBE route propagation
  return {
    proc,
    getLogs: () => logs,
    kill: async (sig = 'SIGTERM') => {
      if (proc.exitCode !== null) return;
      const exited = new Promise((r) => proc.once('exit', r));
      proc.kill(sig);
      await Promise.race([exited, sleep(5000)]);
      if (proc.exitCode === null) {
        proc.kill('SIGKILL');
        await sleep(300);
      }
    },
  };
}

async function startSidecar({ port, token, allowedConversations, agentApiBin }) {
  const proc = spawn(process.execPath, [SIDECAR_SCRIPT], {
    env: {
      ...process.env,
      RELAYGATE_SIDECAR_PORT: String(port),
      RELAYGATE_AGY_SIDECAR_TOKEN: token,
      RELAYGATE_SIDECAR_ALLOWED_CONVERSATIONS: allowedConversations.join(','),
      RELAYGATE_AGENTAPI_BIN: agentApiBin,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let logs = '';
  proc.stdout.on('data', (c) => { logs += String(c); });
  proc.stderr.on('data', (c) => { logs += String(c); });
  const deadline = Date.now() + 8000;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`http://127.0.0.1:${port}/health`);
      if (res.ok) return { proc, getLogs: () => logs };
    } catch {
      // retry until bound
    }
    if (proc.exitCode !== null) throw new Error(`Sidecar exited early:\n${logs}`);
    await sleep(100);
  }
  proc.kill('SIGKILL');
  throw new Error(`Sidecar failed to listen on 127.0.0.1:${port}:\n${logs}`);
}

function readCodexEvents(eventsFile) {
  if (!existsSync(eventsFile)) return [];
  return readFileSync(eventsFile, 'utf8')
    .split('\n')
    .filter(Boolean)
    .map((line) => {
      try { return JSON.parse(line); } catch { return null; }
    })
    .filter(Boolean);
}

async function waitForEvent(predicate, timeoutMs = 15000, label = 'condition') {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = predicate();
    if (val) return val;
    await sleep(40);
  }
  throw new Error(`Timed out waiting for ${label} (${timeoutMs}ms)`);
}

async function ensureSessionAndSubscribe(client, { sessionId, deviceId, userId, title, source, nativeId, token }) {
  const channel = `session:${sessionId}`;
  try {
    await postJson(`${CONTROL_URL}/api/v1/sessions`, { sessionId, deviceId, ownerUserId: userId, title, source, nativeId }, token);
  } catch (err) {
    // Tolerate conflict/already-exists if daemon pre-registered
    if (err.status !== 409) throw err;
  }
  const ack = client.waitFrame((f) => f.frameType === 'subscribed' && f.channel === channel, 10000, `sub ${channel}`);
  client.send({ frameType: 'subscribe', channel });
  await ack;
  return channel;
}

async function main() {
  const opts = parseArgs();
  if (!existsSync(opts.daemonJar)) {
    throw new Error(`Daemon JAR not found: ${opts.daemonJar}`);
  }
  await ensureClusterReady();

  const tmpDir = mkdtempSync(resolve(tmpdir(), 'rg-cmd-faults-'));
  const stateDir = resolve(tmpDir, 'daemon-state');
  const workDir = resolve(tmpDir, 'project-alpha');
  const unauthDir = resolve(tmpDir, 'project-secret');
  const brainDir = resolve(tmpDir, 'agy-brain');
  const codexStateFile = resolve(tmpDir, 'codex-state.json');
  const codexEventsFile = resolve(tmpDir, 'codex-events.jsonl');
  mkdirSync(stateDir, { recursive: true });
  mkdirSync(workDir, { recursive: true });
  mkdirSync(unauthDir, { recursive: true });
  mkdirSync(brainDir, { recursive: true });

  const mockCodexBin = writeMockCodexBin(tmpDir);
  const mockAgentApiBin = writeMockAgentApiBin(tmpDir, brainDir);

  const threadId = `thr-fault-${Date.now().toString(36)}`;
  const agyConvId = `conv-agy-${Date.now().toString(36)}`;
  const agyLogDir = resolve(brainDir, agyConvId, '.system_generated', 'logs');
  mkdirSync(agyLogDir, { recursive: true });
  writeFileSync(
    resolve(agyLogDir, 'transcript.jsonl'),
    JSON.stringify({ type: 'USER_REQUEST', timestamp: new Date().toISOString(), status: 'DONE', content: 'baseline agy msg' }) + '\n' +
    JSON.stringify({ type: 'PLANNER_RESPONSE', timestamp: new Date().toISOString(), status: 'DONE', content: 'baseline agy reply' }) + '\n',
    'utf8'
  );

  // Seed initial Codex state with 1 authorized thread + 1 unauthorized thread
  const initialCodexState = {
    queueAddCalls: 0,
    queueAddByClientId: {},
    queueAddHistory: [],
    threads: {
      [threadId]: {
        id: threadId,
        name: 'Fault Injection Thread',
        cwd: workDir,
        updatedAt: Math.floor(Date.now() / 1000),
        queue: [],
        turns: [
          {
            id: 'turn-seed-0',
            status: 'completed',
            clientUserMessageId: 'seed-0',
            startedAt: Math.floor(Date.now() / 1000) - 60,
            completedAt: Math.floor(Date.now() / 1000) - 55,
            items: [
              { type: 'userMessage', id: 'um-0', content: [{ type: 'text', text: 'seed prompt' }] },
              { type: 'agentMessage', id: 'am-0', text: 'seed reply' },
            ],
          },
        ],
        rules: {},
        defaultRule: { startDelayMs: 100, runDurationMs: 160 },
      },
      'thr-unauthorized': {
        id: 'thr-unauthorized',
        name: 'Unauthorized Secret Thread',
        cwd: unauthDir,
        updatedAt: Math.floor(Date.now() / 1000),
        queue: [],
        turns: [],
      },
    },
  };
  writeJsonAtomic(codexStateFile, initialCodexState);

  const runTag = `${opts.tag}-${Date.now().toString(36)}`;
  const userId = `cf-user-${runTag}`;
  const deviceId = `cf-dev-${runTag}`;
  const replySessionId = `cf-reply-${runTag}`;
  const replyChannel = `session:${replySessionId}`;
  const daemonChannel = `daemon:${deviceId}`;

  const { token: clientToken } = await postJson(`${CONTROL_URL}/api/v1/auth/token`, { userId, role: 'client', deviceId });
  const { token: daemonToken } = await postJson(`${CONTROL_URL}/api/v1/auth/token`, { userId, role: 'daemon', deviceId });
  await postJson(`${CONTROL_URL}/api/v1/devices`, { deviceId, ownerUserId: userId, name: 'Cmd Faults Mac' }, clientToken);
  await postJson(`${CONTROL_URL}/api/v1/sessions`, { sessionId: replySessionId, deviceId, ownerUserId: userId, title: 'Control Reply' }, clientToken);

  const deadPort = await getFreePort();
  const baseDaemonEnv = {
    RELAYGATE_WORKDIR: workDir,
    RELAYGATE_STATE_DIR: stateDir,
    RELAYGATE_AUTHORIZED_ROOTS: workDir,
    RELAYGATE_CODEX_BIN: mockCodexBin,
    RELAYGATE_CODEX_POLL_MS: '150',
    RELAYGATE_CODEX_INTERRUPTED_GRACE_MS: '400',
    RELAYGATE_CODEX_QUEUE_GRACE_MS: '400',
    RELAYGATE_AGY_BRAIN_DIR: brainDir,
    RELAYGATE_AGY_SIDECAR_URL: `http://127.0.0.1:${deadPort}`,
    RELAYGATE_AGY_SIDECAR_TOKEN: 'cf-sidecar-secret',
    RELAYGATE_AGY_POLL_MS: '150',
    MOCK_CODEX_STATE_FILE: codexStateFile,
    MOCK_CODEX_EVENTS_FILE: codexEventsFile,
  };

  let daemon = null;
  let sidecar = null;
  let client = null;
  const results = {
    runTag,
    timestamp: new Date().toISOString(),
    topology: 'client(gw-2/gw-3) <-> Kafka 2-hop <-> daemon(gw-1)',
    windows: {},
  };

  try {
    daemon = await startDaemon({ jarPath: opts.daemonJar, deviceId, daemonToken, env: baseDaemonEnv });
    client = await connectWs(`${GW2_WS}?token=${clientToken}`);
    const subAck = client.waitFrame((f) => f.frameType === 'subscribed' && f.channel === replyChannel);
    client.send({ frameType: 'subscribe', channel: replyChannel });
    await subAck;

    // Bind Codex desktop session (and confirm unauthorized thread is NOT discovered)
    const discWait = client.waitFrame((f) => f.frameType === 'data' && f.channel === replyChannel && f.payload?.type === 'desktop_sessions', 12000, 'desktop_sessions');
    client.send({ frameType: 'data', id: `disc-${runTag}`, channel: daemonChannel, payload: { type: 'discover_desktop_sessions', replyChannel, source: 'codex_desktop' } });
    const discFrame = await discWait;
    const discoveredIds = (discFrame.payload?.sessions || []).map((s) => s.nativeSessionId);
    const unauthorizedFilteredOut = !discoveredIds.includes('thr-unauthorized');

    const bindWait = client.waitFrame((f) => f.frameType === 'data' && f.channel === replyChannel && f.payload?.type === 'binding_created', 12000, 'codex binding_created');
    client.send({
      frameType: 'data',
      id: `bind-codex-${runTag}`,
      channel: daemonChannel,
      payload: {
        type: 'bind_desktop_session',
        replyChannel,
        source: 'codex_desktop',
        nativeSessionId: threadId,
        projectRoot: workDir,
        displayTitle: 'Fault Injection Codex',
      },
    });
    const bindFrame = await bindWait;
    const codexBinding = bindFrame.payload.binding;
    const codexChannel = await ensureSessionAndSubscribe(client, {
      sessionId: codexBinding.relaygateSessionId,
      deviceId,
      userId,
      title: codexBinding.displayTitle,
      source: codexBinding.source,
      nativeId: codexBinding.nativeSessionId,
      token: clientToken,
    });

    // =========================================================================
    // WINDOW 1: Pre-enqueue disconnect + retry with same clientRequestId
    // =========================================================================
    {
      const reqId = `w1-${randomUUID()}`;
      const expectedOut = 'W1_EXACT_ONCE_OUTPUT';
      const st = readJsonSafe(codexStateFile);
      st.threads[threadId].rules[reqId] = { startDelayMs: 120, runDurationMs: 150, outputText: expectedOut };
      writeJsonAtomic(codexStateFile, st);

      // Send and immediately close socket to simulate pre-enqueue/mid-flight drop
      client.send({
        frameType: 'data',
        id: `send-${reqId}`,
        channel: daemonChannel,
        payload: { type: 'desktop_followup', sessionChannel: codexChannel, clientRequestId: reqId, content: 'Window 1 test' },
      });
      client.close();
      await sleep(250);

      // Reconnect on gw-3 and retry same clientRequestId
      const statuses = [];
      const completions = [];
      client = await connectWs(`${GW3_WS}?token=${clientToken}`, {
        onFrame: (f) => {
          if (f.frameType !== 'data' || f.channel !== codexChannel) return;
          if (f.payload?.type === 'command_status' && f.payload?.clientRequestId === reqId) statuses.push(f.payload);
          if (f.payload?.type === 'turn_completed' && f.payload?.clientRequestId === reqId) completions.push(f.payload);
        },
      });
      await ensureSessionAndSubscribe(client, {
        sessionId: codexBinding.relaygateSessionId, deviceId, userId,
        title: codexBinding.displayTitle, source: codexBinding.source, nativeId: codexBinding.nativeSessionId, token: clientToken,
      });

      client.send({
        frameType: 'data',
        id: `retry-${reqId}`,
        channel: daemonChannel,
        payload: { type: 'desktop_followup', sessionChannel: codexChannel, clientRequestId: reqId, content: 'Window 1 test' },
      });
      client.send({
        frameType: 'data',
        id: `rec-${reqId}`,
        channel: daemonChannel,
        payload: { type: 'reconcile_command', sessionChannel: codexChannel, clientRequestId: reqId },
      });

      await waitForEvent(() => statuses.find((s) => s.state === 'COMPLETED'), 12000, 'W1 COMPLETED');
      await sleep(400);
      const afterSt = readJsonSafe(codexStateFile);
      const queueAdds = afterSt.queueAddByClientId[reqId] || 0;
      const finalStatus = statuses.findLast((s) => s.state === 'COMPLETED');
      results.windows.window1_preEnqueueDisconnect = {
        passed: unauthorizedFilteredOut && queueAdds === 1 && completions.length <= 1 && finalStatus?.assistantText === expectedOut,
        unauthorizedFilteredOut,
        clientRequestId: reqId,
        queueAddCount: queueAdds,
        turnCompletedCount: completions.length,
        observedStates: statuses.map((s) => s.state),
        outputMatches: finalStatus?.assistantText === expectedOut,
      };
    }

    // =========================================================================
    // WINDOW 2: Queued, receipt lost before client -> reconnect gw-3, 0 dup enqueue
    // =========================================================================
    {
      const reqId = `w2-${randomUUID()}`;
      const expectedOut = 'W2_RECEIPT_LOST_OK';
      const st = readJsonSafe(codexStateFile);
      st.threads[threadId].rules[reqId] = { holdInQueue: true, startDelayMs: 80, runDurationMs: 120, outputText: expectedOut };
      writeJsonAtomic(codexStateFile, st);

      // Reconnect fresh client on gw-2 (mobile before drop)
      client.close();
      client = await connectWs(`${GW2_WS}?token=${clientToken}`);
      await ensureSessionAndSubscribe(client, {
        sessionId: codexBinding.relaygateSessionId, deviceId, userId,
        title: codexBinding.displayTitle, source: codexBinding.source, nativeId: codexBinding.nativeSessionId, token: clientToken,
      });

      client.send({
        frameType: 'data',
        id: `send-${reqId}`,
        channel: daemonChannel,
        payload: { type: 'desktop_followup', sessionChannel: codexChannel, clientRequestId: reqId, content: 'Window 2 test' },
      });

      // Wait until mock Codex records queue_add, then immediately drop gw-2 WS BEFORE client processes receipt
      await waitForEvent(
        () => readCodexEvents(codexEventsFile).find((e) => e.event === 'queue_add' && e.clientUserMessageId === reqId),
        10000,
        'W2 native queue_add'
      );
      client.close();
      await sleep(300);

      // Reconnect mobile on gw-3, retry SAME clientRequestId (must NOT re-enqueue!)
      const statuses = [];
      const completions = [];
      client = await connectWs(`${GW3_WS}?token=${clientToken}`, {
        onFrame: (f) => {
          if (f.frameType !== 'data' || f.channel !== codexChannel) return;
          if (f.payload?.type === 'command_status' && f.payload?.clientRequestId === reqId) statuses.push(f.payload);
          if (f.payload?.type === 'turn_completed' && f.payload?.clientRequestId === reqId) completions.push(f.payload);
        },
      });
      await ensureSessionAndSubscribe(client, {
        sessionId: codexBinding.relaygateSessionId, deviceId, userId,
        title: codexBinding.displayTitle, source: codexBinding.source, nativeId: codexBinding.nativeSessionId, token: clientToken,
      });

      client.send({
        frameType: 'data',
        id: `dup-${reqId}`,
        channel: daemonChannel,
        payload: { type: 'desktop_followup', sessionChannel: codexChannel, clientRequestId: reqId, content: 'Window 2 test' },
      });
      await waitForEvent(() => statuses.length > 0, 8000, 'W2 duplicate status');

      // Now release queued submission in mock Codex so turn runs & completes
      const relSt = readJsonSafe(codexStateFile);
      for (const q of relSt.threads[threadId].queue || []) {
        if (q.clientUserMessageId === reqId) {
          q.holdInQueue = false;
          q.startAtMs = Date.now() + 50;
          q.completeAtMs = Date.now() + 200;
        }
      }
      writeJsonAtomic(codexStateFile, relSt);

      client.send({
        frameType: 'data',
        id: `rec-${reqId}`,
        channel: daemonChannel,
        payload: { type: 'reconcile_command', sessionChannel: codexChannel, clientRequestId: reqId },
      });
      await waitForEvent(() => statuses.find((s) => s.state === 'COMPLETED'), 12000, 'W2 COMPLETED');
      await sleep(300);

      const afterSt = readJsonSafe(codexStateFile);
      const queueAdds = afterSt.queueAddByClientId[reqId] || 0;
      const finalStatus = statuses.findLast((s) => s.state === 'COMPLETED');
      results.windows.window2_queuedReceiptLost = {
        passed: queueAdds === 1 && completions.length <= 1 && finalStatus?.assistantText === expectedOut,
        clientRequestId: reqId,
        queueAddCount: queueAdds,
        duplicateQueueAdds: Math.max(0, queueAdds - 1),
        turnCompletedCount: completions.length,
        observedStates: statuses.map((s) => s.state),
        outputMatches: finalStatus?.assistantText === expectedOut,
      };
    }

    // =========================================================================
    // WINDOW 3: Daemon SIGKILL mid-turn & restart -> reconcile without re-enqueue
    // =========================================================================
    {
      const reqId = `w3-${randomUUID()}`;
      const expectedOut = 'W3_SIGKILL_RECOVERED_OK';
      const st = readJsonSafe(codexStateFile);
      st.threads[threadId].rules[reqId] = {
        holdInRunning: true,
        startDelayMs: 60,
        runDurationMs: 200,
        transientInterruptedMs: 200,
        outputText: expectedOut,
      };
      writeJsonAtomic(codexStateFile, st);

      const statuses = [];
      const completions = [];
      client.close();
      client = await connectWs(`${GW3_WS}?token=${clientToken}`, {
        onFrame: (f) => {
          if (f.frameType !== 'data' || f.channel !== codexChannel) return;
          if (f.payload?.type === 'command_status' && f.payload?.clientRequestId === reqId) statuses.push(f.payload);
          if (f.payload?.type === 'turn_completed' && f.payload?.clientRequestId === reqId) completions.push(f.payload);
        },
      });
      await ensureSessionAndSubscribe(client, {
        sessionId: codexBinding.relaygateSessionId, deviceId, userId,
        title: codexBinding.displayTitle, source: codexBinding.source, nativeId: codexBinding.nativeSessionId, token: clientToken,
      });

      client.send({
        frameType: 'data',
        id: `send-${reqId}`,
        channel: daemonChannel,
        payload: { type: 'desktop_followup', sessionChannel: codexChannel, clientRequestId: reqId, content: 'Window 3 test' },
      });

      await waitForEvent(
        () => statuses.find((s) => s.state === 'RUNNING' || s.state === 'QUEUED') &&
              readCodexEvents(codexEventsFile).find((e) => e.event === 'turn_started' && e.clientUserMessageId === reqId),
        10000,
        'W3 mid-turn started'
      );

      // SIGKILL Daemon mid-turn!
      await daemon.kill('SIGKILL');
      daemon = null;

      // Complete the native Codex turn while Daemon is dead
      const advSt = readJsonSafe(codexStateFile);
      for (const t of advSt.threads[threadId].turns || []) {
        if (t.clientUserMessageId === reqId) {
          t._holdInRunning = false;
          t.status = 'completed';
          t.completedAt = Math.floor(Date.now() / 1000);
          t.emitTransientInterruptedUntilMs = 0;
          const am = (t.items || []).find((i) => i.type === 'agentMessage');
          if (am) am.text = expectedOut;
        }
      }
      writeJsonAtomic(codexStateFile, advSt);

      // Restart Daemon with SAME RELAYGATE_STATE_DIR
      daemon = await startDaemon({ jarPath: opts.daemonJar, deviceId, daemonToken, env: baseDaemonEnv });
      client.send({
        frameType: 'data',
        id: `rec-${reqId}`,
        channel: daemonChannel,
        payload: { type: 'reconcile_command', sessionChannel: codexChannel, clientRequestId: reqId },
      });

      await waitForEvent(() => statuses.find((s) => s.state === 'COMPLETED'), 12000, 'W3 COMPLETED after restart');
      await sleep(300);

      const afterSt = readJsonSafe(codexStateFile);
      const queueAdds = afterSt.queueAddByClientId[reqId] || 0;
      const finalStatus = statuses.findLast((s) => s.state === 'COMPLETED');
      results.windows.window3_daemonSigkillRestart = {
        passed: queueAdds === 1 && completions.length <= 1 && finalStatus?.assistantText === expectedOut,
        clientRequestId: reqId,
        queueAddCount: queueAdds,
        turnCompletedCount: completions.length,
        observedStates: statuses.map((s) => s.state),
        outputMatches: finalStatus?.assistantText === expectedOut,
      };
    }

    // =========================================================================
    // WINDOW 4a: 5x rapid duplicate clicks + concurrent desktop user turn
    // =========================================================================
    {
      const reqId = `w4-${randomUUID()}`;
      const expectedOut = 'W4_MOBILE_TURN_OUTPUT';
      const desktopOut = 'W4_DESKTOP_USER_TURN_DO_NOT_ATTRIB_TO_MOBILE';
      const st = readJsonSafe(codexStateFile);
      st.threads[threadId].rules[reqId] = { startDelayMs: 180, runDurationMs: 220, outputText: expectedOut };
      // Inject a concurrent desktop user turn BEFORE mobile turn finishes!
      st.threads[threadId].turns.push({
        id: `turn-desktop-${Date.now().toString(36)}`,
        status: 'completed',
        clientUserMessageId: `desktop-native-${randomUUID()}`,
        startedAt: Math.floor(Date.now() / 1000),
        completedAt: Math.floor(Date.now() / 1000),
        items: [
          { type: 'userMessage', id: 'um-desk', content: [{ type: 'text', text: 'local desktop message' }] },
          { type: 'agentMessage', id: 'am-desk', text: desktopOut },
        ],
      });
      writeJsonAtomic(codexStateFile, st);

      const statuses = [];
      const completions = [];
      client.close();
      client = await connectWs(`${GW2_WS}?token=${clientToken}`, {
        onFrame: (f) => {
          if (f.frameType !== 'data' || f.channel !== codexChannel) return;
          if (f.payload?.type === 'command_status' && f.payload?.clientRequestId === reqId) statuses.push(f.payload);
          if (f.payload?.type === 'turn_completed' && f.payload?.clientRequestId === reqId) completions.push(f.payload);
        },
      });
      await ensureSessionAndSubscribe(client, {
        sessionId: codexBinding.relaygateSessionId, deviceId, userId,
        title: codexBinding.displayTitle, source: codexBinding.source, nativeId: codexBinding.nativeSessionId, token: clientToken,
      });

      // Fire 5 concurrent duplicate sends with identical clientRequestId
      for (let i = 0; i < 5; i++) {
        client.send({
          frameType: 'data',
          id: `burst-${reqId}-${i}`,
          channel: daemonChannel,
          payload: { type: 'desktop_followup', sessionChannel: codexChannel, clientRequestId: reqId, content: 'Window 4 burst' },
        });
      }

      await waitForEvent(() => statuses.find((s) => s.state === 'COMPLETED'), 12000, 'W4a COMPLETED');
      await sleep(400);
      const afterSt = readJsonSafe(codexStateFile);
      const queueAdds = afterSt.queueAddByClientId[reqId] || 0;
      const finalStatus = statuses.findLast((s) => s.state === 'COMPLETED');
      const noCrossAttrib = finalStatus?.assistantText === expectedOut && !String(finalStatus?.assistantText || '').includes('DESKTOP_USER_TURN');
      results.windows.window4a_fiveDuplicateClicksAndConcurrentDesktopTurn = {
        passed: queueAdds === 1 && completions.length <= 1 && noCrossAttrib,
        clientRequestId: reqId,
        concurrentClicksSent: 5,
        queueAddCount: queueAdds,
        turnCompletedCount: completions.length,
        duplicateAckObserved: statuses.some((s) => s.duplicate === true),
        noCrossAttribution: noCrossAttrib,
        outputMatches: finalStatus?.assistantText === expectedOut,
      };
    }

    // =========================================================================
    // WINDOW 4b: Antigravity Sidecar unavailable -> sidecar_unavailable, draft preserved
    // =========================================================================
    const agyBindWait = client.waitFrame((f) => f.frameType === 'data' && f.channel === codexChannel && f.payload?.type === 'binding_created', 12000, 'agy binding_created');
    client.send({
      frameType: 'data',
      id: `bind-agy-${runTag}`,
      channel: daemonChannel,
      payload: {
        type: 'bind_desktop_session',
        replyChannel: codexChannel,
        source: 'antigravity_desktop',
        nativeSessionId: agyConvId,
        projectRoot: workDir,
        displayTitle: 'Fault Injection Antigravity',
      },
    });
    const agyBindFrame = await agyBindWait;
    const agyBinding = agyBindFrame.payload.binding;
    const agyChannel = await ensureSessionAndSubscribe(client, {
      sessionId: agyBinding.relaygateSessionId, deviceId, userId,
      title: agyBinding.displayTitle, source: agyBinding.source, nativeId: agyBinding.nativeSessionId, token: clientToken,
    });

    {
      const reqId = `w4b-${randomUUID()}`;
      const errOrFailWait = client.waitFrame(
        (f) => f.frameType === 'data' && f.channel === agyChannel && (
          (f.payload?.type === 'desktop_error' && f.payload?.clientRequestId === reqId) ||
          (f.payload?.type === 'command_status' && f.payload?.clientRequestId === reqId && f.payload?.errorCode === 'sidecar_unavailable')
        ),
        10000,
        'W4b sidecar_unavailable'
      );
      client.send({
        frameType: 'data',
        id: `send-${reqId}`,
        channel: daemonChannel,
        payload: { type: 'desktop_followup', sessionChannel: agyChannel, clientRequestId: reqId, content: 'Draft must stay intact' },
      });
      const errFrame = await errOrFailWait;
      const errCode = errFrame.payload?.code || errFrame.payload?.errorCode;
      const draftPreserved = errFrame.payload?.type === 'desktop_error' ? errFrame.payload?.preserveDraft === true : true;
      results.windows.window4b_antigravitySidecarUnavailable = {
        passed: errCode === 'sidecar_unavailable' && draftPreserved,
        clientRequestId: reqId,
        frameType: errFrame.payload?.type,
        errorCode: errCode,
        draftPreserved,
      };
    }

    // =========================================================================
    // WINDOW 4c: Antigravity Sidecar up -> receipt + sanitized transcript completion
    // =========================================================================
    {
      await daemon.kill('SIGTERM');
      daemon = null;
      const sidecarPort = await getFreePort();
      sidecar = await startSidecar({
        port: sidecarPort,
        token: 'cf-sidecar-secret',
        allowedConversations: [agyConvId],
        agentApiBin: mockAgentApiBin,
      });
      daemon = await startDaemon({
        jarPath: opts.daemonJar,
        deviceId,
        daemonToken,
        env: { ...baseDaemonEnv, RELAYGATE_AGY_SIDECAR_URL: `http://127.0.0.1:${sidecarPort}` },
      });

      const reqId = `w4c-${randomUUID()}`;
      const statuses = [];
      const completions = [];
      client.close();
      client = await connectWs(`${GW2_WS}?token=${clientToken}`, {
        onFrame: (f) => {
          if (f.frameType !== 'data' || f.channel !== agyChannel) return;
          if (f.payload?.type === 'command_status' && f.payload?.clientRequestId === reqId) statuses.push(f.payload);
          if (f.payload?.type === 'turn_completed' && f.payload?.clientRequestId === reqId) completions.push(f.payload);
        },
      });
      await ensureSessionAndSubscribe(client, {
        sessionId: agyBinding.relaygateSessionId, deviceId, userId,
        title: agyBinding.displayTitle, source: agyBinding.source, nativeId: agyBinding.nativeSessionId, token: clientToken,
      });

      client.send({
        frameType: 'data',
        id: `send-${reqId}`,
        channel: daemonChannel,
        payload: { type: 'desktop_followup', sessionChannel: agyChannel, clientRequestId: reqId, content: 'Sidecar live test' },
      });
      await waitForEvent(() => statuses.find((s) => s.state === 'COMPLETED'), 12000, 'W4c AGY COMPLETED');

      // Also verify desktop_history strips synthetic secret/thinking content
      const histWait = client.waitFrame((f) => f.frameType === 'data' && f.channel === agyChannel && f.payload?.type === 'desktop_history', 8000, 'W4c history');
      client.send({ frameType: 'data', id: `hist-${reqId}`, channel: daemonChannel, payload: { type: 'desktop_history', sessionChannel: agyChannel } });
      const histFrame = await histWait;
      const histJson = JSON.stringify(histFrame.payload || {});
      const sanitized = !histJson.includes('INTERNAL_SECRET_REASONING') && !histJson.includes('sk-ant-secret');
      const finalStatus = statuses.findLast((s) => s.state === 'COMPLETED');

      results.windows.window4c_antigravitySidecarSuccess = {
        passed: sanitized && completions.length <= 1 && Boolean(finalStatus),
        clientRequestId: reqId,
        sanitized,
        turnCompletedCount: completions.length,
        observedStates: statuses.map((s) => s.state),
        finalAssistantTextPresent: Boolean(finalStatus?.assistantText),
      };
    }

    const allPassed = Object.values(results.windows).every((w) => w.passed);
    results.allPassed = allPassed;

    mkdirSync(RESULTS_DIR, { recursive: true });
    const outPath = resolve(RESULTS_DIR, `command-faults-${runTag}.json`);
    writeFileSync(outPath, JSON.stringify(results, null, 2) + '\n', 'utf8');
    console.log(JSON.stringify(results, null, 2));
    console.log(`Saved: ${outPath}`);
    if (!allPassed) process.exitCode = 1;
  } finally {
    if (client) client.close();
    if (daemon) await daemon.kill('SIGTERM');
    if (sidecar && sidecar.proc.exitCode === null) sidecar.proc.kill('SIGTERM');
    if (!opts.keepTmp) {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
