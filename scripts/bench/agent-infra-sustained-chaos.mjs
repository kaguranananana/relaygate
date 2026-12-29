#!/usr/bin/env node
/**
 * Long-run Mixed Chaos & Direct Memory Stability Benchmark for RelayGate.
 *
 * Simultaneously exercises on the 3-node Kafka cluster:
 *  1) Cross-node streaming (pubGw !== subGw) across healthy streams (phase-staggered scheduler).
 *  2) Slow paused-read raw TCP WebSocket clients (slowRatio) triggering Netty backpressure
 *     (verifies backpressure.dropped and zero head-of-line blocking on healthy streams).
 *  3) Periodic disconnect + cross-node reconnect waves with lastSeq replay.
 *  4) Dedicated cold-archive cursor_expired -> MySQL fallback verification during sustained load.
 *  5) Mid-run graceful stop + restart of gateway-2 (`docker compose stop/start gateway-2`),
 *     recording RECONNECT frames, migration latency P50/P99, slot release time, and slot recovery time.
 *  6) 15-second interval time-series telemetry: Netty Pooled Direct Memory (gw-1/2/3), container CPU/RSS,
 *     Kafka consumer lag, watermark in-flight/commits/paused, and windowed healthy-stream P50/P99.
 *  7) Full per-stream reconciliation (missing, overlap duplicates, unexpected duplicates, reorderedSeq, idxGaps)
 *     and JSON artifact output to scripts/results/agent-infra/sustained-chaos-*.json.
 */
import crypto from 'node:crypto';
import net from 'node:net';
import { execFile } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { performance } from 'node:perf_hooks';
import { promisify } from 'node:util';
import { computeStats, connectWs, metricSum, scrapePrometheus, sleep } from './common.mjs';

const execFileAsync = promisify(execFile);
const ROOT_DIR = resolve(dirname(fileURLToPath(import.meta.url)), '../..');
const RESULTS_DIR = resolve(ROOT_DIR, 'scripts/results/agent-infra');
const PROJECT = process.env.RG_COMPOSE_PROJECT || 'rg-ai';
const COMPOSE_FILE = resolve(ROOT_DIR, process.env.RG_COMPOSE_FILE || 'deploy/docker-compose.agent-infra.yml');
const CONTROL_URL = process.env.RG_CONTROL_URL || 'http://127.0.0.1:18081';
const GATEWAYS = [
  { id: 'gw-1', service: 'gateway-1', http: process.env.RG_GW1_HTTP || 'http://127.0.0.1:18080', ws: process.env.RG_GW1_WS || 'ws://127.0.0.1:18090/ws', host: '127.0.0.1', wsPort: 18090 },
  { id: 'gw-2', service: 'gateway-2', http: process.env.RG_GW2_HTTP || 'http://127.0.0.1:18082', ws: process.env.RG_GW2_WS || 'ws://127.0.0.1:18092/ws', host: '127.0.0.1', wsPort: 18092 },
  { id: 'gw-3', service: 'gateway-3', http: process.env.RG_GW3_HTTP || 'http://127.0.0.1:18083', ws: process.env.RG_GW3_WS || 'ws://127.0.0.1:18093/ws', host: '127.0.0.1', wsPort: 18093 },
];

function parseArgs() {
  const opts = {
    tag: 'chaos',
    durationSec: 300,
    streams: 150,
    slowRatio: 0.10,
    hz: 10,
    payloadBytes: 256,
    slowPayloadBytes: 32768,
    sampleIntervalSec: 15,
    publishersPerGw: 2,
    busMode: 'kafka',
    skipGwRestart: false,
  };
  const argv = process.argv.slice(2);
  for (let i = 0; i < argv.length; i++) {
    const k = argv[i];
    if (k === '--skip-gw-restart') { opts.skipGwRestart = true; continue; }
    const v = argv[++i];
    switch (k) {
      case '--tag': opts.tag = v; break;
      case '--duration-sec': opts.durationSec = Number(v); break;
      case '--streams': opts.streams = Number(v); break;
      case '--slow-ratio': opts.slowRatio = Number(v); break;
      case '--hz': opts.hz = Number(v); break;
      case '--payload-bytes': opts.payloadBytes = Number(v); break;
      case '--slow-payload-bytes': opts.slowPayloadBytes = Number(v); break;
      case '--sample-interval-sec': opts.sampleIntervalSec = Number(v); break;
      case '--publishers-per-gw': opts.publishersPerGw = Number(v); break;
      case '--bus-mode': opts.busMode = v; break;
      default: throw new Error(`Unknown flag: ${k}`);
    }
  }
  if (!['kafka', 'kafka-broadcast'].includes(opts.busMode)) {
    throw new Error(`Unsupported --bus-mode: ${opts.busMode}`);
  }
  return opts;
}

async function postJson(url, body, token) {
  const headers = { 'Content-Type': 'application/json' };
  if (token) headers.Authorization = `Bearer ${token}`;
  const res = await fetch(url, { method: 'POST', headers, body: JSON.stringify(body) });
  if (!res.ok) throw new Error(`POST ${url} failed: ${res.status} ${await res.text()}`);
  return res.json();
}

async function getJson(url, token) {
  const headers = token ? { Authorization: `Bearer ${token}` } : {};
  const res = await fetch(url, { headers });
  if (!res.ok) throw new Error(`GET ${url} failed: ${res.status}`);
  return res.json();
}

async function composeExec(args) {
  const { stdout } = await execFileAsync(
    'docker',
    ['compose', '-p', PROJECT, '-f', COMPOSE_FILE, ...args],
    { cwd: ROOT_DIR, encoding: 'utf8' }
  );
  return stdout.trim();
}

async function waitClusterReady(expectedBusMode, timeoutMs = 90000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const stats = await Promise.all(GATEWAYS.map((g) => getJson(`${g.http}/api/v1/stats`)));
      const modeOk = stats.every((s) => s.busMode === expectedBusMode);
      const slotOk = expectedBusMode !== 'kafka'
        ? true
        : (stats.every((s) => s.slotLeaseHealthy === true) &&
          new Set(stats.map((s) => s.claimedTopic)).size === GATEWAYS.length);
      if (modeOk && slotOk) return stats;
    } catch {
      // retry
    }
    await sleep(1000);
  }
  throw new Error(`Cluster not ready within ${timeoutMs}ms`);
}

async function sampleContainers() {
  const services = ['gateway-1', 'gateway-2', 'gateway-3', 'kafka', 'redis'];
  try {
    const resolved = await Promise.all(
      services.map(async (s) => {
        try {
          const id = await composeExec(['ps', '-q', s]);
          return { s, id };
        } catch {
          return { s, id: '' };
        }
      })
    );
    const active = resolved.filter((x) => x.id);
    if (!active.length) return {};
    const { stdout } = await execFileAsync(
      'docker',
      ['stats', '--no-stream', '--format', '{{json .}}', ...active.map((x) => x.id)],
      { encoding: 'utf8' }
    );
    const byId = new Map(active.map((x) => [x.id.slice(0, 12), x.s]));
    const out = {};
    for (const line of stdout.trim().split('\n').filter(Boolean)) {
      const row = JSON.parse(line);
      const svc = byId.get(row.ID.slice(0, 12)) || row.Name;
      const cpuPct = parseFloat(String(row.CPUPerc || '0').replace('%', '')) || 0;
      const memRaw = String(row.MemUsage || '0MiB').split('/')[0].trim();
      const memMiB = memRaw.endsWith('GiB')
        ? parseFloat(memRaw) * 1024
        : memRaw.endsWith('KiB')
          ? parseFloat(memRaw) / 1024
          : parseFloat(memRaw) || 0;
      out[svc] = { cpuPct: +cpuPct.toFixed(2), memMiB: +memMiB.toFixed(1) };
    }
    return out;
  } catch {
    return {};
  }
}

async function scrapeLiveProms() {
  const entries = await Promise.all(
    GATEWAYS.map(async (g) => {
      try {
        return [g.id, await scrapePrometheus(g.http)];
      } catch {
        return [g.id, null];
      }
    })
  );
  return Object.fromEntries(entries);
}

function encodeClientTextFrame(text) {
  const payload = Buffer.from(text, 'utf8');
  const len = payload.length;
  let header;
  if (len < 126) {
    header = Buffer.alloc(2);
    header[0] = 0x81;
    header[1] = 0x80 | len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x81;
    header[1] = 0x80 | 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x81;
    header[1] = 0x80 | 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  const mask = crypto.randomBytes(4);
  const masked = Buffer.allocUnsafe(len);
  for (let i = 0; i < len; i++) masked[i] = payload[i] ^ mask[i & 3];
  return Buffer.concat([header, mask, masked]);
}

function connectRawTcpWs(host, port, path, onFrame) {
  return new Promise((resolvePromise, reject) => {
    const socket = net.connect({ host, port });
    socket.setNoDelay(true);
    let handshakeDone = false;
    let buf = Buffer.alloc(0);
    socket.on('error', (err) => { if (!handshakeDone) reject(err); });
    socket.on('connect', () => {
      const key = crypto.randomBytes(16).toString('base64');
      socket.write(
        `GET ${path} HTTP/1.1\r\nHost: ${host}:${port}\r\nUpgrade: websocket\r\n` +
        `Connection: Upgrade\r\nSec-WebSocket-Key: ${key}\r\nSec-WebSocket-Version: 13\r\n\r\n`
      );
    });
    socket.on('data', (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      if (!handshakeDone) {
        const idx = buf.indexOf('\r\n\r\n');
        if (idx < 0) return;
        const headerStr = buf.subarray(0, idx).toString('utf8');
        if (!headerStr.includes('101')) return reject(new Error(`Handshake failed: ${headerStr.split('\r\n')[0]}`));
        buf = buf.subarray(idx + 4);
        handshakeDone = true;
        resolvePromise({
          send: (obj) => {
            if (!socket.destroyed) socket.write(encodeClientTextFrame(JSON.stringify(obj)));
          },
          pauseReads: () => socket.pause(),
          destroy: () => socket.destroy(),
        });
      }
      while (buf.length >= 2) {
        const opcode = buf[0] & 0x0f;
        let payloadLen = buf[1] & 0x7f;
        let offset = 2;
        if (payloadLen === 126) {
          if (buf.length < 4) break;
          payloadLen = buf.readUInt16BE(2);
          offset = 4;
        } else if (payloadLen === 127) {
          if (buf.length < 10) break;
          payloadLen = Number(buf.readBigUInt64BE(2));
          offset = 10;
        }
        if (buf.length < offset + payloadLen) break;
        const payload = buf.subarray(offset, offset + payloadLen);
        buf = buf.subarray(offset + payloadLen);
        if (opcode === 0x01) {
          try { onFrame(JSON.parse(payload.toString('utf8'))); } catch { /* ignore */ }
        }
      }
    });
  });
}

async function pollSlotReleased(claimedTopic, issuedAtMs, maxWaitMs = 30000) {
  if (!claimedTopic) return -1;
  const deadline = Date.now() + maxWaitMs;
  while (Date.now() < deadline) {
    try {
      const owner = await composeExec(['exec', '-T', 'redis', 'redis-cli', 'GET', `rg:slot:${claimedTopic}`]);
      if (!owner) return Date.now() - issuedAtMs;
    } catch {
      // retry
    }
    await sleep(250);
  }
  return -1;
}

function readPromSummary(promMap) {
  const directMemMiB = {};
  const perGwCounters = {};
  let lagMax = 0;
  let watermarkInflight = 0;
  let watermarkPaused = 0;
  let eventLoopPendingMax = 0;

  for (const gw of GATEWAYS) {
    const m = promMap[gw.id];
    if (!m) {
      directMemMiB[gw.id] = null;
      perGwCounters[gw.id] = null;
      continue;
    }
    directMemMiB[gw.id] = +(metricSum(m, 'relaygate_netty_direct_memory_bytes') / (1024 * 1024)).toFixed(2);
    watermarkInflight += metricSum(m, 'relaygate_kafka_watermark_inflight');
    watermarkPaused += metricSum(m, 'relaygate_kafka_watermark_paused_partitions');
    perGwCounters[gw.id] = {
      watermarkCommits: Math.round(metricSum(m, 'relaygate_kafka_watermark_commits_total')),
      watermarkCommitRecords: Math.round(metricSum(m, 'relaygate_kafka_watermark_commit_records_total')),
      bpDropped: Math.round(metricSum(m, 'relaygate_outbound_backpressure_dropped')),
    };
    const pending = metricSum(m, 'relaygate_netty_eventloop_pending_tasks');
    if (pending > eventLoopPendingMax) eventLoopPendingMax = pending;
    for (const [k, v] of m.entries()) {
      if ((k === 'kafka_consumer_fetch_manager_records_lag_max' || k.startsWith('kafka_consumer_fetch_manager_records_lag_max{')) && v > lagMax) {
        lagMax = v;
      }
    }
  }
  return {
    directMemMiB,
    perGwCounters,
    lagMax: Math.round(lagMax),
    watermarkInflight: Math.round(watermarkInflight),
    watermarkPaused: Math.round(watermarkPaused),
    eventLoopPendingMax: Math.round(eventLoopPendingMax),
  };
}

/**
 * Reset-safe per-gateway counter accumulator.
 * Prevents negative deltas when a gateway stops or restarts (resetting its counters to 0).
 */
function createCounterDeltaTracker(initialSnap) {
  const prevByGw = {};
  const totals = { watermarkCommits: 0, watermarkCommitRecords: 0, bpDropped: 0 };
  for (const gw of GATEWAYS) {
    if (initialSnap.perGwCounters[gw.id]) {
      prevByGw[gw.id] = { ...initialSnap.perGwCounters[gw.id] };
    }
  }
  return {
    update(snap) {
      const delta = { watermarkCommits: 0, watermarkCommitRecords: 0, bpDropped: 0 };
      for (const gw of GATEWAYS) {
        const cur = snap.perGwCounters[gw.id];
        if (!cur) continue;
        const prev = prevByGw[gw.id];
        for (const key of Object.keys(delta)) {
          const d = !prev ? cur[key] : (cur[key] >= prev[key] ? cur[key] - prev[key] : cur[key]);
          delta[key] += d;
          totals[key] += d;
        }
        prevByGw[gw.id] = { ...cur };
      }
      return delta;
    },
    getTotals() {
      return { ...totals };
    },
  };
}

function estimateLinearSlope(xs, ys) {
  if (xs.length < 2) return 0;
  const n = xs.length;
  const mx = xs.reduce((a, b) => a + b, 0) / n;
  const my = ys.reduce((a, b) => a + b, 0) / n;
  let num = 0;
  let den = 0;
  for (let i = 0; i < n; i++) {
    num += (xs[i] - mx) * (ys[i] - my);
    den += (xs[i] - mx) ** 2;
  }
  return den > 0 ? +(num / den).toFixed(4) : 0;
}

async function runColdArchiveFallbackCheck(runId, token, userId, deviceId) {
  const sid = `sc-cold-${runId}`;
  const ch = `session:${sid}`;
  await postJson(`${CONTROL_URL}/api/v1/sessions`, { sessionId: sid, deviceId, ownerUserId: userId, title: sid }, token);
  const pub = await connectWs(`${GATEWAYS[0].ws}?token=${token}`);
  const sub = await connectWs(`${GATEWAYS[2].ws}?token=${token}`);
  const ack = sub.waitFrame((f) => f.frameType === 'subscribed' && f.channel === ch, 25000);
  sub.send({ frameType: 'subscribe', channel: ch });
  await ack;

  const firstWait = sub.waitFrame((f) => f.frameType === 'data' && f.id === `${runId}-cold-1`, 25000);
  pub.send({ frameType: 'data', id: `${runId}-cold-1`, channel: ch, payload: { i: 1 } });
  const firstFrame = await firstWait;
  const evictedSeq = firstFrame.seq;
  sub.close();

  const archive = [{ channel: ch, seq: evictedSeq, messageId: `${runId}-cold-1`, senderId: 'chaos', payload: { i: 1 }, serverTimestamp: Date.now() }];
  for (let i = 2; i <= 1250; i++) {
    const seq = evictedSeq + (i - 1) * 1000;
    const msgId = `${runId}-cold-${i}`;
    pub.send({ frameType: 'data', id: msgId, channel: ch, seq, payload: { i } });
    archive.push({ channel: ch, seq, messageId: msgId, senderId: 'chaos', payload: { i }, serverTimestamp: Date.now() });
    if (i % 150 === 0) await sleep(10);
  }
  for (let i = 0; i < archive.length; i += 250) {
    await postJson(`${CONTROL_URL}/api/v1/events/batch`, { events: archive.slice(i, i + 250) }, token);
  }
  await sleep(2500);

  const sub2 = await connectWs(`${GATEWAYS[0].ws}?token=${token}`);
  const errWait = sub2.waitFrame((f) => f.frameType === 'error' && f.channel === ch, 8000);
  sub2.send({ frameType: 'subscribe', channel: ch, lastSeq: evictedSeq });
  const errFrame = await errWait;

  let cursor = evictedSeq;
  let more = true;
  const coldIds = new Set();
  while (more) {
    const page = await getJson(`${CONTROL_URL}/api/v1/channels/${encodeURIComponent(ch)}/events?afterSeq=${cursor}&limit=200`, token);
    for (const item of page.items) coldIds.add(item.id);
    cursor = page.nextSeq;
    more = page.hasMore;
  }
  sub2.close();
  pub.close();
  return {
    errorCode: errFrame.payload?.code || null,
    expectedAfterEvictedSeq: 1249,
    coldReplayedUnique: coldIds.size,
    missing: 1249 - coldIds.size,
    passed: errFrame.payload?.code === 'cursor_expired' && coldIds.size === 1249,
  };
}

async function main() {
  const opts = parseArgs();
  const initialStats = await waitClusterReady(opts.busMode);
  const runId = `${opts.tag}-${Date.now().toString(36)}`;
  const userId = `sc-${runId}`;
  const deviceId = `d-${runId}`;
  const { token } = await postJson(`${CONTROL_URL}/api/v1/auth/token`, { userId, role: 'client', deviceId });
  await postJson(`${CONTROL_URL}/api/v1/devices`, { deviceId, ownerUserId: userId, name: deviceId }, token);

  const slowCount = Math.max(0, Math.min(opts.streams - 1, Math.round(opts.streams * opts.slowRatio)));
  const healthyCount = opts.streams - slowCount;
  const sessionIds = Array.from({ length: opts.streams }, (_, i) => `${runId}-${i}`);
  for (let i = 0; i < sessionIds.length; i += 25) {
    await Promise.all(
      sessionIds.slice(i, i + 25).map((sid) =>
        postJson(`${CONTROL_URL}/api/v1/sessions`, { sessionId: sid, deviceId, ownerUserId: userId, title: sid }, token)
      )
    );
  }
  const channels = sessionIds.map((s) => `session:${s}`);

  // Publishers: publishersPerGw per gateway (when gw-2 is down, route gw-2 traffic via gw-1/gw-3)
  let gw2Down = false;
  const publishersByGw = GATEWAYS.map(() => []);
  for (let g = 0; g < GATEWAYS.length; g++) {
    for (let k = 0; k < opts.publishersPerGw; k++) {
      const pub = await connectWs(`${GATEWAYS[g].ws}?token=${token}`);
      publishersByGw[g].push(pub);
    }
  }
  function getPublisher(gwIdx, streamIdx) {
    const target = (gwIdx === 1 && gw2Down) ? 0 : gwIdx;
    const list = publishersByGw[target];
    // Pin each stream to a single publisher socket to preserve strict per-stream TCP ordering.
    for (let attempt = 0; attempt < list.length; attempt++) {
      const p = list[(streamIdx + attempt) % list.length];
      if (p.isOpen()) return p;
    }
    const fallback = publishersByGw[target === 0 ? 2 : 0].find((p) => p.isOpen());
    return fallback || null;
  }

  // Per-stream reconciliation state for healthy streams
  const healthyStates = new Map();
  const slowSubs = [];
  const slowLastSeq = Array(slowCount).fill(0);
  const slowWarm = new Set();
  const healthySubs = new Map(); // streamIdx -> { ws, gwIdx, migrating }
  const sentTimes = new Map(); // msgId -> perf.now()
  let windowLatencies = [];
  const allHealthyLatencies = [];
  const gw2MigrationLatenciesMs = [];
  const gw2ReconnectFrames = new Set();
  let gw2MigrationFailures = 0;
  let unexpectedHealthyCloses = 0;
  const reconnectErrors = [];
  let waveReconnectCount = 0;
  let waveReconnectFailures = 0;
  const waveCatchupLatenciesMs = [];

  function recordReconnectError(scope, streamIdx, err) {
    if (reconnectErrors.length < 50) {
      reconnectErrors.push({ scope, streamIdx, message: String(err?.message || err) });
    }
  }

  function handleHealthyFrame(streamIdx, f) {
    if (f.frameType !== 'data' || !f.channel || f.channel !== channels[streamIdx] || !f.id) return;
    if (!f.id.startsWith(`${runId}-m-${streamIdx}-`)) return;
    const st = healthyStates.get(streamIdx);
    const localSeq = Number(f.id.slice(`${runId}-m-${streamIdx}-`.length));
    if (!Number.isInteger(localSeq)) { st.wrong++; return; }

    if (st.seenLocalSeqs.has(localSeq)) {
      if (st.inReplayWindow) st.overlapDuplicates++;
      else st.unexpectedDuplicates++;
      return;
    }
    st.seenLocalSeqs.add(localSeq);
    if (typeof f.seq === 'number') {
      st.serverSeqByLocalSeq.set(localSeq, f.seq);
      if (f.seq <= st.maxServerSeq) st.reorderedServerSeq++;
      else st.maxServerSeq = f.seq;
    }
    while (st.seenLocalSeqs.has(st.contiguousLocalSeq + 1)) {
      st.contiguousLocalSeq++;
      const sSeq = st.serverSeqByLocalSeq.get(st.contiguousLocalSeq);
      if (typeof sSeq === 'number' && sSeq > st.contiguousServerSeq) {
        st.contiguousServerSeq = sSeq;
      }
      st.serverSeqByLocalSeq.delete(st.contiguousLocalSeq);
    }
    if (localSeq <= st.maxLocalSeq) {
      if (!st.inReplayWindow) st.reorderedLocalSeq++;
    } else {
      st.maxLocalSeq = localSeq;
    }
    const t0 = sentTimes.get(f.id);
    if (t0 !== undefined) {
      const lat = performance.now() - t0;
      windowLatencies.push(lat);
      allHealthyLatencies.push(lat);
      sentTimes.delete(f.id);
    }
  }

  async function subscribeHealthy(streamIdx, targetGwIdx, lastSeq = null, reason = 'init') {
    const ch = channels[streamIdx];
    const st = healthyStates.get(streamIdx);
    const prev = healthySubs.get(streamIdx);
    if (prev) {
      prev.closing = true;
      prev.ws.close();
    }
    st.inReplayWindow = lastSeq !== null;
    const t0 = performance.now();
    let ws;
    try {
      ws = await connectWs(`${GATEWAYS[targetGwIdx].ws}?token=${token}`, {
        onFrame: (f) => {
          if (f.frameType === 'reconnect' && targetGwIdx === 1 && !entry.migrating) {
            gw2ReconnectFrames.add(streamIdx);
            entry.migrating = true;
            migrateFromGw2(streamIdx, t0_gw2Fault || performance.now()).catch((err) => {
              gw2MigrationFailures++;
              recordReconnectError('gw2-reconnect-frame', streamIdx, err);
            });
            return;
          }
          handleHealthyFrame(streamIdx, f);
        },
        onClose: () => {
          if (entry.closing) return;
          if (targetGwIdx === 1 && gw2Down && !entry.migrating) {
            entry.migrating = true;
            migrateFromGw2(streamIdx, t0_gw2Fault || performance.now()).catch((err) => {
              gw2MigrationFailures++;
              recordReconnectError('gw2-close', streamIdx, err);
            });
            return;
          }
          if (!entry.migrating) {
            unexpectedHealthyCloses++;
            entry.migrating = true;
            const fallbackGw = (targetGwIdx === 1 && gw2Down) ? 2 : targetGwIdx;
            const replayCursor = st.contiguousServerSeq > 0 ? st.contiguousServerSeq : 0;
            subscribeHealthy(streamIdx, fallbackGw, replayCursor, 'unexpected-close').catch((err) => {
              recordReconnectError('unexpected-close', streamIdx, err);
            });
          }
        },
      });
    } catch (err) {
      if (reason === 'wave') waveReconnectFailures++;
      recordReconnectError(reason, streamIdx, err);
      throw err;
    }
    const entry = { ws, gwIdx: targetGwIdx, closing: false, migrating: false };
    healthySubs.set(streamIdx, entry);
    const expectFrame = lastSeq !== null ? 'caught_up' : 'subscribed';
    const wait = ws.waitFrame((f) => f.frameType === expectFrame && f.channel === ch, 20000, `${expectFrame} ${ch}`);
    const req = lastSeq !== null
      ? { frameType: 'subscribe', channel: ch, lastSeq }
      : { frameType: 'subscribe', channel: ch };
    ws.send(req);
    await wait;
    st.inReplayWindow = false;
    const dt = performance.now() - t0;
    if (reason === 'wave') {
      waveReconnectCount++;
      waveCatchupLatenciesMs.push(dt);
    }
    return entry;
  }

  let t0_gw2Fault = 0;
  async function migrateFromGw2(streamIdx, faultStartedPerfMs) {
    const st = healthyStates.get(streamIdx);
    const fallbackGw = streamIdx % 2 === 0 ? 2 : 0; // gw-3 or gw-1
    await subscribeHealthy(streamIdx, fallbackGw, st.contiguousServerSeq > 0 ? st.contiguousServerSeq : 0, 'gw2-migrate');
    gw2MigrationLatenciesMs.push(performance.now() - faultStartedPerfMs);
  }

  // Slow clients placed on gw-1 and gw-3 (so they remain paused across gw-2 restart!)
  for (let i = 0; i < slowCount; i++) {
    const ch = channels[i];
    const slowGwIdx = i % 2 === 0 ? 0 : 2;
    let ackFn;
    const ackP = new Promise((r) => (ackFn = r));
    const client = await connectRawTcpWs(GATEWAYS[slowGwIdx].host, GATEWAYS[slowGwIdx].wsPort, `/ws?token=${token}`, (f) => {
      if (f.frameType === 'subscribed' && f.channel === ch) ackFn();
      if (f.frameType === 'data' && f.channel === ch) {
        if (typeof f.seq === 'number' && f.seq > slowLastSeq[i]) slowLastSeq[i] = f.seq;
        if (f.id === `${runId}-sw-${i}`) slowWarm.add(i);
      }
    });
    client.send({ frameType: 'subscribe', channel: ch });
    await ackP;
    slowSubs.push({ i, ch, slowGwIdx, client, pubGwIdx: slowGwIdx === 0 ? 2 : 0 });
  }

  // Healthy clients distributed across gw-1, gw-2, gw-3 with pubGw !== subGw
  for (let i = slowCount; i < opts.streams; i++) {
    const pubGwIdx = i % GATEWAYS.length;
    const subGwIdx = (i + 1) % GATEWAYS.length;
    healthyStates.set(i, {
      pubGwIdx,
      initialSubGwIdx: subGwIdx,
      sentLocalSeqs: new Set(),
      seenLocalSeqs: new Set(),
      maxLocalSeq: -1,
      maxServerSeq: 0,
      contiguousLocalSeq: -1,
      contiguousServerSeq: 0,
      serverSeqByLocalSeq: new Map(),
      overlapDuplicates: 0,
      unexpectedDuplicates: 0,
      reorderedLocalSeq: 0,
      reorderedServerSeq: 0,
      wrong: 0,
      inReplayWindow: false,
    });
    await subscribeHealthy(i, subGwIdx, null, 'init');
  }

  // Warmup slow clients before pausing TCP reads
  for (const s of slowSubs) {
    const p = getPublisher(s.pubGwIdx, s.i);
    if (p) p.send({ frameType: 'data', id: `${runId}-sw-${s.i}`, channel: s.ch, payload: { w: 1 } });
  }
  const warmDeadline = Date.now() + 10000;
  while (slowWarm.size < slowCount && Date.now() < warmDeadline) await sleep(20);

  // Baseline telemetry BEFORE pausing slow reads and starting sustained load
  const promStart = readPromSummary(await scrapeLiveProms());
  const counterTracker = createCounterDeltaTracker(promStart);
  const baselineDirectMem = promStart.directMemMiB;
  slowSubs.forEach((s) => s.client.pauseReads());

  // Periodic keepalive ping every 15s (well inside server 35s * 2 = 70s idle timeout)
  // Sent on healthy subscribers, raw-TCP slow subscribers (pause() only pauses reads), and publishers.
  let heartbeatsSent = 0;
  const heartbeatTimer = setInterval(() => {
    const pingFrame = { frameType: 'ping', ts: Date.now() };
    for (const entry of healthySubs.values()) {
      if (!entry.closing && entry.ws.isOpen()) {
        try { entry.ws.send(pingFrame); heartbeatsSent++; } catch { /* ignore closing socket */ }
      }
    }
    for (const s of slowSubs) {
      try { s.client.send(pingFrame); heartbeatsSent++; } catch { /* ignore destroyed socket */ }
    }
    for (const list of publishersByGw) {
      for (const p of list) {
        if (p.isOpen()) {
          try { p.send(pingFrame); heartbeatsSent++; } catch { /* ignore closing socket */ }
        }
      }
    }
  }, 15000);

  const timeSeries = [];
  let sampleIdx = 0;
  let sampling = false;
  const runStartMs = performance.now();
  const sampleTimer = setInterval(async () => {
    if (sampling) return;
    sampling = true;
    try {
      const [promRaw, containers] = await Promise.all([scrapeLiveProms(), sampleContainers()]);
      const snap = readPromSummary(promRaw);
      const deltas = counterTracker.update(snap);
      const latStats = computeStats(windowLatencies);
      windowLatencies = [];
      const elapsedSec = Math.round((performance.now() - runStartMs) / 1000);
      timeSeries.push({
        sample: ++sampleIdx,
        elapsedSec,
        gw2Down,
        directMemMiB: snap.directMemMiB,
        containers,
        lagMax: snap.lagMax,
        watermarkInflight: snap.watermarkInflight,
        watermarkPaused: snap.watermarkPaused,
        watermarkCommitsDelta: deltas.watermarkCommits,
        watermarkCommitRecordsDelta: deltas.watermarkCommitRecords,
        bpDroppedDelta: deltas.bpDropped,
        eventLoopPendingMax: snap.eventLoopPendingMax,
        healthyWindowLatencyMs: latStats,
      });
    } catch {
      // ignore transient scrape errors
    } finally {
      sampling = false;
    }
  }, opts.sampleIntervalSec * 1000);

  // Schedule periodic reconnect waves & mid-run gw-2 graceful restart
  const reconnectIntervalSec = Math.max(20, Math.floor(opts.durationSec / 5));
  const gw2StopAtSec = Math.max(15, Math.floor(opts.durationSec * 0.45));
  let gw2RestartDone = opts.skipGwRestart;
  let gw2RestartPromise = null;
  let gw2ChaosReport = { skipped: opts.skipGwRestart };
  let nextReconnectWaveSec = reconnectIntervalSec;
  let reconnectWaveInFlight = false;

  const healthyPad = 'h'.repeat(Math.max(0, opts.payloadBytes - 24));
  const slowPad = 'S'.repeat(Math.max(0, opts.slowPayloadBytes - 24));
  const localSeqCounter = Array(opts.streams).fill(0);
  const periodMs = 1000 / opts.hz;
  const totalTicks = Math.round(opts.hz * opts.durationSec);
  const bucketMs = 20;
  const totalBuckets = Math.ceil((opts.durationSec * 1000) / bucketMs);

  // Build stream-to-bucket mapping inside each period
  const ticksPerSec = opts.hz;
  const startPerf = performance.now();

  for (let b = 0; b < totalBuckets; b++) {
    const due = startPerf + b * bucketMs;
    const wait = due - performance.now();
    if (wait >= 1) await sleep(wait);
    const elapsedSec = (performance.now() - startPerf) / 1000;

    // Trigger periodic cross-node reconnect wave (10% of healthy streams not on gw-2 during downtime)
    if (!reconnectWaveInFlight && elapsedSec >= nextReconnectWaveSec && elapsedSec < opts.durationSec - 12) {
      nextReconnectWaveSec += reconnectIntervalSec;
      reconnectWaveInFlight = true;
      const candidates = [...healthyStates.keys()].filter((idx) => {
        const sub = healthySubs.get(idx);
        return sub && !sub.migrating && !(gw2Down && sub.gwIdx === 1);
      });
      const pickCount = Math.max(1, Math.min(20, Math.round(candidates.length * 0.15)));
      const picked = candidates.slice(0, pickCount);
      Promise.allSettled(
        picked.map((idx) => {
          const cur = healthySubs.get(idx);
          let nextGw = (cur.gwIdx + 1) % GATEWAYS.length;
          if (gw2Down && nextGw === 1) nextGw = 2;
          const st = healthyStates.get(idx);
          return subscribeHealthy(idx, nextGw, st.contiguousServerSeq > 0 ? st.contiguousServerSeq : 0, 'wave');
        })
      ).finally(() => { reconnectWaveInFlight = false; });
    }

    // Trigger mid-run graceful stop + restart of gateway-2
    if (!gw2RestartDone && !gw2RestartPromise && elapsedSec >= gw2StopAtSec) {
      gw2RestartDone = true;
      gw2RestartPromise = (async () => {
        const gw2Info = initialStats.find((s) => s.instanceId === 'gw-2');
        const gw2ClaimedTopic = gw2Info?.claimedTopic || null;
        const gw2SubCountBefore = [...healthySubs.values()].filter((s) => s.gwIdx === 1).length;
        t0_gw2Fault = performance.now();
        const wallIssuedAt = Date.now();
        gw2Down = true;

        const slotReleaseP = opts.busMode === 'kafka'
          ? pollSlotReleased(gw2ClaimedTopic, wallIssuedAt, 30000)
          : Promise.resolve(-1);
        await composeExec(['stop', 'gateway-2']);
        const slotReleaseMs = await slotReleaseP;

        // Also ensure any gw-2 subscribers that didn't trigger onClose migrate cleanly
        const remaining = [...healthySubs.entries()].filter(([, s]) => s.gwIdx === 1 && !s.migrating);
        await Promise.allSettled(remaining.map(([idx]) => migrateFromGw2(idx, t0_gw2Fault)));

        await sleep(3000);
        const startIssuedAt = Date.now();
        await composeExec(['start', 'gateway-2']);
        await waitClusterReady(opts.busMode, 90000);
        const recoveryMs = Date.now() - startIssuedAt;
        gw2Down = false;

        // Allow restarted gw-2 2s to drain any tail frames left in its instance topic,
        // then heal streams with any contiguous gap while still well inside Redis RingBuffer window.
        await sleep(2000);
        const gapStreams = [...healthyStates.entries()]
          .filter(([, st]) => st.contiguousLocalSeq < st.maxLocalSeq)
          .map(([idx]) => idx);
        if (gapStreams.length > 0) {
          await Promise.allSettled(
            gapStreams.map((idx) => {
              const st = healthyStates.get(idx);
              const cur = healthySubs.get(idx);
              const targetGw = cur ? cur.gwIdx : st.initialSubGwIdx;
              return subscribeHealthy(idx, targetGw, st.contiguousServerSeq > 0 ? st.contiguousServerSeq : 0, 'post-recovery-heal');
            })
          );
        }

        gw2ChaosReport = {
          skipped: false,
          gw2ClaimedTopic,
          subscribersOnGw2Before: gw2SubCountBefore,
          reconnectFramesReceived: gw2ReconnectFrames.size,
          migrationLatencyMs: computeStats(gw2MigrationLatenciesMs),
          slotReleaseMs,
          restartRecoveryMs: recoveryMs,
        };
      })().catch((err) => {
        gw2Down = false;
        gw2ChaosReport = { skipped: false, error: err.message };
      });
    }

    // Emit streams whose phase offset falls in this bucket
    const bucketStartOffset = b * bucketMs;
    const bucketEndOffset = bucketStartOffset + bucketMs;
    const tMin = Math.floor(bucketStartOffset / periodMs);
    const tMax = Math.floor(bucketEndOffset / periodMs);
    for (let t = tMin; t <= tMax && t < totalTicks; t++) {
      const tickBase = t * periodMs;
      for (let s = 0; s < opts.streams; s++) {
        const sDue = tickBase + ((s + 0.5) / opts.streams) * periodMs;
        if (sDue < bucketStartOffset || sDue >= bucketEndOffset) continue;
        const seq = localSeqCounter[s]++;
        const isSlow = s < slowCount;
        if (isSlow) {
          const slow = slowSubs[s];
          const p = getPublisher(slow.pubGwIdx, s);
          if (p) {
            try {
              p.send({ frameType: 'data', id: `${runId}-sm-${s}-${seq}`, channel: channels[s], payload: { s, seq, pad: slowPad } });
            } catch { /* ignore transient send errors on slow path */ }
          }
        } else {
          const st = healthyStates.get(s);
          const p = getPublisher(st.pubGwIdx, s);
          if (!p) { localSeqCounter[s]--; continue; }
          const msgId = `${runId}-m-${s}-${seq}`;
          try {
            p.send({ frameType: 'data', id: msgId, channel: channels[s], payload: { s, seq, text: healthyPad } });
            st.sentLocalSeqs.add(seq);
            sentTimes.set(msgId, performance.now());
          } catch {
            // Roll back localSeq so contiguousLocalSeq tracks only sent frames
            localSeqCounter[s]--;
          }
        }
      }
    }
  }

  // Wait for gw-2 restart task if still finishing
  if (gw2RestartPromise) await gw2RestartPromise;

  // Drain remaining in-flight healthy messages
  const drainDeadline = Date.now() + 20000;
  while (Date.now() < drainDeadline) {
    let missingNow = 0;
    for (const st of healthyStates.values()) {
      missingNow += st.sentLocalSeqs.size - st.seenLocalSeqs.size;
    }
    if (missingNow <= 0) break;
    await sleep(100);
  }

  // Final catchup sweep for any healthy stream that still has missing messages (e.g. from reconnect window)
  const missingStreams = [];
  for (const [s, st] of healthyStates.entries()) {
    if (st.seenLocalSeqs.size < st.sentLocalSeqs.size) missingStreams.push(s);
  }
  if (missingStreams.length > 0) {
    await Promise.allSettled(
      missingStreams.map((s) => {
        const st = healthyStates.get(s);
        const replayCursor = st.contiguousServerSeq > 0 ? st.contiguousServerSeq : 0;
        return subscribeHealthy(s, st.initialSubGwIdx === 1 && gw2Down ? 2 : st.initialSubGwIdx, replayCursor, 'final-reconcile');
      })
    );
    await sleep(1500);
  }

  clearInterval(sampleTimer);
  const promPeak = readPromSummary(await scrapeLiveProms());
  counterTracker.update(promPeak);
  const counterTotals = counterTracker.getTotals();

  // Destroy slow clients and verify direct memory drops back down
  slowSubs.forEach((s) => s.client.destroy());
  await sleep(2500);
  const promAfterRelease = readPromSummary(await scrapeLiveProms());
  clearInterval(heartbeatTimer);

  // Close main chaos sockets before dedicated cold archive fallback verification
  for (const list of publishersByGw) list.forEach((p) => p.close());
  for (const entry of healthySubs.values()) { entry.closing = true; entry.ws.close(); }

  // Dedicated cold archive fallback verification at end of sustained run
  let coldFallback = { skipped: true };
  if (opts.busMode === 'kafka') {
    try {
      coldFallback = await runColdArchiveFallbackCheck(runId, token, userId, deviceId);
    } catch (err) {
      coldFallback = { passed: false, error: err?.message || String(err) };
    }
  }

  // Aggregate per-stream reconciliation across ALL healthy streams
  let totalSent = 0;
  let totalReceived = 0;
  let totalOverlapDup = 0;
  let totalUnexpectedDup = 0;
  let totalReorderedLocal = 0;
  let totalReorderedServer = 0;
  let totalSeqGaps = 0;
  let totalWrong = 0;
  for (const st of healthyStates.values()) {
    totalSent += st.sentLocalSeqs.size;
    totalReceived += st.seenLocalSeqs.size;
    totalOverlapDup += st.overlapDuplicates;
    totalUnexpectedDup += st.unexpectedDuplicates;
    totalReorderedLocal += st.reorderedLocalSeq;
    totalReorderedServer += st.reorderedServerSeq;
    totalWrong += st.wrong;
    for (const seq of st.sentLocalSeqs) {
      if (!st.seenLocalSeqs.has(seq)) totalSeqGaps++;
    }
  }

  // Compute direct memory slope across samples after slow clients are paused
  const directMemSlopeMiBPerMin = {};
  for (const gw of GATEWAYS) {
    const xs = [];
    const ys = [];
    for (const pt of timeSeries) {
      if (pt.directMemMiB[gw.id] !== null && pt.directMemMiB[gw.id] !== undefined) {
        xs.push(pt.elapsedSec / 60);
        ys.push(pt.directMemMiB[gw.id]);
      }
    }
    directMemSlopeMiBPerMin[gw.id] = estimateLinearSlope(xs, ys);
  }

  const bpDroppedTotal = counterTotals.bpDropped;
  const result = {
    runId,
    tag: opts.tag,
    timestamp: new Date().toISOString(),
    config: { ...opts, slowClients: slowCount, healthyClients: healthyCount },
    keepalive: { heartbeatsSent, unexpectedHealthyCloses, reconnectErrors },
    reconciliation: {
      healthySent: totalSent,
      healthyReceived: totalReceived,
      missing: totalSent - totalReceived,
      seqGaps: totalSeqGaps,
      overlapDuplicatesDeduped: totalOverlapDup,
      unexpectedDuplicates: totalUnexpectedDup,
      reorderedLocalSeq: totalReorderedLocal,
      reorderedServerSeq: totalReorderedServer,
      wrong: totalWrong,
    },
    healthyLatencyMs: computeStats(allHealthyLatencies),
    reconnectWaves: {
      completedReconnections: waveReconnectCount,
      failedReconnections: waveReconnectFailures,
      catchupLatencyMs: computeStats(waveCatchupLatenciesMs),
    },
    gw2GracefulRestart: { ...gw2ChaosReport, migrationFailures: gw2MigrationFailures },
    coldArchiveFallback: coldFallback,
    backpressure: {
      slowClients: slowCount,
      droppedDelta: bpDroppedTotal,
    },
    directMemoryMiB: {
      baseline: baselineDirectMem,
      beforeSlowRelease: promPeak.directMemMiB,
      afterSlowRelease: promAfterRelease.directMemMiB,
      slopeMiBPerMin: directMemSlopeMiBPerMin,
    },
    watermarkDelta: {
      commits: counterTotals.watermarkCommits,
      commitRecords: counterTotals.watermarkCommitRecords,
      inflightEnd: promAfterRelease.watermarkInflight,
      pausedPartitionsEnd: promAfterRelease.watermarkPaused,
    },
    timeSeries,
  };

  mkdirSync(RESULTS_DIR, { recursive: true });
  const outPath = resolve(RESULTS_DIR, `sustained-chaos-${runId}.json`);
  writeFileSync(outPath, JSON.stringify(result, null, 2) + '\n', 'utf8');
  console.log(`Saved: ${outPath}`);
  console.log(JSON.stringify({
    runId,
    durationSec: opts.durationSec,
    streams: opts.streams,
    slowClients: slowCount,
    healthyMissing: result.reconciliation.missing,
    unexpectedDup: totalUnexpectedDup,
    reorderedServer: totalReorderedServer,
    healthyP50: result.healthyLatencyMs.p50,
    healthyP99: result.healthyLatencyMs.p99,
    bpDropped: bpDroppedTotal,
    waveReconnects: waveReconnectCount,
    gw2ReconnectFrames: gw2ChaosReport.reconnectFramesReceived,
    gw2SlotReleaseMs: gw2ChaosReport.slotReleaseMs,
    gw2RecoveryMs: gw2ChaosReport.restartRecoveryMs,
    directMemBaseline: baselineDirectMem,
    directMemAfterRelease: promAfterRelease.directMemMiB,
    coldFallbackPassed: coldFallback.passed ?? 'skipped',
  }));

  if (
    result.reconciliation.missing > 0 ||
    totalUnexpectedDup > 0 ||
    totalWrong > 0 ||
    (coldFallback.passed === false)
  ) {
    process.exitCode = 1;
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
