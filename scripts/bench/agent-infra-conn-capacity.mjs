#!/usr/bin/env node
/**
 * Single-Node High-Concurrency WebSocket Connection Capacity Benchmark for RelayGate.
 *
 * Measures objective Netty gateway capacity on a fixed single-node container (e.g. 2C / 1GiB / G1GC):
 *  - Gradual batched ramp-up of N real RFC-6455 WebSocket connections (JWT auth + real SUBSCRIBE -> SUBSCRIBED ACK)
 *  - Staggered 25s heartbeat pings across all N connections (well inside 35s * 2 idle timeout)
 *  - Concurrent active streaming traffic (M dedicated sessions @ 10 Hz) during the steady-state hold window
 *  - Periodic telemetry: activeConnections, activeChannels, JVM Heap, Netty Pooled Direct Memory,
 *    JVM Direct Buffer, EventLoop pending tasks, container CPU/RSS, active stream E2E P50/P95/P99
 *  - Teardown verification: disconnect all N clients, wait for cleanup, confirm 0 leaked connections/channels
 *    and memory stabilization.
 */
import crypto from 'node:crypto';
import net from 'node:net';
import { execFile } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { performance } from 'node:perf_hooks';
import { promisify } from 'node:util';
import { computeStats, metricSum, scrapePrometheus, sleep } from './common.mjs';

const execFileAsync = promisify(execFile);
const ROOT_DIR = resolve(dirname(fileURLToPath(import.meta.url)), '../..');
const RESULTS_DIR = resolve(ROOT_DIR, 'scripts/results/agent-infra');
const PROJECT = process.env.RG_COMPOSE_PROJECT || 'rg-ai';
const COMPOSE_FILE = resolve(ROOT_DIR, process.env.RG_COMPOSE_FILE || 'deploy/docker-compose.agent-infra.yml');

function parseArgs() {
  const opts = {
    tag: 'conn-cap',
    target: 5000,
    idleSessions: 250,
    activeStreams: 50,
    hz: 10,
    payloadBytes: 256,
    holdSec: 60,
    heartbeatSec: 25,
    batchSize: 200,
    batchDelayMs: 120,
    sampleSec: 5,
    host: process.env.RG_GW_HOST || '127.0.0.1',
    wsPort: Number(process.env.RG_GW_WS_PORT || 18090),
    httpUrl: process.env.RG_GW_HTTP || 'http://127.0.0.1:18080',
    controlUrl: process.env.RG_CONTROL_URL || 'http://127.0.0.1:18081',
    service: process.env.RG_GW_SERVICE || 'gateway-1',
    skipDockerStats: process.env.RG_SKIP_DOCKER_STATS === '1',
  };
  const argv = process.argv.slice(2);
  for (let i = 0; i < argv.length; i += 2) {
    const k = argv[i];
    const v = argv[i + 1];
    switch (k) {
      case '--tag': opts.tag = v; break;
      case '--target': opts.target = Number(v); break;
      case '--idle-sessions': opts.idleSessions = Number(v); break;
      case '--active-streams': opts.activeStreams = Number(v); break;
      case '--hz': opts.hz = Number(v); break;
      case '--payload-bytes': opts.payloadBytes = Number(v); break;
      case '--hold-sec': opts.holdSec = Number(v); break;
      case '--heartbeat-sec': opts.heartbeatSec = Number(v); break;
      case '--batch-size': opts.batchSize = Number(v); break;
      case '--batch-delay-ms': opts.batchDelayMs = Number(v); break;
      case '--sample-sec': opts.sampleSec = Number(v); break;
      case '--host': opts.host = v; break;
      case '--ws-port': opts.wsPort = Number(v); break;
      case '--http-url': opts.httpUrl = v; break;
      case '--control-url': opts.controlUrl = v; break;
      case '--service': opts.service = v; break;
      case '--skip-docker-stats': opts.skipDockerStats = v === '1' || v === 'true'; break;
      default: throw new Error(`Unknown flag: ${k}`);
    }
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

async function getJson(url) {
  const res = await fetch(url);
  if (!res.ok) throw new Error(`GET ${url} failed: ${res.status}`);
  return res.json();
}

async function sampleGatewayContainer(service, skip) {
  if (skip) return null;
  try {
    const { stdout: idRaw } = await execFileAsync(
      'docker',
      ['compose', '-p', PROJECT, '-f', COMPOSE_FILE, 'ps', '-q', service],
      { cwd: ROOT_DIR, encoding: 'utf8' }
    );
    const id = idRaw.trim();
    if (!id) return null;
    const { stdout } = await execFileAsync(
      'docker',
      ['stats', '--no-stream', '--format', '{{json .}}', id],
      { encoding: 'utf8' }
    );
    const row = JSON.parse(stdout.trim());
    const cpuPct = parseFloat(String(row.CPUPerc || '0').replace('%', '')) || 0;
    const memRaw = String(row.MemUsage || '0MiB').split('/')[0].trim();
    const memMiB = memRaw.endsWith('GiB')
      ? parseFloat(memRaw) * 1024
      : memRaw.endsWith('KiB')
        ? parseFloat(memRaw) / 1024
        : parseFloat(memRaw) || 0;
    return { cpuPct: +cpuPct.toFixed(2), memMiB: +memMiB.toFixed(1) };
  } catch {
    return null;
  }
}

function encodeClientTextFrame(text) {
  const payload = Buffer.from(text, 'utf8');
  const len = payload.length;
  let header;
  if (len < 126) {
    header = Buffer.allocUnsafe(2);
    header[0] = 0x81;
    header[1] = 0x80 | len;
  } else if (len < 65536) {
    header = Buffer.allocUnsafe(4);
    header[0] = 0x81;
    header[1] = 0x80 | 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.allocUnsafe(10);
    header[0] = 0x81;
    header[1] = 0x80 | 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  const mask = crypto.randomBytes(4);
  const masked = Buffer.allocUnsafe(len);
  for (let i = 0; i < len; i++) masked[i] = payload[i] ^ mask[i & 3];
  return Buffer.concat([header, mask, masked]);
}

function connectRawWs(host, port, path, { onFrame, onClose, timeoutMs = 15000 } = {}) {
  return new Promise((resolvePromise, reject) => {
    const socket = net.connect({ host, port });
    socket.setNoDelay(true);
    let handshakeDone = false;
    let settled = false;
    let buf = Buffer.alloc(0);

    const timer = setTimeout(() => {
      if (!settled) {
        settled = true;
        socket.destroy();
        reject(new Error(`WS connect timeout (${timeoutMs}ms)`));
      }
    }, timeoutMs);

    socket.on('error', (err) => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        reject(err);
      }
    });

    socket.on('close', () => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        reject(new Error('WS closed before handshake'));
      }
      if (onClose) onClose();
    });

    socket.on('connect', () => {
      const key = crypto.randomBytes(16).toString('base64');
      socket.write(
        `GET ${path} HTTP/1.1\r\nHost: ${host}:${port}\r\nUpgrade: websocket\r\n` +
        `Connection: Upgrade\r\nSec-WebSocket-Key: ${key}\r\nSec-WebSocket-Version: 13\r\n\r\n`
      );
    });

    socket.on('data', (chunk) => {
      buf = buf.length === 0 ? chunk : Buffer.concat([buf, chunk]);
      if (!handshakeDone) {
        const idx = buf.indexOf('\r\n\r\n');
        if (idx < 0) return;
        const headerStr = buf.subarray(0, idx).toString('utf8');
        if (!headerStr.includes('101')) {
          settled = true;
          clearTimeout(timer);
          socket.destroy();
          return reject(new Error(`Handshake failed: ${headerStr.split('\r\n')[0]}`));
        }
        buf = buf.subarray(idx + 4);
        handshakeDone = true;
        settled = true;
        clearTimeout(timer);
        resolvePromise({
          isOpen: () => !socket.destroyed && socket.writable,
          sendRaw: (bufFrame) => {
            if (!socket.destroyed && socket.writable) socket.write(bufFrame);
          },
          send: (obj) => {
            if (!socket.destroyed && socket.writable) {
              socket.write(encodeClientTextFrame(JSON.stringify(obj)));
            }
          },
          close: () => {
            try { socket.end(); } catch { /* ignore */ }
          },
          destroy: () => {
            try { socket.destroy(); } catch { /* ignore */ }
          },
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
        if (opcode === 0x01 && onFrame) {
          try { onFrame(JSON.parse(payload.toString('utf8'))); } catch { /* ignore */ }
        } else if (opcode === 0x08) {
          socket.end();
        }
      }
    });
  });
}

async function readGatewaySnapshot(httpUrl, service, skipDockerStats) {
  const [stats, prom, container] = await Promise.all([
    getJson(`${httpUrl}/api/v1/stats`),
    scrapePrometheus(httpUrl),
    sampleGatewayContainer(service, skipDockerStats),
  ]);
  const heapUsedMiB = +(metricSum(prom, 'jvm_memory_used_bytes', 'area="heap"') / (1024 * 1024)).toFixed(2);
  const heapMaxMiB = +(metricSum(prom, 'jvm_memory_max_bytes', 'area="heap"') / (1024 * 1024)).toFixed(2);
  const nonHeapUsedMiB = +(metricSum(prom, 'jvm_memory_used_bytes', 'area="nonheap"') / (1024 * 1024)).toFixed(2);
  const nettyDirectMiB = +(metricSum(prom, 'relaygate_netty_direct_memory_bytes') / (1024 * 1024)).toFixed(2);
  const jvmDirectMiB = +(metricSum(prom, 'jvm_buffer_memory_used_bytes', 'id="direct"') / (1024 * 1024)).toFixed(2);
  const eventLoopPending = metricSum(prom, 'relaygate_netty_eventloop_pending_tasks');
  const liveThreads = metricSum(prom, 'jvm_threads_live_threads');
  const gcPauseCount = metricSum(prom, 'jvm_gc_pause_seconds_count');
  const gcPauseTotalMs = +(metricSum(prom, 'jvm_gc_pause_seconds_sum') * 1000).toFixed(2);
  const processCpuPct = +(metricSum(prom, 'process_cpu_usage') * 100).toFixed(2);
  const errorLogs = metricSum(prom, 'logback_events_total', 'level="error"');
  return {
    activeConnections: stats.activeConnections,
    activeChannels: stats.activeChannels,
    busMode: stats.busMode,
    outboundBackpressureDropped: stats.outboundBackpressureDropped,
    heapUsedMiB,
    heapMaxMiB,
    nonHeapUsedMiB,
    nettyDirectMiB,
    jvmDirectMiB,
    eventLoopPending,
    liveThreads,
    gcPauseCount,
    gcPauseTotalMs,
    processCpuPct,
    errorLogs,
    container,
  };
}

async function main() {
  const opts = parseArgs();
  mkdirSync(RESULTS_DIR, { recursive: true });
  const runId = `${opts.tag}-c${opts.target}-${Date.now().toString(36)}`;

  // Wait for gateway ready
  let baseline;
  for (let i = 0; i < 30; i++) {
    try {
      baseline = await readGatewaySnapshot(opts.httpUrl, opts.service, opts.skipDockerStats);
      break;
    } catch {
      await sleep(1000);
    }
  }
  if (!baseline) throw new Error(`Gateway ${opts.httpUrl} not ready`);

  const userId = `cap-user-${runId}`;
  const deviceId = `cap-dev-${runId}`;
  const { token } = await postJson(`${opts.controlUrl}/api/v1/auth/token`, { userId, role: 'client', deviceId });
  await postJson(`${opts.controlUrl}/api/v1/devices`, { deviceId, ownerUserId: userId, name: deviceId }, token);

  const idleSessionIds = Array.from({ length: opts.idleSessions }, (_, i) => `${runId}-idle-${i}`);
  const activeSessionIds = Array.from({ length: opts.activeStreams }, (_, i) => `${runId}-act-${i}`);
  const allSessionIds = [...idleSessionIds, ...activeSessionIds];
  for (let i = 0; i < allSessionIds.length; i += 30) {
    await Promise.all(
      allSessionIds.slice(i, i + 30).map((sid) =>
        postJson(`${opts.controlUrl}/api/v1/sessions`, { sessionId: sid, deviceId, ownerUserId: userId, title: sid }, token)
      )
    );
  }

  const idleChannels = idleSessionIds.map((s) => `session:${s}`);
  const activeChannels = activeSessionIds.map((s) => `session:${s}`);
  const wsPath = `/ws?token=${token}`;

  const idleTarget = Math.max(0, opts.target - opts.activeStreams - 2);
  const idleConns = [];
  const activeSubs = [];
  const publishers = [];
  let connectFailures = 0;
  let subscribeAcks = 0;
  let unexpectedCloses = 0;
  let pongsReceived = 0;
  let pingsSent = 0;
  let tearingDown = false;

  const activeSentTimes = new Map();
  const activeLatencies = [];
  let activeSent = 0;
  let activeReceived = 0;
  const activeSeen = new Set();
  let activeDuplicates = 0;

  // 1) Ramp up active stream subscribers + 2 publishers
  const rampStartMs = performance.now();
  for (let p = 0; p < 2; p++) {
    const pub = await connectRawWs(opts.host, opts.wsPort, wsPath, {
      onClose: () => { if (!tearingDown) unexpectedCloses++; },
    });
    publishers.push(pub);
  }
  for (let i = 0; i < opts.activeStreams; i++) {
    const ch = activeChannels[i];
    let ackRes;
    const ackP = new Promise((r) => (ackRes = r));
    const ws = await connectRawWs(opts.host, opts.wsPort, wsPath, {
      onFrame: (f) => {
        if (f.frameType === 'subscribed' && f.channel === ch) {
          subscribeAcks++;
          ackRes();
        } else if (f.frameType === 'pong') {
          pongsReceived++;
        } else if (f.frameType === 'data' && f.channel === ch && f.id) {
          if (activeSeen.has(f.id)) {
            activeDuplicates++;
            return;
          }
          activeSeen.add(f.id);
          activeReceived++;
          const t0 = activeSentTimes.get(f.id);
          if (t0 !== undefined) {
            activeLatencies.push(performance.now() - t0);
            activeSentTimes.delete(f.id);
          }
        }
      },
      onClose: () => { if (!tearingDown) unexpectedCloses++; },
    });
    ws.send({ frameType: 'subscribe', channel: ch });
    await ackP;
    activeSubs.push(ws);
  }

  // 2) Pre-encode subscribe frames per idle channel so client RAM stays tiny
  const subscribeFrames = idleChannels.map((ch) =>
    encodeClientTextFrame(JSON.stringify({ frameType: 'subscribe', channel: ch }))
  );

  // Ramp up idle connections in batches
  let batchConnectLatencies = [];
  for (let offset = 0; offset < idleTarget; offset += opts.batchSize) {
    const count = Math.min(opts.batchSize, idleTarget - offset);
    const batchStart = performance.now();
    const results = await Promise.allSettled(
      Array.from({ length: count }, (_, j) => {
        const idx = offset + j;
        const chIdx = idx % idleChannels.length;
        const ch = idleChannels[chIdx];
        return new Promise((resolveConn, rejectConn) => {
          let acked = false;
          const ackTimer = setTimeout(() => {
            if (!acked) rejectConn(new Error(`subscribe ACK timeout for ${ch}`));
          }, 15000);
          connectRawWs(opts.host, opts.wsPort, wsPath, {
            onFrame: (f) => {
              if (!acked && f.frameType === 'subscribed' && f.channel === ch) {
                acked = true;
                clearTimeout(ackTimer);
                subscribeAcks++;
                resolveConn(connRef);
              } else if (f.frameType === 'pong') {
                pongsReceived++;
              }
            },
            onClose: () => {
              if (!acked) {
                clearTimeout(ackTimer);
                rejectConn(new Error('closed before subscribed ACK'));
              } else if (!tearingDown) {
                unexpectedCloses++;
              }
            },
          })
            .then((ws) => {
              connRef = ws;
              // Re-encode with fresh mask per send to comply strictly with RFC-6455
              ws.send({ frameType: 'subscribe', channel: ch });
            })
            .catch((err) => {
              clearTimeout(ackTimer);
              rejectConn(err);
            });
          let connRef;
        });
      })
    );
    batchConnectLatencies.push(performance.now() - batchStart);
    for (const r of results) {
      if (r.status === 'fulfilled') idleConns.push(r.value);
      else connectFailures++;
    }
    if (opts.batchDelayMs > 0) await sleep(opts.batchDelayMs);
  }
  const rampDurationSec = +((performance.now() - rampStartMs) / 1000).toFixed(2);
  const allConns = [...publishers, ...activeSubs, ...idleConns];

  // Wait 2s for post-ramp settle, then snapshot
  await sleep(2000);
  const postRampSnap = await readGatewaySnapshot(opts.httpUrl, opts.service, opts.skipDockerStats);

  // 3) Staggered heartbeat wheel (slices all connections across heartbeatSec * 10 ticks of 100ms)
  const hbSlots = Math.max(10, Math.round(opts.heartbeatSec * 10));
  let hbCursor = 0;
  const hbTimer = setInterval(() => {
    const slot = hbCursor++ % hbSlots;
    const pingObj = { frameType: 'ping', ts: Date.now() };
    const encoded = encodeClientTextFrame(JSON.stringify(pingObj));
    for (let i = slot; i < allConns.length; i += hbSlots) {
      const c = allConns[i];
      if (c.isOpen()) {
        c.sendRaw(encoded);
        pingsSent++;
      }
    }
  }, 100);

  // 4) Periodic telemetry sampling during steady-state hold
  const timeSeries = [];
  const holdStartMs = performance.now();
  let sampling = false;
  const sampleTimer = setInterval(async () => {
    if (sampling) return;
    sampling = true;
    try {
      const snap = await readGatewaySnapshot(opts.httpUrl, opts.service, opts.skipDockerStats);
      timeSeries.push({
        elapsedSec: Math.round((performance.now() - holdStartMs) / 1000),
        ...snap,
      });
    } catch { /* ignore transient scrape error */ }
    finally { sampling = false; }
  }, opts.sampleSec * 1000);

  // 5) Active streaming load during holdSec
  const pad = 'a'.repeat(Math.max(0, opts.payloadBytes - 24));
  const periodMs = 1000 / opts.hz;
  const totalTicks = Math.round(opts.holdSec * opts.hz);
  const sendStartPerf = performance.now();
  for (let t = 0; t < totalTicks; t++) {
    const due = sendStartPerf + t * periodMs;
    const wait = due - performance.now();
    if (wait >= 1) await sleep(wait);
    for (let s = 0; s < opts.activeStreams; s++) {
      const pub = publishers[s % publishers.length];
      const msgId = `${runId}-a-${s}-${t}`;
      activeSentTimes.set(msgId, performance.now());
      pub.send({ frameType: 'data', id: msgId, channel: activeChannels[s], payload: { s, t, pad } });
      activeSent++;
    }
  }

  // Wait up to 5s for active messages to drain
  const drainDeadline = Date.now() + 5000;
  while (activeReceived < activeSent && Date.now() < drainDeadline) {
    await sleep(50);
  }
  const steadyEndSnap = await readGatewaySnapshot(opts.httpUrl, opts.service, opts.skipDockerStats);

  clearInterval(hbTimer);
  clearInterval(sampleTimer);

  // 6) Teardown all connections and verify 0 leaked connections/channels
  tearingDown = true;
  for (let i = 0; i < allConns.length; i += 500) {
    for (let j = i; j < Math.min(allConns.length, i + 500); j++) {
      allConns[j].destroy();
    }
    await sleep(50);
  }
  await sleep(5000);
  const postTeardownSnap = await readGatewaySnapshot(opts.httpUrl, opts.service, opts.skipDockerStats);

  const activeEstablished = allConns.length;
  const peakHeapMiB = Math.max(postRampSnap.heapUsedMiB, steadyEndSnap.heapUsedMiB, ...timeSeries.map((s) => s.heapUsedMiB));
  const peakDirectMiB = Math.max(postRampSnap.nettyDirectMiB, steadyEndSnap.nettyDirectMiB, ...timeSeries.map((s) => s.nettyDirectMiB));
  const peakRssMiB = Math.max(
    postRampSnap.container?.memMiB || 0,
    steadyEndSnap.container?.memMiB || 0,
    ...timeSeries.map((s) => s.container?.memMiB || 0)
  );
  const steadyCpus = timeSeries.map((s) => s.container?.cpuPct).filter((v) => typeof v === 'number');
  const avgSteadyCpuPct = steadyCpus.length ? +(steadyCpus.reduce((a, b) => a + b, 0) / steadyCpus.length).toFixed(2) : null;
  const peakSteadyCpuPct = steadyCpus.length ? +Math.max(...steadyCpus).toFixed(2) : null;
  const heapDeltaKiBPerConn = activeEstablished > 0
    ? +(((steadyEndSnap.heapUsedMiB - baseline.heapUsedMiB) * 1024) / activeEstablished).toFixed(2)
    : 0;
  const rssDeltaKiBPerConn = (activeEstablished > 0 && steadyEndSnap.container && baseline.container)
    ? +(((steadyEndSnap.container.memMiB - baseline.container.memMiB) * 1024) / activeEstablished).toFixed(2)
    : null;
  const gcPauseDeltaMs = +(steadyEndSnap.gcPauseTotalMs - postRampSnap.gcPauseTotalMs).toFixed(2);
  const gcCountDelta = steadyEndSnap.gcPauseCount - postRampSnap.gcPauseCount;

  const result = {
    runId,
    timestamp: new Date().toISOString(),
    config: opts,
    ramp: {
      targetConnections: opts.target,
      establishedConnections: activeEstablished,
      subscribeAcks,
      connectFailures,
      rampDurationSec,
      connectRatePerSec: +(activeEstablished / Math.max(0.01, rampDurationSec)).toFixed(1),
    },
    keepalive: {
      pingsSent,
      pongsReceived,
      unexpectedCloses,
    },
    activeStreams: {
      streams: opts.activeStreams,
      plannedRateMsgPerSec: opts.activeStreams * opts.hz,
      sent: activeSent,
      received: activeReceived,
      missing: activeSent - activeReceived,
      duplicates: activeDuplicates,
      latencyMs: computeStats(activeLatencies),
    },
    memoryAndCpu: {
      baselineHeapMiB: baseline.heapUsedMiB,
      steadyEndHeapMiB: steadyEndSnap.heapUsedMiB,
      peakHeapMiB,
      heapDeltaKiBPerConn,
      baselineRssMiB: baseline.container?.memMiB ?? null,
      steadyEndRssMiB: steadyEndSnap.container?.memMiB ?? null,
      peakRssMiB: peakRssMiB || null,
      rssDeltaKiBPerConn,
      baselineNettyDirectMiB: baseline.nettyDirectMiB,
      steadyEndNettyDirectMiB: steadyEndSnap.nettyDirectMiB,
      peakNettyDirectMiB: peakDirectMiB,
      avgSteadyContainerCpuPct: avgSteadyCpuPct,
      peakSteadyContainerCpuPct: peakSteadyCpuPct,
      steadyGcPauseCount: gcCountDelta,
      steadyGcPauseTotalMs: gcPauseDeltaMs,
      errorLogsEnd: steadyEndSnap.errorLogs,
    },
    teardown: {
      activeConnectionsAfterTeardown: postTeardownSnap.activeConnections,
      activeChannelsAfterTeardown: postTeardownSnap.activeChannels,
      heapMiBAfterTeardown: postTeardownSnap.heapUsedMiB,
      nettyDirectMiBAfterTeardown: postTeardownSnap.nettyDirectMiB,
      rssMiBAfterTeardown: postTeardownSnap.container?.memMiB ?? null,
    },
    snapshots: {
      baseline,
      postRamp: postRampSnap,
      steadyEnd: steadyEndSnap,
      postTeardown: postTeardownSnap,
    },
    timeSeries,
  };

  const outPath = resolve(RESULTS_DIR, `conn-capacity-${runId}.json`);
  writeFileSync(outPath, JSON.stringify(result, null, 2));
  console.log(`Saved: ${outPath}`);
  console.log(JSON.stringify({
    runId,
    established: activeEstablished,
    connectFailures,
    rampSec: rampDurationSec,
    unexpectedCloses,
    pingsSent,
    pongsReceived,
    activeMissing: activeSent - activeReceived,
    activeP50Ms: result.activeStreams.latencyMs.p50,
    activeP95Ms: result.activeStreams.latencyMs.p95,
    activeP99Ms: result.activeStreams.latencyMs.p99,
    heapDeltaKiBPerConn,
    rssDeltaKiBPerConn,
    peakHeapMiB,
    peakNettyDirectMiB: peakDirectMiB,
    peakRssMiB,
    avgSteadyCpuPct,
    teardownConns: postTeardownSnap.activeConnections,
    teardownChannels: postTeardownSnap.activeChannels,
    errorLogs: steadyEndSnap.errorLogs,
  }));
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
