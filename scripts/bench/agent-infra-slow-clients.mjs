#!/usr/bin/env node
/**
 * Phase 3: Slow-client ratio isolation test (0%, 5%, 10% stopped-read clients) under fixed load.
 * Measures healthy session P50/P95/P99, backpressure drops, Netty Direct Memory trend, and recovery time.
 */
import net from 'node:net';
import crypto from 'node:crypto';
import { mkdirSync, writeFileSync } from 'node:fs';
import { resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { performance } from 'node:perf_hooks';
import { computeStats, connectWs, metricVal, scrapePrometheus, sleep } from './common.mjs';

const ROOT_DIR = resolve(dirname(fileURLToPath(import.meta.url)), '../..');
const RESULTS_DIR = resolve(ROOT_DIR, 'scripts/results/agent-infra');
const CONTROL_URL = process.env.RG_CONTROL_URL || 'http://127.0.0.1:18081';
const GATEWAYS = [
  { id: 'gw-1', http: 'http://127.0.0.1:18080', ws: 'ws://127.0.0.1:18090/ws', host: '127.0.0.1', wsPort: 18090 },
  { id: 'gw-2', http: 'http://127.0.0.1:18082', ws: 'ws://127.0.0.1:18092/ws', host: '127.0.0.1', wsPort: 18092 },
  { id: 'gw-3', http: 'http://127.0.0.1:18083', ws: 'ws://127.0.0.1:18093/ws', host: '127.0.0.1', wsPort: 18093 },
];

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
          send: (obj) => socket.write(encodeClientTextFrame(JSON.stringify(obj))),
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
          try { onFrame(JSON.parse(payload.toString('utf8'))); } catch {}
        }
      }
    });
  });
}

async function postJson(url, body, token) {
  const headers = { 'Content-Type': 'application/json' };
  if (token) headers.Authorization = `Bearer ${token}`;
  const res = await fetch(url, { method: 'POST', headers, body: JSON.stringify(body) });
  if (!res.ok) throw new Error(`POST ${url} -> ${res.status}`);
  return res.json();
}

async function sampleDirectMem() {
  const maps = await Promise.all(GATEWAYS.map((g) => scrapePrometheus(g.http)));
  return {
    ts: Date.now(),
    bpDroppedSum: maps.reduce((s, m) => s + metricVal(m, 'relaygate_outbound_backpressure_dropped'), 0),
    nettyDirectMiBMax: +Math.max(...maps.map((m) => metricVal(m, 'relaygate_netty_direct_memory_bytes') / (1024 * 1024))).toFixed(2),
    eventLoopPendingMax: Math.max(...maps.map((m) => metricVal(m, 'relaygate_netty_eventloop_pending_tasks'))),
  };
}

async function runRatio(ratioPct, totalSessions = 60, seconds = 20, hz = 10) {
  const slowCount = Math.round((totalSessions * ratioPct) / 100);
  const runId = `sc-${ratioPct}p-${Date.now().toString(36)}`;
  const userId = `u-${runId}`;
  const deviceId = `d-${runId}`;
  const { token } = await postJson(`${CONTROL_URL}/api/v1/auth/token`, { userId, role: 'client', deviceId });
  await postJson(`${CONTROL_URL}/api/v1/devices`, { deviceId, ownerUserId: userId, name: deviceId }, token);
  const sessionIds = Array.from({ length: totalSessions }, (_, i) => `${runId}-${i}`);
  for (let i = 0; i < sessionIds.length; i += 20) {
    await Promise.all(sessionIds.slice(i, i + 20).map((sid) =>
      postJson(`${CONTROL_URL}/api/v1/sessions`, { sessionId: sid, deviceId, ownerUserId: userId, title: sid }, token)
    ));
  }
  const channels = sessionIds.map((s) => `session:${s}`);

  const publishers = await Promise.all(GATEWAYS.map((g) => connectWs(`${g.ws}?token=${token}`)));
  const healthySubs = [];
  const slowSubs = [];
  const healthySentAt = new Map();
  const healthyLatencies = [];
  const healthySeen = new Set();
  const slowLastSeq = Array(slowCount).fill(0);
  const slowWarm = new Set();
  const slowExpected = Array(slowCount).fill(0);

  // First `slowCount` sessions are slow TCP-paused consumers (all on gw-2 to stress single node isolation)
  for (let i = 0; i < slowCount; i++) {
    const ch = channels[i];
    let subAck;
    const ackPromise = new Promise((r) => (subAck = r));
    const client = await connectRawTcpWs(GATEWAYS[1].host, GATEWAYS[1].wsPort, `/ws?token=${token}`, (f) => {
      if (f.frameType === 'subscribed' && f.channel === ch) subAck();
      if (f.frameType === 'data' && f.channel === ch) {
        if (typeof f.seq === 'number' && f.seq > slowLastSeq[i]) slowLastSeq[i] = f.seq;
        if (f.id === `${runId}-warm-${i}`) slowWarm.add(i);
      }
    });
    client.send({ frameType: 'subscribe', channel: ch });
    await ackPromise;
    slowSubs.push({ i, ch, client });
  }

  for (let i = slowCount; i < totalSessions; i++) {
    const ch = channels[i];
    const subGw = GATEWAYS[(i + 1) % GATEWAYS.length];
    const sub = await connectWs(`${subGw.ws}?token=${token}`, {
      onFrame: (f) => {
        if (f.frameType === 'data' && f.channel === ch && healthySentAt.has(f.id) && !healthySeen.has(f.id)) {
          healthySeen.add(f.id);
          healthyLatencies.push(performance.now() - healthySentAt.get(f.id));
        }
      },
    });
    const ack = sub.waitFrame((f) => f.frameType === 'subscribed' && f.channel === ch, 10000);
    sub.send({ frameType: 'subscribe', channel: ch });
    await ack;
    healthySubs.push({ i, ch, sub });
  }

  // Warmup slow consumers so they establish baseline seq before pausing TCP reads
  for (let i = 0; i < slowCount; i++) {
    publishers[0].send({ frameType: 'data', id: `${runId}-warm-${i}`, channel: channels[i], payload: { w: 1 } });
  }
  const warmDeadline = Date.now() + 10000;
  while (slowWarm.size < slowCount && Date.now() < warmDeadline) await sleep(20);
  const beforeSnap = await sampleDirectMem();

  // Pause reads on slow consumers (forces kernel zero window & Netty write buffer high-water mark)
  slowSubs.forEach(({ client }) => client.pauseReads());

  const smallPad = 'a'.repeat(220);
  const heavyPad = 'Z'.repeat(32 * 1024); // Heavy 32KB frames for slow consumers to actually trigger backpressure
  const totalHealthyMsgs = (totalSessions - slowCount) * hz * seconds;
  const totalMsgs = totalSessions * hz * seconds;
  const rate = totalSessions * hz;
  const memSamples = [beforeSnap];
  const pollTimer = setInterval(async () => {
    try { memSamples.push(await sampleDirectMem()); } catch {}
  }, 1500);

  const start = performance.now();
  for (let idx = 0; idx < totalMsgs; idx++) {
    const due = start + (idx * 1000) / rate;
    const wait = due - performance.now();
    if (wait >= 1) await sleep(wait);
    const sIdx = idx % totalSessions;
    const isSlow = sIdx < slowCount;
    const pubGw = isSlow ? 0 : sIdx % GATEWAYS.length;
    const msgId = `${runId}-m-${idx}`;
    if (!isSlow) {
      healthySentAt.set(msgId, performance.now());
    } else {
      slowExpected[sIdx]++;
    }
    publishers[pubGw].send({
      frameType: 'data',
      id: msgId,
      channel: channels[sIdx],
      payload: isSlow ? { idx, pad: heavyPad } : { idx, text: smallPad },
    });
  }
  const drainDeadline = Date.now() + 15000;
  while (healthySeen.size < totalHealthyMsgs && Date.now() < drainDeadline) await sleep(30);
  clearInterval(pollTimer);
  await sleep(1000);
  const peakSnap = await sampleDirectMem();
  memSamples.push(peakSnap);

  // Destroy stalled slow sockets & measure recovery catchup time on gw-3
  slowSubs.forEach(({ client }) => client.destroy());
  await sleep(1000);
  const recoveryLatenciesMs = [];
  let recoveryMissing = 0;
  let recoveryUnordered = 0;
  for (const { i, ch } of slowSubs) {
    const seen = new Set();
    let prevSeq = -1;
    const t0 = performance.now();
    const rec = await connectWs(`${GATEWAYS[2].ws}?token=${token}`, {
      onFrame: (f) => {
        if (f.frameType === 'data' && f.channel === ch) {
          seen.add(f.id);
          if (f.seq <= prevSeq) recoveryUnordered++;
          prevSeq = f.seq;
        }
      },
    });
    const caughtUp = rec.waitFrame((f) => f.frameType === 'caught_up' && f.channel === ch, 15000, `caught_up ${ch}`);
    rec.send({ frameType: 'subscribe', channel: ch, lastSeq: slowLastSeq[i] });
    await caughtUp;
    recoveryLatenciesMs.push(performance.now() - t0);
    if (seen.size < slowExpected[i]) recoveryMissing += slowExpected[i] - seen.size;
    rec.close();
  }
  const afterSnap = await sampleDirectMem();

  publishers.forEach((p) => p.close());
  healthySubs.forEach(({ sub }) => sub.close());

  return {
    ratioPct,
    totalSessions,
    slowClients: slowCount,
    healthyClients: totalSessions - slowCount,
    healthyExpected: totalHealthyMsgs,
    healthyReceived: healthySeen.size,
    healthyMissing: totalHealthyMsgs - healthySeen.size,
    healthyLatencyMs: computeStats(healthyLatencies),
    backpressureDroppedDelta: peakSnap.bpDroppedSum - beforeSnap.bpDroppedSum,
    nettyDirectMiBBefore: beforeSnap.nettyDirectMiBMax,
    nettyDirectMiBPeak: Math.max(...memSamples.map((x) => x.nettyDirectMiBMax)),
    nettyDirectMiBAfter: afterSnap.nettyDirectMiBMax,
    eventLoopPendingMax: Math.max(...memSamples.map((x) => x.eventLoopPendingMax)),
    recovery: {
      clients: slowCount,
      missing: recoveryMissing,
      unordered: recoveryUnordered,
      catchupMs: computeStats(recoveryLatenciesMs),
    },
  };
}

async function main() {
  const results = [];
  for (const pct of [0, 5, 10]) {
    console.log(`Running slow-client ratio=${pct}%...`);
    const r = await runRatio(pct, 60, 20, 10);
    results.push(r);
    console.log(JSON.stringify({
      ratioPct: r.ratioPct,
      slow: r.slowClients,
      healthyMissing: r.healthyMissing,
      healthyP50: r.healthyLatencyMs.p50,
      healthyP99: r.healthyLatencyMs.p99,
      bpDropped: r.backpressureDroppedDelta,
      directMiB: `${r.nettyDirectMiBBefore}->${r.nettyDirectMiBPeak}->${r.nettyDirectMiBAfter}`,
      recoveryMissing: r.recovery.missing,
      recoveryP99: r.recovery.catchupMs.p99,
    }));
  }
  mkdirSync(RESULTS_DIR, { recursive: true });
  const outPath = resolve(RESULTS_DIR, `slow-clients-${Date.now().toString(36)}.json`);
  writeFileSync(outPath, JSON.stringify({ timestamp: new Date().toISOString(), results }, null, 2) + '\n', 'utf8');
  console.log(`Saved: ${outPath}`);
  if (results.some((r) => r.healthyMissing > 0 || r.recovery.missing > 0 || r.recovery.unordered > 0)) {
    process.exitCode = 1;
  }
}

main().catch((err) => { console.error(err); process.exit(1); });
