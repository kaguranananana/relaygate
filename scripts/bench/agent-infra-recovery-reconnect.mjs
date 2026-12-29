#!/usr/bin/env node
/**
 * Phase 3: Recovery & batch reconnect verification.
 *
 * Covers:
 * 1) Cross-node in-window Redis RingBuffer replay + live overlap (dedup, order, 0 gap).
 * 2) Out-of-window cursor_expired -> MySQL cold archive fallback (complete & partial/lagging archive).
 * 3) Batch disconnect & reconnect storm: 100 -> 200 -> 300 connections simultaneously reconnecting
 *    to OTHER gateways and catching up missed events (per-connection reconnect-to-caught_up latency).
 */
import { mkdirSync, writeFileSync } from 'node:fs';
import { resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { performance } from 'node:perf_hooks';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { computeStats, connectWs, sleep } from './common.mjs';

const execFileAsync = promisify(execFile);
const ROOT_DIR = resolve(dirname(fileURLToPath(import.meta.url)), '../..');
const RESULTS_DIR = resolve(ROOT_DIR, 'scripts/results/agent-infra');
const CONTROL_URL = process.env.RG_CONTROL_URL || 'http://127.0.0.1:18081';
const PROJECT = process.env.RG_COMPOSE_PROJECT || 'rg-ai';
const COMPOSE_FILE = resolve(ROOT_DIR, process.env.RG_COMPOSE_FILE || 'deploy/docker-compose.agent-infra.yml');
const GATEWAYS = [
  { id: 'gw-1', http: 'http://127.0.0.1:18080', ws: 'ws://127.0.0.1:18090/ws' },
  { id: 'gw-2', http: 'http://127.0.0.1:18082', ws: 'ws://127.0.0.1:18092/ws' },
  { id: 'gw-3', http: 'http://127.0.0.1:18083', ws: 'ws://127.0.0.1:18093/ws' },
];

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
  if (!res.ok) throw new Error(`GET ${url} failed: ${res.status} ${await res.text()}`);
  return res.json();
}

async function redisZcard(channel) {
  const { stdout } = await execFileAsync('docker', [
    'compose', '-p', PROJECT, '-f', COMPOSE_FILE, 'exec', '-T', 'redis', 'redis-cli', 'ZCARD', `rg:rb:{${channel}}`,
  ], { cwd: ROOT_DIR, encoding: 'utf8' });
  return Number(stdout.trim()) || 0;
}

async function testOverlapReplayAndCursorExpired(runId, token, userId, deviceId) {
  const sidOverlap = `ov-${runId}`;
  const chOverlap = `session:${sidOverlap}`;
  const sidExpired = `ex-${runId}`;
  const chExpired = `session:${sidExpired}`;
  const sidLagging = `lg-${runId}`;
  const chLagging = `session:${sidLagging}`;
  await Promise.all([sidOverlap, sidExpired, sidLagging].map((sessionId) =>
    postJson(`${CONTROL_URL}/api/v1/sessions`, { sessionId, deviceId, ownerUserId: userId, title: sessionId }, token)
  ));

  const pub = await connectWs(`${GATEWAYS[0].ws}?token=${token}`);

  // (a) In-window Redis replay + simultaneous live overlap
  const subA = await connectWs(`${GATEWAYS[1].ws}?token=${token}`);
  const ackA = subA.waitFrame((f) => f.frameType === 'subscribed' && f.channel === chOverlap);
  subA.send({ frameType: 'subscribe', channel: chOverlap });
  await ackA;
  const f1Wait = subA.waitFrame((f) => f.frameType === 'data' && f.id === `${runId}-ov-1`);
  pub.send({ frameType: 'data', id: `${runId}-ov-1`, channel: chOverlap, payload: { i: 1 } });
  const f1 = await f1Wait;
  const lastSeq = f1.seq;
  subA.close();
  await sleep(300);

  // Produce 20 frames while disconnected
  for (let i = 2; i <= 21; i++) {
    pub.send({ frameType: 'data', id: `${runId}-ov-${i}`, channel: chOverlap, payload: { i } });
  }
  await sleep(400);

  // Reconnect on gw-3 while simultaneously blasting 20 MORE live frames (overlap window!)
  const dedupIds = new Set([`${runId}-ov-1`]);
  let rawReceived = 0;
  let dupOverlap = 0;
  let outOfOrderAfterDedup = 0;
  let maxSeqSeen = lastSeq;
  const subA2 = await connectWs(`${GATEWAYS[2].ws}?token=${token}`, {
    onFrame: (f) => {
      if (f.frameType !== 'data' || f.channel !== chOverlap) return;
      rawReceived++;
      if (dedupIds.has(f.id)) {
        dupOverlap++;
        return;
      }
      dedupIds.add(f.id);
      if (f.seq <= maxSeqSeen) outOfOrderAfterDedup++;
      maxSeqSeen = Math.max(maxSeqSeen, f.seq);
    },
  });
  const caughtUp = subA2.waitFrame((f) => f.frameType === 'caught_up' && f.channel === chOverlap, 10000);
  subA2.send({ frameType: 'subscribe', channel: chOverlap, lastSeq });
  for (let i = 22; i <= 41; i++) {
    pub.send({ frameType: 'data', id: `${runId}-ov-${i}`, channel: chOverlap, payload: { i } });
  }
  await caughtUp;
  const waitLive = Date.now() + 8000;
  while (dedupIds.size < 41 && Date.now() < waitLive) await sleep(20);
  subA2.close();

  // (b) Out-of-window cursor_expired -> MySQL cold archive fallback (archive complete)
  const subB = await connectWs(`${GATEWAYS[1].ws}?token=${token}`);
  const ackB = subB.waitFrame((f) => f.frameType === 'subscribed' && f.channel === chExpired);
  subB.send({ frameType: 'subscribe', channel: chExpired });
  await ackB;
  const firstWait = subB.waitFrame((f) => f.frameType === 'data' && f.id === `${runId}-ex-1`);
  pub.send({ frameType: 'data', id: `${runId}-ex-1`, channel: chExpired, payload: { i: 1 } });
  const firstFrame = await firstWait;
  const evictedSeq = firstFrame.seq;
  subB.close();

  const archiveEvents = [{ channel: chExpired, seq: evictedSeq, messageId: `${runId}-ex-1`, senderId: 'daemon', payload: { i: 1 }, serverTimestamp: Date.now() }];
  for (let i = 2; i <= 1250; i++) {
    const seq = evictedSeq + (i - 1) * 1000;
    const msgId = `${runId}-ex-${i}`;
    pub.send({ frameType: 'data', id: msgId, channel: chExpired, seq, payload: { i } });
    archiveEvents.push({ channel: chExpired, seq, messageId: msgId, senderId: 'daemon', payload: { i }, serverTimestamp: Date.now() });
    if (i % 100 === 0) await sleep(15);
  }
  // Seed cold archive in batches
  for (let i = 0; i < archiveEvents.length; i += 200) {
    await postJson(`${CONTROL_URL}/api/v1/events/batch`, { events: archiveEvents.slice(i, i + 200) }, token);
  }
  await sleep(3000);
  const zcard = await redisZcard(chExpired);

  const subB2 = await connectWs(`${GATEWAYS[2].ws}?token=${token}`);
  const errWait = subB2.waitFrame((f) => f.frameType === 'error' && f.channel === chExpired, 8000);
  subB2.send({ frameType: 'subscribe', channel: chExpired, lastSeq: evictedSeq });
  const errFrame = await errWait;
  let coldCursor = evictedSeq;
  const coldIds = new Set();
  let more = true;
  while (more) {
    const page = await getJson(`${CONTROL_URL}/api/v1/channels/${encodeURIComponent(chExpired)}/events?afterSeq=${coldCursor}&limit=200`, token);
    for (const item of page.items) coldIds.add(item.id);
    coldCursor = page.nextSeq;
    more = page.hasMore;
  }
  subB2.close();

  // (c) Lagging cold archive scenario: Redis trimmed past evictedSeq, MySQL only has first 100 items
  const subC = await connectWs(`${GATEWAYS[1].ws}?token=${token}`);
  const ackC = subC.waitFrame((f) => f.frameType === 'subscribed' && f.channel === chLagging);
  subC.send({ frameType: 'subscribe', channel: chLagging });
  await ackC;
  const lgFirstWait = subC.waitFrame((f) => f.frameType === 'data' && f.id === `${runId}-lg-1`);
  pub.send({ frameType: 'data', id: `${runId}-lg-1`, channel: chLagging, payload: { i: 1 } });
  const lgFirst = await lgFirstWait;
  subC.close();
  const lgArchive = [];
  for (let i = 2; i <= 1250; i++) {
    const seq = lgFirst.seq + (i - 1) * 1000;
    pub.send({ frameType: 'data', id: `${runId}-lg-${i}`, channel: chLagging, seq, payload: { i } });
    if (i <= 50) {
      lgArchive.push({ channel: chLagging, seq, messageId: `${runId}-lg-${i}`, senderId: 'daemon', payload: { i }, serverTimestamp: Date.now() });
    }
    if (i % 100 === 0) await sleep(15);
  }
  await postJson(`${CONTROL_URL}/api/v1/events/batch`, { events: lgArchive }, token);
  await sleep(3000);
  const partialPage = await getJson(`${CONTROL_URL}/api/v1/channels/${encodeURIComponent(chLagging)}/events?afterSeq=${lgFirst.seq}&limit=200`, token);
  const subC2 = await connectWs(`${GATEWAYS[2].ws}?token=${token}`);
  const lgErrWait = subC2.waitFrame((f) => f.frameType === 'error' && f.channel === chLagging, 8000);
  subC2.send({ frameType: 'subscribe', channel: chLagging, lastSeq: partialPage.nextSeq });
  const lgErr = await lgErrWait;
  subC2.close();
  pub.close();

  return {
    inWindowOverlap: {
      expectedUnique: 41,
      receivedUnique: dedupIds.size,
      missing: 41 - dedupIds.size,
      rawReceived,
      overlapDuplicatesDeduped: dupOverlap,
      outOfOrderAfterDedup,
    },
    outOfWindowMysqlFallback: {
      zcardAfterTrim: zcard,
      errorCode: errFrame.payload?.code,
      coldReplayedUnique: coldIds.size,
      expectedAfterEvictedSeq: 1249,
      missing: 1249 - coldIds.size,
    },
    laggingArchiveDetection: {
      partialColdCount: partialPage.items.length,
      followUpErrorCode: lgErr.payload?.code,
      gapExplicitlyDetected: lgErr.payload?.code === 'cursor_expired',
    },
  };
}

async function runBatchReconnect(count, runId, token, userId, deviceId) {
  const sids = Array.from({ length: count }, (_, i) => `br-${runId}-${count}-${i}`);
  for (let i = 0; i < sids.length; i += 25) {
    await Promise.all(sids.slice(i, i + 25).map((sessionId) =>
      postJson(`${CONTROL_URL}/api/v1/sessions`, { sessionId, deviceId, ownerUserId: userId, title: sessionId }, token)
    ));
  }
  const channels = sids.map((s) => `session:${s}`);
  const pub = await connectWs(`${GATEWAYS[0].ws}?token=${token}`);
  const initialLastSeq = Array(count).fill(0);
  const subs = [];

  for (let i = 0; i < count; i++) {
    const ch = channels[i];
    const gw = GATEWAYS[i % GATEWAYS.length];
    const sub = await connectWs(`${gw.ws}?token=${token}`, {
      onFrame: (f) => {
        if (f.frameType === 'data' && f.channel === ch && typeof f.seq === 'number') {
          if (f.seq > initialLastSeq[i]) initialLastSeq[i] = f.seq;
        }
      },
    });
    const ack = sub.waitFrame((f) => f.frameType === 'subscribed' && f.channel === ch, 15000);
    sub.send({ frameType: 'subscribe', channel: ch });
    await ack;
    subs.push(sub);
  }

  // Send 1 baseline frame per channel
  for (let i = 0; i < count; i++) {
    pub.send({ frameType: 'data', id: `${runId}-${count}-base-${i}`, channel: channels[i], payload: { b: 1 } });
  }
  const baseDeadline = Date.now() + 20000;
  while (initialLastSeq.some((s) => s === 0) && Date.now() < baseDeadline) await sleep(30);
  if (initialLastSeq.some((s) => s === 0)) throw new Error(`Batch ${count}: baseline incomplete`);

  // Simultaneously disconnect ALL `count` clients
  subs.forEach((s) => s.close());
  await sleep(500);

  // Produce 5 missed events per channel while offline
  const missedPerChannel = 5;
  for (let m = 1; m <= missedPerChannel; m++) {
    for (let i = 0; i < count; i++) {
      pub.send({ frameType: 'data', id: `${runId}-${count}-miss-${i}-${m}`, channel: channels[i], payload: { m } });
    }
  }
  await sleep(1500);

  // Simultaneously reconnect ALL `count` clients to a DIFFERENT gateway with lastSeq
  const catchupMs = [];
  let totalMissing = 0;
  let totalUnordered = 0;
  let totalDuplicates = 0;
  await Promise.all(channels.map(async (ch, i) => {
    const targetGw = GATEWAYS[(i + 1) % GATEWAYS.length];
    const seen = new Set();
    let prev = -1;
    const t0 = performance.now();
    const s = await connectWs(`${targetGw.ws}?token=${token}`, {
      onFrame: (f) => {
        if (f.frameType === 'data' && f.channel === ch) {
          if (seen.has(f.id)) { totalDuplicates++; return; }
          seen.add(f.id);
          if (f.seq <= prev) totalUnordered++;
          prev = f.seq;
        }
      },
    });
    const cu = s.waitFrame((f) => f.frameType === 'caught_up' && f.channel === ch, 30000, `caught_up ${ch}`);
    s.send({ frameType: 'subscribe', channel: ch, lastSeq: initialLastSeq[i] });
    await cu;
    catchupMs.push(performance.now() - t0);
    if (seen.size !== missedPerChannel) totalMissing += Math.max(0, missedPerChannel - seen.size);
    s.close();
  }));
  pub.close();

  return {
    connections: count,
    missedPerChannel,
    missing: totalMissing,
    duplicates: totalDuplicates,
    unordered: totalUnordered,
    reconnectToCaughtUpMs: computeStats(catchupMs),
  };
}

async function main() {
  const runId = Date.now().toString(36);
  const userId = `rec-${runId}`;
  const deviceId = `drec-${runId}`;
  const { token } = await postJson(`${CONTROL_URL}/api/v1/auth/token`, { userId, role: 'client', deviceId });
  await postJson(`${CONTROL_URL}/api/v1/devices`, { deviceId, ownerUserId: userId, name: deviceId }, token);

  console.log('Running replay overlap + cursor_expired + lagging archive tests...');
  const replay = await testOverlapReplayAndCursorExpired(runId, token, userId, deviceId);
  console.log('Replay:', JSON.stringify(replay));

  const batchResults = [];
  for (const n of [100, 200, 300]) {
    console.log(`Running batch disconnect/reconnect n=${n}...`);
    const br = await runBatchReconnect(n, runId, token, userId, deviceId);
    batchResults.push(br);
    console.log('Batch:', JSON.stringify(br));
  }

  const out = { timestamp: new Date().toISOString(), runId, replay, batchResults };
  mkdirSync(RESULTS_DIR, { recursive: true });
  const outPath = resolve(RESULTS_DIR, `recovery-${runId}.json`);
  writeFileSync(outPath, JSON.stringify(out, null, 2) + '\n', 'utf8');
  console.log(`Saved: ${outPath}`);

  if (
    replay.inWindowOverlap.missing > 0 ||
    replay.inWindowOverlap.outOfOrderAfterDedup > 0 ||
    replay.outOfWindowMysqlFallback.missing > 0 ||
    !replay.laggingArchiveDetection.gapExplicitlyDetected ||
    batchResults.some((b) => b.missing > 0 || b.unordered > 0)
  ) {
    process.exitCode = 1;
  }
}

main().catch((err) => { console.error(err); process.exit(1); });
