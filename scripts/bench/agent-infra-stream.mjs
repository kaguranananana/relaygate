#!/usr/bin/env node
/**
 * Cross-node streaming benchmark for RelayGate Agent Infra.
 *
 * Guarantees:
 * - Publisher and subscriber for EVERY session live on DISTINCT gateway nodes (verified).
 * - Supports both `kafka` (2-hop precision routing) and `kafka-broadcast` (single-hop broadcast)
 *   with honest apples-to-apples Kafka total records consumed accounting.
 * - Smooth micro-bucket phase-offset scheduler avoids bursting all streams at tick boundaries,
 *   reducing sender scheduling jitter at 300-500 streams.
 * - Scrapes Kafka watermark metrics (`inflight`, `commits`, `commit_records`, `commit_duration`,
 *   `paused_partitions`) and broadcast metrics in addition to stage-by-stage timers.
 * - Reconciles by message ID and per-session seq (missing, duplicates, wrong, reordered, missingSeq).
 * - Writes results exclusively to scripts/results/agent-infra/.
 */
import { execFile } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import { resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { performance } from 'node:perf_hooks';
import { promisify } from 'node:util';
import { computeStats, connectWs, histogramQuantile, metricSum, scrapePrometheus, sleep } from './common.mjs';

const execFileAsync = promisify(execFile);
const ROOT_DIR = resolve(dirname(fileURLToPath(import.meta.url)), '../..');
const RESULTS_DIR = resolve(ROOT_DIR, 'scripts/results/agent-infra');
const PROJECT = process.env.RG_COMPOSE_PROJECT || 'rg-ai';
const COMPOSE_FILE = resolve(ROOT_DIR, process.env.RG_COMPOSE_FILE || 'deploy/docker-compose.agent-infra.yml');
const CONTROL_URL = process.env.RG_CONTROL_URL || 'http://127.0.0.1:18081';
const GATEWAYS = [
  { id: 'gw-1', service: 'gateway-1', http: process.env.RG_GW1_HTTP || 'http://127.0.0.1:18080', ws: process.env.RG_GW1_WS || 'ws://127.0.0.1:18090/ws' },
  { id: 'gw-2', service: 'gateway-2', http: process.env.RG_GW2_HTTP || 'http://127.0.0.1:18082', ws: process.env.RG_GW2_WS || 'ws://127.0.0.1:18092/ws' },
  { id: 'gw-3', service: 'gateway-3', http: process.env.RG_GW3_HTTP || 'http://127.0.0.1:18083', ws: process.env.RG_GW3_WS || 'ws://127.0.0.1:18093/ws' },
];

function parseArgs() {
  const opts = {
    tag: 'run',
    round: 1,
    streams: 60,
    seconds: 30,
    hz: 10,
    payloadBytes: 256,
    publishersPerGw: null,
    tickBucketMs: 10,
    busMode: 'kafka',
  };
  const argv = process.argv.slice(2);
  for (let i = 0; i < argv.length; i += 2) {
    const k = argv[i];
    const v = argv[i + 1];
    switch (k) {
      case '--tag': opts.tag = v; break;
      case '--round': opts.round = Number(v); break;
      case '--streams': opts.streams = Number(v); break;
      case '--seconds': opts.seconds = Number(v); break;
      case '--hz': opts.hz = Number(v); break;
      case '--payload-bytes': opts.payloadBytes = Number(v); break;
      case '--publishers-per-gw': opts.publishersPerGw = Number(v); break;
      case '--tick-bucket-ms': opts.tickBucketMs = Number(v); break;
      case '--bus-mode': opts.busMode = v; break;
      default: throw new Error(`Unknown flag: ${k}`);
    }
  }
  if (!['kafka', 'kafka-broadcast'].includes(opts.busMode)) {
    throw new Error(`Unsupported --bus-mode: ${opts.busMode} (expected kafka|kafka-broadcast)`);
  }
  if (opts.publishersPerGw === null) {
    opts.publishersPerGw = opts.streams >= 300 ? 3 : 1;
  }
  if (!Number.isFinite(opts.publishersPerGw) || opts.publishersPerGw < 1) {
    throw new Error(`Invalid --publishers-per-gw: ${opts.publishersPerGw}`);
  }
  if (!Number.isFinite(opts.tickBucketMs) || opts.tickBucketMs < 0) {
    throw new Error(`Invalid --tick-bucket-ms: ${opts.tickBucketMs}`);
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
      if (modeOk && slotOk) {
        return stats;
      }
    } catch {
      // retry
    }
    await sleep(1000);
  }
  throw new Error(`Cluster ${PROJECT} not ready for busMode=${expectedBusMode} within ${timeoutMs}ms`);
}

async function sampleContainers() {
  const services = ['gateway-1', 'gateway-2', 'gateway-3', 'kafka', 'redis'];
  try {
    const resolved = await Promise.all(
      services.map(async (s) => {
        const { stdout } = await execFileAsync(
          'docker',
          ['compose', '-p', PROJECT, '-f', COMPOSE_FILE, 'ps', '-q', s],
          { cwd: ROOT_DIR, encoding: 'utf8' }
        );
        return { s, id: stdout.trim() };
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

async function scrapeAll() {
  const entries = await Promise.all(GATEWAYS.map(async (g) => [g.id, await scrapePrometheus(g.http)]));
  return Object.fromEntries(entries);
}

function sumCounter(proms, name) {
  return Object.values(proms).reduce((acc, m) => acc + metricSum(m, name), 0);
}

function sumGauge(proms, name) {
  return Object.values(proms).reduce((acc, m) => acc + metricSum(m, name), 0);
}

function maxGauge(proms, name) {
  let max = 0;
  for (const m of Object.values(proms)) {
    for (const [k, v] of m.entries()) {
      if ((k === name || k.startsWith(`${name}{`)) && v > max) {
        max = v;
      }
    }
  }
  return max;
}

function aggregateTimer(beforeAll, afterAll, bucketName, q) {
  const mergedBefore = new Map();
  const mergedAfter = new Map();
  for (const gwId of Object.keys(afterAll)) {
    const b = beforeAll[gwId];
    const a = afterAll[gwId];
    for (const [k, v] of a.entries()) {
      if (!k.startsWith(`${bucketName}{`)) continue;
      const match = k.match(/le="([^"]+)"/);
      if (!match) continue;
      const normKey = `${bucketName}{le="${match[1]}"}`;
      mergedAfter.set(normKey, (mergedAfter.get(normKey) || 0) + v);
      mergedBefore.set(normKey, (mergedBefore.get(normKey) || 0) + (b.get(k) || 0));
    }
  }
  return +(histogramQuantile(mergedBefore, mergedAfter, bucketName, q) * 1000).toFixed(3);
}

function timerStats(beforeAll, afterAll, metricPrefix) {
  const bucket = `${metricPrefix}_seconds_bucket`;
  const countName = `${metricPrefix}_seconds_count`;
  const sumName = `${metricPrefix}_seconds_sum`;
  const count = sumCounter(afterAll, countName) - sumCounter(beforeAll, countName);
  const sumSec = sumCounter(afterAll, sumName) - sumCounter(beforeAll, sumName);
  return {
    count: Math.round(count),
    avgMs: count > 0 ? +((sumSec / count) * 1000).toFixed(3) : 0,
    p50Ms: aggregateTimer(beforeAll, afterAll, bucket, 0.5),
    p95Ms: aggregateTimer(beforeAll, afterAll, bucket, 0.95),
    p99Ms: aggregateTimer(beforeAll, afterAll, bucket, 0.99),
  };
}

/**
 * Builds phase-staggered schedule offsets across one tick period (1000 / hz ms)
 * and groups emissions into micro-buckets to avoid event-loop burst jitter.
 */
function buildPhaseSchedule(streams, hz, seconds, tickBucketMs) {
  const periodMs = 1000 / hz;
  const totalTicks = Math.round(hz * seconds);
  const totalMessages = streams * totalTicks;
  const effectiveBucketMs = tickBucketMs > 0 ? Math.min(tickBucketMs, periodMs) : 0;

  // Deterministic bit-like interleaving of stream phase offsets so neighboring streams
  // hit different gateways smoothly across each period.
  const streamOffsets = Array.from({ length: streams }, (_, s) => ((s + 0.5) / streams) * periodMs);

  const buckets = [];
  if (effectiveBucketMs <= 0) {
    for (let t = 0; t < totalTicks; t++) {
      const base = t * periodMs;
      for (let s = 0; s < streams; s++) {
        buckets.push({ dueOffsetMs: base + streamOffsets[s], items: [{ idx: t * streams + s, streamIdx: s }] });
      }
    }
  } else {
    const totalDurationMs = totalTicks * periodMs;
    const bucketCount = Math.ceil(totalDurationMs / effectiveBucketMs);
    const map = new Map();
    for (let t = 0; t < totalTicks; t++) {
      const base = t * periodMs;
      for (let s = 0; s < streams; s++) {
        const dueOffsetMs = base + streamOffsets[s];
        const bIdx = Math.min(bucketCount - 1, Math.floor(dueOffsetMs / effectiveBucketMs));
        if (!map.has(bIdx)) map.set(bIdx, { dueOffsetMs: bIdx * effectiveBucketMs, items: [] });
        map.get(bIdx).items.push({ idx: t * streams + s, streamIdx: s, dueOffsetMs });
      }
    }
    const sortedKeys = [...map.keys()].sort((a, b) => a - b);
    for (const k of sortedKeys) buckets.push(map.get(k));
  }
  return { buckets, totalMessages, effectiveBucketMs };
}

async function main() {
  const opts = parseArgs();
  const clusterStats = await waitClusterReady(opts.busMode);
  const runId = `${opts.tag}-${opts.busMode}-s${opts.streams}-r${opts.round}-${Date.now().toString(36)}`;
  const userId = `ai-${runId}`;
  const deviceId = `dev-${runId}`;
  const tokenResp = await postJson(`${CONTROL_URL}/api/v1/auth/token`, { userId, role: 'client', deviceId });
  const token = tokenResp.token;

  await postJson(`${CONTROL_URL}/api/v1/devices`, { deviceId, ownerUserId: userId, name: deviceId }, token);
  const sessionIds = Array.from({ length: opts.streams }, (_, i) => `${runId}-${i}`);
  const batchSize = 25;
  for (let i = 0; i < sessionIds.length; i += batchSize) {
    await Promise.all(
      sessionIds.slice(i, i + batchSize).map((sessionId) =>
        postJson(`${CONTROL_URL}/api/v1/sessions`, { sessionId, deviceId, ownerUserId: userId, title: sessionId }, token)
      )
    );
  }
  const channels = sessionIds.map((id) => `session:${id}`);

  // Publishers: publishersPerGw sockets per gateway (explicitly separated from session count)
  const sockets = [];
  const publishersByGw = GATEWAYS.map(() => []);
  for (let g = 0; g < GATEWAYS.length; g++) {
    for (let k = 0; k < opts.publishersPerGw; k++) {
      const pub = await connectWs(`${GATEWAYS[g].ws}?token=${token}`);
      sockets.push(pub);
      publishersByGw[g].push(pub);
    }
  }

  const warmReceived = new Set();
  const seenIdx = new Set();
  const sentAt = [];
  const scheduleLag = [];
  const e2eLatency = [];
  const lastIdxPerStream = Array(opts.streams).fill(-1);
  const lastSeqPerStream = Array(opts.streams).fill(-1);
  let duplicates = 0;
  let wrong = 0;
  let reorderedIdx = 0;
  let reorderedSeq = 0;
  let missingSeq = 0;
  const crossNodeMatrix = {};
  const sessionPubGw = [];
  const sessionSubGw = [];

  for (let i = 0; i < opts.streams; i++) {
    const pubGwIdx = i % GATEWAYS.length;
    const subGwIdx = (i + 1) % GATEWAYS.length; // Guaranteed different gateway!
    if (pubGwIdx === subGwIdx) {
      throw new Error(`Session ${i} publisher and subscriber mapped to same gateway`);
    }
    sessionPubGw.push(pubGwIdx);
    sessionSubGw.push(subGwIdx);
    const pairKey = `${GATEWAYS[pubGwIdx].id}->${GATEWAYS[subGwIdx].id}`;
    crossNodeMatrix[pairKey] = (crossNodeMatrix[pairKey] || 0) + 1;

    const channel = channels[i];
    const sub = await connectWs(`${GATEWAYS[subGwIdx].ws}?token=${token}`, {
      onFrame: (f) => {
        if (f.frameType !== 'data' || !f.id) return;
        if (f.id === `${runId}-warm-${i}`) {
          warmReceived.add(i);
          return;
        }
        const prefix = `${runId}-m-`;
        if (!f.id.startsWith(prefix)) return;
        const idx = Number(f.id.slice(prefix.length));
        if (!Number.isInteger(idx) || idx < 0 || idx % opts.streams !== i || f.channel !== channel || sentAt[idx] === undefined) {
          wrong++;
          return;
        }
        if (seenIdx.has(idx)) {
          duplicates++;
          return;
        }
        if (idx <= lastIdxPerStream[i]) reorderedIdx++;
        lastIdxPerStream[i] = idx;
        if (typeof f.seq !== 'number') {
          missingSeq++;
        } else {
          if (f.seq <= lastSeqPerStream[i]) reorderedSeq++;
          lastSeqPerStream[i] = f.seq;
        }
        seenIdx.add(idx);
        e2eLatency.push(performance.now() - sentAt[idx]);
      },
    });
    sockets.push(sub);
    const subAck = sub.waitFrame((f) => f.frameType === 'subscribed' && f.channel === channel, 15000, `sub ${channel}`);
    sub.send({ frameType: 'subscribe', channel });
    await subAck;
  }

  const padding = 'x'.repeat(Math.max(0, opts.payloadBytes - 20));
  const payload = { text: padding };
  function publishToSession(sessionIdx, msgId) {
    const gwIdx = sessionPubGw[sessionIdx];
    const pubList = publishersByGw[gwIdx];
    // Pin each session to a single publisher socket to preserve strict per-session TCP ordering.
    const pub = pubList[sessionIdx % pubList.length];
    pub.send({ frameType: 'data', id: msgId, channel: channels[sessionIdx], payload });
  }

  // Warmup: 1 round per stream
  for (let w = 0; w < opts.streams; w++) {
    publishToSession(w, `${runId}-warm-${w}`);
  }
  const warmDeadline = Date.now() + 30000;
  while (warmReceived.size < opts.streams && Date.now() < warmDeadline) await sleep(20);
  if (warmReceived.size !== opts.streams) {
    throw new Error(`Warmup incomplete: ${warmReceived.size}/${opts.streams}`);
  }
  await sleep(1000);

  const promBefore = await scrapeAll();
  const containerSamples = [];
  let sampling = false;
  let peakLagMax = 0;
  let peakWatermarkInflight = 0;
  let peakWatermarkPausedPartitions = 0;
  const sampleTimer = setInterval(async () => {
    if (sampling) return;
    sampling = true;
    try {
      const [c, p] = await Promise.all([sampleContainers(), scrapeAll()]);
      if (Object.keys(c).length) containerSamples.push(c);
      const lag = maxGauge(p, 'kafka_consumer_fetch_manager_records_lag_max');
      if (lag > peakLagMax) peakLagMax = lag;
      const inflight = sumGauge(p, 'relaygate_kafka_watermark_inflight');
      if (inflight > peakWatermarkInflight) peakWatermarkInflight = inflight;
      const paused = sumGauge(p, 'relaygate_kafka_watermark_paused_partitions');
      if (paused > peakWatermarkPausedPartitions) peakWatermarkPausedPartitions = paused;
    } catch {
      // ignore transient scrape errors
    } finally {
      sampling = false;
    }
  }, 3000);

  const plannedRate = opts.streams * opts.hz;
  const { buckets, totalMessages, effectiveBucketMs } = buildPhaseSchedule(opts.streams, opts.hz, opts.seconds, opts.tickBucketMs);
  const startMs = performance.now();
  for (const bucket of buckets) {
    const bucketDue = startMs + bucket.dueOffsetMs;
    const wait = bucketDue - performance.now();
    if (wait >= 1) await sleep(wait);
    for (const item of bucket.items) {
      const now = performance.now();
      const itemDue = startMs + (item.dueOffsetMs ?? bucket.dueOffsetMs);
      sentAt[item.idx] = now;
      scheduleLag.push(Math.max(0, now - itemDue));
      publishToSession(item.streamIdx, `${runId}-m-${item.idx}`);
    }
  }
  const sendDurationSec = (performance.now() - startMs) / 1000;
  const actualSendRate = +(totalMessages / sendDurationSec).toFixed(1);

  const drainDeadline = Date.now() + 45000;
  while (seenIdx.size < totalMessages && Date.now() < drainDeadline) {
    await sleep(20);
  }
  const totalDurationSec = (performance.now() - startMs) / 1000;
  clearInterval(sampleTimer);
  await sleep(1000);
  const promAfter = await scrapeAll();

  const commits = sumCounter(promAfter, 'kafka_consumer_coordinator_commit_total') - sumCounter(promBefore, 'kafka_consumer_coordinator_commit_total');
  const syncCommitNs = sumCounter(promAfter, 'kafka_consumer_commit_sync_time_ns_total') - sumCounter(promBefore, 'kafka_consumer_commit_sync_time_ns_total');
  const hop1Consumed = sumCounter(promAfter, 'relaygate_kafka_hop1_consumed_total') - sumCounter(promBefore, 'relaygate_kafka_hop1_consumed_total');
  const hop2Delivered = sumCounter(promAfter, 'relaygate_kafka_hop2_delivered_total') - sumCounter(promBefore, 'relaygate_kafka_hop2_delivered_total');
  const broadcastConsumed = sumCounter(promAfter, 'relaygate_kafka_broadcast_consumed_total') - sumCounter(promBefore, 'relaygate_kafka_broadcast_consumed_total');
  const broadcastFailed = sumCounter(promAfter, 'relaygate_kafka_broadcast_failed_total') - sumCounter(promBefore, 'relaygate_kafka_broadcast_failed_total');
  const noLocalSub = sumCounter(promAfter, 'relaygate_route_no_local_subscriber_total') - sumCounter(promBefore, 'relaygate_route_no_local_subscriber_total');
  const bpDropped = sumCounter(promAfter, 'relaygate_outbound_backpressure_dropped') - sumCounter(promBefore, 'relaygate_outbound_backpressure_dropped');
  const directMemPeakMiB = +(maxGauge(promAfter, 'relaygate_netty_direct_memory_bytes') / (1024 * 1024)).toFixed(2);
  const eventLoopPendingMax = maxGauge(promAfter, 'relaygate_netty_eventloop_pending_tasks');
  const endLagMax = maxGauge(promAfter, 'kafka_consumer_fetch_manager_records_lag_max');
  const fetchLatencyAvgMs = +(maxGauge(promAfter, 'kafka_consumer_fetch_manager_fetch_latency_avg')).toFixed(2);

  // Watermark batch commit metrics
  const watermarkCommits = sumCounter(promAfter, 'relaygate_kafka_watermark_commits_total') - sumCounter(promBefore, 'relaygate_kafka_watermark_commits_total');
  const watermarkCommitRecords = sumCounter(promAfter, 'relaygate_kafka_watermark_commit_records_total') - sumCounter(promBefore, 'relaygate_kafka_watermark_commit_records_total');
  const watermarkInflightEnd = sumGauge(promAfter, 'relaygate_kafka_watermark_inflight');
  const watermarkPausedEnd = sumGauge(promAfter, 'relaygate_kafka_watermark_paused_partitions');
  const watermarkCommitDuration = timerStats(promBefore, promAfter, 'relaygate_kafka_watermark_commit_duration');

  // Apples-to-apples total Kafka records consumed across ALL hops
  const totalKafkaRecordsConsumed = opts.busMode === 'kafka-broadcast'
    ? Math.round(broadcastConsumed)
    : Math.round(hop1Consumed + hop2Delivered);
  const effectiveDeliveryRatio = totalKafkaRecordsConsumed > 0
    ? +(seenIdx.size / totalKafkaRecordsConsumed).toFixed(4)
    : 0;
  const recordsPerDeliveredMsg = seenIdx.size > 0
    ? +(totalKafkaRecordsConsumed / seenIdx.size).toFixed(3)
    : 0;

  const resourceSummary = {};
  for (const svc of ['gateway-1', 'gateway-2', 'gateway-3', 'kafka', 'redis']) {
    const vals = containerSamples.map((s) => s[svc]).filter(Boolean);
    if (!vals.length) continue;
    resourceSummary[svc] = {
      avgCpuPct: +(vals.reduce((a, x) => a + x.cpuPct, 0) / vals.length).toFixed(2),
      peakCpuPct: +Math.max(...vals.map((x) => x.cpuPct)).toFixed(2),
      avgMemMiB: +(vals.reduce((a, x) => a + x.memMiB, 0) / vals.length).toFixed(1),
      peakMemMiB: +Math.max(...vals.map((x) => x.memMiB)).toFixed(1),
    };
  }

  const result = {
    runId,
    tag: opts.tag,
    round: opts.round,
    busMode: opts.busMode,
    config: { ...opts, effectiveBucketMs },
    cluster: clusterStats.map((s) => ({ instanceId: s.instanceId, claimedTopic: s.claimedTopic, busMode: s.busMode })),
    topology: {
      activeSessions: opts.streams,
      publisherConnections: GATEWAYS.length * opts.publishersPerGw,
      publishersPerGw: opts.publishersPerGw,
      subscriberConnections: opts.streams,
      crossNodeMatrix,
    },
    delivery: {
      sent: totalMessages,
      received: seenIdx.size,
      missing: totalMessages - seenIdx.size,
      duplicates,
      wrong,
      reorderedIdx,
      reorderedSeq,
      missingSeq,
      plannedRateMsgPerSec: plannedRate,
      actualSendRateMsgPerSec: actualSendRate,
      e2eRecvRateMsgPerSec: +(seenIdx.size / totalDurationSec).toFixed(1),
      sendDurationSec: +sendDurationSec.toFixed(3),
      totalDurationSec: +totalDurationSec.toFixed(3),
    },
    clientE2ELatencyMs: computeStats(e2eLatency),
    senderScheduleLagMs: computeStats(scheduleLag),
    stageBreakdown: {
      hop1ConsumeWait: timerStats(promBefore, promAfter, 'relaygate_kafka_hop1_consume_wait'),
      hop1QueueWait: timerStats(promBefore, promAfter, 'relaygate_kafka_hop1_queue_wait'),
      hop1RouteLookup: timerStats(promBefore, promAfter, 'relaygate_kafka_hop1_route_lookup'),
      hop1SeqGen: timerStats(promBefore, promAfter, 'relaygate_kafka_hop1_seq_gen'),
      hop1ForwardWait: timerStats(promBefore, promAfter, 'relaygate_kafka_hop1_forward_wait'),
      hop1Total: timerStats(promBefore, promAfter, 'relaygate_kafka_hop1_latency'),
      hop2ConsumeWait: timerStats(promBefore, promAfter, 'relaygate_kafka_hop2_consume_wait'),
      hop2QueueWait: timerStats(promBefore, promAfter, 'relaygate_kafka_hop2_queue_wait'),
      redisAppend: timerStats(promBefore, promAfter, 'relaygate_redis_ringbuffer_append'),
      hop2Total: timerStats(promBefore, promAfter, 'relaygate_kafka_hop2_latency'),
      broadcastConsumeWait: timerStats(promBefore, promAfter, 'relaygate_kafka_broadcast_consume_wait'),
      broadcastTotal: timerStats(promBefore, promAfter, 'relaygate_kafka_broadcast_latency'),
      nettyWriteCompletion: timerStats(promBefore, promAfter, 'relaygate_netty_write_completion'),
      serverDelivery: timerStats(promBefore, promAfter, 'relaygate_delivery_latency'),
    },
    kafka: {
      hop1Consumed: Math.round(hop1Consumed),
      hop2Delivered: Math.round(hop2Delivered),
      broadcastConsumed: Math.round(broadcastConsumed),
      broadcastFailed: Math.round(broadcastFailed),
      totalKafkaRecordsConsumed,
      recordsPerDeliveredMsg,
      effectiveDeliveryRatio,
      noLocalSubscriber: Math.round(noLocalSub),
      commits: Math.round(commits),
      commitsPerMessage: +(commits / totalMessages).toFixed(4),
      syncCommitTotalMs: +(syncCommitNs / 1e6).toFixed(2),
      peakLagMax,
      endLagMax,
      fetchLatencyAvgMs,
      watermark: {
        commits: Math.round(watermarkCommits),
        commitRecords: Math.round(watermarkCommitRecords),
        avgRecordsPerCommit: watermarkCommits > 0 ? +(watermarkCommitRecords / watermarkCommits).toFixed(2) : 0,
        inflightPeak: Math.round(peakWatermarkInflight),
        inflightEnd: Math.round(watermarkInflightEnd),
        pausedPartitionsPeak: Math.round(peakWatermarkPausedPartitions),
        pausedPartitionsEnd: Math.round(watermarkPausedEnd),
        commitDuration: watermarkCommitDuration,
      },
    },
    resources: {
      backpressureDropped: Math.round(bpDropped),
      directMemPeakMiB,
      eventLoopPendingMax,
      containers: resourceSummary,
    },
  };

  for (const s of sockets) s.close();
  mkdirSync(RESULTS_DIR, { recursive: true });
  const outPath = resolve(RESULTS_DIR, `${runId}.json`);
  writeFileSync(outPath, JSON.stringify(result, null, 2) + '\n', 'utf8');
  console.log(`Saved: ${outPath}`);
  console.log(JSON.stringify({
    runId,
    busMode: opts.busMode,
    streams: opts.streams,
    publishersPerGw: opts.publishersPerGw,
    plannedRate,
    actualSendRate,
    missing: result.delivery.missing,
    dup: duplicates,
    reorderedSeq,
    e2eP50: result.clientE2ELatencyMs.p50,
    e2eP95: result.clientE2ELatencyMs.p95,
    e2eP99: result.clientE2ELatencyMs.p99,
    schedP99: result.senderScheduleLagMs.p99,
    totalKafkaRecordsConsumed,
    recordsPerDeliveredMsg,
    noLocalSub: result.kafka.noLocalSubscriber,
    commits: result.kafka.commits,
    wmCommits: result.kafka.watermark.commits,
    wmAvgBatch: result.kafka.watermark.avgRecordsPerCommit,
    wmCommitP99Ms: result.kafka.watermark.commitDuration.p99Ms,
    syncCommitMs: result.kafka.syncCommitTotalMs,
    peakLagMax,
  }));

  const kafkaAccountingOk = opts.busMode === 'kafka-broadcast'
    ? result.kafka.broadcastConsumed === totalMessages * GATEWAYS.length
    : (result.kafka.hop1Consumed === totalMessages && result.kafka.hop2Delivered === totalMessages);

  if (
    result.delivery.missing > 0 ||
    duplicates > 0 ||
    wrong > 0 ||
    reorderedIdx > 0 ||
    reorderedSeq > 0 ||
    missingSeq > 0 ||
    !kafkaAccountingOk
  ) {
    process.exitCode = 1;
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
