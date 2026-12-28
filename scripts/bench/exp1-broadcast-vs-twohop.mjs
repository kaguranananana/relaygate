#!/usr/bin/env node
/**
 * Experiment 1: Kafka Full-Cluster Broadcast (kafka-broadcast) vs Two-Hop Precision Routing (kafka)
 *
 * Distributes M channels evenly across 3 gateway nodes (each channel subscribed on exactly 1 node),
 * publishes sustained load from publishers across all 3 nodes, and compares:
 * - Per-node Kafka consumption & wasted delivery ratio (no_local_subscriber)
 * - Effective delivery ratio (delivered_frames / total_kafka_consumed)
 * - End-to-end throughput (msg/s) and client/server P50/P95/P99 latency
 * - Gateway container CPU % and Memory usage
 */

import { performance } from 'node:perf_hooks';
import {
  GATEWAYS,
  computeStats,
  connectWs,
  histogramQuantile,
  issueToken,
  metricSum,
  provisionSessions,
  sampleDockerStatsAsync,
  saveResult,
  scrapePrometheus,
  sleep,
  waitClusterReady,
} from './common.mjs';

function parseArgs() {
  const opts = {
    channels: 60,
    publishers: 6,
    messages: 6000,
    rate: 600,
    payloadBytes: 256,
    warmupMessages: 300,
    timeoutMs: 30000,
  };
  const args = process.argv.slice(2);
  for (let i = 0; i < args.length; i += 2) {
    switch (args[i]) {
      case '--channels': opts.channels = parseInt(args[i + 1], 10); break;
      case '--publishers': opts.publishers = parseInt(args[i + 1], 10); break;
      case '--messages': opts.messages = parseInt(args[i + 1], 10); break;
      case '--rate': opts.rate = parseInt(args[i + 1], 10); break;
      case '--payload-bytes': opts.payloadBytes = parseInt(args[i + 1], 10); break;
      case '--warmup': opts.warmupMessages = parseInt(args[i + 1], 10); break;
    }
  }
  return opts;
}

async function scrapeAll() {
  const out = {};
  for (const gw of GATEWAYS) {
    out[gw.id] = await scrapePrometheus(gw.http);
  }
  return out;
}

function deltaMetric(before, after, metricName, label = '') {
  return metricSum(after, metricName, label) - metricSum(before, metricName, label);
}

async function main() {
  const opts = parseArgs();
  const clusterStats = await waitClusterReady();
  const busMode = clusterStats[0].busMode;
  const runId = Date.now().toString(36);
  console.log(`\n=== Experiment 1: Broadcast vs Two-Hop (busMode=${busMode}, runId=${runId}) ===`);
  console.log(`Config: channels=${opts.channels}, publishers=${opts.publishers}, messages=${opts.messages}, targetRate=${opts.rate} msg/s, payloadBytes=${opts.payloadBytes}`);

  const userId = `bench1-${runId}`;
  const deviceId = `dev-${runId}`;
  const token = await issueToken(userId, 'client', deviceId);
  const sessionIds = Array.from({ length: opts.channels }, (_, i) => `e1-${runId}-${i}`);
  const channels = sessionIds.map((id) => `session:${id}`);
  await provisionSessions(token, userId, deviceId, sessionIds);

  // Track E2E delivery latencies
  const sentAt = new Map();
  const receivedIds = new Set();
  const warmupReceivedIds = new Set();
  const latenciesMs = [];
  let duplicates = 0;

  // Connect M subscribers evenly across gw-1 / gw-2 / gw-3 (1 unique channel per subscriber)
  const subscribers = [];
  for (let i = 0; i < opts.channels; i++) {
    const gw = GATEWAYS[i % GATEWAYS.length];
    const sub = await connectWs(`${gw.ws}?token=${token}`, {
      onFrame: (frame) => {
        if (frame.frameType !== 'data' || !frame.id) return;
        if (frame.id.startsWith(`e1-${runId}-warm-`)) {
          warmupReceivedIds.add(frame.id);
          return;
        }
        if (!frame.id.startsWith(`e1-${runId}-m-`)) return;
        const t0 = sentAt.get(frame.id);
        if (t0 === undefined) return;
        if (receivedIds.has(frame.id)) {
          duplicates++;
          return;
        }
        receivedIds.add(frame.id);
        latenciesMs.push(performance.now() - t0);
      },
    });
    subscribers.push({ sub, gw: gw.id, channel: channels[i] });
  }

  // Subscribe each subscriber to its assigned channel and await SUBSCRIBED ACK
  await Promise.all(
    subscribers.map(async ({ sub, channel }) => {
      const ack = sub.waitFrame((f) => f.frameType === 'subscribed' && f.channel === channel, 10000, `sub ${channel}`);
      sub.send({ frameType: 'subscribe', channel });
      await ack;
    })
  );

  // Connect publishers across all 3 gateways
  const publishers = [];
  for (let p = 0; p < opts.publishers; p++) {
    const gw = GATEWAYS[p % GATEWAYS.length];
    publishers.push(await connectWs(`${gw.ws}?token=${token}`));
  }

  const padding = 'a'.repeat(Math.max(0, opts.payloadBytes - 48));

  // Warmup phase (warms JVM JIT, Kafka producers/consumers, ACL L1 cache)
  for (let i = 0; i < opts.warmupMessages; i++) {
    const ch = channels[i % channels.length];
    publishers[i % publishers.length].send({
      frameType: 'data',
      id: `e1-${runId}-warm-${i}`,
      channel: ch,
      payload: { w: i, pad: padding },
    });
  }
  const warmDeadline = Date.now() + 10000;
  while (warmupReceivedIds.size < opts.warmupMessages && Date.now() < warmDeadline) {
    await sleep(50);
  }
  await sleep(600);

  const promBefore = await scrapeAll();
  const cpuSamples = [];
  let sampling = false;
  const sampleTimer = setInterval(async () => {
    if (sampling) return;
    sampling = true;
    try {
      cpuSamples.push(await sampleDockerStatsAsync());
    } catch {
      // ignore transient sampling error
    } finally {
      sampling = false;
    }
  }, 1500);

  // Paced publishing loop
  const startWall = performance.now();
  const tickMs = 10;
  const perTick = Math.max(1, Math.round((opts.rate * tickMs) / 1000));
  let sent = 0;
  while (sent < opts.messages) {
    const tickStart = performance.now();
    const batch = Math.min(perTick, opts.messages - sent);
    for (let k = 0; k < batch; k++) {
      const idx = sent++;
      const id = `e1-${runId}-m-${idx}`;
      const ch = channels[idx % channels.length];
      sentAt.set(id, performance.now());
      publishers[idx % publishers.length].send({
        frameType: 'data',
        id,
        channel: ch,
        payload: { i: idx, pad: padding },
      });
    }
    const elapsed = performance.now() - tickStart;
    if (elapsed < tickMs) await sleep(tickMs - elapsed);
  }
  const publishDurationSec = (performance.now() - startWall) / 1000;

  // Wait for delivery convergence
  const convergeDeadline = Date.now() + opts.timeoutMs;
  while (receivedIds.size < opts.messages && Date.now() < convergeDeadline) {
    await sleep(50);
  }
  const totalDurationSec = (performance.now() - startWall) / 1000;
  clearInterval(sampleTimer);

  await sleep(500);
  const promAfter = await scrapeAll();

  // Aggregate per-node Prometheus deltas
  const perNode = {};
  let totalKafkaConsumed = 0;
  let totalDeliveredFrames = 0;
  let totalNoLocalSub = 0;
  let totalHop1Consumed = 0;
  let totalHop1Forwarded = 0;
  let totalHop2Delivered = 0;
  let totalBroadcastConsumed = 0;

  for (const gw of GATEWAYS) {
    const b = promBefore[gw.id];
    const a = promAfter[gw.id];
    const broadcastConsumed = deltaMetric(b, a, 'relaygate_kafka_broadcast_consumed_total');
    const hop1Consumed = deltaMetric(b, a, 'relaygate_kafka_hop1_consumed_total');
    const hop1Forwarded = deltaMetric(b, a, 'relaygate_kafka_hop1_forwarded_total');
    const hop2Delivered = deltaMetric(b, a, 'relaygate_kafka_hop2_delivered_total');
    const deliveredFrames = deltaMetric(b, a, 'relaygate_delivery_frames_total');
    const noLocalSub = deltaMetric(b, a, 'relaygate_route_no_local_subscriber_total');

    const nodeKafkaConsumed = busMode === 'kafka-broadcast' ? broadcastConsumed : hop2Delivered;
    totalKafkaConsumed += nodeKafkaConsumed;
    totalDeliveredFrames += deliveredFrames;
    totalNoLocalSub += noLocalSub;
    totalHop1Consumed += hop1Consumed;
    totalHop1Forwarded += hop1Forwarded;
    totalHop2Delivered += hop2Delivered;
    totalBroadcastConsumed += broadcastConsumed;

    const avgCpu = cpuSamples.length
      ? +(cpuSamples.reduce((s, r) => s + (r[gw.service]?.cpuPct || 0), 0) / cpuSamples.length).toFixed(2)
      : 0;
    const peakMem = cpuSamples.length
      ? Math.max(...cpuSamples.map((r) => r[gw.service]?.memMiB || 0))
      : 0;

    perNode[gw.id] = {
      broadcastConsumed,
      hop1Consumed,
      hop1Forwarded,
      hop2Delivered,
      deliveredFrames,
      noLocalSub,
      serverDeliveryP50Ms: +(histogramQuantile(b, a, 'relaygate_delivery_latency_seconds_bucket', 0.5) * 1000).toFixed(2),
      serverDeliveryP95Ms: +(histogramQuantile(b, a, 'relaygate_delivery_latency_seconds_bucket', 0.95) * 1000).toFixed(2),
      serverDeliveryP99Ms: +(histogramQuantile(b, a, 'relaygate_delivery_latency_seconds_bucket', 0.99) * 1000).toFixed(2),
      hop1P95Ms: +(histogramQuantile(b, a, 'relaygate_kafka_hop1_latency_seconds_bucket', 0.95) * 1000).toFixed(2),
      hop2P95Ms: +(histogramQuantile(b, a, 'relaygate_kafka_hop2_latency_seconds_bucket', 0.95) * 1000).toFixed(2),
      avgCpuPct: avgCpu,
      peakMemMiB: peakMem,
    };
  }

  const effectiveRatio = totalKafkaConsumed > 0 ? +(totalDeliveredFrames / totalKafkaConsumed).toFixed(4) : 0;
  const wasteRatio =
    totalDeliveredFrames + totalNoLocalSub > 0
      ? +(totalNoLocalSub / (totalDeliveredFrames + totalNoLocalSub)).toFixed(4)
      : 0;

  const summary = {
    experiment: 'exp1-broadcast-vs-twohop',
    runId,
    busMode,
    config: opts,
    sent: opts.messages,
    received: receivedIds.size,
    missing: opts.messages - receivedIds.size,
    duplicates,
    publishThroughputMsgPerSec: +(opts.messages / publishDurationSec).toFixed(1),
    e2eThroughputMsgPerSec: +(receivedIds.size / totalDurationSec).toFixed(1),
    clientLatencyMs: computeStats(latenciesMs),
    kafkaMetrics: {
      totalBroadcastConsumed,
      totalHop1Consumed,
      totalHop1Forwarded,
      totalHop2Delivered,
      totalDeliveryStageConsumed: totalKafkaConsumed,
      totalDeliveredFrames,
      totalNoLocalSub,
      effectiveDeliveryRatio: effectiveRatio,
      wastedRouteRatio: wasteRatio,
    },
    perNode,
    clusterAvgCpuSumPct: +Object.values(perNode).reduce((s, n) => s + n.avgCpuPct, 0).toFixed(2),
    clusterPeakMemAvgMiB: +(Object.values(perNode).reduce((s, n) => s + n.peakMemMiB, 0) / GATEWAYS.length).toFixed(1),
  };

  for (const { sub } of subscribers) sub.close();
  for (const pub of publishers) pub.close();

  const outFile = saveResult(`exp1-${busMode}.json`, summary);
  console.log(JSON.stringify(summary, null, 2));
  console.log(`Saved: ${outFile}`);
  if (summary.missing > 0) {
    process.exitCode = 1;
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
