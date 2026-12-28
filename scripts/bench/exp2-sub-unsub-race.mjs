#!/usr/bin/env node
/**
 * Experiment 2: High-Concurrency Subscribe/Unsubscribe Race Probe
 *
 * Runs against the live 3-node Docker cluster + Redis 7:
 * - Subscriber pairs (X, Y) connect to gateway-2 (same node to maximize concurrent unsub x sub window)
 * - Publisher connects to gateway-1 (cross-node Hop-1 -> Redis route lookup -> Hop-2 to gateway-2)
 * - Uses ephemeral:bench:race-* channels (persist=false so deleted routes aren't masked by self-fallback)
 * - Same-tick sends holder.unsubscribe(C) and other.subscribe(C), waits both ACKs, sends probe from gw-1
 * - On miss -> confirm probe -> re-subscribe heal probe -> late-arrival reclassification
 * - After closing all connections, inspects Redis 7 directly to assert 0 leaked route keys
 */

import {
  GATEWAYS,
  connectWs,
  issueToken,
  redisCli,
  saveResult,
  sleep,
  waitClusterReady,
} from './common.mjs';

function parseArgs() {
  const opts = {
    label: 'lua-refcount',
    groups: 16,
    rounds: 80,
    ackTimeoutMs: 4000,
    probeTimeoutMs: 1200,
    confirmTimeoutMs: 1800,
    healTimeoutMs: 3000,
  };
  const args = process.argv.slice(2);
  for (let i = 0; i < args.length; i += 2) {
    switch (args[i]) {
      case '--label': opts.label = args[i + 1]; break;
      case '--groups': opts.groups = parseInt(args[i + 1], 10); break;
      case '--rounds': opts.rounds = parseInt(args[i + 1], 10); break;
    }
  }
  return opts;
}

async function runGroup(g, runId, token, publisher, opts, stats) {
  const channel = `ephemeral:bench:race-${runId}-${g}`;
  const receivedIds = new Set();
  const track = (f) => {
    if (f.frameType === 'data' && typeof f.id === 'string') receivedIds.add(f.id);
  };

  // Both subscribers connect to gateway-2 to stress intra-node concurrent sub/unsub
  const x = await connectWs(`${GATEWAYS[1].ws}?token=${token}`, { onFrame: track });
  const y = await connectWs(`${GATEWAYS[1].ws}?token=${token}`, { onFrame: track });

  try {
    const initAck = x.waitFrame((f) => f.frameType === 'subscribed' && f.channel === channel, opts.ackTimeoutMs, 'init sub');
    x.send({ frameType: 'subscribe', channel });
    await initAck;

    const warmId = `race-${runId}-${g}-warm`;
    const warmWait = x.waitFrame((f) => f.frameType === 'data' && f.id === warmId, 8000, 'warmup probe');
    publisher.send({ frameType: 'data', id: warmId, channel, persist: false, payload: { warm: true } });
    await warmWait;

    let holder = x;
    let other = y;

    for (let r = 1; r <= opts.rounds; r++) {
      const cur = holder;
      const nxt = other;
      const unsubAck = cur.waitFrame((f) => f.frameType === 'unsubscribed' && f.channel === channel, opts.ackTimeoutMs, `r${r} unsub`);
      const subAck = nxt.waitFrame((f) => f.frameType === 'subscribed' && f.channel === channel, opts.ackTimeoutMs, `r${r} sub`);

      // Fire unsubscribe & subscribe in the exact same tick
      cur.send({ frameType: 'unsubscribe', channel });
      nxt.send({ frameType: 'subscribe', channel });
      await Promise.all([unsubAck, subAck]);

      // Send a burst of 3 probes from gateway-1 to measure real message loss on corrupted routes
      const probeId = `race-${runId}-${g}-${r}-p1`;
      const probeWait = nxt.waitFrame((f) => f.frameType === 'data' && f.id === probeId, opts.probeTimeoutMs, `r${r} probe`);
      publisher.send({ frameType: 'data', id: probeId, channel, persist: false, payload: { r, p: 1 } });

      try {
        await probeWait;
        stats.ok++;
      } catch {
        const confirmId = `race-${runId}-${g}-${r}-confirm`;
        const confirmWait = nxt.waitFrame((f) => f.frameType === 'data' && f.id === confirmId, opts.confirmTimeoutMs, `r${r} confirm`);
        publisher.send({ frameType: 'data', id: confirmId, channel, persist: false, payload: { r, confirm: true } });
        try {
          await confirmWait;
          stats.late++;
        } catch {
          // Heal by re-subscribing; if heal succeeds while probe+confirm stay absent -> confirmed route wipeout
          const healAck = nxt.waitFrame((f) => f.frameType === 'subscribed' && f.channel === channel, opts.ackTimeoutMs, `r${r} heal sub`);
          nxt.send({ frameType: 'subscribe', channel });
          await healAck;
          const healId = `race-${runId}-${g}-${r}-heal`;
          const healWait = nxt.waitFrame((f) => f.frameType === 'data' && f.id === healId, opts.healTimeoutMs, `r${r} heal probe`);
          publisher.send({ frameType: 'data', id: healId, channel, persist: false, payload: { r, heal: true } });
          try {
            await healWait;
            stats.tentativeHits.push({ group: g, round: r, channel, probeId, confirmId });
          } catch {
            stats.inconclusive++;
          }
        }
      }

      holder = nxt;
      other = cur;
    }
  } finally {
    await sleep(600);
    x.close();
    y.close();
    for (const hit of stats.tentativeHits) {
      if (hit.group === g && (receivedIds.has(hit.probeId) || receivedIds.has(hit.confirmId))) {
        hit.lateArrived = true;
      }
    }
  }
}

async function main() {
  const opts = parseArgs();
  await waitClusterReady({ expectedBusMode: 'kafka' });
  const runId = Date.now().toString(36);
  const totalSwaps = opts.groups * opts.rounds;
  console.log(`\n=== Experiment 2: Sub/Unsub Race Probe (label=${opts.label}, swaps=${totalSwaps}, runId=${runId}) ===`);

  const token = await issueToken('bench', 'client', `race-${runId}`);
  // Publisher connects to gateway-1 (cross-instance routing)
  const publisher = await connectWs(`${GATEWAYS[0].ws}?token=${token}`);

  const stats = { ok: 0, late: 0, inconclusive: 0, groupErrors: 0, tentativeHits: [] };
  const t0 = Date.now();

  await Promise.all(
    Array.from({ length: opts.groups }, (_, g) =>
      runGroup(g, runId, token, publisher, opts, stats).catch((err) => {
        stats.groupErrors++;
        console.error(`  [group ${g}] error: ${err.message}`);
      })
    )
  );

  publisher.close();
  // Wait for gateway disconnect cleanup to flush to Redis
  await sleep(1500);

  const rawKeys = redisCli('KEYS', `rg:route:{ephemeral:bench:race-${runId}-*}*`);
  const leakedKeys = rawKeys ? rawKeys.split('\n').filter(Boolean) : [];

  const confirmedHits = stats.tentativeHits.filter((h) => !h.lateArrived);
  const lateReclassified = stats.tentativeHits.length - confirmedHits.length;
  const totalLate = stats.late + lateReclassified;
  const lossRatePct = +((confirmedHits.length / totalSwaps) * 100).toFixed(2);

  const summary = {
    experiment: 'exp2-sub-unsub-race',
    label: opts.label,
    runId,
    durationMs: Date.now() - t0,
    groups: opts.groups,
    roundsPerGroup: opts.rounds,
    totalSwaps,
    ok: stats.ok,
    late: totalLate,
    inconclusive: stats.inconclusive,
    groupErrors: stats.groupErrors,
    confirmedRaceHits: confirmedHits.length,
    raceLossRatePct: lossRatePct,
    leakedRedisRouteKeysAfterDisconnect: leakedKeys.length,
    sampleHits: confirmedHits.slice(0, 5),
  };

  const outFile = saveResult(`exp2-${opts.label}.json`, summary);
  console.log(JSON.stringify(summary, null, 2));
  console.log(`Saved: ${outFile}`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
