#!/usr/bin/env node
/**
 * Experiment 4: Graceful Shutdown (docker stop) vs Violent Kill (docker kill -s SIGKILL)
 *
 * Runs both fault scenarios sequentially against gateway-2 while continuous traffic flows:
 * - Downstream path: Publisher on gateway-1 -> 10 channels -> 10 subscribers on gateway-2
 *   (subscribers migrate to gateway-3 upon RECONNECT or disconnect and carry lastSeq to replay)
 * - Upstream path: Publisher on gateway-2 -> 5 channels -> 5 subscribers on gateway-3
 *   (measures in-flight upstream frame loss when gateway-2 is stopped gracefully vs SIGKILLed)
 * - Redis Slot Lease tracking: polls `rg:slot:<gw2ClaimedTopic>` to compare immediate Lua release
 *   on graceful shutdown vs ~30s TTL expiration wait after SIGKILL.
 */

import {
  GATEWAYS,
  computeStats,
  connectWs,
  dockerComposeAsync,
  issueToken,
  provisionSessions,
  redisCliAsync,
  saveResult,
  sleep,
  waitClusterReady,
} from './common.mjs';

async function pollSlotReleased(claimedTopic, faultIssuedAtMs, maxWaitMs = 45000) {
  const key = `rg:slot:${claimedTopic}`;
  const deadline = Date.now() + maxWaitMs;
  while (Date.now() < deadline) {
    const owner = await redisCliAsync('GET', key);
    if (!owner) {
      return Date.now() - faultIssuedAtMs;
    }
    await sleep(250);
  }
  return -1;
}

async function runScenario(mode) {
  const runId = `${mode}-${Date.now().toString(36)}`;
  console.log(`\n--- Experiment 4 Phase: ${mode.toUpperCase()} (runId=${runId}) ---`);

  // Ensure all 3 nodes healthy before starting
  const stats = await waitClusterReady({ expectedBusMode: 'kafka' });
  const gw2Stats = stats.find((s) => s.instanceId === 'gw-2');
  const gw2ClaimedTopic = gw2Stats.claimedTopic;
  console.log(`  gateway-2 claimedTopic=${gw2ClaimedTopic}`);

  const userId = `bench4-${runId}`;
  const deviceId = `dev4-${runId}`;
  const token = await issueToken(userId, 'client', deviceId);

  const downCount = 10;
  const upCount = 5;
  const downSids = Array.from({ length: downCount }, (_, i) => `e4d-${runId}-${i}`);
  const upSids = Array.from({ length: upCount }, (_, i) => `e4u-${runId}-${i}`);
  await provisionSessions(token, userId, deviceId, [...downSids, ...upSids]);

  const downChannels = downSids.map((s) => `session:${s}`);
  const upChannels = upSids.map((s) => `session:${s}`);

  // Track downstream subscribers originally on gateway-2
  const downReceived = new Map(downChannels.map((c) => [c, new Set()]));
  const downLastSeq = new Map(downChannels.map((c) => [c, 0]));
  const reconnectReceived = new Set();
  const recoveryLatenciesMs = [];
  let faultIssuedAtMs = 0;

  const gw3UpSubscribers = [];
  const upReceived = new Map(upChannels.map((c) => [c, new Set()]));
  for (const ch of upChannels) {
    const sub = await connectWs(`${GATEWAYS[2].ws}?token=${token}`, {
      onFrame: (f) => {
        if (f.frameType === 'data' && f.channel === ch) upReceived.get(ch).add(f.id);
      },
    });
    const ack = sub.waitFrame((f) => f.frameType === 'subscribed' && f.channel === ch);
    sub.send({ frameType: 'subscribe', channel: ch });
    await ack;
    gw3UpSubscribers.push(sub);
  }

  const migratedSubs = [];
  const downSubs = [];
  const migrateSub = async (idx, ch, triggerReason) => {
    const tTrigger = faultIssuedAtMs || Date.now();
    const lastSeq = downLastSeq.get(ch) || 0;
    const newSub = await connectWs(`${GATEWAYS[2].ws}?token=${token}`, {
      onFrame: (f) => {
        if (f.frameType === 'data' && f.channel === ch) {
          downReceived.get(ch).add(f.id);
          if (Number.isFinite(f.seq) && f.seq > (downLastSeq.get(ch) || 0)) {
            downLastSeq.set(ch, f.seq);
          }
        }
      },
    });
    migratedSubs.push(newSub);
    const caughtUp = newSub.waitFrame((f) => f.frameType === 'caught_up' && f.channel === ch, 15000, 'caught_up');
    newSub.send({ frameType: 'subscribe', channel: ch, lastSeq });
    await caughtUp;
    recoveryLatenciesMs.push(Date.now() - tTrigger);
  };

  for (let i = 0; i < downCount; i++) {
    const ch = downChannels[i];
    let migrated = false;
    const triggerMigrate = (reason) => {
      if (migrated) return;
      migrated = true;
      migrateSub(i, ch, reason).catch((err) => console.error(`  sub-${i} migrate failed:`, err.message));
    };
    const sub = await connectWs(`${GATEWAYS[1].ws}?token=${token}`, {
      onFrame: (f) => {
        if (f.frameType === 'reconnect') {
          reconnectReceived.add(i);
          sub.close();
          triggerMigrate('reconnect');
        } else if (f.frameType === 'data' && f.channel === ch) {
          downReceived.get(ch).add(f.id);
          if (Number.isFinite(f.seq) && f.seq > (downLastSeq.get(ch) || 0)) {
            downLastSeq.set(ch, f.seq);
          }
        }
      },
      onClose: () => {
        if (faultIssuedAtMs > 0) triggerMigrate('close');
      },
    });
    const ack = sub.waitFrame((f) => f.frameType === 'subscribed' && f.channel === ch);
    sub.send({ frameType: 'subscribe', channel: ch });
    await ack;
    downSubs.push(sub);
  }

  // Publishers: pubGw1 (stays alive throughout), pubGw2 (co-located on gateway-2, tests upstream drain)
  const pubGw1 = await connectWs(`${GATEWAYS[0].ws}?token=${token}`);
  let pubGw2Draining = false;
  let pubGw2Closed = false;
  const pubGw2 = await connectWs(`${GATEWAYS[1].ws}?token=${token}`, {
    onFrame: (f) => {
      if (f.frameType === 'reconnect') {
        // Graceful client halts new writes upon RECONNECT so in-flight frames drain cleanly
        pubGw2Draining = true;
      }
    },
    onClose: () => {
      pubGw2Closed = true;
    },
  });

  const downSent = new Map(downChannels.map((c) => [c, new Set()]));
  const upSent = new Map(upChannels.map((c) => [c, new Set()]));
  let seqCounter = 0;

  // Continuous traffic generator (200 msg/s downstream from gw-1, 100 msg/s upstream from gw-2)
  const sendInterval = setInterval(() => {
    for (let k = 0; k < 2; k++) {
      const idx = seqCounter++;
      const ch = downChannels[idx % downCount];
      const id = `e4d-${runId}-${idx}`;
      if (pubGw1.isOpen()) {
        pubGw1.send({ frameType: 'data', id, channel: ch, payload: { i: idx } });
        downSent.get(ch).add(id);
      }
    }
    if (!pubGw2Draining && !pubGw2Closed && pubGw2.isOpen()) {
      const idx = seqCounter++;
      const ch = upChannels[idx % upCount];
      const id = `e4u-${runId}-${idx}`;
      try {
        pubGw2.send({ frameType: 'data', id, channel: ch, payload: { i: idx } });
        upSent.get(ch).add(id);
      } catch {
        pubGw2Closed = true;
      }
    }
  }, 10);

  // Run steady-state traffic for 3s, then inject fault on gateway-2
  await sleep(3000);
  faultIssuedAtMs = Date.now();
  const slotReleasePromise = pollSlotReleased(gw2ClaimedTopic, faultIssuedAtMs, 45000);

  let faultCmdPromise;
  if (mode === 'graceful') {
    console.log('  Issuing `docker compose stop gateway-2` (SIGTERM -> RECONNECT + Drain)...');
    faultCmdPromise = dockerComposeAsync(['stop', 'gateway-2']);
  } else {
    console.log('  Issuing `docker compose kill -s SIGKILL gateway-2` (violent crash)...');
    faultCmdPromise = dockerComposeAsync(['kill', '-s', 'SIGKILL', 'gateway-2']);
  }

  // Keep publishing on gateway-1 for another 6s after fault to verify seamless migration
  await sleep(6000);
  clearInterval(sendInterval);

  // Ensure fault command finished and wait for in-flight convergence + slot release
  await faultCmdPromise;
  await sleep(2500);
  const slotReleaseMs = await slotReleasePromise;

  // Reconcile downstream (gw-1 -> gw-2 migrated to gw-3)
  let totalDownSent = 0;
  let totalDownReceived = 0;
  for (const ch of downChannels) {
    totalDownSent += downSent.get(ch).size;
    for (const id of downSent.get(ch)) {
      if (downReceived.get(ch).has(id)) totalDownReceived++;
    }
  }

  // Reconcile upstream in-flight (gw-2 publisher -> gw-3 subscriber)
  let totalUpSent = 0;
  let totalUpReceived = 0;
  for (const ch of upChannels) {
    totalUpSent += upSent.get(ch).size;
    for (const id of upSent.get(ch)) {
      if (upReceived.get(ch).has(id)) totalUpReceived++;
    }
  }

  // Close clients & restart gateway-2 so cluster is healthy for next phase
  pubGw1.close();
  pubGw2.close();
  for (const s of [...downSubs, ...migratedSubs, ...gw3UpSubscribers]) s.close();

  console.log('  Restarting gateway-2 to restore 3-node cluster...');
  await dockerComposeAsync(['up', '-d', 'gateway-2']);
  await waitClusterReady({ expectedBusMode: 'kafka' });

  return {
    mode,
    runId,
    gw2ClaimedTopic,
    reconnectFramesReceived: reconnectReceived.size,
    totalSubscribers: downCount,
    consumerRecoveryMs: computeStats(recoveryLatenciesMs),
    slotReleaseMs,
    downstream: {
      sent: totalDownSent,
      received: totalDownReceived,
      lost: totalDownSent - totalDownReceived,
    },
    upstreamInflight: {
      sentBeforeStop: totalUpSent,
      receivedOnGw3: totalUpReceived,
      lost: totalUpSent - totalUpReceived,
    },
  };
}

async function main() {
  console.log('\n=== Experiment 4: Graceful Shutdown vs Violent SIGKILL ===');
  const graceful = await runScenario('graceful');
  const sigkill = await runScenario('sigkill');

  const summary = {
    experiment: 'exp4-graceful-vs-sigkill',
    graceful,
    sigkill,
  };
  const outFile = saveResult('exp4-shutdown.json', summary);
  console.log('\n' + JSON.stringify(summary, null, 2));
  console.log(`Saved: ${outFile}`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
