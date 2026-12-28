#!/usr/bin/env node
/**
 * Experiment 3: Slow Consumer Backpressure, Direct Memory Stability & RingBuffer Replay Integrity
 *
 * 1) Connects a raw TCP RFC-6455 slow consumer to gateway-2, subscribes to session:exp3-slow-*,
 *    receives 10 warmup frames, then calls socket.pause() to freeze TCP reads (kernel Zero Window).
 * 2) Connects a healthy control consumer on the SAME gateway-2 on session:exp3-fast-* to verify
 *    zero head-of-line blocking / tenant isolation.
 * 3) Blasts 800 x 45KB (~36MB) frames from gateway-1 to the slow channel while continuously
 *    sampling Prometheus metrics on gateway-2 (backpressure dropped, Netty Direct Memory, JVM Direct/Heap).
 * 4) Destroys the stalled TCP socket, reconnects cleanly to gateway-3 with lastSeq=10, and verifies
 *    100% lossless ordered RingBuffer replay up to CAUGHT_UP.
 * 5) Also pushes 1,250 small frames to a side channel to verify async RingBuffer trim + cursor_expired metric.
 */

import net from 'node:net';
import crypto from 'node:crypto';
import {
  GATEWAYS,
  computeStats,
  connectWs,
  issueToken,
  metricSum,
  metricVal,
  provisionSessions,
  redisCliAsync,
  saveResult,
  scrapePrometheus,
  sleep,
  waitClusterReady,
} from './common.mjs';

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
  return new Promise((resolve, reject) => {
    const socket = net.connect({ host, port });
    socket.setNoDelay(true);
    let handshakeDone = false;
    let buf = Buffer.alloc(0);

    socket.on('error', (err) => {
      if (!handshakeDone) reject(err);
    });

    socket.on('connect', () => {
      const key = crypto.randomBytes(16).toString('base64');
      socket.write(
        `GET ${path} HTTP/1.1\r\n` +
          `Host: ${host}:${port}\r\n` +
          `Upgrade: websocket\r\n` +
          `Connection: Upgrade\r\n` +
          `Sec-WebSocket-Key: ${key}\r\n` +
          `Sec-WebSocket-Version: 13\r\n\r\n`
      );
    });

    socket.on('data', (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      if (!handshakeDone) {
        const idx = buf.indexOf('\r\n\r\n');
        if (idx < 0) return;
        const headerStr = buf.subarray(0, idx).toString('utf8');
        if (!headerStr.includes('101')) {
          reject(new Error(`WS handshake failed: ${headerStr.split('\r\n')[0]}`));
          return;
        }
        buf = buf.subarray(idx + 4);
        handshakeDone = true;
        resolve({
          socket,
          send: (obj) => socket.write(encodeClientTextFrame(JSON.stringify(obj))),
          pauseReads: () => socket.pause(),
          destroy: () => socket.destroy(),
        });
      }
      // Parse unmasked server frames while not paused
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
          try {
            onFrame(JSON.parse(payload.toString('utf8')));
          } catch {
            // ignore malformed
          }
        }
      }
    });
  });
}

async function sampleGw2Mem(gw2Http) {
  const m = await scrapePrometheus(gw2Http);
  return {
    ts: Date.now(),
    backpressureDropped: metricVal(m, 'relaygate_outbound_backpressure_dropped'),
    nettyDirectMiB: +(metricVal(m, 'relaygate_netty_direct_memory_bytes') / (1024 * 1024)).toFixed(2),
    jvmDirectMiB: +(metricSum(m, 'jvm_buffer_memory_used_bytes', 'id="direct"') / (1024 * 1024)).toFixed(2),
    jvmHeapMiB: +(metricSum(m, 'jvm_memory_used_bytes', 'area="heap"') / (1024 * 1024)).toFixed(2),
  };
}

async function main() {
  await waitClusterReady({ expectedBusMode: 'kafka' });
  const runId = Date.now().toString(36);
  const slowFramesToBurst = 800;
  const payloadKB = 45;
  console.log(`\n=== Experiment 3: Slow Consumer Backpressure & Direct Memory (runId=${runId}) ===`);

  const userId = `bench3-${runId}`;
  const deviceId = `dev3-${runId}`;
  const token = await issueToken(userId, 'client', deviceId);
  const slowSid = `e3-slow-${runId}`;
  const fastSid = `e3-fast-${runId}`;
  const expireSid = `e3-exp-${runId}`;
  const slowCh = `session:${slowSid}`;
  const fastCh = `session:${fastSid}`;
  const expireCh = `session:${expireSid}`;
  await provisionSessions(token, userId, deviceId, [slowSid, fastSid, expireSid]);

  // 1) Raw TCP slow consumer on gateway-2 (port 8092)
  const slowReceived = [];
  let slowSubscribedResolve;
  const slowSubscribed = new Promise((r) => (slowSubscribedResolve = r));
  const slowClient = await connectRawTcpWs('127.0.0.1', 8092, `/ws?token=${token}`, (frame) => {
    if (frame.frameType === 'subscribed' && frame.channel === slowCh) slowSubscribedResolve();
    if (frame.frameType === 'data' && frame.channel === slowCh) slowReceived.push(frame);
  });
  slowClient.send({ frameType: 'subscribe', channel: slowCh });
  await slowSubscribed;

  // 2) Healthy control consumer on the SAME gateway-2
  const fastSentAt = new Map();
  const fastLatenciesMs = [];
  const fastClient = await connectWs(`${GATEWAYS[1].ws}?token=${token}`, {
    onFrame: (f) => {
      if (f.frameType === 'data' && f.channel === fastCh && fastSentAt.has(f.id)) {
        fastLatenciesMs.push(Date.now() - fastSentAt.get(f.id));
      }
    },
  });
  const fastSubAck = fastClient.waitFrame((f) => f.frameType === 'subscribed' && f.channel === fastCh);
  fastClient.send({ frameType: 'subscribe', channel: fastCh });
  await fastSubAck;

  // Publisher on gateway-1
  const pub = await connectWs(`${GATEWAYS[0].ws}?token=${token}`);

  // Send 10 warmup frames to slow consumer so it establishes lastSeq
  for (let i = 1; i <= 10; i++) {
    pub.send({ frameType: 'data', id: `e3-warm-${runId}-${i}`, channel: slowCh, payload: { seq: i } });
  }
  const warmDeadline = Date.now() + 8000;
  while (slowReceived.length < 10 && Date.now() < warmDeadline) await sleep(50);
  if (slowReceived.length < 10) {
    throw new Error(`Expected 10 warmup frames on slow consumer, got ${slowReceived.length}`);
  }
  const lastSeqBeforePause = slowReceived[slowReceived.length - 1].seq;

  // Freeze TCP reads on slow consumer!
  const beforeSnap = await sampleGw2Mem(GATEWAYS[1].http);
  slowClient.pauseReads();
  console.log(`  Paused slow consumer TCP reads after seq=${lastSeqBeforePause}; blasting ${slowFramesToBurst} x ${payloadKB}KB (~${((slowFramesToBurst * payloadKB) / 1024).toFixed(1)} MB)...`);

  const timeline = [beforeSnap];
  const pollTimer = setInterval(async () => {
    try {
      timeline.push(await sampleGw2Mem(GATEWAYS[1].http));
    } catch {
      // ignore
    }
  }, 500);

  const bigPad = 'Z'.repeat(payloadKB * 1024);
  const fastTotal = 160;
  for (let i = 1; i <= slowFramesToBurst; i++) {
    pub.send({
      frameType: 'data',
      id: `e3-burst-${runId}-${i}`,
      channel: slowCh,
      payload: { idx: i, pad: bigPad },
    });
    if (i % 5 === 0) {
      const fid = `e3-fast-${runId}-${i / 5}`;
      fastSentAt.set(fid, Date.now());
      pub.send({ frameType: 'data', id: fid, channel: fastCh, payload: { fast: i / 5 } });
    }
    if (i % 25 === 0) await sleep(15);
  }

  // Wait for gateway-2 to finish routing burst & let backpressure counters settle
  await sleep(3000);
  const peakSnap = await sampleGw2Mem(GATEWAYS[1].http);
  timeline.push(peakSnap);

  // Destroy stalled TCP connection and sample post-cleanup memory
  slowClient.destroy();
  await sleep(2000);
  clearInterval(pollTimer);
  const afterCloseSnap = await sampleGw2Mem(GATEWAYS[1].http);
  timeline.push(afterCloseSnap);

  // 3) Reconnect to gateway-3 with lastSeqBeforePause and verify 100% lossless RingBuffer replay
  const replayedSeqs = [];
  const replayIds = new Set();
  const gw3PromBefore = await scrapePrometheus(GATEWAYS[2].http);
  const recoverClient = await connectWs(`${GATEWAYS[2].ws}?token=${token}`, {
    onFrame: (f) => {
      if (f.frameType === 'data' && f.channel === slowCh) {
        replayedSeqs.push(f.seq);
        replayIds.add(f.id);
      }
    },
  });
  const caughtUpPromise = recoverClient.waitFrame((f) => f.frameType === 'caught_up' && f.channel === slowCh, 15000, 'caught_up');
  recoverClient.send({ frameType: 'subscribe', channel: slowCh, lastSeq: lastSeqBeforePause });
  const caughtUpFrame = await caughtUpPromise;

  let strictlyOrdered = true;
  for (let i = 1; i < replayedSeqs.length; i++) {
    if (replayedSeqs[i] <= replayedSeqs[i - 1]) strictlyOrdered = false;
  }

  // 4) Trigger real async RingBuffer trim + cursor_expired on expireCh (using REAL firstSeq, not hardcoded 1!)
  const expSubAck = recoverClient.waitFrame((f) => f.frameType === 'subscribed' && f.channel === expireCh);
  recoverClient.send({ frameType: 'subscribe', channel: expireCh });
  await expSubAck;
  const firstExpWait = recoverClient.waitFrame((f) => f.frameType === 'data' && f.id === `e3-exp-${runId}-1`, 8000, 'first expire frame');
  pub.send({ frameType: 'data', id: `e3-exp-${runId}-1`, channel: expireCh, payload: { i: 1 } });
  const firstExpFrame = await firstExpWait;
  const evictedSeq = firstExpFrame.seq;
  const expUnsubAck = recoverClient.waitFrame((f) => f.frameType === 'unsubscribed' && f.channel === expireCh);
  recoverClient.send({ frameType: 'unsubscribe', channel: expireCh });
  await expUnsubAck;

  for (let i = 2; i <= 1250; i++) {
    pub.send({ frameType: 'data', id: `e3-exp-${runId}-${i}`, channel: expireCh, payload: { i } });
    if (i % 100 === 0) await sleep(10);
  }
  await sleep(3000); // allow Hop1+Hop2+async trim to complete
  const zcardAfterTrim = Number(await redisCliAsync('ZCARD', `rg:rb:{${expireCh}}`)) || 0;
  const cursorErrWait = recoverClient.waitFrame((f) => f.frameType === 'error' && f.channel === expireCh, 8000, 'cursor_expired');
  recoverClient.send({ frameType: 'subscribe', channel: expireCh, lastSeq: evictedSeq });
  const cursorErr = await cursorErrWait;

  const gw3PromAfter = await scrapePrometheus(GATEWAYS[2].http);
  const replayTotalDelta = metricVal(gw3PromAfter, 'relaygate_replay_total') - metricVal(gw3PromBefore, 'relaygate_replay_total');
  const replayFramesDelta = metricVal(gw3PromAfter, 'relaygate_replay_frames_total') - metricVal(gw3PromBefore, 'relaygate_replay_frames_total');
  const cursorExpiredDelta = metricVal(gw3PromAfter, 'relaygate_replay_cursor_expired_total') - metricVal(gw3PromBefore, 'relaygate_replay_cursor_expired_total');

  const backpressureDroppedDelta = peakSnap.backpressureDropped - beforeSnap.backpressureDropped;
  const maxNettyDirectMiB = Math.max(...timeline.map((t) => t.nettyDirectMiB));
  const maxJvmDirectMiB = Math.max(...timeline.map((t) => t.jvmDirectMiB));
  const maxJvmHeapMiB = Math.max(...timeline.map((t) => t.jvmHeapMiB));

  const summary = {
    experiment: 'exp3-backpressure-directmem',
    runId,
    slowBurstFrames: slowFramesToBurst,
    payloadKB,
    totalBurstMiB: +((slowFramesToBurst * payloadKB) / 1024).toFixed(1),
    backpressureDroppedDelta,
    memoryStability: {
      before: beforeSnap,
      peakBurst: peakSnap,
      afterClose: afterCloseSnap,
      maxNettyDirectMiB,
      maxJvmDirectMiB,
      maxJvmHeapMiB,
      samplesCount: timeline.length,
    },
    healthyPeerIsolation: {
      expectedFastFrames: fastTotal,
      receivedFastFrames: fastLatenciesMs.length,
      fastLatencyMs: computeStats(fastLatenciesMs),
    },
    reconnectReplayIntegrity: {
      lastSeqBeforePause,
      expectedMissedFrames: slowFramesToBurst,
      replayedUniqueFrames: replayIds.size,
      missingFrames: slowFramesToBurst - replayIds.size,
      strictlyOrdered,
      caughtUpPayload: caughtUpFrame.payload,
    },
    cursorExpiredVerification: {
      evictedSeq,
      zcardAfterTrim,
      errorCode: cursorErr.payload?.code,
      prometheusReplayTotalDelta: replayTotalDelta,
      prometheusReplayFramesDelta: replayFramesDelta,
      prometheusCursorExpiredDelta: cursorExpiredDelta,
    },
  };

  pub.close();
  fastClient.close();
  recoverClient.close();

  const outFile = saveResult('exp3-backpressure.json', summary);
  console.log(JSON.stringify(summary, null, 2));
  console.log(`Saved: ${outFile}`);

  if (
    backpressureDroppedDelta <= 0 ||
    summary.reconnectReplayIntegrity.missingFrames !== 0 ||
    !strictlyOrdered ||
    zcardAfterTrim === 0 ||
    zcardAfterTrim > 1200 ||
    cursorErr.payload?.code !== 'cursor_expired'
  ) {
    process.exitCode = 1;
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
