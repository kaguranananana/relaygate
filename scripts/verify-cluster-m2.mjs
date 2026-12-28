#!/usr/bin/env node
/**
 * Live 3-node Docker cluster verification script for RelayGate M2:
 * 1) Verifies all 3 gateways claimed distinct instance topic slots with healthy TTL leases.
 * 2) Issues JWTs, registers device/session ownership in MySQL control plane with Bearer auth.
 * 3) Proves ACL rejects bob on both Gateway WS subscribe AND Control Plane cold replay/hijack.
 * 4) Proves cross-instance two-hop Kafka routing: Daemon on gateway-1 -> Mobile on gateway-2.
 * 5) Proves offline persist self-fallback: publish while unsubscribed -> reconnect on gateway-3 -> RingBuffer replay.
 * 6) Proves MySQL EventBatch idempotent archiving + authorized cursor-paginated cold replay.
 */

const CONTROL = process.env.CONTROL_URL || 'http://127.0.0.1:8081';
const GW1_HTTP = 'http://127.0.0.1:8080';
const GW2_HTTP = 'http://127.0.0.1:8082';
const GW3_HTTP = 'http://127.0.0.1:8083';
const GW1_WS = 'ws://127.0.0.1:8090/ws';
const GW2_WS = 'ws://127.0.0.1:8092/ws';
const GW3_WS = 'ws://127.0.0.1:8093/ws';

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

function connectWs(url) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url);
    const queue = [];
    const waiters = [];

    ws.addEventListener('message', (ev) => {
      const frame = JSON.parse(ev.data);
      const idx = waiters.findIndex((w) => w.predicate(frame));
      if (idx >= 0) {
        const [waiter] = waiters.splice(idx, 1);
        clearTimeout(waiter.timer);
        waiter.resolve(frame);
      } else {
        queue.push(frame);
      }
    });

    ws.addEventListener('open', () => {
      resolve({
        send: (obj) => ws.send(JSON.stringify(obj)),
        awaitFrame: (predicate, timeoutMs = 8000) => {
          const existing = queue.findIndex(predicate);
          if (existing >= 0) return Promise.resolve(queue.splice(existing, 1)[0]);
          return new Promise((res, rej) => {
            const timer = setTimeout(() => rej(new Error('Timed out waiting for WS frame')), timeoutMs);
            waiters.push({ predicate, resolve: res, timer });
          });
        },
        close: () => ws.close(),
      });
    });
    ws.addEventListener('error', (err) => reject(err));
  });
}

function assert(cond, msg) {
  if (!cond) throw new Error(`ASSERTION FAILED: ${msg}`);
}

async function main() {
  console.log('[1/6] Checking 3-node gateway slot claims...');
  const stats = await Promise.all([
    getJson(`${GW1_HTTP}/api/v1/stats`),
    getJson(`${GW2_HTTP}/api/v1/stats`),
    getJson(`${GW3_HTTP}/api/v1/stats`),
  ]);
  const claimedTopics = new Set(stats.map((s) => s.claimedTopic));
  console.log('  Gateway stats:', stats.map((s) => `${s.instanceId}->${s.claimedTopic} (healthy=${s.slotLeaseHealthy})`).join(', '));
  assert(claimedTopics.size === 3, `Expected 3 distinct claimed topics, got ${[...claimedTopics]}`);
  assert(stats.every((s) => s.slotLeaseHealthy === true), 'All 3 slot leases must be healthy');

  console.log('[2/6] Issuing JWTs & registering ownership in MySQL control plane...');
  const suffix = Date.now();
  const deviceId = `mac-${suffix}`;
  const sessionId = `s-${suffix}`;
  const sessionCh = `session:${sessionId}`;

  const { token: aliceToken } = await postJson(`${CONTROL}/api/v1/auth/token`, { userId: 'alice', role: 'client', deviceId });
  const { token: bobToken } = await postJson(`${CONTROL}/api/v1/auth/token`, { userId: 'bob', role: 'client', deviceId: 'other' });

  await postJson(`${CONTROL}/api/v1/devices`, { deviceId, ownerUserId: 'alice', name: 'MacBook' }, aliceToken);
  await postJson(`${CONTROL}/api/v1/sessions`, { sessionId, deviceId, ownerUserId: 'alice', title: 'M2 Verify' }, aliceToken);

  console.log('[3/6] Verifying Gateway WS ACL & Control Plane HTTP ACL both reject bob...');
  const bobWs = await connectWs(`${GW2_WS}?token=${bobToken}`);
  bobWs.send({ frameType: 'subscribe', channel: sessionCh });
  const errFrame = await bobWs.awaitFrame((f) => f.frameType === 'error');
  assert(errFrame.payload.code === 'unauthorized', `Expected unauthorized for bob, got ${JSON.stringify(errFrame)}`);
  bobWs.close();

  const bobColdResp = await fetch(`${CONTROL}/api/v1/channels/${encodeURIComponent(sessionCh)}/events?afterSeq=0`, {
    headers: { Authorization: `Bearer ${bobToken}` },
  });
  assert(bobColdResp.status === 403, `Expected 403 for bob cold replay, got ${bobColdResp.status}`);

  console.log('[4/6] Verifying cross-instance two-hop routing (gateway-1 -> Kafka -> gateway-2)...');
  const mobileGw2 = await connectWs(`${GW2_WS}?token=${aliceToken}`);
  mobileGw2.send({ frameType: 'subscribe', channel: sessionCh });
  await mobileGw2.awaitFrame((f) => f.frameType === 'subscribed');

  const daemonGw1 = await connectWs(`${GW1_WS}?token=${aliceToken}`);
  daemonGw1.send({
    frameType: 'data',
    id: `cross-1-${suffix}`,
    channel: sessionCh,
    seq: 1,
    payload: { delta: 'hello across two hops!' },
  });
  const liveFrame = await mobileGw2.awaitFrame((f) => f.frameType === 'data' && f.id === `cross-1-${suffix}`);
  assert(liveFrame.seq === 1, `Expected seq=1, got ${liveFrame.seq}`);
  console.log(`  Delivered cross-node frame id=${liveFrame.id} seq=${liveFrame.seq}`);

  console.log('[5/6] Verifying offline persist self-fallback + replay on gateway-3...');
  mobileGw2.close();
  await new Promise((r) => setTimeout(r, 400));

  daemonGw1.send({
    frameType: 'data',
    id: `offline-2-${suffix}`,
    channel: sessionCh,
    seq: 2,
    payload: { delta: 'buffered via self-fallback!' },
  });
  await new Promise((r) => setTimeout(r, 800));

  const mobileGw3 = await connectWs(`${GW3_WS}?token=${aliceToken}`);
  mobileGw3.send({ frameType: 'subscribe', channel: sessionCh, lastSeq: 1 });
  await mobileGw3.awaitFrame((f) => f.frameType === 'subscribed');
  const replayed = await mobileGw3.awaitFrame((f) => f.frameType === 'data' && f.id === `offline-2-${suffix}`);
  await mobileGw3.awaitFrame((f) => f.frameType === 'caught_up');
  assert(replayed.seq === 2, `Expected replayed seq=2, got ${replayed.seq}`);
  console.log(`  Replayed offline frame on gateway-3 id=${replayed.id} seq=${replayed.seq}`);

  console.log('[6/6] Verifying MySQL EventBatch idempotency & authorized cursor-paginated cold replay...');
  const batch = [
    { channel: sessionCh, seq: 1, messageId: `cross-1-${suffix}`, senderId: `daemon:${deviceId}`, payload: { delta: '1' }, serverTimestamp: Date.now() },
    { channel: sessionCh, seq: 2, messageId: `offline-2-${suffix}`, senderId: `daemon:${deviceId}`, payload: { delta: '2' }, serverTimestamp: Date.now() },
  ];
  const r1 = await postJson(`${CONTROL}/api/v1/events/batch`, { events: batch }, aliceToken);
  const r2 = await postJson(`${CONTROL}/api/v1/events/batch`, { events: batch }, aliceToken);
  assert(r1.inserted === 2 && r2.inserted === 0, `Expected idempotent 2 then 0, got ${r1.inserted}/${r2.inserted}`);

  const coldPage = await getJson(`${CONTROL}/api/v1/channels/${encodeURIComponent(sessionCh)}/events?afterSeq=0&limit=10`, aliceToken);
  assert(coldPage.items.length === 2 && coldPage.nextSeq === 2, `Unexpected cold replay: ${JSON.stringify(coldPage)}`);

  daemonGw1.close();
  mobileGw3.close();
  console.log('ALL 6 LIVE 3-NODE CLUSTER CHECKS PASSED!');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
