#!/usr/bin/env node
/**
 * Phase 2 E2E verification: Real LocalAgentDaemon (gw-1) <-> Kafka 2-hop <-> Client (gw-2).
 * Uses ONLY newly created, side-effect-free test sessions in /tmp/rg-codex-probe.
 * Never touches existing user desktop sessions or logs tokens/prompts.
 */
import { spawn } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import { resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { connectWs, sleep } from './bench/common.mjs';

const ROOT_DIR = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const RESULTS_DIR = resolve(ROOT_DIR, 'scripts/results/agent-infra');
const CONTROL_URL = process.env.RG_CONTROL_URL || 'http://127.0.0.1:18081';
const GW1_WS = 'ws://127.0.0.1:18090/ws';
const GW2_WS = 'ws://127.0.0.1:18092/ws';
const DAEMON_JAR = resolve(ROOT_DIR, 'relaygate-daemon/target/relaygate-daemon-0.1.0-SNAPSHOT.jar');

async function postJson(url, body, token) {
  const headers = { 'Content-Type': 'application/json' };
  if (token) headers.Authorization = `Bearer ${token}`;
  const res = await fetch(url, { method: 'POST', headers, body: JSON.stringify(body) });
  if (!res.ok) throw new Error(`POST ${url} failed: ${res.status} ${await res.text()}`);
  return res.json();
}

async function runSingleEngine(client, daemonCh, sessionCh, engine, promptText, runOpts = {}) {
  const runId = `${engine}-${Date.now().toString(36)}`;
  const correlationId = `corr-${runId}`;
  const events = [];
  let firstDeltaRecvMs = null;
  let firstDeltaMeta = null;
  let outputText = '';
  let exitFrame = null;

  const done = new Promise((res, rej) => {
    const timer = setTimeout(() => rej(new Error(`Timeout waiting for ${engine} exit`)), 45000);
    const listener = (f) => {
      if (f.frameType !== 'data' || f.channel !== sessionCh) return;
      if (f.payload?.runId !== runId) return;
      events.push(f);
      if (f.payload?.type === 'chunk') {
        if (firstDeltaRecvMs === null) {
          firstDeltaRecvMs = Date.now();
          firstDeltaMeta = f.meta || {};
        }
        outputText += f.payload.delta || '';
      }
      if (f.payload?.type === 'exit' || f.payload?.type === 'error') {
        exitFrame = f;
        clearTimeout(timer);
        res();
      }
    };
    runOpts.listeners.add(listener);
    runOpts.cleanup = () => runOpts.listeners.delete(listener);
  });

  const sentMs = Date.now();
  client.send({
    frameType: 'data',
    id: `ui-${runId}`,
    channel: daemonCh,
    ackRequired: true,
    meta: { correlationId, requestAtMs: sentMs },
    payload: {
      type: 'prompt',
      engine,
      runId,
      sessionChannel: sessionCh,
      content: promptText,
      ephemeral: runOpts.ephemeral ?? false,
    },
  });

  await done;
  runOpts.cleanup();
  const firstDeltaToClientMs = (firstDeltaRecvMs && typeof firstDeltaMeta?.firstDeltaAtMs === 'number')
    ? firstDeltaRecvMs - firstDeltaMeta.firstDeltaAtMs
    : null;
  return {
    engine,
    runId,
    correlationId,
    status: exitFrame?.payload?.status || `exit_${exitFrame?.payload?.exitCode}`,
    exitType: exitFrame?.payload?.type,
    engineTtftMs: firstDeltaMeta?.engineTtftMs ?? null,
    firstDeltaToClientMs,
    totalClientMs: Date.now() - sentMs,
    outputLength: outputText.length,
    outputMatchesExpected: runOpts.expected ? outputText.includes(runOpts.expected) : true,
    firstDeltaMarked: Boolean(firstDeltaMeta?.firstDelta),
    eventCount: events.length,
  };
}

async function main() {
  mkdirSync('/tmp/rg-codex-probe', { recursive: true });
  const runTag = Date.now().toString(36);
  const aliceId = `e2e-alice-${runTag}`;
  const bobId = `e2e-bob-${runTag}`;
  const deviceId = `dev-e2e-${runTag}`;
  const sessionId = `ses-e2e-${runTag}`;
  const daemonCh = `daemon:${deviceId}`;
  const sessionCh = `session:${sessionId}`;

  const { token: aliceToken } = await postJson(`${CONTROL_URL}/api/v1/auth/token`, { userId: aliceId, role: 'client', deviceId });
  const { token: daemonToken } = await postJson(`${CONTROL_URL}/api/v1/auth/token`, { userId: aliceId, role: 'daemon', deviceId });
  const { token: bobToken } = await postJson(`${CONTROL_URL}/api/v1/auth/token`, { userId: bobId, role: 'client', deviceId: `other-${runTag}` });

  await postJson(`${CONTROL_URL}/api/v1/devices`, { deviceId, ownerUserId: aliceId, name: 'E2E Probe Mac' }, aliceToken);
  await postJson(`${CONTROL_URL}/api/v1/sessions`, { sessionId, deviceId, ownerUserId: aliceId, title: 'Agent E2E Test' }, aliceToken);

  const daemon = spawn('java', ['-jar', DAEMON_JAR, GW1_WS, deviceId, CONTROL_URL, daemonToken], {
    env: { ...process.env, RELAYGATE_WORKDIR: '/tmp/rg-codex-probe' },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let daemonReady = false;
  daemon.stdout.on('data', (chunk) => {
    if (String(chunk).includes('connected to')) daemonReady = true;
  });

  const listeners = new Set();
  const aliceClient = await connectWs(`${GW2_WS}?token=${aliceToken}`, {
    onFrame: (f) => listeners.forEach((fn) => fn(f)),
  });
  const bobClient = await connectWs(`${GW2_WS}?token=${bobToken}`);

  try {
    const readyDeadline = Date.now() + 15000;
    while (!daemonReady && Date.now() < readyDeadline) await sleep(100);
    if (!daemonReady) throw new Error('Test daemon failed to connect to gw-1');
    await sleep(600); // wait for daemon SUBSCRIBE route propagation

    const subAck = aliceClient.waitFrame((f) => f.frameType === 'subscribed' && f.channel === sessionCh);
    aliceClient.send({ frameType: 'subscribe', channel: sessionCh });
    await subAck;

    // 1) Cross-user ACL check: Bob MUST be denied subscribing to Alice's session
    const bobErrWait = bobClient.waitFrame((f) => f.frameType === 'error' && f.channel === sessionCh, 5000);
    bobClient.send({ frameType: 'subscribe', channel: sessionCh });
    const bobErr = await bobErrWait;
    const aclIsolated = bobErr.payload?.code === 'unauthorized';

    // 2) Capabilities check
    const capsWait = aliceClient.waitFrame((f) => f.frameType === 'data' && f.channel === sessionCh && f.payload?.type === 'capabilities', 8000);
    aliceClient.send({ frameType: 'data', id: `caps-${runTag}`, channel: daemonCh, payload: { type: 'capabilities', sessionChannel: sessionCh } });
    const capsFrame = await capsWait;

    // 3) Invalid / fabricated approval_response must be rejected cleanly
    const aprRejWait = aliceClient.waitFrame((f) => f.frameType === 'data' && f.channel === sessionCh && f.payload?.type === 'approval_rejected', 8000);
    aliceClient.send({
      frameType: 'data', id: `apr-fake-${runTag}`, channel: daemonCh,
      payload: { type: 'approval_response', sessionChannel: sessionCh, runId: 'fake-run', approvalId: 'apr-nonexistent', decision: 'accept' },
    });
    const aprRej = await aprRejWait;

    // 4) Real shell run
    const shellRes = await runSingleEngine(aliceClient, daemonCh, sessionCh, 'shell', 'echo RELAYGATE_SHELL_OK', {
      listeners, expected: 'RELAYGATE_SHELL_OK',
    });

    // 5) Real Codex App Server run (ephemeral, read-only, no tools)
    const codexRes = await runSingleEngine(aliceClient, daemonCh, sessionCh, 'codex',
      'Reply with exactly RELAYGATE_CODEX_E2E_OK and do not call any tools.', {
        listeners, expected: 'RELAYGATE_CODEX_E2E_OK', ephemeral: true,
      });

    // 6) Real Antigravity ACP run (new session, no tools)
    const agyRes = await runSingleEngine(aliceClient, daemonCh, sessionCh, 'antigravity',
      'Reply with exactly RELAYGATE_AGY_E2E_OK and do not call any tools.', {
        listeners, expected: 'RELAYGATE_AGY_E2E_OK',
      });

    // 7) Diagnostics metadata check (verify sanitized: no delta/content/token fields)
    const diagWait = aliceClient.waitFrame((f) => f.frameType === 'data' && f.channel === sessionCh && f.payload?.type === 'diagnostics', 8000);
    aliceClient.send({ frameType: 'data', id: `diag-${runTag}`, channel: daemonCh, payload: { type: 'diagnostics', sessionChannel: sessionCh } });
    const diagFrame = await diagWait;
    const diagEvents = diagFrame.payload?.events || [];
    const diagSanitized = diagEvents.every((e) => !('delta' in e) && !('content' in e) && !('token' in e) && !('command' in e));

    const summary = {
      timestamp: new Date().toISOString(),
      topology: 'daemon(gw-1) -> Kafka 2-hop -> client(gw-2)',
      aclCrossUserIsolated: aclIsolated,
      capabilities: capsFrame.payload?.engines,
      invalidApprovalRejected: aprRej.payload?.status === 'not_found',
      runs: { shell: shellRes, codex: codexRes, antigravity: agyRes },
      diagnostics: { count: diagEvents.length, boundedMax: 100, sanitized: diagSanitized },
    };

    mkdirSync(RESULTS_DIR, { recursive: true });
    const outPath = resolve(RESULTS_DIR, `agent-e2e-${runTag}.json`);
    writeFileSync(outPath, JSON.stringify(summary, null, 2) + '\n', 'utf8');
    console.log(JSON.stringify(summary, null, 2));
    console.log(`Saved: ${outPath}`);

    if (!aclIsolated || !summary.invalidApprovalRejected || !diagSanitized ||
        !shellRes.outputMatchesExpected || !codexRes.outputMatchesExpected || !agyRes.outputMatchesExpected) {
      process.exitCode = 1;
    }
  } finally {
    aliceClient.close();
    bobClient.close();
    daemon.kill('SIGTERM');
  }
}

main().catch((err) => { console.error(err); process.exit(1); });
