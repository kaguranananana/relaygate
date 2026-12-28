#!/usr/bin/env node
/**
 * One-command runner for all 4 RelayGate M3 benchmark experiments against the live 3-node Docker cluster.
 */

import { execFileSync } from 'node:child_process';
import { resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { dockerCompose, redisCli, sleep, waitClusterReady } from './common.mjs';

const BENCH_DIR = dirname(fileURLToPath(import.meta.url));

function runNode(script, args = []) {
  execFileSync('node', [resolve(BENCH_DIR, script), ...args], { stdio: 'inherit' });
}

async function resetTopicsAndGateways({ busMode, springProfiles = '', allowNaiveRouting = 'false' }) {
  dockerCompose(['stop', 'gateway-1', 'gateway-2', 'gateway-3']);
  // Reset Kafka topics so neither busMode inherits backlog from the previous experiment
  dockerCompose([
    'exec', '-T', 'kafka', '/bin/sh', '-c',
    'for t in rg.bus rg.inst.0 rg.inst.1 rg.inst.2; do /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --if-exists --topic $t; done',
  ]);
  await sleep(1500);
  dockerCompose([
    'exec', '-T', 'kafka', '/bin/sh', '-c',
    'for t in rg.bus rg.inst.0 rg.inst.1 rg.inst.2; do /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic $t --partitions 6 --replication-factor 1; done',
  ]);
  redisCli('FLUSHDB');
  dockerCompose(['up', '-d', '--force-recreate', 'gateway-1', 'gateway-2', 'gateway-3'], {
    RELAYGATE_BUS_MODE: busMode,
    RELAYGATE_SPRING_PROFILES: springProfiles,
    RELAYGATE_BENCH_ALLOW_NAIVE_ROUTING: allowNaiveRouting,
  });
  await waitClusterReady({ expectedBusMode: busMode });
  // Allow Kafka consumer group initial rebalance (default 3s) to settle cleanly
  await sleep(4500);
}

async function main() {
  // 1A) Experiment 1 - Broadcast baseline
  console.log('\n>>> [Exp 1A] Switching cluster to RELAYGATE_BUS_MODE=kafka-broadcast (clean topics)...');
  await resetTopicsAndGateways({ busMode: 'kafka-broadcast' });
  runNode('exp1-broadcast-vs-twohop.mjs');

  // 1B) Experiment 1 - Two-hop precision routing
  console.log('\n>>> [Exp 1B] Switching cluster to RELAYGATE_BUS_MODE=kafka (clean topics)...');
  await resetTopicsAndGateways({ busMode: 'kafka' });
  runNode('exp1-broadcast-vs-twohop.mjs');

  // 2A) Experiment 2 - Production Dual-Key Lua RefCount
  console.log('\n>>> [Exp 2A] Running Sub/Unsub Race Probe on Production Dual-Key Lua...');
  runNode('exp2-sub-unsub-race.mjs', ['--label', 'lua-refcount']);

  // 2B) Experiment 2 - Naive check-local-then-SREM baseline
  console.log('\n>>> [Exp 2B] Switching cluster to bench-naive-routing baseline...');
  await resetTopicsAndGateways({ busMode: 'kafka', springProfiles: 'bench-naive-routing', allowNaiveRouting: 'true' });
  runNode('exp2-sub-unsub-race.mjs', ['--label', 'naive-srem']);

  // Restore production profile for Exp 3 & Exp 4
  console.log('\n>>> Restoring production kafka two-hop cluster for Exp 3 & Exp 4...');
  await resetTopicsAndGateways({ busMode: 'kafka' });

  // 3) Experiment 3 - Slow Consumer Backpressure & Direct Memory
  console.log('\n>>> [Exp 3] Running Slow Consumer Backpressure & Direct Memory...');
  runNode('exp3-backpressure-directmem.mjs');

  // 4) Experiment 4 - Graceful Shutdown vs SIGKILL
  console.log('\n>>> [Exp 4] Running Graceful Shutdown vs Violent SIGKILL...');
  runNode('exp4-graceful-vs-sigkill.mjs');

  console.log('\nALL 4 M3 BENCHMARK EXPERIMENTS COMPLETED!');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
