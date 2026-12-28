import { execFile, execFileSync } from 'node:child_process';
import { promisify } from 'node:util';
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const execFileAsync = promisify(execFile);

export const ROOT_DIR = resolve(dirname(fileURLToPath(import.meta.url)), '../..');
export const COMPOSE_FILE = resolve(ROOT_DIR, 'deploy/docker-compose.yml');
export const RESULTS_DIR = resolve(ROOT_DIR, 'scripts/results');

export const CONTROL_URL = process.env.CONTROL_URL || 'http://127.0.0.1:8081';
export const GATEWAYS = [
  { id: 'gw-1', service: 'gateway-1', http: 'http://127.0.0.1:8080', ws: 'ws://127.0.0.1:8090/ws' },
  { id: 'gw-2', service: 'gateway-2', http: 'http://127.0.0.1:8082', ws: 'ws://127.0.0.1:8092/ws' },
  { id: 'gw-3', service: 'gateway-3', http: 'http://127.0.0.1:8083', ws: 'ws://127.0.0.1:8093/ws' },
];

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export async function postJson(url, body, token) {
  const headers = { 'Content-Type': 'application/json' };
  if (token) headers.Authorization = `Bearer ${token}`;
  const res = await fetch(url, { method: 'POST', headers, body: JSON.stringify(body) });
  if (!res.ok) throw new Error(`POST ${url} failed: ${res.status} ${await res.text()}`);
  return res.json();
}

export async function getJson(url, token) {
  const headers = token ? { Authorization: `Bearer ${token}` } : {};
  const res = await fetch(url, { headers });
  if (!res.ok) throw new Error(`GET ${url} failed: ${res.status} ${await res.text()}`);
  return res.json();
}

export async function issueToken(userId, role = 'client', deviceId = 'bench-dev') {
  const res = await postJson(`${CONTROL_URL}/api/v1/auth/token`, { userId, role, deviceId });
  return res.token;
}

export async function provisionSessions(token, userId, deviceId, sessionIds) {
  await postJson(`${CONTROL_URL}/api/v1/devices`, { deviceId, ownerUserId: userId, name: deviceId }, token);
  const batchSize = 15;
  for (let i = 0; i < sessionIds.length; i += batchSize) {
    const chunk = sessionIds.slice(i, i + batchSize);
    await Promise.all(
      chunk.map((sessionId) =>
        postJson(`${CONTROL_URL}/api/v1/sessions`, { sessionId, deviceId, ownerUserId: userId, title: sessionId }, token)
      )
    );
  }
}

export function connectWs(url, { onFrame, onClose, onError, timeoutMs = 8000 } = {}) {
  return new Promise((resolvePromise, reject) => {
    const ws = new WebSocket(url);
    const waiters = new Set();
    let settled = false;
    const timer = setTimeout(() => {
      if (!settled) {
        settled = true;
        reject(new Error(`WS connect timeout: ${url}`));
      }
    }, timeoutMs);

    ws.addEventListener('message', (ev) => {
      let frame;
      try {
        frame = JSON.parse(ev.data);
      } catch {
        return;
      }
      if (onFrame) onFrame(frame);
      for (const w of [...waiters]) {
        if (w.predicate(frame)) {
          waiters.delete(w);
          clearTimeout(w.timer);
          w.resolve(frame);
        }
      }
    });

    ws.addEventListener('close', (ev) => {
      for (const w of [...waiters]) {
        waiters.delete(w);
        clearTimeout(w.timer);
        w.reject(new Error(`WS closed (${ev.code}) while waiting for ${w.label}`));
      }
      if (onClose) onClose(ev);
    });

    ws.addEventListener('error', (err) => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        reject(err);
      }
      if (onError) onError(err);
    });

    ws.addEventListener('open', () => {
      settled = true;
      clearTimeout(timer);
      resolvePromise({
        raw: ws,
        isOpen: () => ws.readyState === WebSocket.OPEN,
        send: (obj) => {
          if (ws.readyState !== WebSocket.OPEN) {
            throw new Error(`WS not open (state=${ws.readyState})`);
          }
          ws.send(JSON.stringify(obj));
        },
        waitFrame: (predicate, waitMs = 5000, label = 'frame') =>
          new Promise((res, rej) => {
            const entry = { predicate, resolve: res, reject: rej, label, timer: null };
            entry.timer = setTimeout(() => {
              waiters.delete(entry);
              rej(new Error(`Timed out waiting for ${label} (${waitMs}ms)`));
            }, waitMs);
            waiters.add(entry);
          }),
        close: () => {
          try {
            ws.close();
          } catch {
            // ignore
          }
        },
      });
    });
  });
}

export async function scrapePrometheus(httpUrl) {
  const res = await fetch(`${httpUrl}/actuator/prometheus`);
  if (!res.ok) throw new Error(`Prometheus scrape ${httpUrl} failed: ${res.status}`);
  const text = await res.text();
  const metrics = new Map();
  for (const line of text.split('\n')) {
    if (!line || line.startsWith('#')) continue;
    const sp = line.lastIndexOf(' ');
    if (sp <= 0) continue;
    const key = line.slice(0, sp).trim();
    const val = Number(line.slice(sp + 1).trim());
    if (!Number.isNaN(val)) metrics.set(key, val);
  }
  return metrics;
}

export function metricVal(map, name, labelSubstring = '') {
  if (!labelSubstring) {
    if (map.has(name)) return map.get(name);
    for (const [k, v] of map.entries()) {
      if (k === name || k.startsWith(`${name}{`)) return v;
    }
    return 0;
  }
  for (const [k, v] of map.entries()) {
    if (k.startsWith(`${name}{`) && k.includes(labelSubstring)) return v;
  }
  return 0;
}

export function metricSum(map, name, labelSubstring = '') {
  let sum = 0;
  for (const [k, v] of map.entries()) {
    if ((k === name || k.startsWith(`${name}{`)) && (!labelSubstring || k.includes(labelSubstring))) {
      sum += v;
    }
  }
  return sum;
}

/**
 * Computes standard Prometheus histogram_quantile(q, deltaBuckets) from scraped `_bucket{le="..."}` counters.
 */
export function histogramQuantile(beforeMap, afterMap, bucketMetricName, q, labelFilter = '') {
  const buckets = [];
  for (const [k, afterVal] of afterMap.entries()) {
    if (!k.startsWith(`${bucketMetricName}{`)) continue;
    if (labelFilter && !k.includes(labelFilter)) continue;
    const match = k.match(/le="([^"]+)"/);
    if (!match) continue;
    const le = match[1] === '+Inf' ? Infinity : Number(match[1]);
    const beforeVal = beforeMap ? beforeMap.get(k) || 0 : 0;
    buckets.push({ le, count: Math.max(0, afterVal - beforeVal) });
  }
  if (!buckets.length) return 0;
  buckets.sort((a, b) => a.le - b.le);
  const total = buckets[buckets.length - 1].count;
  if (total <= 0) return 0;
  const rank = q * total;
  let prevBound = 0;
  let prevCount = 0;
  for (const b of buckets) {
    if (b.count >= rank) {
      if (!Number.isFinite(b.le)) return prevBound;
      const bucketCount = b.count - prevCount;
      if (bucketCount <= 0) return b.le;
      return prevBound + ((rank - prevCount) / bucketCount) * (b.le - prevBound);
    }
    prevBound = Number.isFinite(b.le) ? b.le : prevBound;
    prevCount = b.count;
  }
  return prevBound;
}

export function computeStats(values) {
  if (!values.length) {
    return { count: 0, min: 0, avg: 0, p50: 0, p90: 0, p95: 0, p99: 0, max: 0 };
  }
  const sorted = [...values].sort((a, b) => a - b);
  const n = sorted.length;
  const sum = sorted.reduce((a, b) => a + b, 0);
  const pick = (q) => sorted[Math.min(n - 1, Math.floor(n * q))];
  return {
    count: n,
    min: +sorted[0].toFixed(2),
    avg: +(sum / n).toFixed(2),
    p50: +pick(0.50).toFixed(2),
    p90: +pick(0.90).toFixed(2),
    p95: +pick(0.95).toFixed(2),
    p99: +pick(0.99).toFixed(2),
    max: +sorted[n - 1].toFixed(2),
  };
}

export function dockerCompose(args, envExtra = {}) {
  return execFileSync('docker', ['compose', '-f', COMPOSE_FILE, ...args], {
    cwd: ROOT_DIR,
    env: { ...process.env, ...envExtra },
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
  }).trim();
}

export async function dockerComposeAsync(args, envExtra = {}) {
  const { stdout } = await execFileAsync('docker', ['compose', '-f', COMPOSE_FILE, ...args], {
    cwd: ROOT_DIR,
    env: { ...process.env, ...envExtra },
    encoding: 'utf8',
  });
  return stdout.trim();
}

export function redisCli(...args) {
  return dockerCompose(['exec', '-T', 'redis', 'redis-cli', ...args]);
}

export async function redisCliAsync(...args) {
  return dockerComposeAsync(['exec', '-T', 'redis', 'redis-cli', ...args]);
}

export async function sampleDockerStatsAsync(services = ['gateway-1', 'gateway-2', 'gateway-3']) {
  const resolved = await Promise.all(
    services.map(async (s) => ({ s, id: await dockerComposeAsync(['ps', '-q', s]) }))
  );
  const ids = resolved.filter((x) => x.id);
  if (!ids.length) return {};
  const { stdout } = await execFileAsync(
    'docker',
    ['stats', '--no-stream', '--format', '{{json .}}', ...ids.map((x) => x.id)],
    { encoding: 'utf8' }
  );
  const byId = new Map(ids.map((x) => [x.id.slice(0, 12), x.s]));
  const result = {};
  for (const line of stdout.trim().split('\n').filter(Boolean)) {
    const row = JSON.parse(line);
    const svc = byId.get(row.ID.slice(0, 12)) || row.Name;
    const cpuPct = parseFloat(String(row.CPUPerc || '0').replace('%', '')) || 0;
    const memRaw = String(row.MemUsage || '0MiB').split('/')[0].trim();
    const memMiB = memRaw.endsWith('GiB')
      ? parseFloat(memRaw) * 1024
      : parseFloat(memRaw) || 0;
    result[svc] = { cpuPct: +cpuPct.toFixed(2), memMiB: +memMiB.toFixed(1) };
  }
  return result;
}

export async function waitClusterReady({ expectedBusMode, timeoutMs = 90000 } = {}) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const stats = await Promise.all(GATEWAYS.map((g) => getJson(`${g.http}/api/v1/stats`)));
      const modeOk = !expectedBusMode || stats.every((s) => s.busMode === expectedBusMode);
      const slotOk =
        expectedBusMode !== 'kafka' ||
        (stats.every((s) => s.slotLeaseHealthy === true) && new Set(stats.map((s) => s.claimedTopic)).size === 3);
      if (modeOk && slotOk) return stats;
    } catch {
      // retry
    }
    await sleep(1000);
  }
  throw new Error(`Cluster did not become ready within ${timeoutMs}ms (expectedBusMode=${expectedBusMode})`);
}

export function saveResult(filename, data) {
  mkdirSync(RESULTS_DIR, { recursive: true });
  const path = resolve(RESULTS_DIR, filename);
  writeFileSync(path, JSON.stringify(data, null, 2) + '\n', 'utf8');
  return path;
}
