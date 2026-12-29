#!/usr/bin/env node
/**
 * RelayGate local loopback-only Sidecar template for Antigravity native desktop sessions.
 *
 * Security invariants:
 * - Binds strictly to 127.0.0.1 (never 0.0.0.0).
 * - Requires constant-time verified Bearer token (RELAYGATE_AGY_SIDECAR_TOKEN).
 * - Enforces explicit conversationId allowlist (RELAYGATE_SIDECAR_ALLOWED_CONVERSATIONS).
 * - Invokes agentapi via execFile argument array (NEVER shell string interpolation).
 * - Verifies response.sendMessage.recipientId === conversationId.
 * - Deduplicates in-memory by clientRequestId to prevent duplicate native sends on retry.
 */
import http from 'node:http';
import crypto from 'node:crypto';
import fs from 'node:fs';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';

const execFileAsync = promisify(execFile);

const PORT = Number(process.env.RELAYGATE_SIDECAR_PORT || '18765');
const HOST = '127.0.0.1';
const TOKEN = (process.env.RELAYGATE_AGY_SIDECAR_TOKEN || '').trim();
const AGENTAPI_BIN = (process.env.RELAYGATE_AGENTAPI_BIN || 'agentapi').trim();
const ALLOWED_RAW = (process.env.RELAYGATE_SIDECAR_ALLOWED_CONVERSATIONS || '').trim();
const ALLOWED_CONVERSATIONS = new Set(
  ALLOWED_RAW.split(',').map((s) => s.trim()).filter((s) => s && s !== '*')
);
const DYNAMIC_ALLOWED_CONVERSATIONS = new Set();
const BINDINGS_FILE = (process.env.RELAYGATE_SIDECAR_BINDINGS_FILE || '').trim();
const CONVERSATION_ID_RE = /^[A-Za-z0-9._-]+$/;
const MODEL_ID_RE = /^[A-Za-z0-9._-]+$/;
const MAX_BODY_BYTES = 128 * 1024;

function isConversationAllowed(conversationId) {
  if (ALLOWED_CONVERSATIONS.has(conversationId) || DYNAMIC_ALLOWED_CONVERSATIONS.has(conversationId)) {
    return true;
  }
  if (!BINDINGS_FILE) {
    return false;
  }
  try {
    const raw = fs.readFileSync(BINDINGS_FILE, 'utf8');
    const parsed = JSON.parse(raw);
    const list = Array.isArray(parsed) ? parsed : (Array.isArray(parsed.bindings) ? parsed.bindings : []);
    return list.some((b) => b && b.source === 'antigravity_desktop' && b.nativeSessionId === conversationId);
  } catch {
    return false;
  }
}

if (!TOKEN) {
  console.error('[relaygate-agy-bridge] RELAYGATE_AGY_SIDECAR_TOKEN is required');
  process.exit(1);
}

const receiptsByRequestId = new Map();

function constantTimeTokenMatch(headerValue) {
  if (!headerValue || !headerValue.startsWith('Bearer ')) {
    return false;
  }
  const provided = Buffer.from(headerValue.slice('Bearer '.length).trim(), 'utf8');
  const expected = Buffer.from(TOKEN, 'utf8');
  if (provided.length !== expected.length) {
    return false;
  }
  return crypto.timingSafeEqual(provided, expected);
}

function sendJson(res, status, body) {
  const payload = JSON.stringify(body);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(payload),
    'Cache-Control': 'no-store',
  });
  res.end(payload);
}

function readJsonBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        req.destroy();
        reject(Object.assign(new Error('request body too large'), { status: 413 }));
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      try {
        resolve(JSON.parse(Buffer.concat(chunks).toString('utf8') || '{}'));
      } catch {
        reject(Object.assign(new Error('invalid JSON body'), { status: 400 }));
      }
    });
    req.on('error', reject);
  });
}

function formatTaggedText(text, clientRequestId, senderUserId) {
  const cleanText = String(text || '');
  if (cleanText.includes(`[rg:${clientRequestId}]`)) {
    return cleanText;
  }
  const who = senderUserId ? String(senderUserId).trim() : 'mobile';
  return `[RelayGate user=${who} req=${clientRequestId}] [rg:${clientRequestId}] ${cleanText}`;
}

async function handleSendMessage(req, res) {
  if (!constantTimeTokenMatch(req.headers.authorization || '')) {
    return sendJson(res, 401, { ok: false, error: 'unauthorized' });
  }
  let body;
  try {
    body = await readJsonBody(req);
  } catch (err) {
    return sendJson(res, err.status || 400, { ok: false, error: err.message });
  }

  const conversationId = String(body.conversationId || '').trim();
  const clientRequestId = String(body.clientRequestId || '').trim();
  const text = String(body.text || '');
  const senderUserId = body.senderUserId ? String(body.senderUserId).trim() : undefined;

  if (!conversationId || !CONVERSATION_ID_RE.test(conversationId)) {
    return sendJson(res, 400, { ok: false, error: 'invalid conversationId' });
  }
  if (!clientRequestId) {
    return sendJson(res, 400, { ok: false, error: 'missing clientRequestId' });
  }
  if (!isConversationAllowed(conversationId)) {
    return sendJson(res, 403, { ok: false, error: 'conversationId not in allowlist' });
  }

  const dedupKey = `${conversationId}::${clientRequestId}`;
  if (receiptsByRequestId.has(dedupKey)) {
    const cached = receiptsByRequestId.get(dedupKey);
    return sendJson(res, 200, { ...cached, duplicate: true });
  }

  const taggedText = formatTaggedText(text, clientRequestId, senderUserId);
  try {
    // Strictly pass argument array to execFile — NEVER shell string interpolation.
    const { stdout } = await execFileAsync(
      AGENTAPI_BIN,
      ['send-message', conversationId, taggedText],
      { timeout: 10_000, maxBuffer: 1024 * 1024 }
    );
    let parsed;
    try {
      parsed = JSON.parse(stdout || '{}');
    } catch {
      return sendJson(res, 502, { ok: false, error: 'invalid JSON from agentapi' });
    }
    const recipientId = parsed?.response?.sendMessage?.recipientId || parsed?.recipientId || '';
    if (recipientId !== conversationId) {
      return sendJson(res, 502, {
        ok: false,
        error: 'recipientId mismatch',
        expected: conversationId,
        actual: recipientId,
      });
    }
    const receipt = {
      ok: true,
      recipientId,
      clientRequestId,
      receiptId: parsed?.response?.sendMessage?.messageId || parsed?.messageId || recipientId,
      duplicate: false,
    };
    receiptsByRequestId.set(dedupKey, receipt);
    return sendJson(res, 200, receipt);
  } catch (err) {
    const code = err?.code === 'ENOENT' ? 503 : 502;
    return sendJson(res, code, {
      ok: false,
      error: err?.code === 'ENOENT' ? 'agentapi_unavailable' : (err?.message || 'agentapi failed'),
    });
  }
}

async function handleNewConversation(req, res) {
  if (!constantTimeTokenMatch(req.headers.authorization || '')) {
    return sendJson(res, 401, { ok: false, error: 'unauthorized' });
  }
  let body;
  try {
    body = await readJsonBody(req);
  } catch (err) {
    return sendJson(res, err.status || 400, { ok: false, error: err.message });
  }
  const prompt = String(body.prompt || '').trim();
  const model = String(body.model || '').trim();
  const title = String(body.title || '').trim();
  if (!prompt) {
    return sendJson(res, 400, { ok: false, error: 'missing prompt' });
  }
  const args = ['new-conversation'];
  if (model && MODEL_ID_RE.test(model)) {
    args.push(`--model=${model}`);
  }
  if (title) {
    args.push(`--title=${title.slice(0, 100)}`);
  }
  args.push(prompt);
  try {
    const { stdout } = await execFileAsync(
      AGENTAPI_BIN,
      args,
      { timeout: 15_000, maxBuffer: 1024 * 1024 }
    );
    let conversationId = '';
    try {
      const parsed = JSON.parse(stdout || '{}');
      conversationId = parsed?.response?.newConversation?.conversationId
        || parsed?.response?.conversationId
        || parsed?.conversationId
        || parsed?.id
        || '';
    } catch {
      const uuidMatch = String(stdout || '').match(/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/i);
      if (uuidMatch) conversationId = uuidMatch[0];
    }
    if (!conversationId || !CONVERSATION_ID_RE.test(conversationId)) {
      return sendJson(res, 502, { ok: false, error: 'agentapi new-conversation returned no conversationId' });
    }
    DYNAMIC_ALLOWED_CONVERSATIONS.add(conversationId);
    return sendJson(res, 200, {
      ok: true,
      conversationId,
      title: title || prompt.slice(0, 80),
    });
  } catch (err) {
    const code = err?.code === 'ENOENT' ? 503 : 502;
    return sendJson(res, code, {
      ok: false,
      error: err?.code === 'ENOENT' ? 'agentapi_unavailable' : (err?.message || 'agentapi new-conversation failed'),
    });
  }
}

const server = http.createServer(async (req, res) => {
  const remote = req.socket?.remoteAddress || '';
  if (remote && remote !== '127.0.0.1' && remote !== '::1' && remote !== '::ffff:127.0.0.1') {
    return sendJson(res, 403, { ok: false, error: 'loopback only' });
  }
  const url = (req.url || '/').split('?')[0];
  if (req.method === 'GET' && url === '/health') {
    return sendJson(res, 200, { ok: true, service: 'relaygate-agy-bridge' });
  }
  if (req.method === 'POST' && url === '/send-message') {
    return handleSendMessage(req, res);
  }
  if (req.method === 'POST' && url === '/new-conversation') {
    return handleNewConversation(req, res);
  }
  return sendJson(res, 404, { ok: false, error: 'not found' });
});

server.listen(PORT, HOST, () => {
  console.log(JSON.stringify({
    event: 'sidecar_started',
    host: HOST,
    port: server.address().port,
    allowedCount: ALLOWED_CONVERSATIONS.size,
  }));
});

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => {
    server.close(() => process.exit(0));
  });
}
