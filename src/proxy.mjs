// 反向代理 + 影子复制引擎
//
// 设计要点（对应需求）：
// 1. 影子复制完全旁路：上游请求立即发出、响应流式回传，影子投递在后台 worker 进行，
//    影子慢/挂/超时都不影响真实请求（at-most-once，影子失败绝不重试，更不会重试上游）。
// 2. 有界队列 + 可解释保留策略：drop-new（满则丢弃新样本，默认）/ drop-old（挤掉最旧样本）。
// 3. 会话粘滞采样：按会话 ID 哈希到 0..9999 的固定桶，桶号 < 采样率*10000 才复制；
//    同会话所有请求决策一致，因此可以复现整段交流。
// 4. 仅复制白名单只读路由（GET/HEAD + 路径前缀），变更请求与超大请求体直接不复制并记录原因。
// 5. 影子请求头黑名单：代理可以为影子禁发指定请求头（如 cookie、authorization）。
//
// 出站一律使用 node:http 而非 fetch：undici/fetch 会静默过滤 cookie 等“禁发头”，
// 无法满足“真实请求头逐字节不改写、影子头黑名单由我们自己决定”的核对要求。
import http from 'node:http';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

const PORT = Number(process.env.PROXY_PORT || 4100);
const ORIGIN_TARGET = new URL(process.env.ORIGIN_TARGET || 'http://127.0.0.1:4101');
const SHADOW_TARGET = new URL(process.env.SHADOW_TARGET || 'http://127.0.0.1:4102');
const QUEUE_CAPACITY = Number(process.env.QUEUE_CAPACITY || 128);
const MAX_MIRROR_BODY_BYTES = Number(process.env.MAX_MIRROR_BODY_BYTES || 2 * 1024 * 1024);
const SHADOW_TIMEOUT_MS = Number(process.env.SHADOW_TIMEOUT_MS || 5000);
const WORKER_CONCURRENCY = Number(process.env.WORKER_CONCURRENCY || 1);
const PATH_PREFIXES = (process.env.MIRROR_PATH_PREFIXES || '/api/').split(',').map((s) => s.trim()).filter(Boolean);
const SESSION_COOKIE = process.env.SESSION_COOKIE || 'sid';
const SESSION_HEADER = (process.env.SESSION_HEADER || 'x-session-id').toLowerCase();

const HOP_BY_HOP_REQ = new Set([
  'connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization',
  'te', 'trailer', 'transfer-encoding', 'upgrade', 'host', 'content-length',
]);
const HOP_BY_HOP_RES = new Set([
  'connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization',
  'te', 'trailer', 'transfer-encoding', 'upgrade',
]);
const MUTATING_METHODS = new Set(['POST', 'PUT', 'PATCH', 'DELETE']);

// —— 可热更新的运行配置（控制台页面驱动） ——
const config = {
  sampleMode: process.env.SAMPLE_MODE || 'ratio', // off | all | ratio
  sampleRate: Number(process.env.SAMPLE_RATE ?? 1), // 0..1，仅 ratio 模式
  retention: process.env.RETENTION || 'drop-new', // drop-new | drop-old
  // 影子禁发请求头黑名单（小写比较）。默认就不放行凭证类头。
  shadowHeaderBlacklist: ['cookie', 'authorization', 'x-api-key', 'proxy-authorization'],
};
let configGeneration = 1; // 配置变更后递增，会话缓存的旧决策自动失效并重算

// —— 环形日志与计数 ——
function ring(capacity) {
  const items = [];
  return {
    push(item) {
      items.push(item);
      if (items.length > capacity) items.shift();
    },
    all() {
      return items.slice();
    },
    clear() {
      items.length = 0;
    },
  };
}
const decisionLog = ring(400); // 每个候选请求的采样/准入决策（含丢弃原因）
const deliveryLog = ring(400); // 每次影子投递结果（含影子端回显）
const dropLog = ring(400); // 队列满/请求体超限等丢弃事件
const sessions = new Map(); // sessionId -> 粘滞桶与统计

const counters = {
  totalRequests: 0,
  eligibleRequests: 0,
  sampledKept: 0,
  sampledDropped: 0,
  enqueued: 0,
  queueFullDropNew: 0,
  queueEvictedOld: 0,
  bodyTooLargeDrops: 0,
  delivered: 0,
  shadowErrors: 0,
  shadowTimeouts: 0,
  upstreamErrors: 0,
};

const queue = [];
let activeWorkers = 0;
let correlationSeq = 0;

function nextCorrelationId() {
  correlationSeq += 1;
  return `m-${String(Date.now())}-${correlationSeq}`;
}

function sha256(buf) {
  return crypto.createHash('sha256').update(buf).digest('hex');
}

// 会话粘滞哈希：同会话 + 同配置代际 → 永远落到同一个桶。
function sessionBucket(sessionId, generation) {
  const hex = crypto.createHash('sha256').update(`${sessionId}|gen${generation}`).digest('hex');
  return parseInt(hex.slice(0, 8), 16) % 10000;
}

function extractSessionId(req) {
  // 1) Cookie: sid=...  2) 固定会话头  3) 匿名兜底：对端 IP + UA 派生，保证同客户端粘滞
  const cookie = req.headers.cookie;
  if (cookie) {
    const m = cookie.split(';').map((s) => s.trim()).find((s) => s.startsWith(`${SESSION_COOKIE}=`));
    if (m) return { id: m.slice(SESSION_COOKIE.length + 1), source: 'cookie' };
  }
  if (req.headers[SESSION_HEADER]) {
    return { id: String(req.headers[SESSION_HEADER]), source: 'header' };
  }
  const ua = req.headers['user-agent'] || '';
  const anon = `anon:${req.socket.remoteAddress || '?'}:${sha256(ua).slice(0, 12)}`;
  return { id: anon, source: 'ip-ua-fallback' };
}

function touchSession(sessionId, source, bucket, kept) {
  let s = sessions.get(sessionId);
  if (!s) {
    s = { sessionId, source, bucket, firstSeen: new Date().toISOString(), requests: 0, kept: 0, dropped: 0 };
    sessions.set(sessionId, s);
  }
  s.lastSeen = new Date().toISOString();
  s.requests += 1;
  if (kept) s.kept += 1;
  else s.dropped += 1;
  return s;
}

// 采样决策（只读路由已在外层判定）。
function decideSample(req) {
  const { id: sessionId, source } = extractSessionId(req);
  const bucket = sessionBucket(sessionId, configGeneration);
  let keep;
  let reason;
  if (config.sampleMode === 'off') {
    keep = false;
    reason = 'sampling-off';
  } else if (config.sampleMode === 'all') {
    keep = true;
    reason = 'sampling-all';
  } else {
    keep = bucket < Math.round(config.sampleRate * 10000);
    reason = keep ? 'sampled-ratio-keep' : 'sampled-ratio-drop';
  }
  return { sessionId, sessionSource: source, bucket, keep, reason };
}

function isMirrorableRoute(method, pathname) {
  if (method !== 'GET' && method !== 'HEAD') return false;
  return PATH_PREFIXES.some((p) => pathname.startsWith(p));
}

// —— 有界队列与保留策略 ——
function enqueue(item) {
  if (queue.length < QUEUE_CAPACITY) {
    queue.push(item);
    counters.enqueued += 1;
    pumpWorkers();
    return { accepted: true };
  }
  if (config.retention === 'drop-old') {
    const evicted = queue.shift();
    queue.push(item);
    counters.queueEvictedOld += 1;
    counters.enqueued += 1;
    dropLog.push({
      at: new Date().toISOString(),
      reason: 'queue-full-drop-old',
      evictedCorrelationId: evicted.correlationId,
      evictedPath: evicted.path,
      newCorrelationId: item.correlationId,
      newPath: item.path,
      queueCapacity: QUEUE_CAPACITY,
    });
    pumpWorkers();
    return { accepted: true };
  }
  // 默认 drop-new：保护已经排队的样本，拒绝新来的，行为对调用方可解释。
  counters.queueFullDropNew += 1;
  dropLog.push({
    at: new Date().toISOString(),
    reason: 'queue-full-drop-new',
    correlationId: item.correlationId,
    path: item.path,
    sessionId: item.sessionId,
    queueCapacity: QUEUE_CAPACITY,
  });
  return { accepted: false };
}

// 真实上游请求头：只剔除逐跳头，其余（含 cookie/authorization/自定义头）原样转发。
function buildUpstreamHeaders(original) {
  const out = {};
  for (const [key, value] of Object.entries(original)) {
    if (HOP_BY_HOP_REQ.has(key.toLowerCase())) continue;
    out[key] = value;
  }
  out.host = ORIGIN_TARGET.host;
  return out;
}

// 影子副本请求头：逐跳头 + 黑名单头剔除，其余原样；再附加仅影子可见的关联头。
function buildShadowHeaders(original) {
  const out = {};
  const blocked = new Set(config.shadowHeaderBlacklist.map((h) => h.trim().toLowerCase()).filter(Boolean));
  for (const [key, value] of Object.entries(original)) {
    const lk = key.toLowerCase();
    if (HOP_BY_HOP_REQ.has(lk) || blocked.has(lk)) continue;
    out[key] = value;
  }
  out.host = SHADOW_TARGET.host;
  out['x-shadow-mirror'] = '1';
  return out;
}

function httpRequest(target, { method, path: reqPath, headers, body, timeoutMs }) {
  return new Promise((resolve, reject) => {
    const opts = {
      protocol: target.protocol,
      hostname: target.hostname,
      port: target.port,
      path: reqPath,
      method,
      headers,
    };
    const up = http.request(opts, (res) => resolve({ req: up, res }));
    if (timeoutMs) {
      up.setTimeout(timeoutMs, () => up.destroy(new Error(`timeout after ${timeoutMs}ms`)));
    }
    up.on('error', reject);
    if (body) up.end(body);
    else if (body === null) up.end();
    // body === undefined 时保持可写，由调用方 pipe 请求体后自行 end。
  });
}

function readJsonResponse(res) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    res.on('data', (c) => chunks.push(c));
    res.on('end', () => {
      try {
        resolve(JSON.parse(Buffer.concat(chunks).toString('utf8') || '{}'));
      } catch (e) {
        reject(e);
      }
    });
    res.on('error', reject);
  });
}

async function dispatchToShadow(item) {
  const started = Date.now();
  const headers = buildShadowHeaders(item.headers);
  headers['x-mirror-correlation-id'] = item.correlationId;
  if (item.body && item.body.length) headers['content-length'] = item.body.length;
  try {
    const { res } = await httpRequest(SHADOW_TARGET, {
      method: item.method,
      path: item.path,
      headers,
      body: item.body && item.body.length ? item.body : null,
      timeoutMs: SHADOW_TIMEOUT_MS,
    });
    const echo = await readJsonResponse(res);
    counters.delivered += 1;
    deliveryLog.push({
      at: new Date().toISOString(),
      correlationId: item.correlationId,
      originSeq: item.originSeq,
      sessionId: item.sessionId,
      bucket: item.bucket,
      method: item.method,
      path: item.path,
      shadowStatus: res.statusCode,
      shadowSeq: echo?.received?.seq,
      durationMs: Date.now() - started,
      bodyBytes: item.body?.length || 0,
      bodySha256: item.bodySha256,
      // 影子端实际收到的请求头（回显），用于逐头核对黑名单生效、其余头未被改写。
      echoedHeaders: echo?.received?.headers || {},
      echoedBodySha256: echo?.received?.bodySha256,
    });
  } catch (err) {
    if (/timeout/.test(err.message)) counters.shadowTimeouts += 1;
    else counters.shadowErrors += 1;
    // 明确不重试：影子链路 at-most-once，错误只记账。
    deliveryLog.push({
      at: new Date().toISOString(),
      correlationId: item.correlationId,
      originSeq: item.originSeq,
      sessionId: item.sessionId,
      bucket: item.bucket,
      method: item.method,
      path: item.path,
      shadowStatus: 'failed',
      error: err.message,
      durationMs: Date.now() - started,
      retried: false,
    });
  }
}

function pumpWorkers() {
  while (queue.length > 0 && activeWorkers < WORKER_CONCURRENCY) {
    const item = queue.shift();
    activeWorkers += 1;
    dispatchToShadow(item).finally(() => {
      activeWorkers -= 1;
      pumpWorkers();
    });
  }
}

function json(res, status, payload) {
  const body = JSON.stringify(payload, null, 2);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
  });
  res.end(body);
}

async function readJsonBody(req) {
  const chunks = [];
  for await (const c of req) chunks.push(c);
  const text = Buffer.concat(chunks).toString('utf8');
  return text ? JSON.parse(text) : {};
}

// —— 完整性核对：真实请求无重试/无改写，黑名单生效，变更路由未泄漏 ——
async function buildVerifyReport() {
  const [originRes, shadowRes] = await Promise.all([
    httpGetJson(`${ORIGIN_TARGET.href.replace(/\/$/, '')}/__origin/requests`),
    httpGetJson(`${SHADOW_TARGET.href.replace(/\/$/, '')}/__shadow/received`),
  ]);
  const originReqs = originRes.requests || [];
  const shadowReceived = shadowRes.received || [];
  const deliveries = deliveryLog.all();
  const decisionsById = new Map(decisionLog.all().map((d) => [d.correlationId, d]));
  const blocked = new Set(config.shadowHeaderBlacklist.map((h) => h.trim().toLowerCase()));

  const problems = [];

  // 1) 上游侧每个序号只出现一次 → 没有重试
  const seqCount = new Map();
  for (const r of originReqs) seqCount.set(r.seq, (seqCount.get(r.seq) || 0) + 1);
  for (const [seq, n] of seqCount) if (n > 1) problems.push(`上游 seq=${seq} 出现 ${n} 次，疑似重试`);

  // 2) 影子端不得出现变更方法
  for (const r of shadowReceived) {
    if (MUTATING_METHODS.has(r.method)) problems.push(`变更请求泄漏到影子: ${r.method} ${r.path}`);
  }

  // 3) 逐投递核对：
  //    a. 上游收到的头 == 客户端原始头（逐头比对，证明真实请求未被改写）；
  //    b. 影子回显中黑名单头必须缺失，其余原始头保持一致（证明禁发策略生效、副本未被篡改）；
  //    c. 请求体摘要一致。
  const headerChecks = [];
  for (const d of deliveries) {
    if (d.shadowStatus === 'failed') continue;
    const decision = decisionsById.get(d.correlationId);
    const originRecord = originReqs.find((r) => r.seq === d.originSeq);
    const shadowRecord = shadowReceived.find((r) => r.seq === d.shadowSeq);
    const check = { correlationId: d.correlationId, path: d.path, ok: true, mismatches: [] };

    if (originRecord && decision) {
      const oh = Object.fromEntries(Object.entries(originRecord.headers).map(([k, v]) => [k.toLowerCase(), String(v)]));
      for (const [k, v] of Object.entries(decision.requestHeaders)) {
        const lk = k.toLowerCase();
        if (HOP_BY_HOP_REQ.has(lk)) continue;
        if (oh[lk] !== String(v)) check.mismatches.push(`真实请求头 ${k} 被改写: 客户端="${v}" 上游="${oh[lk] ?? ''}"`);
      }
    }

    if (shadowRecord) {
      const eh = Object.fromEntries(Object.entries(shadowRecord.headers).map(([k, v]) => [k.toLowerCase(), String(v)]));
      for (const b of blocked) {
        if (b in eh) check.mismatches.push(`影子端仍收到禁发头 ${b}`);
      }
      if (decision) {
        for (const [k, v] of Object.entries(decision.requestHeaders)) {
          const lk = k.toLowerCase();
          if (HOP_BY_HOP_REQ.has(lk) || blocked.has(lk)) continue;
          if (eh[lk] !== String(v)) check.mismatches.push(`影子副本头 ${k} 与原始请求不一致`);
        }
      }
      if (d.bodySha256 && shadowRecord.bodySha256 && d.bodySha256 !== shadowRecord.bodySha256) {
        check.mismatches.push('影子端请求体摘要不一致');
      }
    } else {
      check.mismatches.push('影子端找不到对应回显记录');
    }
    check.ok = check.mismatches.length === 0;
    if (!check.ok) problems.push(`${d.correlationId}: ${check.mismatches.join('; ')}`);
    headerChecks.push(check);
  }

  return {
    ok: problems.length === 0,
    problems,
    upstreamRequestCount: originReqs.length,
    shadowReceivedCount: shadowReceived.length,
    deliveryCount: deliveries.length,
    headerChecks,
    droppedSamples: [
      ...decisionLog.all().filter((d) => !d.keep).map((d) => ({
        at: d.at, reason: d.reason, correlationId: d.correlationId,
        sessionId: d.sessionId, bucket: d.bucket, path: d.path,
      })),
      ...dropLog.all(),
    ],
  };
}

async function httpGetJson(urlStr) {
  const u = new URL(urlStr);
  const { res } = await httpRequest(u, {
    method: 'GET', path: u.pathname + u.search, headers: { host: u.host }, body: null,
  });
  return readJsonResponse(res);
}

async function httpPostJson(urlStr, payload) {
  const u = new URL(urlStr);
  const body = Buffer.from(JSON.stringify(payload ?? {}));
  const { res } = await httpRequest(u, {
    method: 'POST',
    path: u.pathname + u.search,
    headers: { 'content-type': 'application/json', 'content-length': body.length, host: u.host },
    body,
  });
  return readJsonResponse(res);
}

async function handleAdmin(req, res, url) {
  const p = url.pathname;

  if (p === '/__admin/' || p === '/__admin/index.html') {
    const html = await readFile(path.join(__dirname, '..', 'public', 'admin.html'));
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
    return res.end(html);
  }

  if (p === '/__admin/config' && req.method === 'GET') {
    return json(res, 200, { config, queueCapacity: QUEUE_CAPACITY, maxMirrorBodyBytes: MAX_MIRROR_BODY_BYTES, shadowTimeoutMs: SHADOW_TIMEOUT_MS });
  }

  if (p === '/__admin/sampling' && req.method === 'POST') {
    const body = await readJsonBody(req);
    if (body.mode && !['off', 'all', 'ratio'].includes(body.mode)) return json(res, 400, { error: 'mode 必须是 off|all|ratio' });
    if (body.mode) config.sampleMode = body.mode;
    if (body.rate !== undefined) {
      const rate = Number(body.rate);
      if (!(rate >= 0 && rate <= 1)) return json(res, 400, { error: 'rate 必须在 0..1' });
      config.sampleRate = rate;
    }
    configGeneration += 1;
    return json(res, 200, { ok: true, config });
  }

  if (p === '/__admin/policy' && req.method === 'POST') {
    const body = await readJsonBody(req);
    if (!['drop-new', 'drop-old'].includes(body.retention)) return json(res, 400, { error: 'retention 必须是 drop-new|drop-old' });
    config.retention = body.retention;
    return json(res, 200, { ok: true, config });
  }

  if (p === '/__admin/blacklist' && req.method === 'POST') {
    const body = await readJsonBody(req);
    if (!Array.isArray(body.headers)) return json(res, 400, { error: 'headers 必须是字符串数组' });
    config.shadowHeaderBlacklist = body.headers.map((h) => String(h).trim().toLowerCase()).filter(Boolean);
    return json(res, 200, { ok: true, config });
  }

  // 影子延迟由影子端自身生效，代理代为转发控制指令。
  if (p === '/__admin/shadow-delay' && req.method === 'POST') {
    const body = await readJsonBody(req);
    const out = await httpPostJson(`${SHADOW_TARGET.href.replace(/\/$/, '')}/__shadow/delay`, body);
    return json(res, 200, out);
  }

  if (p === '/__admin/stats' && req.method === 'GET') {
    const [upstream, shadow] = await Promise.all([
      httpGetJson(`${ORIGIN_TARGET.href.replace(/\/$/, '')}/__origin/requests`),
      httpGetJson(`${SHADOW_TARGET.href.replace(/\/$/, '')}/__shadow/received`),
    ]);
    return json(res, 200, {
      config,
      configGeneration,
      queueCapacity: QUEUE_CAPACITY,
      maxMirrorBodyBytes: MAX_MIRROR_BODY_BYTES,
      shadowTimeoutMs: SHADOW_TIMEOUT_MS,
      counters,
      queueDepth: queue.length,
      activeWorkers,
      sessions: [...sessions.values()].sort((a, b) => b.requests - a.requests),
      decisions: decisionLog.all().reverse(),
      deliveries: deliveryLog.all().reverse(),
      drops: dropLog.all().reverse(),
      upstream,
      shadow,
    });
  }

  if (p === '/__admin/verify' && req.method === 'GET') {
    return json(res, 200, await buildVerifyReport());
  }

  if (p === '/__admin/reset' && req.method === 'POST') {
    decisionLog.clear();
    deliveryLog.clear();
    dropLog.clear();
    sessions.clear();
    queue.length = 0;
    Object.keys(counters).forEach((k) => { counters[k] = 0; });
    await Promise.all([
      httpPostJson(`${ORIGIN_TARGET.href.replace(/\/$/, '')}/__origin/reset`, {}).catch(() => {}),
      httpPostJson(`${SHADOW_TARGET.href.replace(/\/$/, '')}/__shadow/reset`, {}).catch(() => {}),
    ]);
    return json(res, 200, { ok: true });
  }

  return json(res, 404, { error: 'unknown admin route' });
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host}`);

  if (url.pathname.startsWith('/__admin/')) {
    try {
      return await handleAdmin(req, res, url);
    } catch (err) {
      return json(res, 500, { error: `${err.name}: ${err.message}` });
    }
  }

  counters.totalRequests += 1;
  const correlationId = nextCorrelationId();
  const mirrorable = isMirrorableRoute(req.method, url.pathname);
  const hasBody = req.method !== 'GET' && req.method !== 'HEAD';
  const decision = mirrorable ? decideSample(req) : null;

  // 防御性上限：白名单只含 GET/HEAD（无请求体），若未来放行带体路由，超限直接不复制。
  let bodyTooLarge = false;
  if (mirrorable && decision.keep && hasBody) {
    const len = Number(req.headers['content-length'] || 0);
    if (len > MAX_MIRROR_BODY_BYTES) bodyTooLarge = true;
  }
  const willMirror = mirrorable && decision.keep && !bodyTooLarge;

  if (mirrorable) {
    counters.eligibleRequests += 1;
    touchSession(decision.sessionId, decision.sessionSource, decision.bucket, willMirror);
    decisionLog.push({
      at: new Date().toISOString(),
      correlationId,
      keep: willMirror,
      reason: bodyTooLarge ? 'body-too-large' : decision.reason,
      mode: config.sampleMode,
      rate: config.sampleRate,
      generation: configGeneration,
      sessionId: decision.sessionId,
      sessionSource: decision.sessionSource,
      bucket: decision.bucket,
      method: req.method,
      path: url.pathname + url.search,
      // 客户端原始请求头快照，供完整性核对使用（与上游实际收到的头逐头比对）。
      requestHeaders: { ...req.headers },
    });
    if (willMirror) counters.sampledKept += 1;
    else counters.sampledDropped += 1;
    if (bodyTooLarge) {
      counters.bodyTooLargeDrops += 1;
      dropLog.push({
        at: new Date().toISOString(),
        reason: 'body-too-large',
        correlationId,
        path: url.pathname + url.search,
        sessionId: decision.sessionId,
        limit: MAX_MIRROR_BODY_BYTES,
      });
    }
  }

  // —— 真实请求：立即转发，绝不等待影子，失败返回 502 且不重试 ——
  let upstreamReq;
  let upstreamRes;
  try {
    const opened = await httpRequest(ORIGIN_TARGET, {
      method: req.method,
      path: url.pathname + url.search,
      headers: buildUpstreamHeaders(req.headers),
      // GET/HEAD 无体直接 end；带体请求保持可写，由原始请求流管道送入（背压直达上游）。
      body: hasBody ? undefined : null,
    });
    upstreamReq = opened.req;
    upstreamRes = opened.res;
  } catch (err) {
    counters.upstreamErrors += 1;
    return json(res, 502, { error: `upstream unavailable: ${err.message}`, retried: false });
  }

  if (hasBody) {
    req.pipe(upstreamReq);
    req.on('error', () => upstreamReq.destroy());
  }

  // 响应流式回传：大文件不在代理内存里落地，慢影子也挡不住响应。
  const outHeaders = {};
  for (const [k, v] of Object.entries(upstreamRes.headers)) {
    if (HOP_BY_HOP_RES.has(k.toLowerCase())) continue;
    outHeaders[k] = v;
  }
  res.writeHead(upstreamRes.statusCode, outHeaders);
  upstreamRes.on('error', () => res.destroy());
  upstreamRes.pipe(res);

  // —— 影子入队（后台，不 await，不影响已返回的响应） ——
  if (willMirror) {
    const originSeq = upstreamRes.headers['x-origin-seq'] ? Number(upstreamRes.headers['x-origin-seq']) : null;
    enqueue({
      correlationId,
      originSeq,
      sessionId: decision.sessionId,
      bucket: decision.bucket,
      method: req.method,
      path: url.pathname + url.search,
      headers: { ...req.headers },
      // 白名单路由仅 GET/HEAD，没有请求体；保留字段便于未来扩展。
      body: Buffer.alloc(0),
      bodySha256: sha256(Buffer.alloc(0)),
    });
  }
});

server.listen(PORT, () => {
  console.log(`[proxy]  反向代理监听 http://127.0.0.1:${PORT}`);
  console.log(`[proxy]  上游=${ORIGIN_TARGET.href} 影子=${SHADOW_TARGET.href} 队列容量=${QUEUE_CAPACITY} 保留策略=${config.retention}`);
  console.log(`[proxy]  控制台 http://127.0.0.1:${PORT}/__admin/`);
});
