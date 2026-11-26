// 影子目的地：纯回显服务。把收到的请求（方法、路径、请求头、体摘要）原样回显，
// 代理根据回显确认副本实际“复制到了哪里、长什么样”。延迟可通过控制接口热切换，
// 用来制造“慢影子”并验证正常请求不被堵住。
import http from 'node:http';
import crypto from 'node:crypto';

const PORT = Number(process.env.SHADOW_PORT || 4102);

const state = {
  delayMs: Number(process.env.SHADOW_DELAY_MS || 0),
};

// 环形投递日志（代理也会自行记账，这里是影子端视角的独立证据）。
const received = [];
const CAPACITY = 500;

function sha256(buf) {
  return crypto.createHash('sha256').update(buf).digest('hex');
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

function json(res, status, payload) {
  const body = JSON.stringify(payload, null, 2);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
  });
  res.end(body);
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host}`);

  // 控制面：延迟热切换与观测，不走延迟，避免管理操作被慢影子拖住。
  if (url.pathname === '/__shadow/delay' && req.method === 'POST') {
    const body = await readBody(req);
    const parsed = JSON.parse(body.toString() || '{}');
    state.delayMs = Math.max(0, Number(parsed.delayMs) || 0);
    return json(res, 200, { ok: true, delayMs: state.delayMs });
  }
  if (url.pathname === '/__shadow/received') {
    return json(res, 200, { delayMs: state.delayMs, received: received.slice() });
  }
  if (url.pathname === '/__shadow/reset' && req.method === 'POST') {
    received.length = 0;
    return json(res, 200, { ok: true });
  }
  if (url.pathname === '/healthz') {
    return json(res, 200, { ok: true, service: 'shadow', delayMs: state.delayMs });
  }

  const startedAt = Date.now();
  if (state.delayMs > 0) {
    await new Promise((r) => setTimeout(r, state.delayMs));
  }

  const raw = await readBody(req);
  const record = {
    seq: received.length ? received.at(-1).seq + 1 : 1,
    at: new Date().toISOString(),
    delayMs: state.delayMs,
    waitedMs: Date.now() - startedAt,
    method: req.method,
    path: url.pathname + url.search,
    headers: { ...req.headers },
    bodyBytes: raw.length,
    bodySha256: sha256(raw),
    bodyPreview: raw.subarray(0, 120).toString('utf8'),
  };
  received.push(record);
  if (received.length > CAPACITY) received.shift();

  // 回显：这就是“用实际回显验证复制到哪里”的响应体。
  json(res, 200, {
    shadow: 'shadow-echo',
    received: record,
  });
});

server.listen(PORT, () => {
  console.log(`[shadow] 回显影子端监听 http://127.0.0.1:${PORT}（初始延迟 ${state.delayMs}ms）`);
});
