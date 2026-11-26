// 样例上游服务：区分只读路由与变更路由，记录每次收到的请求，供控制台核对
// “真实请求没有被重试或改写”。零依赖，Node 内置 http。
import http from 'node:http';
import crypto from 'node:crypto';

const PORT = Number(process.env.ORIGIN_PORT || 4101);

// 固定容量的环形日志，避免演示期间内存无限增长。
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

const requestLog = ring(500);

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

  // 控制面接口（不会被代理镜像，代理只镜像只读业务路由）
  if (url.pathname === '/__origin/requests') {
    return json(res, 200, { requests: requestLog.all() });
  }
  if (url.pathname === '/__origin/reset' && req.method === 'POST') {
    requestLog.clear();
    return json(res, 200, { ok: true });
  }
  if (url.pathname === '/healthz') {
    return json(res, 200, { ok: true, service: 'origin' });
  }

  const raw = await readBody(req);
  const record = {
    seq: requestLog.all().length ? requestLog.all().at(-1).seq + 1 : 1,
    at: new Date().toISOString(),
    method: req.method,
    path: url.pathname + url.search,
    // 记录客户端发来的全部请求头，用于和影子端收到的副本逐头比对。
    headers: { ...req.headers },
    bodyBytes: raw.length,
    bodySha256: sha256(raw),
  };
  requestLog.push(record);

  // —— 只读路由（GET/HEAD 白名单），这些才是允许复制到影子的样例路由 ——
  const readOnlyRoutes = {
    '/api/users': () => [
      { id: 1, name: 'Ada', role: 'admin' },
      { id: 2, name: 'Lin', role: 'member' },
    ],
    '/api/products': () => [
      { sku: 'A-1', price: 19.9 },
      { sku: 'B-2', price: 42.0 },
    ],
    '/api/profile': () => ({ user: url.searchParams.get('id') || 'me', plan: 'pro' }),
  };

  // 大文件路由：验证慢影子/大副本不会堵住正常请求（上游响应走流式转发）。
  if (url.pathname === '/api/blob' && req.method === 'GET') {
    const size = Math.min(Number(url.searchParams.get('size') || 5 * 1024 * 1024), 20 * 1024 * 1024);
    res.writeHead(200, {
      'content-type': 'application/octet-stream',
      'content-length': size,
      'x-origin-seq': String(record.seq),
    });
    // 分块写入，避免一次性分配大块内存。
    let sent = 0;
    const chunk = Buffer.alloc(64 * 1024, 0x61);
    function pump() {
      while (sent < size) {
        const n = Math.min(chunk.length, size - sent);
        if (!res.write(chunk.subarray(0, n))) {
          res.once('drain', pump);
          sent += n;
          return;
        }
        sent += n;
      }
      res.end();
    }
    pump();
    return;
  }

  if (req.method === 'GET' || req.method === 'HEAD') {
    const handler = readOnlyRoutes[url.pathname];
    if (handler) {
      const payload = { data: handler(), echoedFrom: record };
      const body = JSON.stringify(payload, null, 2);
      res.writeHead(200, {
        'content-type': 'application/json; charset=utf-8',
        'content-length': Buffer.byteLength(body),
        'x-origin-seq': String(record.seq),
      });
      res.end(req.method === 'HEAD' ? undefined : body);
      return;
    }
  }

  // —— 变更路由：永远不应出现在影子端 ——
  const mutating = ['POST', 'PUT', 'PATCH', 'DELETE'];
  if (mutating.includes(req.method)) {
    return json(res, 200, {
      accepted: true,
      note: '变更类请求只打到真实上游，代理不会复制到影子',
      echoedFrom: { seq: record.seq, method: record.method, path: record.path },
    });
  }

  json(res, 404, { error: 'no such route', path: url.pathname });
});

server.listen(PORT, () => {
  console.log(`[origin] 样例上游监听 http://127.0.0.1:${PORT}`);
});
