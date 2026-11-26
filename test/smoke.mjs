// 端到端冒烟测试：启动 上游/影子/代理（独立测试端口、小队列），逐项验证需求。
// 运行：npm test
import { spawn } from 'node:child_process';
import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.join(here, '..');

const PORTS = { proxy: 4210, origin: 4211, shadow: 4212 };
let procs = [];
let passed = 0;
let failed = 0;

function check(name, cond, detail = '') {
  if (cond) {
    passed += 1;
    console.log(`  ✓ ${name}`);
  } else {
    failed += 1;
    console.error(`  ✗ ${name} ${detail}`);
  }
}

function rawRequest(port, reqPath, { method = 'GET', headers = {}, body = null } = {}) {
  return new Promise((resolve, reject) => {
    const opts = {
      hostname: '127.0.0.1', port, path: reqPath, method,
      headers: { host: `127.0.0.1:${port}`, ...headers },
    };
    const req = http.request(opts, (res) => {
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('end', () => resolve({
        status: res.statusCode,
        headers: res.headers,
        body: Buffer.concat(chunks),
        json: safeJson(Buffer.concat(chunks)),
      }));
    });
    req.on('error', reject);
    if (body) req.end(body);
    else req.end();
  });
}

function safeJson(buf) {
  try { return JSON.parse(buf.toString('utf8')); } catch { return null; }
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const admin = (p, opts) => rawRequest(PORTS.proxy, p, opts);
const proxyGet = (p, headers) => rawRequest(PORTS.proxy, p, { headers });
const proxySend = (method, p, body, headers = {}) =>
  rawRequest(PORTS.proxy, p, { method, body, headers: { 'content-type': 'application/json', ...headers } });

async function waitReady(label, port, retries = 40) {
  for (let i = 0; i < retries; i += 1) {
    try {
      await rawRequest(port, '/healthz');
      console.log(`[test] ${label} 就绪 (${port})`);
      return;
    } catch {
      await sleep(100);
    }
  }
  throw new Error(`${label} 未在 ${port} 就绪`);
}

function start(name, file, env) {
  const p = spawn(process.execPath, [path.join(ROOT, 'src', file)], {
    env: { ...process.env, ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  p.stdout.on('data', (d) => process.stdout.write(`    ${d}`));
  p.stderr.on('data', (d) => process.stderr.write(`    [err] ${d}`));
  procs.push(p);
  return p;
}

async function setup() {
  start('origin', 'origin.mjs', { ORIGIN_PORT: PORTS.origin });
  start('shadow', 'shadow.mjs', { SHADOW_PORT: PORTS.shadow });
  start('proxy', 'proxy.mjs', {
    PROXY_PORT: PORTS.proxy,
    ORIGIN_TARGET: `http://127.0.0.1:${PORTS.origin}`,
    SHADOW_TARGET: `http://127.0.0.1:${PORTS.shadow}`,
    QUEUE_CAPACITY: '4',
    SHADOW_TIMEOUT_MS: '2000',
    SAMPLE_RATE: '1',
  });
  await Promise.all([
    waitReady('origin', PORTS.origin),
    waitReady('shadow', PORTS.shadow),
    waitReady('proxy', PORTS.proxy),
  ]);
}

async function teardown() {
  for (const p of procs) p.kill('SIGTERM');
  await sleep(150);
}

// —— 测试用例 ——

async function t1_basicProxyAndMirror() {
  console.log('\n[1] 基础代理 + 回显验证复制到影子');
  const r = await proxyGet('/api/users', {
    cookie: 'sid=session-alpha; theme=dark',
    authorization: 'Bearer test-token',
    'x-trace-id': 'trace-001',
  });
  check('上游业务响应 200 且数据正确', r.status === 200 && Array.isArray(r.json?.data));
  check('响应透传上游自定义头 x-origin-seq', !!r.headers['x-origin-seq']);
  await sleep(300);

  const stats = (await admin('/__admin/stats')).json;
  check('计数：delivered=1', stats.counters.delivered === 1, `got ${stats.counters.delivered}`);

  const shadow = (await rawRequest(PORTS.shadow, '/__shadow/received')).json;
  const got = shadow.received[0];
  check('影子端实际收到副本（回显证据）', !!got && got.path === '/api/users');
  check('副本携带影子关联头 x-mirror-correlation-id', !!got.headers['x-mirror-correlation-id']);
  check('副本保留允许的原始头 x-trace-id', got.headers['x-trace-id'] === 'trace-001');
  check('黑名单生效：影子未收到 cookie', !('cookie' in got.headers));
  check('黑名单生效：影子未收到 authorization', !('authorization' in got.headers));

  const origin = (await rawRequest(PORTS.origin, '/__origin/requests')).json;
  const og = origin.requests[0];
  check('真实请求未改写：上游仍收到 cookie', og.headers.cookie === 'sid=session-alpha; theme=dark');
  check('真实请求未改写：上游仍收到 authorization', og.headers.authorization === 'Bearer test-token');
  check('真实请求未改写：上游收到 x-trace-id', og.headers['x-trace-id'] === 'trace-001');
}

async function t2_mutatingNotMirrored() {
  console.log('\n[2] 只复制只读路由：变更请求不进影子');
  await proxySend('POST', '/api/users', Buffer.from('{"name":"new"}'));
  await proxySend('DELETE', '/api/products', Buffer.from('{}'));
  await sleep(200);
  const shadow = (await rawRequest(PORTS.shadow, '/__shadow/received')).json;
  const methods = shadow.received.map((r) => r.method);
  check('影子端没有任何 POST/DELETE', !methods.includes('POST') && !methods.includes('DELETE'), `methods=${methods}`);
  const stats = (await admin('/__admin/stats')).json;
  check('变更请求计入总请求但不计入只读候选',
    stats.counters.totalRequests >= 3 && stats.counters.eligibleRequests === 1);
}

async function t3_sessionStickySampling() {
  console.log('\n[3] 会话粘滞采样：同会话决策恒定，不同会话按桶分布');
  // 切到 50% 比例
  await admin('/__admin/sampling', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: Buffer.from(JSON.stringify({ mode: 'ratio', rate: 0.5 })),
  });
  // 同一会话连发 8 次
  for (let i = 0; i < 8; i += 1) {
    await proxyGet(`/api/products?n=${i}`, { cookie: 'sid=sticky-session' });
  }
  // 另一会话 8 次
  for (let i = 0; i < 8; i += 1) {
    await proxyGet(`/api/profile?n=${i}`, { 'x-session-id': 'other-session' });
  }
  await sleep(500);
  const stats = (await admin('/__admin/stats')).json;
  const byId = Object.fromEntries(stats.sessions.map((s) => [s.sessionId, s]));
  const a = byId['sticky-session'];
  const b = byId['other-session'];
  check('会话 A 存在且桶固定', !!a, JSON.stringify(stats.sessions.map((s) => s.sessionId)));
  check('会话 A 全量同决策（8 次全复制或全不复制）', a && (a.kept === 8 || a.dropped === 8), JSON.stringify(a));
  check('会话 B 全量同决策', b && (b.kept === 8 || b.dropped === 8), JSON.stringify(b));
  check('两个会话落到不同桶（大概率，验证桶确实按会话区分）',
    a && b && a.bucket !== b.bucket, `buckets ${a?.bucket} vs ${b?.bucket}`);
}

async function t4_samplingOff() {
  console.log('\n[4] 采样关闭：候选请求全部不复制且原因可解释');
  await admin('/__admin/sampling', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: Buffer.from(JSON.stringify({ mode: 'off' })),
  });
  const before = (await admin('/__admin/stats')).json.counters.delivered;
  await proxyGet('/api/users', { cookie: 'sid=off-session' });
  await sleep(200);
  const stats = (await admin('/__admin/stats')).json;
  check('off 模式下 delivered 不增长', stats.counters.delivered === before);
  const dec = stats.decisions.find((d) => d.sessionId === 'off-session');
  check('决策日志记录 sampling-off 原因', dec && dec.reason === 'sampling-off' && dec.keep === false);
  // 恢复全量，供后续用例
  await admin('/__admin/sampling', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: Buffer.from(JSON.stringify({ mode: 'all' })),
  });
}

async function t5_slowShadowDoesNotBlock() {
  console.log('\n[5] 慢影子不堵正常请求（延迟热切换 + 真实请求时延）');
  // 影子延迟 800ms（小于影子超时 2000ms，投递最终成功但很慢）
  await admin('/__admin/shadow-delay', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: Buffer.from(JSON.stringify({ delayMs: 800 })),
  });
  const t0 = Date.now();
  const r = await proxyGet('/api/users', { cookie: 'sid=slow-test' });
  const elapsed = Date.now() - t0;
  check('慢影子期间真实请求快速返回（<300ms）', r.status === 200 && elapsed < 300, `elapsed=${elapsed}ms`);
  await sleep(1100);
  const stats = (await admin('/__admin/stats')).json;
  const d = stats.deliveries.find((x) => x.path === '/api/users' && x.sessionId === 'slow-test');
  check('影子投递最终成功且耗时反映延迟', d && d.shadowStatus === 200 && d.durationMs >= 700, JSON.stringify(d));
  // 恢复
  await admin('/__admin/shadow-delay', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: Buffer.from(JSON.stringify({ delayMs: 0 })),
  });
}

async function t6_largeFileStreaming() {
  console.log('\n[6] 大文件流式转发不被代理缓冲、不受影子影响');
  const size = 3 * 1024 * 1024;
  const t0 = Date.now();
  const r = await proxyGet(`/api/blob?size=${size}`, { cookie: 'sid=blob-user' });
  const elapsed = Date.now() - t0;
  check('大文件完整传输字节数一致', r.status === 200 && r.body.length === size, `got ${r.body.length}`);
  check('大文件快速完成（流式，<1500ms）', elapsed < 1500, `elapsed=${elapsed}ms`);
}

async function t7_queueRetentionDropNew() {
  console.log('\n[7] 有界队列保留策略 drop-new（容量 4，慢影子制造堆积）');
  await admin('/__admin/reset', { method: 'POST', headers: {}, body: Buffer.from('{}') });
  await admin('/__admin/sampling', {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: Buffer.from(JSON.stringify({ mode: 'all' })),
  });
  await admin('/__admin/policy', {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: Buffer.from(JSON.stringify({ retention: 'drop-new' })),
  });
  await admin('/__admin/shadow-delay', {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: Buffer.from(JSON.stringify({ delayMs: 500 })),
  });
  // 并发发 10 个只读请求；worker 串行 + 影子慢，队列必然打满
  const reqs = [];
  for (let i = 0; i < 10; i += 1) {
    reqs.push(proxyGet(`/api/users?i=${i}`, { cookie: `sid=q-${i}` }));
  }
  const results = await Promise.all(reqs);
  check('所有真实请求仍 200（影子拥塞不影响业务）', results.every((r) => r.status === 200));
  await sleep(6500); // 等队列排空（最多 10 个 × 500ms）
  const stats = (await admin('/__admin/stats')).json;
  check('drop-new 计数 > 0（满队时新样本被拒绝）', stats.counters.queueFullDropNew > 0,
    `dropNew=${stats.counters.queueFullDropNew}`);
  check('drop-old 计数为 0', stats.counters.queueEvictedOld === 0);
  check('丢弃日志含可解释原因 queue-full-drop-new',
    stats.drops.some((d) => d.reason === 'queue-full-drop-new' && d.queueCapacity === 4));
  check('成功投递 + 丢弃 = 候选总数（无静默丢失）',
    stats.counters.delivered + stats.counters.queueFullDropNew === 10,
    `delivered=${stats.counters.delivered} drop=${stats.counters.queueFullDropNew}`);
  await admin('/__admin/shadow-delay', {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: Buffer.from(JSON.stringify({ delayMs: 0 })),
  });
}

async function t8_queueRetentionDropOld() {
  console.log('\n[8] 保留策略 drop-old（挤掉最旧样本）');
  await admin('/__admin/reset', { method: 'POST', headers: {}, body: Buffer.from('{}') });
  await admin('/__admin/policy', {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: Buffer.from(JSON.stringify({ retention: 'drop-old' })),
  });
  await admin('/__admin/shadow-delay', {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: Buffer.from(JSON.stringify({ delayMs: 500 })),
  });
  const reqs = [];
  for (let i = 0; i < 10; i += 1) {
    reqs.push(proxyGet(`/api/products?i=${i}`, { cookie: `sid=old-${i}` }));
  }
  await Promise.all(reqs);
  await sleep(6500);
  const stats = (await admin('/__admin/stats')).json;
  check('drop-old 计数 > 0（旧样本被挤出）', stats.counters.queueEvictedOld > 0,
    `evicted=${stats.counters.queueEvictedOld}`);
  check('drop-new 计数为 0', stats.counters.queueFullDropNew === 0);
  check('挤出事件记录了被挤关联ID与新关联ID',
    stats.drops.some((d) => d.reason === 'queue-full-drop-old' && d.evictedCorrelationId && d.newCorrelationId));
  await admin('/__admin/shadow-delay', {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: Buffer.from(JSON.stringify({ delayMs: 0 })),
  });
}

async function t9_verifyReport() {
  console.log('\n[9] 完整性核对：无重试、无改写、黑名单、变更不泄漏 + 丢弃样本清单');
  const report = (await admin('/__admin/verify')).json;
  check('核对结论 ok', report.ok === true, JSON.stringify(report.problems));
  check('上游请求 seq 唯一（无重试）',
    new Set((await rawRequest(PORTS.origin, '/__origin/requests')).json.requests.map((r) => r.seq)).size
    === report.upstreamRequestCount);
  check('每条投递都有逐头核对记录且全部一致',
    report.headerChecks.length > 0 && report.headerChecks.every((c) => c.ok));
  check('丢弃样本清单非空且每条带原因',
    report.droppedSamples.length > 0 && report.droppedSamples.every((d) => typeof d.reason === 'string'));
}

async function t10_shadowTimeoutNoRetry() {
  console.log('\n[10] 影子超时：不重试、不影响业务，错误可解释');
  await admin('/__admin/reset', { method: 'POST', headers: {}, body: Buffer.from('{}') });
  // 影子延迟 > 代理影子超时（2000ms）
  await admin('/__admin/shadow-delay', {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: Buffer.from(JSON.stringify({ delayMs: 4000 })),
  });
  const r = await proxyGet('/api/profile', { cookie: 'sid=timeout-case' });
  check('真实请求照常 200', r.status === 200);
  await sleep(2400);
  const stats = (await admin('/__admin/stats')).json;
  check('影子超时被计数', stats.counters.shadowTimeouts >= 1, `timeouts=${stats.counters.shadowTimeouts}`);
  const failed = stats.deliveries.find((d) => d.shadowStatus === 'failed');
  check('失败投递标记 retried=false 且含超时说明', failed && failed.retried === false && /timeout/.test(failed.error),
    JSON.stringify(failed));
  await admin('/__admin/shadow-delay', {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: Buffer.from(JSON.stringify({ delayMs: 0 })),
  });
}

async function t11_headerBlacklistHotUpdate() {
  console.log('\n[11] 黑名单热更新：新增禁发头立即生效');
  await admin('/__admin/blacklist', {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: Buffer.from(JSON.stringify({ headers: ['cookie', 'x-trace-id'] })),
  });
  await proxyGet('/api/users', {
    cookie: 'sid=blacklist-case',
    'x-trace-id': 'should-be-stripped',
    'x-other': 'should-survive',
  });
  await sleep(300);
  const shadow = (await rawRequest(PORTS.shadow, '/__shadow/received')).json;
  const got = shadow.received.at(-1);
  check('新黑名单头 x-trace-id 未出现在影子', !('x-trace-id' in got.headers));
  check('cookie 仍被禁发', !('cookie' in got.headers));
  check('未列入黑名单的 x-other 正常保留', got.headers['x-other'] === 'should-survive');
  const origin = (await rawRequest(PORTS.origin, '/__origin/requests')).json;
  const og = origin.requests.at(-1);
  check('真实上游仍收到完整原始头（黑名单只影响影子）',
    og.headers['x-trace-id'] === 'should-be-stripped' && og.headers.cookie === 'sid=blacklist-case');
}

async function main() {
  console.log('[test] 启动测试用服务（独立端口，队列容量=4）…');
  await setup();
  try {
    await t1_basicProxyAndMirror();
    await t2_mutatingNotMirrored();
    await t3_sessionStickySampling();
    await t4_samplingOff();
    await t5_slowShadowDoesNotBlock();
    await t6_largeFileStreaming();
    await t7_queueRetentionDropNew();
    await t8_queueRetentionDropOld();
    await t9_verifyReport();
    await t10_shadowTimeoutNoRetry();
    await t11_headerBlacklistHotUpdate();
  } finally {
    await teardown();
  }
  console.log(`\n[test] 结果：${passed} 通过 / ${failed} 失败`);
  process.exit(failed ? 1 : 0);
}

main().catch((e) => {
  console.error(e);
  teardown().finally(() => process.exit(1));
});
