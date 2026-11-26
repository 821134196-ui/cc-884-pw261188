# 影子复制反向代理（Shadow Mirror Proxy）

本地零依赖（仅 Node ≥ 20 内置模块）的反向代理，在正常转发业务流量的同时，把**白名单内的只读请求**复制一份到“影子目的地”。影子端是回显服务，用它的实际回显来证明副本到底复制到了哪里、长什么样。

## 启动

```bash
npm start          # 同时拉起 上游(4101) / 影子(4102) / 代理(4100)
npm test           # 端到端冒烟测试（独立端口 4210-4212，40 项断言）
```

控制台：<http://127.0.0.1:4100/__admin/>

| 服务 | 端口 | 职责 |
| --- | --- | --- |
| proxy | 4100 | 反向代理 + 影子复制引擎 + 控制台/管理 API |
| origin | 4101 | 样例上游：只读路由 `/api/users` `/api/products` `/api/profile`、大文件 `/api/blob`、变更路由（POST/PUT/…） |
| shadow | 4102 | 回显影子端：回显收到的方法/路径/请求头/体摘要，延迟可热切换 |

## 需求与实现对照

### 1. 影子目的地 + 实际回显验证
- 影子端把每个收到的副本回显为结构化记录（`seq`、请求头、`bodySha256` 等）。
- 代理投递日志保存影子回显（`shadowSeq`、`echoedHeaders`、`echoedBodySha256`），控制台“影子投递”表与 `/__admin/verify` 可逐笔核对。

### 2. 大文件与慢影子不堵正常请求
- 真实请求与影子分支完全解耦：上游响应**流式 pipe** 回客户端，大文件不在代理落地；影子投递由后台 worker 异步执行，主请求 `await` 中不等待影子。
- 影子有独立超时（`SHADOW_TIMEOUT_MS` 默认 5s），超时/错误只记账，**at-most-once，绝不重试**，更不会重试上游。
- 测试 [5][6][10] 验证：800ms/4s 影子延迟下真实请求仍毫秒级返回，3MB 文件完整流式传输。

### 3. 有界队列 + 可解释保留策略
- 队列容量固定（`QUEUE_CAPACITY`，默认 128），两种策略可在页面切换：
  - `drop-new`（默认）：满队保护已排队样本，拒绝新样本；
  - `drop-old`：挤出最旧样本为新样本腾位，日志同时记录被挤 ID 与新 ID。
- 每个丢弃事件（含 `body-too-large`）都进丢弃日志，带原因、会话、关联 ID，控制台“被丢弃样本”表与核对报告的 `droppedSamples` 可查。计数守恒：`投递成功 + 各类丢弃 = 候选总数`，无静默丢失。

### 4. 按会话固定的采样
- 会话来源优先级：Cookie `sid` → 请求头 `x-session-id` → IP+UA 派生匿名 ID。
- `sha256(会话ID|配置代际) % 10000` 得到固定桶，同会话所有请求决策一致，因此**整段交流要么全部可复现、要么全部不复制**。
- 模式：`all` 全量 / `ratio` 按比例（同会话恒定）/ `off` 关闭。切换配置后代际递增，决策按新代际重算。

### 5. 只复制只读路由
- 白名单：方法为 GET/HEAD 且路径匹配前缀（`MIRROR_PATH_PREFIXES` 默认 `/api/`）。POST/PUT/PATCH/DELETE 永远只到真实上游，核对报告会检查影子端无变更方法泄漏。

### 6. 影子请求头黑名单
- 管理 API/页面可热更新黑名单（默认 `cookie, authorization, x-api-key, proxy-authorization`）。
- 黑名单**只作用于影子副本**；发往真实上游的请求头逐字节原样转发（出站用 `node:http` 而非 fetch，避免 undici 静默过滤 cookie 等头）。
- 影子副本额外携带仅影子可见的 `x-shadow-mirror`、`x-mirror-correlation-id`。

### 7. 控制台核对能力
页面（每 2s 自动刷新）支持：
- 热切换影子延迟、采样模式/采样率、队列保留策略、请求头黑名单；
- KPI 计数、队列深度、会话粘滞视图、投递回显、丢弃样本与原因、采样决策原始日志；
- “运行完整性核对”：上游 seq 唯一性（无重试）、客户端原始头 vs 上游收到头（无改写）、影子回显头黑名单与一致性（副本未被篡改）、变更路由未泄漏。

## 主要环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `QUEUE_CAPACITY` | 128 | 影子队列容量 |
| `SHADOW_TIMEOUT_MS` | 5000 | 影子投递超时 |
| `MAX_MIRROR_BODY_BYTES` | 2097152 | 可复制请求体上限，超限丢弃并记账 |
| `MIRROR_PATH_PREFIXES` | `/api/` | 允许复制的路径前缀（逗号分隔） |
| `SAMPLE_MODE` / `SAMPLE_RATE` | `ratio` / `1` | 初始采样模式与比例 |
| `RETENTION` | `drop-new` | 队列满保留策略 |
| `WORKER_CONCURRENCY` | 1 | 影子投递并发度 |

## 管理 API 摘要

```
GET  /__admin/stats          全部计数、队列、会话、决策/投递/丢弃日志
GET  /__admin/verify         完整性核对报告（无重试/无改写/黑名单/丢弃清单）
POST /__admin/sampling       {mode: off|all|ratio, rate: 0..1}
POST /__admin/policy         {retention: drop-new|drop-old}
POST /__admin/blacklist      {headers: ["cookie", ...]}
POST /__admin/shadow-delay   {delayMs: 800}
POST /__admin/reset          清空全部观测数据（含上游/影子日志）
```
