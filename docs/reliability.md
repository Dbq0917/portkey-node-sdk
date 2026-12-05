# 网关可靠性原语：健康账本与窗口重试预算

网关前置多个模型供应商时，单个供应商故障会引发三类连锁问题：各机器各自判断、
冷却后多机同时放探针把供应商再次打挂；进程重启丢失健康记录；重试无上限吃光
链路余量；账本写一半被中断后被误读为“全部健康”。`src/reliability/` 提供两块
互相配合的原语来解决这些问题，且不依赖任何网络或第三方包。

## 组成

- `src/reliability/healthLedger.ts` — `HealthLedger`：按目标（供应商/端点）
  落盘的健康账本。连续出错达到阈值即摘除目标（`open`）；冷却结束后只放行一个
  带时限的探针（`half-open`）；探针成功恢复（`closed`），失败则重新计时冷却。
- `src/reliability/retryBudget.ts` — `RetryBudget`：进程内、按固定时间窗口扣减
  的重试次数预算；每个实际重试扣一个令牌，窗口用尽后把最后一个错误原样交回
  调用方（也可选择抛 `RetryBudgetExhaustedError`）。
- `src/reliability/errors.ts` — `CircuitOpenError`、`ProbeInProgressError`、
  `ProbeTimeoutError`、`LedgerCorruptionError`、`RetryBudgetExhaustedError`。
- `examples/healthLedger.ts` — 离线可跑的完整示例，覆盖**重启恢复**与
  **并发探针互斥**，并演示账本自愈和重试预算。
- `tests/reliability/` — 25 个 Jest 用例，覆盖状态机、落盘/重启、跨实例探针
  互斥、探针超时、损坏自愈、窗口扣减与组合使用。

运行示例：

```bash
npx ts-node examples/healthLedger.ts
# 或：npm run example:health-ledger
```

运行测试：

```bash
npx jest tests/reliability --coverage=false
# 或：npm run test:reliability
```

## HealthLedger 语义

```ts
import { HealthLedger, CircuitOpenError } from 'portkey-ai';

const ledger = new HealthLedger({
  dir: '/var/lib/portkey/health', // 账本与探针 claim 的目录
  failureThreshold: 5,             // 连续失败多少次摘除目标
  cooldownMs: 30_000,              // 摘除后冷却多久才允许探针
  probeTimeoutMs: 10_000,          // 单个探针的时间上限
});

// 推荐：用 execute 包裹实际请求，账本负责门禁、探针与落盘
const answer = await ledger.execute('openai-prod', (signal) =>
  callProvider({ target: 'openai-prod', signal }),
);
```

`execute(target, fn)` 的门禁行为：

- `closed`：正常调用 `fn`；成功清零连续失败计数，失败累加，达到阈值则转为
  `open` 并落盘。
- `open` 且冷却未到：直接 reject `CircuitOpenError`（带 `retryAfterMs`），
  **不调用** `fn`。
- 冷却已到：本次调用成为唯一探针，`fn` 会受 `probeTimeoutMs` 限时并收到
  可中止的 `AbortSignal`；探针成功 → `closed`，失败/超时 → 新的 `open` 冷却。
- 同一目标已有探针在途时，其他调用（同一进程的并发 `Promise`，或共享同一
  账本目录的另一个进程/实例）立即 reject `ProbeInProgressError`，不会抢探针。

也可以使用低层接口自己驱动请求循环：`snapshot(target)`、`getState(target)`、
`isOpen(target)`、`canSend(target)`、`recordSuccess(target)`、
`recordFailure(target, error)`、`acquireProbe(target)` / `releaseProbe(lease, outcome)`、
`reset(target?)`。

### 落盘格式与自愈

账本文件为 `<dir>/health-ledger.json`（可用 `fileName` 改名），结构是带
`format`/`version`/`sha256 checksum` 的信封，`records` 以目标名为键保存每个
目标的状态、连续失败数、阈值、冷却、`openedAt`、探针截止时间与计数。

- 每次写入都先写同目录临时文件再 `rename` 原子替换，中断只会留下临时文件或
  上一版完整账本，不会出现“半截文件被当成好账本”。
- 写入成功后复制一份 `health-ledger.json.bak` 作为最后好副本。
- 启动（以及运行中检测到文件被外部替换）时校验 JSON、版本、字段与校验和：
  主文件损坏但备份有效 → 从备份恢复并修复主文件，`ledger.recovery.source === 'backup'`；
  主备都不可用 → 把坏文件改名为 `*.corrupt-<ts>-<nonce>` 隔离，从空账本重新开始，
  `ledger.recovery.source === 'quarantine'`。任何损坏都不会被误判为全部健康。
- 重启后读到 `half-open` 记录会归一化为 `open`：旧进程持有的探针已经随进程
  消失，是否允许新探针由冷却时间和 claim 的 TTL 决定。

### 单探针互斥的两层保证

1. 进程内：同步的 `slots` Map 在 `execute` 的同步前缀中登记探针，
   `Promise.all` 同时发起的 N 个调用只有一个能拿到槽位。
2. 跨进程/跨实例（共享同一账本目录，例如共享盘或同机多进程）：
   `<dir>/claims/<target>-<hash>.claim` 用 `writeFileSync(..., { flag: 'wx' })`
   原子创建作为排他锁，payload 带 `nonce` 与截止时间；探针结束时凭 `nonce`
   释放。持有者崩溃或探针超过截止时间后，claim 被视为过期并可被新探针接管。

> 注意：本地文件互斥要求多个网关实例能看到同一个账本目录（同一台机器或共享
> 文件系统）。完全独立、磁盘不共享的多机部署需要把账本放到共享存储或中心化
> 状态服务；本模块把状态结构和状态机设计成与存储无关，替换持久层即可。

## RetryBudget 语义

```ts
const budget = new RetryBudget({ maxRetries: 2, windowMs: 60_000 });

const result = await budget.run(
  (attempt) => callProvider(),
  {
    isRetryable: (error) =>
      !(error instanceof CircuitOpenError || error instanceof ProbeInProgressError),
    delayMs: (retryIndex) => Math.min(10 * 2 ** (retryIndex - 1), 100),
  },
);
```

- 预算是**进程内共享**的固定窗口计数器：同一 `RetryBudget` 实例被所有请求
  共用，一个坏请求最多消耗 `maxRetries` 个令牌，不会吃光整条链路的余量。
- 首次尝试不扣令牌；每次实际重试 `consume(1)`。窗口滚动后计数清零。
- 需要重试但令牌已用完时，默认把**最后一个原始错误**抛出（“把错误交回去”），
  上层 fallback/调用方据此决策；设置 `throwBudgetError: true` 可改为抛
  `RetryBudgetExhaustedError`（带 `used/maxRetries/retryAfterMs/lastError`）。
- 可用 `snapshot()`、`remaining()`、`reset()` 观察和重置窗口。

## 与网关请求链的配合

推荐组合：`RetryBudget` 包在最外层限制总重试次数；`HealthLedger.execute` 负责
目标级熔断与唯一探针。对 `CircuitOpenError` / `ProbeInProgressError` /
`ProbeTimeoutError` 配置 `isRetryable: false`，避免对已摘除的目标继续重试；
真实的 5xx/超时错误既计入账本连续失败，也消耗重试预算，两道保护互不重复。
