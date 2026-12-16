# BSC four.meme：WebSocket 订阅 log vs 扫块实测

本文记录 `evm_logs_bench` 在 BSC four.meme 上对两条获取路径的对比实测：一条是标准 WebSocket `eth_subscribe("logs")`，另一条是 HTTP 轮询 `eth_blockNumber` 后逐块 `eth_getLogs` 的扫块路径。两条路径使用同一个 `fourmeme` `TokenCreate` 解码器、同一个地址/topic0 filter 和同一个进程内单调时钟（`std::time::Instant`）。

## 结论摘要

- 在 PublicNode（`https://bsc-rpc.publicnode.com` / `wss://bsc-rpc.publicnode.com`）上，**两轮实测均为 WebSocket 订阅 log 明显快于扫块**。
- 两轮合计 21 个配对全部为 WebSocket 先到：100ms 轮 11/11，50ms 轮 10/10。
- 100ms 轮（扫块覆盖 11/12）：扫块比 WebSocket 慢的中位数为 **+338.8 ms**；出现 26 次 head 不一致错误和 4 次 20s 超时，最后 1 个 token 未被扫到。
- 50ms 轮（扫块覆盖 10/10）：中位数为 **+470.3 ms**；出现 6 次 head 不一致错误，无超时。50ms 轮询没有让扫块更快，中位延迟反而高于 100ms 轮。
- 两轮合并：N=21，WebSocket 21/21 先到，P25 +190.9 ms，P50 +470.3 ms，P75 +652.1 ms，P90 +1753.8 ms。
- `eth_getBlockReceipts` 也能拿到 log，但对逐块扫 four.meme 来说**不会更快**：补充微基准中它比过滤式 `eth_getLogs` 慢约 6 倍，而且每个区块要多传约 0.6–1 MB 的回执数据。
- RTT 口径：端到端比较不扣除网络 RTT；若以同一连接的 `eth_blockNumber` 作为基线，`eth_getLogs` 基本与基线同量级，而 `eth_getBlockReceipts` 扣除基线后仍多约 0.5 秒。

## 测试方法

- 两条路径并行运行，均指向 BSC 和 four.meme 的 `TokenManager2`（`0x5c952063c7fc8610ffdb798152d69f0b9550762b`）的 `TokenCreate` topic。
- `fourmeme:logs`：WebSocket `eth_subscribe("logs")`，收到匹配日志后解码。
- `fourmeme:scan`：每 `poll_interval_ms` 轮询一次 `eth_blockNumber`；发现新块后，对每个新块调用一次 `eth_getLogs` 并解码。
- 先等 WebSocket 订阅被节点接受，再抓取当前区块号作为 `start_block`；只有编号大于 `start_block` 的块才计入。
- 测量结束后先进入 `--grace` 秒的尾部观察期，只接受已见过 token 的迟到事件，不再接受全新 token。
- 对比指标为 `scan 到达时间 - logs 到达时间`；**正值表示 WebSocket logs 更早，负值表示扫块更早**。
- 两条路径都经同一个本机 HTTP CONNECT 代理访问 BSC 公共节点；`--poll-interval-ms` 只影响扫块轮询间隔。
- 所用工具及参数说明见 [README 第 5.3 节](../README.md)。

## 100ms 轮询实测（第一轮）

- 日期：2026-12-16
- 窗口：300 秒 + 5 秒 grace（summary elapsed = 305.4 秒）
- RPC：`https://bsc-rpc.publicnode.com`
- WebSocket：`wss://bsc-rpc.publicnode.com`
- 链：BSC；launchpad：four.meme
- 轮询间隔：100ms
- 运行产物：`logs/bench_bsc_fourmeme_20261216_2031/`

### 覆盖

| 来源 | 覆盖 token | 覆盖率 |
| --- | ---: | ---: |
| `fourmeme:logs` | 12 / 12 | 100% |
| `fourmeme:scan` | 11 / 12 | 91.7% |

### 成对到达延迟（N = 11）

| 指标 | 结果 |
| --- | ---: |
| WebSocket logs 先到 | 11 / 11（100%） |
| 扫块先到 | 0 / 11 |
| 扫描 − logs：P25 | +178.7 ms |
| 扫描 − logs：P50 | **+338.8 ms** |
| 扫描 − logs：P75 | +1753.8 ms |
| 扫描 − logs：P90 | +2365.1 ms |
| 扫描 − logs：最小 / 最大 | +168.2 ms / +64331.9 ms |
| 扫描 − logs：均值 | +6472.4 ms |

最大 64.3 秒的异常延迟由 HTTP RPC 超时（多次 20 秒级别）造成；剔除该超时样本后，其余 10 个样本仍全部是 WebSocket 先到，中位数约为 264 ms。

### 扫块路径指标

| 指标 | 值 |
| --- | ---: |
| 轮询次数 | 392 |
| 成功扫描区块数 | 708 |
| 有匹配日志的区块数 | 11 |
| `eth_getLogs` 调用次数 | 735 |
| 解码事件数 | 11 |
| RPC 错误数 | 30 |
| `eth_blockNumber` 平均耗时 | 329.1 ms |
| `eth_getLogs` 平均耗时 | 185.6 ms |

30 次 RPC 错误的构成：26 次 `block range extends beyond current head block`（PublicNode 的 HTTP 后端短暂不一致），4 次请求超时（20 秒级别）。扫块任务在尾部仍落后于最新区块，最终漏掉最后 1 个 token。

## 50ms 轮询实测（第二轮）

- 日期：2026-12-16
- 窗口：300 秒 + 5 秒 grace（summary elapsed = 305.3 秒）
- 参数与第一轮相同，仅 `--poll-interval-ms 50`；RPC、WebSocket 和代理不变
- 运行产物：`logs/bench_bsc_fourmeme_20261216_2046/`

### 覆盖

| 来源 | 覆盖 token | 覆盖率 |
| --- | ---: | ---: |
| `fourmeme:logs` | 10 / 10 | 100% |
| `fourmeme:scan` | 10 / 10 | 100% |

### 成对到达延迟（N = 10）

| 指标 | 结果 |
| --- | ---: |
| WebSocket logs 先到 | 10 / 10（100%） |
| 扫块先到 | 0 / 10 |
| 扫描 − logs：P25 | +325.8 ms |
| 扫描 − logs：P50 | **+470.3 ms** |
| 扫描 − logs：P75 | +613.4 ms |
| 扫描 − logs：P90 | +652.1 ms |
| 扫描 − logs：最小 / 最大 | +1.6 ms / +669.3 ms |
| 扫描 − logs：均值 | +421.5 ms |

### 扫块路径指标

| 指标 | 值 |
| --- | ---: |
| 轮询次数 | 852 |
| 成功扫描区块数 | 676 |
| 有匹配日志的区块数 | 9 |
| `eth_getLogs` 调用次数 | 682 |
| 解码事件数 | 10 |
| RPC 错误数 | 6 |
| `eth_blockNumber` 平均耗时 | 176.9 ms |
| `eth_getLogs` 平均耗时 | 161.7 ms |

本轮 6 次 RPC 错误全部是 head 不一致（`block range extends beyond current head block`），没有 20 秒级超时。扫描器最终基本追上最新区块（`last_scanned_block = 139684382`，`latest_block = 139684384`），覆盖了全部 10 个 token；其中一个区块返回了 2 条匹配日志。

## 两轮对比

| 轮次 | 轮询间隔 | 配对 N | WebSocket 先到 | 扫描 − logs P50 | P75 | P90 | 最大 | 扫块覆盖 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 第 1 轮 | 100ms | 11 | 11 / 11 | +338.8 ms | +1753.8 ms | +2365.1 ms | +64331.9 ms | 11 / 12 |
| 第 2 轮 | 50ms | 10 | 10 / 10 | +470.3 ms | +613.4 ms | +652.1 ms | +669.3 ms | 10 / 10 |
| 合并 | — | 21 | 21 / 21 | +470.3 ms | +652.1 ms | +1753.8 ms | +64331.9 ms | 21 / 22 |

两轮的市场活跃度和公共 RPC 状态不同，合并指标只作方向性参考。轮询间隔从 100ms 降到 50ms，理论上只减少平均约 25ms 的轮询等待，量级远小于扫块路径的两次 RPC 往返与重试成本；本轮没有观察到 50ms 轮询带来的收益。第一轮还包含 4 次 20 秒超时，第二轮没有超时，但 50ms 轮的中位延迟仍高于 100ms 轮，说明单纯提高轮询频率无法弥补扫块路径的结构性延迟。

## 补充：eth_getBlockReceipts 是否能更快拿到 log

**能拿到，但不建议替换 `eth_getLogs`。** `eth_getBlockReceipts` 返回区块内所有交易的 receipt，每条 receipt 的 `logs` 字段包含该交易的完整日志；客户端再按合约地址和 topic0 过滤即可。PublicNode 的 BSC 端点支持该方法，实测可以正确取出 four.meme 的 `TokenCreate` 日志。

但针对"每个新块只关心 four.meme 的少数 `TokenCreate` 日志"这个场景，它的代价明显更高：

- 触发问题没有解决：仍然需要 `eth_blockNumber` 轮询（或别的 new block 触发方式）来判断新区块；`eth_getBlockReceipts` 只是替换后面的 `eth_getLogs` 调用。
- `eth_getBlockReceipts` 不支持按地址/topic 过滤，必须把整个区块的所有 receipt 和日志传回来，再由客户端筛选。
- `eth_getLogs` 是服务端按 address/topic0 过滤，只返回命中的少量日志。

2026-12-16 补充的一组微基准：同一个 PublicNode RPC、同一个本机代理、同一条持久 HTTPS 连接；取 5 个有 four.meme `TokenCreate` 的区块（`139683793`、`139683798`、`139683805`、`139683810`、`139683921`）和 3 个没有 four.meme `TokenCreate` 的邻近区块（`139683792`、`139683797`、`139683804`），每个区块两种方法各测 3 次、交替顺序。

| 区块类型 | 方法 | RPC 耗时 P50 | 响应体 P50 | 样本数 |
| --- | --- | ---: | ---: | ---: |
| 有 four.meme `TokenCreate` | `eth_getLogs` | 104.7 ms | 1.24 KB | 15 |
| 有 four.meme `TokenCreate` | `eth_getBlockReceipts` | 702.1 ms | 945 KB | 15 |
| 无 four.meme `TokenCreate` | `eth_getLogs` | 102.9 ms | 38 B | 9 |
| 无 four.meme `TokenCreate` | `eth_getBlockReceipts` | 631.9 ms | 654 KB | 9 |

合并 24 次调用后，`eth_getLogs` 的 RPC 耗时中位数为 103.8 ms、响应体中位数为 1.24 KB；`eth_getBlockReceipts` 分别是 694.7 ms 和 766 KB。这里的样本有意放大了有 token 区块的占比（5 个有 token、3 个没有），因此对 `eth_getLogs` 的响应大小是偏保守的估算；真实生产区块多数没有匹配日志时，两者的响应体差距会更大。JSON 解析在 Python 侧也只有约 2–3 ms（receipts 响应），说明主要差异来自**节点处理和响应体传输**，不是客户端解析。

按两轮扫块观测到的约 2.2–2.3 blocks/s 估算，如果每个块都取 `eth_getBlockReceipts`（平均约 0.8 MB/块），仅响应体流量就约 1.8 MB/s（约 150 GB/天）；而 `eth_getLogs` 在没有匹配 log 时每个块只有几十字节。

因此：

- 想尽快拿到 four.meme 新币日志：继续使用服务端过滤的 `eth_getLogs`。
- 只有当本来就需要**整个区块所有交易/日志**（例如同时做多 decoder 或完整区块分析）时，`eth_getBlockReceipts` 才可能用一次调用替代多次查询；对当前场景它只会增加延迟和带宽成本。
- 另外，`eth_getBlockReceipts` 并非所有 RPC 提供商都会暴露；PublicNode 支持，但迁移节点前仍需要确认兼容性。

### 关于是否扣除 RTT

这要看你比较的目标：

- **比较"哪种方式让机器人更早拿到新币"（端到端延迟）时，不应该扣 RTT。** 扫块路径的轮询等待、`eth_blockNumber` 和 `eth_getLogs` 的每一次请求/响应往返都是实际发生、无法绕开的延迟；WebSocket 是推送模式，事件到达只包含单向网络延迟，没有一个对应的"请求 RTT"可以扣。把扫块的 RTT 扣掉，等于把扫块改造成一个不存在的零网络延迟版本，不能代表实际部署效果。
- **只想比较服务端处理/响应体大小的开销时**，可以用同一连接、同一时间段的轻量 RPC（如 `eth_blockNumber`）作为网络 RTT 基线，再把两种方法的耗时与它比较。这正是下面这组补充测量的目的。

补充基线测量（同一 PublicNode、同一代理、同一持久 HTTPS 连接；3 个有 token 区块 + 2 个无 token 区块，各 3 次，`eth_blockNumber`、`eth_getLogs`、`eth_getBlockReceipts` 交替调用）：

| 方法 | RPC 耗时 P50 | 相对 `eth_blockNumber` 基线 P50（同一迭代/区块配对差） | 响应 P50 |
| --- | ---: | ---: | ---: |
| `eth_blockNumber`（基线） | 93.6 ms | — | 47 B |
| `eth_getLogs` | 93.2 ms | +6.2 ms | 1.24 KB |
| `eth_getBlockReceipts` | 589.8 ms | **+496.2 ms** | 766 KB |

基线和过滤式 `eth_getLogs` 基本在同一量级（中位差约 6 ms，属于网络波动范围）；`eth_getBlockReceipts` 即使扣掉基线 RTT，仍多出约 **0.5 秒**，而且要传输约 766 KB 的响应体。也就是说，**扣除 RTT 不会改变结论**：`eth_getBlockReceipts` 的主要额外成本来自服务端打包全部 receipt、以及传输全部日志，而不是网络往返本身。

如果把"扣除 RTT"同样强行套到前面的 WebSocket vs 扫块事件延迟上，只能做数量级估算。按同连接基线，扫块路径的一次事件对应两段 RPC（`eth_blockNumber` 约 93.6 ms + `eth_getLogs` 约 93.2 ms，合计约 186.8 ms），扣掉这两段后：

| 轮次 | 原始 扫描 − logs P50 | 粗扣两段基线 RTT 后 |
| --- | ---: | ---: |
| 100ms 轮 | +338.8 ms | 约 +152 ms |
| 50ms 轮 | +470.3 ms | 约 +284 ms |
| 两轮合并 | +470.3 ms | 约 +284 ms |

这个扣法仍然是对扫块有利的：WebSocket 推送本身也有单向网络延迟没有扣；如果把 WS 的网络项也按 RTT/2 粗估一起扣，剩余差反而会更大。若不用同连接基线、而是直接扣每轮 summary 里的 RPC 平均耗时（50ms 轮约 338.6 ms，100ms 轮因 4 次 20 秒超时被抬高到约 514.7 ms），50ms 轮会得到约 +132 ms，而 100ms 轮会算出负值；这个负值只是超时污染平均值造成的，不能作为"扣 RTT 后扫块更快"的结论。精确做法需要为每个扫块事件记录它实际对应的 RPC 耗时；当前只有聚合统计，因此这里的结果只应作为量级参考。

这个基线是近似值：RTT 随时间抖动，大响应体的传输时间也不等于一个 RTT 项。它适合用来分解"服务端+传输开销 vs 网络 RTT"，但端到端结论仍应以不扣 RTT 的实际到达时间为准。之前 OKX/GMGN 的到达延迟对比同理：心跳 RTT 是独立的链路指标，不应从新币到达差里扣除。

## 观察与限制

- 扫块路径的延迟由**轮询间隔 + `eth_blockNumber` RTT + `eth_getLogs` RTT + 解码**组成；WebSocket 是推送模式，通常一次往返即可拿到 log。
- PublicNode 是负载均衡的公共 HTTP 后端：同一次测量中，`eth_blockNumber` 已经看到区块 N 时，`eth_getLogs` 可能仍只能查到 N-4 左右。扫描器会记录错误并对同一块重试，不会跳过该块，但这会增加延迟和追块压力。
- 第一轮出现 20 秒级别的 HTTP 超时（第二轮没有），说明公共节点的可用性抖动本身也是扫块路径的风险；生产环境如果必须扫块，建议使用固定后端或专用低延迟 RPC，并对 `eth_getLogs` 做批量/并发优化。
- four.meme 的 `TokenCreate` 事件频率较低，300 秒窗口内的样本数有限；延迟分布尤其是尾部分位数会随市场活跃度变化。两轮分别只有 11 和 10 个配对样本，不能据此精确估计长期分布。
- 本次 50ms 轮的 P50 反而高于 100ms 轮；这与 RPC 状态、事件到达时段和市场活跃度都有关系，不能仅凭两轮数据把差异全部归因于轮询间隔。但两轮的 WebSocket 胜率都是 100%，方向结论稳定。
- 报告中的 `scan - logs` 符号约定：正值 = WebSocket logs 先到。这与 `speedtrench` 的 `B - A` 表格约定一致（A = `fourmeme:logs`，B = `fourmeme:scan`）。

## 复现命令

```bash
./target/release/evm_logs_bench \
  --rpc-url https://bsc-rpc.publicnode.com \
  --ws-url wss://bsc-rpc.publicnode.com \
  --launchpad fourmeme \
  --poll-interval-ms 50 \
  --duration 300 --grace 5 \
  --proxy http://127.0.0.1:7890 \
  --summary-out logs/bsc_fourmeme_scan_summary.json
```

（把 `--poll-interval-ms` 改为 `100` 即第一轮的配置。）
