# Changelog

记录 `rust_uma` 有实际影响的变更（协议/存储格式改动、热路径正确性修复、生产
故障修复……即 [docs/WORKFLOW.md](docs/WORKFLOW.md) 3.1 节定义的"重要变更"）。
日常小修小补不必进这里，git log 已经够用。

条目在打 tag 推送的同一个 commit 里一起加，格式（`vX.Y.Z` 怎么定见
[docs/WORKFLOW.md](docs/WORKFLOW.md) 3.1 节的升级规则）：

```
## vX.Y.Z（YYYY-MM-DD，<commit短哈希>）
- 一句话说清楚改了什么、为什么（对下游/生产的影响）
```

最新的写在最上面。`v0.2.0` 之前的条目是旧的 `YYYYMMDD-<commit短哈希>` tag
格式（当时还没上语义化版本号），历史记录不倒改，新条目一律用上面这个格式。

<!-- 新条目加在这行下面 -->

## v0.16.0（2026-12-04，8b6e22c）
- **支持 V3 原子 NegRisk 提案，一条事件带全部子市场**（协议 `polyuma/wire/v1.2.0`）。这类请求
  （identifier `NUMERICAL`，一个请求决定同一 Gamma event 的全部子市场）以前一律不推。现在由新开关
  `V3_ATOMIC` 控制，**默认 `false`，行为和以前一样**；打开后按 `V3_MODE` 处理。
  - wire：`UmaEvent` 新增 `related_markets`（字段 17）和 `winner_index`（字段 18）。顶层是胜出的
    子市场（propose 恒为 `TOKEN0`），列表是其余全部子市场，每项有自己的 `market_id`、
    `condition_id`、`token_ids`，propose 恒为 `TOKEN1`。下游按每项自己的 `condition_id` 查 OI。
    帧头 schema version 不变；不认识新字段的旧客户端读到的是一条正确的单市场事件，只是看不到
    其余子市场。普通事件的字节不变。下游说明见 `internal/api/llms.txt`。
  - 全有或全无：子市场个数取自 condition id 的 arity 字节；目录缺任何一个子市场、子市场超过
    100 个、价格不是合法下标（`下标 × 1e18`）、任何一个子市场在弃权名单里，整条不推。
  - 目录新增 event 关联（Gamma 行的 `events[0].id` → V3 NegRisk 的 base condition id），存在
    `event_links.json`。`catalog.bin` 格式没有变。升级后要等一轮全量对账才有关联。
  - `/healthz` 新增 `v3_atomic`。两个面板的事件表在 market_id 后显示 `+N`（其余子市场个数）。
  - 依据：两条真实原子提案日志（event 1496120 价格 1e18、event 1490777 价格 5e18）加这两个
    event 在 Gamma 的 13 个真实子市场（`src/testdata/gamma_v3_atomic_events.json`），解析出的
    胜出子市场 7538187 / 7510976 与 Gamma 最终结算一致。
  - 未覆盖：链上还没有原子 NegRisk 的挑战样本，dispute 路径只有单元测试。

## v0.15.2（2026-12-04，b3fc16f）
- **uma-console 增加三条 V3 告警**（`src/console/alerts.rs`）：V3 已经在广播，以前没有任何告警覆盖。
  数据来自主服务的 `route_stats.v3.total`，都按近 1 小时的增量算：
  - `v3_misses`（严重）：未命中 ≥5 条，且目录命中率低于 95%。
  - `v3_route_mismatch`（严重）：出现 1 条就告警（正常是 0）。
  - `v3_unsupported`（警告）：不支持的请求形状 ≥10 条（基线是 7 天 2 条）。
  阈值字段 `v3_misses_per_1h`、`v3_hit_min_pct`、`v3_route_mismatch_per_1h`、`v3_unsupported_per_1h`，
  和其他阈值一样在 `alerts.json` 里改。主服务没有 `route_stats` 时三条规则不触发。只改 console。

## v0.15.1（2026-12-04，d2191af）
- **mempool-uma 能解析 V3 提案**（`src/mempool/calldata.rs`）：V3（requester 是 OOReporter）的提案人
  全部经代理合约 `0x632da7ec…dd13` 提交，calldata 里没有 OO 的选择器，以前整笔跳过。现在认
  `0xb762b23c`（单个）、`0xd48c1d88`（一批）和外层 `0x437b9116(bytes[])`，合成日志的 `address`
  用 calldata 里写明的预言机地址。任何一项解析不了就整笔放弃，不推半批。只影响 mempool-uma，
  主服务不走这段代码。
  - 依据：2026-12-04 抽 65 笔真实交易（229 个提案），解析结果与链上日志逐条一致；其中两笔作为
    回归样本（`src/testdata/mempool/propose_v3_proxy_*.json`）。
  - 提前量：法兰克福 P2P 探针实测，V3 提案在 pending 阶段比 rust-uma 收到事件早约 0.3–2 秒
    （9 笔，中位 1.4 秒）。
  - 生效条件：mempool-uma 的 env 要有 `V3_MODE=on`；V3 的 5 个提交地址要先攒够可信样本
    （`MEMPOOL_TRUST_MIN_N` 条且命中率达标），之前只记分不推。
- **Go 探针监视 V3 提案代理合约**（`tools/p2p-mempool-probe/main.go`）：`watchTo` 加
  `0x632da7ec…dd13`，否则这类交易不会进 `probe.ndjson`，也不会推给 mempool-uma。

## v0.15.0（2026-12-04，1ecc109）
- **识别 Polymarket V3 市场的 UMA 请求，先以影子模式运行**（`src/uma/events/`、`src/pipeline.rs`、
  `src/config.rs`）：
  - 背景：V3 市场（OracleAggregator）的体育、电竞、价格类仍然在同一个 Managed OO 上提案和挑战，
    requester 换成了 UMA 的 OOReporter `0x53703dd6…8218`，ancillary 是 JSON、没有 `market_id`。
    以前这类请求全部计入 `foreign_requests_skipped_total` 后跳过（生产已累计约 2 万条，最近 24 小时
    2676 个提案）。v0.13.2 把这个 requester 记成“其他项目”，那个说法作废。
  - 映射：JSON 里的 `integration_id` 就是 Gamma market id（7 天 6708 个二元提案里 6703 个在 Gamma
    查到，全部是 V3 市场），所以只多一次本地 JSON 解析，没有新的网络请求。实测每次解析
    0.4–0.8 微秒（M 系列 Mac，release）。
  - 三道闸，任何一道不过就不广播：requester 在 `V3_REQUESTERS`；identifier 是 `YES_OR_NO_QUERY`
    且 `type` 是 1 且 `integration` 是 `polymarket`；查到的市场是 V3 的结构化 condition id。
    第二道闸挡住原子 NegRisk：它的 `integration_id` 是 event id，会撞上旧 market id。
  - 新配置 `V3_MODE=off|shadow|on`，默认 `off`（行为和 v0.14.1 相同）。`shadow` 下 V3 事件走完
    解码和目录查询，写日志（`v3 shadow: resolved, not broadcasting`）和 WAL，不广播，也不计入全局
    富化命中率。提案和争议走同一条路径，一起生效。
  - V2 请求的行为不变。唯一新增：V2 请求查到 V3 结构化 id 时打一条 WARN，照常广播。
  - 回归测试用 2026-12-04 抓的 17 条真实链上日志（`src/uma/events/testdata/v3_requests.json`）。
- **wire 新增 `expires_at_unix`（字段 16）**：提案的挑战期结束时刻，取自链上
  `ProposePrice.expirationTimestamp`。V3 的 liveness 在 10 分钟到 2 小时之间，不再固定 2 小时。
  争议事件和旧 WAL 回放的事件是 0。协议版本 `polyuma/wire/v1.1.0`，只加字段，旧下游不用升级。
- **按结算路径统计事件数**（`src/stats.rs`、`src/storage.rs`、`src/api.rs`、
  `internal/console/index.html`）：`/healthz`、`/uma/v1/dashboard-data` 新增 `v3_mode` 和
  `route_stats`（V2 / V3 各自的唯一事件数、提案、争议、已广播、影子命中、未命中、不支持的形状、
  路由不匹配、弃权拦截；每项有累计和近 24 小时）。累计跨重启保留（`route_stats.json`），从本版本
  首次启动开始算。uma-console 面板新增“结算版本 V2 / V3”卡，实时事件表新增“挑战期到”一列。
  `/metrics` 新增 `rust_uma_route_events_total{route,fate}`。

## v0.14.1（2026-11-19，66167ee）
- **上游 WSS 连接的四个缺口**（`src/uma/rpc.rs`）：
  - 建连和等 `eth_subscribe` 确认各加 10 秒超时。以前端点接了连接却不回应时，这一路会永远卡住、
    不重连，日志里也没有任何记录；生产只有一路，等于整体停摆。
  - 断线后的补拉（gap-fill）失败会重试（1/2/5/10/30 秒）。以前失败一次就放弃，断线窗口永久缺失。
  - 补拉和启动补拉都从“最后见到的区块”本身开始，不再从它的下一块开始。连接断在同一区块的
    两条日志之间时，以前会漏掉这个区块剩下的日志。重复的由去重环吸收。
  - 健康会话（≥30 秒）断开后立刻重连，不再先等 1 秒。连续失败时退避不变。
- **日志和告警里不再出现密钥**：
  - `src/uma/rpc.rs`：HTTP RPC 出错时 reqwest 会把完整 URL（含供应商 API key）写进错误信息。
    生产 syslog 里已有 21 行。现在去掉 URL。
  - `src/console/upstream.rs`：uma-console 抓不到主服务时，错误信息里带 `?token=<面板 token>`，
    这段文字会进面板和飞书告警。现在去掉 URL。
- **四个 systemd 单元加 `StartLimitIntervalSec=0`**（`deploy/*.service`）：默认 10 秒内启动 5 次失败
  后 systemd 不再拉起，`RestartSec=2s` 下一次短暂的崩溃循环就会让服务停到有人登录为止。
- 下游无感知：wire 协议不变。

## v0.14.0（2026-11-19，63805a5）
- **生产启用 emitter 白名单，并给名单外合约加命中率统计和告警**（`src/pipeline.rs`、
  `src/stats.rs`、`src/console/alerts.rs`）：白名单留空期间，合约 `0x57827d48…a741`（不是
  Polymarket）用相同的 ancillary 格式和另一套 `market_id` 编号发 ProposePrice，编号撞上目录的
  事件被广播成另一个市场的信号。实测 2 条（2026-11-17），例如交易 `0xc7aa7075…34df` 的
  “Bitcoin Up or Down 9:15PM-9:30PM ET”被广播成 Gamma 1076131（Pudgy Penguins 地板价）。
  - 生产 env 设 `UMA_CONTRACT_ADDRESSES=0x2c0367a9…58b1,0xee3afe34…7c24`。依据是 7 天链上扫描：
    只有这两个合约的事件对得上 Gamma。
  - 名单外合约的事件不广播、不进去重环和 WAL，不再计入 `decode_errors_total`；改为按合约统计
    事件数和目录命中数（`/healthz`、面板数据的 `off_list_emitters`、
    `off_list_events_total`、`off_list_catalog_hits_total`、`emitter_allowlist_size`）。
  - uma-console 新规则 `off_list_emitter`（严重）：名单外合约近 1h 命中目录 ≥5 条且命中率 ≥50%。
    这是 Polymarket 换 Oracle 合约时的特征，防止白名单过期后静默漏事件。阈值
    `off_list_hits_per_1h`、`off_list_hit_min_pct` 可在 `alerts.json` 改。
  - 用那条真实链上日志做了回归测试。下游：wire 协议不变；不会再收到上述错误信号。
- **富化目录按“最近一次被 Gamma 列出的日期”淘汰**（`src/enrichment.rs`、`src/storage.rs`）：目录以前
  只增不减，市场关闭后永远留在里面。生产从 9 月的约 35 万条涨到 2026-11-18 的 311 万条，
  `catalog.bin` 409 MB，进程常驻 983 MB 并用到 swap（主机 2 GB），每 2~3 分钟整写一次。
  - 每次同步见到一个市场就记下当天日期。全量对账（`run_catalog_reconcile`）成功后，淘汰连续
    `CATALOG_RETENTION_DAYS`（默认 14，0 关闭）没有被 Gamma 列出的市场。全量对账会重新见到所有
    活跃市场和最近关闭的市场，所以被淘汰的只有关闭很久的市场。
  - 保护：一次对账见到的市场数少于上一次的一半时，本次不淘汰（防 Gamma 翻页提前结束）。
  - 升级前写的 `catalog.bin` 没有日期，这些行有 2 天宽限期（约 8 次全量对账），之后没有再被
    列出就淘汰。用生产副本回放：311 万条淘汰约 265 万条后剩约 47 万条，文件约 64 MB。
  - 存储格式：`catalog.bin` 在原有记录之后追加 `UMASEEN1` 尾部，记录区字节不变。旧版本只读记录
    区，所以 `deploy/rollback.sh` 回滚后旧二进制仍能启动（已用生产 `catalog.bin` 副本验证）。
  - `/healthz`、`/metrics` 新增 `catalog_markets_evicted_total`。下游无感知：wire 协议不变。
- **修复 uma-edge 上游连接的两个问题**（`src/edge/upstream.rs`）：
  - “60 秒无消息判死”从未生效：超时写在 `select!` 里，每 20 秒被 Ping 分支重建一次。上游静默
    断线时 edge 要等内核 TCP 超时（约 15 分钟）才重连。现在按最后一次收到消息的时刻计时。
  - 收到一次 1013 后 `cursor_rejected` 不复位，之后每次重连都不带游标，断线期间的帧全部丢失。
    现在收到带序号的帧就复位。

## v0.13.2（2026-11-13，9303263）
- **非 Polymarket 请求不再算解码错误**（`src/pipeline.rs`、`src/uma/events/mod.rs`）：同一个 UMA
  合约上有其他项目的请求（如 requester `0x53703dd6…` 每笔交易批量提交 70–110 条 JSON 格式的
  NBA 盘口，condition_id 不在 Gamma 里），ancillary 没有 `market_id`。以前全部计入
  `decode_errors_total` 并逐条打 WARN，约 75 次/小时，持续触发 uma-console 的“解码失败激增”
  告警（阈值 30/h），淹没了真告警。
  - 改为计入新计数 `foreign_requests_skipped_total`（`/healthz`、`/metrics`），照旧跳过不广播。
  - 每个新 requester 只打一条 INFO，之后只计数。
  - `decode_errors_total` 只统计日志本身格式错误。用真实链上日志做了回归测试。
  - 下游无感知：wire 协议不变。

## v0.13.1（2026-11-12，44c3bb9）
- **修复 WSS 订阅“假活”导致长时间不广播**（`src/uma/rpc.rs`）：2026-11-12 getblock 的订阅连接
  没断但不再推日志，rust-uma 13 小时零广播（`/healthz` 仍显示 `rpc_connected=true`）。
  新增看门狗：某路连续 `RPC_IDLE_CHECK_SECONDS`（默认 60，0 关闭）没收到日志，后台用
  `eth_getLogs` 核对链上；链上有而本路没推才断开重连，gap-fill 补回缺口。
  - 核对在后台任务里跑，不碰热路径；链上真安静（7 天实测 ≥120s 空档每天约 78 次）不会误重连。
  - `/healthz`、`/metrics` 新增 `rpc_stall_reconnects_total`。
  - 下游无感知：wire 协议不变。

## v0.13.0（2026-10-02，6fb0a20）
- **电竞弃权排除名单**（`src/forfeit.rs`）：配置 `FORFEIT_FEED_URL` 后订阅 forfeit-feed
  （`tools/forfeit-feed`，协议 `proto/polyuma/forfeit/v1`）。某场电竞比赛任一局被 PandaScore
  判弃权，这场比赛在 Polymarket 上的全部子市场 condition_id 进名单，之后命中的 propose/dispute
  **不广播**（同富化 miss：照样进去重环和 WAL，打 `WARN forfeit blocklist hit`）。
  - 热路径只多一次读锁 + HashMap 查询；订阅、解码、落盘都在后台任务。
  - 名单维护：forfeit-feed 的事件日志是唯一来源，每次连上带 `backfill` 重放整段历史，按
    condition_id 取并集（幂等）；落盘 `DATA_DIR/forfeit_blocklist.json`，重启后连上之前就生效；
    `FORFEIT_BLOCK_TTL_DAYS`（默认 30）天后整场移出；forfeit-feed 不可用时放行（不拦新比赛）。
  - 重启时算 `FrameHub` 续传下限会排除当初被拦下的事件。
  - `/dashboard` 新增"电竞弃权排除名单"：订阅状态、按比赛的 condition_id 表、最近被拦事件；
    `/healthz`、`/metrics` 新增 `forfeit_*` 计数。
  - 下游可见变化：`sequence` 空洞会多一种来源（见 `/llms.txt`）；wire 协议不变。

## v0.12.0（2026-10-01，8c991de）
- **新增第三个二进制 `mempool-uma`**（`src/bin/mempool-uma.rs` + `src/mempool/`）：和 rust-uma
  同一套富化 / 分类 / 编码 / WSS（proto 完全不变），事件来源换成 Polygon 内存池里的 pending
  交易。部署在 polytest（`0.0.0.0:8013`，不鉴权，同 rust-uma）。
  - `calldata.rs`：解析 OOv2 的 proposePrice / proposePriceFor / disputePrice / disputePriceFor /
    multicall，合成与链上 ProposePrice / DisputePrice 等价的日志，交给现有 `Processor::process`。
    真实主网交易回归：同一笔交易的合成日志与回执里真实日志解码结果逐字段一致（`src/testdata/mempool/`）。
  - `gate.rs`：推送前过滤，全部查内存：按 (requester, keccak(ancillary), 请求时间戳) 去重
    （= condition_id + 请求轮次；已上链 / 已争议 / 旧轮次的 pending 不推）、提交地址打分
    （报价与链上一致率，样本 ≥50 且 95% 下限 ≥98%）、小费门槛（近 1 小时进块 propose 的 5 分位）。
  - `feed.rs`：pending 从本机 P2P 轻量节点（`tools/p2p-mempool-probe`，`-feed-listen`）读入；
    链上确认事件（启动回补 3 小时 + WSS 订阅）只用来更新去重状态和打分，不推给下游。
  - 和 rust-uma 一样写 WAL（重启后事件历史与 `after_sequence` 续传接得上），不维护 uma.cursor；
    pending 出错不撤回，以 rust-uma 的确认事件为准。
- rust-uma 本身的行为不变。另附 Polygon P2P 实验工具与测量程序：`tools/p2p-mempool-probe/`
  （Go 轻量节点、节点席位管理、pending vs rust-uma 对比服务）、`examples/mempool_probe.rs`、
  `examples/head_race.rs`。
- **下游注意**：mempool-uma 推的是"尚未上链"的信号，约 1.2 秒早于 rust-uma，但可能被抢先或
  回滚；同时订阅两路的下游要自己按来源区分，对账以 rust-uma 为准。

## v0.11.0（2026-09-28，ed8aa63）
- **修复新建市场富化未命中、事件不广播**（`enrichment.rs`）。2026-09-26 起 Gamma 批量
  刷新约 4 万个市场的 `updatedAt`，目录增量刷新每轮翻 400+ 页、约 85% 整轮失败，创建后
  几分钟就被 Propose 的体育/电竞短盘来不及进目录（三天 37 个活跃市场的 Propose 没广播，
  其中 8 个有成交）。新增独立任务 `run_new_market_watch`：每 10 秒（`GAMMA_NEW_MARKET_INTERVAL_SECONDS`）
  按 id 倒序拉最新市场，只写内存；增量刷新的每页请求失败时重试 3 次。
- `/healthz`、`/metrics` 新增 `catalog_new_markets_added_total`；刷新失败日志带完整错误链。
- 热路径不变：新任务在后台，事件处理与广播路径没有新增任何网络请求。

## v0.10.0（2026-09-17，b4c1b1e）
- **console 新增"中继"节点角色**（`registry.rs` / `server.rs` / `alerts.rs` / 面板）。
  配合内网化改造：香港只留 `uma-hk-master` 一台连法兰克福 tinyuma，其余 edge 经 VPC
  内网订阅它。中继只能用管理接口 `POST /api/v1/admin/nodes/{id}/relay|unrelay`
  设置，状态落在 `nodes.json`。设置后：永不进公开节点列表，不下发摘流和释放指令，
  不参与自动均衡；对它执行 enable/disable/drain/undrain/forget/release 返回 409；
  `unrelay` 后自动变为禁用，不会直接接 worker。面板上中继置顶、不显示操作按钮。
  告警不再像"已禁用"节点那样跳过它，中继失联或与 tinyuma 断开照常告警。
- 面板"直连 tinyuma 的 WSS"的期望连接数改为只算上游不指向其他 edge 的节点，
  级联在中继后面的 edge 不再计入。
- 只改 console；edge、tinyuma、wire 协议不变，旧 `nodes.json` 缺 `relay` 字段按
  false 读取。

## v0.9.1（2026-09-16，7e52931）
- **proto 协议迁到共用仓库 `polymas/proto`，以 git submodule 挂在 `proto/`**，
  schema 路径变为 `proto/polyuma/wire/v1/uma.proto`（当前固定在
  `polyuma/wire/v1.0.1`）。package、字段、生成代码、wire 格式、控制台
  `/uma.proto` 下发内容都不变，下游无需任何改动。
- **开发侧**：新 clone 需 `git clone --recursive` 或 `git submodule update --init`，
  否则 `build.rs` 会直接报错提示；改协议先按 `proto/AGENTS.md` 在子仓库提交、推送、
  打 tag，再回本仓库提交子仓库指针（见 `docs/WORKFLOW.md` 1.2）。

## v0.9.0（2026-09-11，28ea783）
- **广播方向关掉 Nagle**（`net.rs`，tinyuma 8011 + edge 8012）。axum 0.8 的
  `serve` 默认不设 `TCP_NODELAY`。法兰克福→香港 edge 实测 RTT≈200ms，同一笔交易
  拆出的相邻几帧，后一帧要等前一帧的 ACK 回来才发。edge 必须一起升级，才能覆盖
  edge→worker 这一跳。
- **生产故障修复：链路卡一次 5s，edge 就会静默跳帧**（`api.rs`）。tinyuma 写超时
  也发 1013，而 edge 把 1013 当成"游标失效"，下次重连不带 `after_sequence`。现在
  写超时直接断 TCP、不发关闭帧（计 `slow_clients_dropped_total`），1013 只用于
  游标确实早于帧环（新计数 `ws_cursor_rejected_total`）。**直连 tinyuma 的下游**：
  写超时不再收到 1013，按普通断线带游标续传即可。
- **生产故障修复：tinyuma 重启后，合法的续传游标被误判成 1013**（`hub.rs`）。原来
  拿帧环里最老帧的 `first_sequence` 判断，但富化未命中的事件占序号却不出帧，重启
  前的事件也不在新帧环里。2026-09-10 重启后 console 面板转发连续被拒 50 次、
  断了 12 分钟（`slow_clients_dropped_total=53` 基本都是它）；edge 撞上同样的情况
  会不带游标重连、丢帧。现在记录"可回放下界"：被淘汰帧的 `last_sequence`，启动时
  取 WAL 里最后一条已广播事件。console 面板转发收到 1013 后也改为直接要实时。
- **uma-console 新增告警聚合 + 飞书推送**（`console/alerts.rs`）。复用 console 已经
  在拉的 tinyuma 指标和 edge 心跳，约 20 条规则：条件持续到阈值才触发，消失 60s
  才恢复。同一轮的新触发、到期提醒、已恢复合并成一条消息，推到
  `CONSOLE_ALERT_WEBHOOK`；阈值可以用 `$CONSOLE_DATA_DIR/alerts.json` 覆盖。面板
  顶部加了告警条和"发送测试告警"按钮。

## v0.8.1（2026-09-10，d164d1a）
- **解码失败的 RPC log 从 `debug!` 提到 `warn!`**（`pipeline.rs`）。生产跑在默认
  `info` 级别，原来 `decode_errors_total` 涨了也看不出是哪条 tx、哪个
  `DecodeError` 变体，只能事后开 `RUST_LOG=debug` 复现；实测占比很低（生产
  `/healthz` 上 28/24970 ≈ 0.1%），不会刷屏。注意这跟 WORKFLOW 4.4 里"
  `decode_errors_total` 涨得快是正常的"不是一回事：那条讲的是非 Polymarket 的
  UMA 请求在富化阶段被过滤掉，这里是 ABI 解码本身失败。
- 本次没有代码之外的改动，`v0.8.0` 的 Mentions 分类连同这条一起作为
  `uma-console`/`uma-edge`（与主服务同一个 crate、同一个版本号）的部署基线。

## v0.8.0（2026-09-10，557493c）
- **新增一级分类 `CATEGORY_MENTIONS`(=8) 和 6xxx 组的三个 `BET_TYPE`**
  （`proto/uma.proto` + `config/category_rules.json` + `src/category.rs`）。
  Polymarket 的 "Mentions" 家族（"某人在某场合会不会说某个词/说几次"，tag
  100343，全部走 UMA adapter 结算、都会进这条流）原先被打散在四个一级分类
  里：2025 年至今 363 个 event 判成 POLITICS、58 个 CULTURE、11 个 SPORTS、
  8 个 CRYPTO，还有 86 个（$36.7M，含 Powell 发布会、财报电话会、Trump 就职
  演讲 mentions）因为只挂 `Finance`/`Earnings Calls`/`Fed` 这类 tag 而掉进
  `CATEGORY_OTHER`、`bet_type` 恒为 UNSPECIFIED。这个家族由玩法而不是话题定
  义，所以 tag 100343 排在 `tag_rules` 最前、盖过 Sports/Politics/Culture/
  Crypto。二级是 `MENTION_TERM`(6001，是否说到)/`MENTION_COUNT`(6002，说 N
  次以上或区间)/`MENTION_PROP`(6003，兜底：演讲时长 O/U、"remarks not air")。
  **下游影响：按 `CATEGORY_POLITICS` 过滤的消费者从此收不到这批市场，要改成
  `category in (POLITICS, MENTIONS)` 或单订 `CATEGORY_MENTIONS`；按
  `tag_ids` 含 100343 过滤会漏掉下面那条文本兜底捞回的部分，应该用
  `category` 字段。**
- **一级分类第一次引入 question 文本规则（`category_text_rules`，跑在所有
  tag 规则之前、会盖过 tag）**。实测 2025 年及以后仍有约 3% 的 mentions 市场
  压根不挂 100343：单市场型的（`Will Trump mention "South Park" by Sunday?`
  这种不成事件簇的）和偶发漏标的（EA 财报电话会只挂 `Finance`、UFC 解说员只
  挂 `UFC/Sports`）。这些都带话题 tag，"tag 落空才兜底"救不了，只能让文本规
  则优先。用 2025+ 的 1685 个 event / 25941 个 market 全量验证：带 tag 的
  14839 条全部落进 6xxx，文本兜底额外捞回 95 条；另取 1780 条 2025+ 的体育/
  政治/加密/文化/天气/电竞市场做对照集，零误命中；全语料唯一的误伤
  `Fear & Greed Index says "Extreme Fear"`（指数读数不是有人说话）由
  `exclude_regex` 挡掉。
- **修掉一个会静默吃掉分类的真实数据坑**（`src/category.rs`）：Gamma 给
  "NFL Sunday Mentions" 的解说员市场统统盖了假的 `sportsMarketType:
  "moneyline"`（2025+ 样本里 85 条，如
  `curl https://gamma-api.polymarket.com/markets/619325?include_tag=true`）。
  `bet_type_for` 原先只要 `sportsMarketType` 非空就短路进该组的
  sportsMarketType 规则，Mentions 组这份规则是空的，会直接掉到组兜底、永远
  够不着 question 规则。现在只有该组真有 sportsMarketType 规则时才走这条
  路径。
- 面板与契约同步：`internal/api/llms.txt`、`internal/console/index.html`、
  `internal/api/dashboard.html` 的枚举/标签表都加了 mentions（显示「提及」）。
  12 条回归测试全部用 2025 年及以后的真实 Gamma 市场，注释里带
  `curl .../markets/<id>?include_tag=true` 出处。

## v0.7.1（2026-09-10，cb77f47）
- **生产故障修复：edge 节点一旦满员就永远回不到均衡**（`console/registry.rs`）。
  `balance_excess` / `busiest_serving` 都只在 `Status::Serving` 的节点里挑，节点
  连接数触到 `max_clients` 的那一刻状态变成 `Full`，就同时从两边消失：既不在
  公开列表里（新连接进不来），也不再被自动均衡看见（旧连接放不掉），只能永远
  卡在 N/N 等人工 release。2026-09-10 生产上 `ubuntu3` 卡在 1000/1000 三个多
  小时，其余 8 台各 ~260。现在均衡的候选集是新的 `sheddable()`（`Serving` +
  `Full`，摘流中的仍排除，那是另一套节流在放），搬运的目标集合仍然只看
  `serving()`（满员/摘流中的接不住）；面板上满员节点也会正常显示"超出 N"。
- **公开列表按连接数升序改为"同一档内随机"**：跟最空节点差在 `balance_spread_pct`
  （默认 5%）以内的节点算同一档，档内每次请求随机排序，档外仍按连接数升序垫底。
  下游契约不变（还是取 `nodes[0]`），但一波重连不会再全压到唯一"最空"的那一台
  上——`ubuntu3` 就是这样一次被顶到满员的。列表带 `max-age` 缓存，同一份缓存内
  顺序仍然固定，这只是把冲顶摊薄，真正兜底的是上面那条"满员也能被摘回来"。

## v0.7.0（2026-09-09，83501e7）
- **自动均衡换判据：跟最空的节点比，而不是跟平均值比**（`console/registry.rs`）。
  老规则是"连接数超过服务中节点平均值 ×1.1 且超出 ≥20 才释放"，在 9 台的集群
  里一台空节点只把均值拉低 1/9，谁都算不上超载——2026-09-09 一台 edge 重启后
  卡在 20 个连接、其余 8 台各 380，`balance_excess` 最大只有 17，自动均衡一次
  都没触发。现在的目标是**最忙节点 ≤ 最空节点 ×1.05**：超出这条线 ≥5 时，每次
  心跳只让当前最忙的那一个节点以 1012 释放一批（一次最多搬掉差距的一半，避免
  把最空的那台顶成最忙的），下游重拉列表落到最空的节点，如此反复直到收敛。
  设置项 `balance_threshold_pct` 换成 `balance_spread_pct`（默认 5），
  `balance_min_excess` 默认 20 → 5；`Settings` 加 `#[serde(default)]`，旧
  `nodes.json` 不会让控制台起不来。新增回归测试模拟 9 台里 1 台空节点的分布，
  16 轮心跳收敛到每台 340（老规则下一次都不会触发）。
- **公开节点列表改按当前连接数升序**（原本按剩余容量降序）：`nodes[0]` 就是最空
  的那台，下游按契约取 `nodes[0]` 即可自动填补最空的节点。各节点 `max_clients`
  相同时与原顺序一致；`weight`（剩余容量）字段保留不变，按权重挑的下游不受影响。
  契约文本（`/llms.txt` 集群段）同步更新。

## v0.6.1（2026-09-09，9d81cca）
- **生产故障修复：摘流过的 edge 节点永远回不到服务**（`edge/server.rs` +
  `edge/heartbeat.rs`）。`stats.draining` 是单向的，`start_drain` 置上之后没有
  任何地方复位；面板点 undrain 只清 console 侧的 `desired_drain`，心跳下发的
  `drain=false` 在 edge 侧被完全忽略，节点继续上报 `ready:false,draining:true`，
  于是既不进 `public_list`（新客户端拿不到它），也不进自动均衡的 serving 集合
  （别的节点的"超出量"不会因为多了一台空节点而变大），流量再也切不回来，只能
  重启进程。2026-09-09 发现 `43.135.4.241`（`压测客户端-冲`）就这样空转了约
  40 小时。现在 drain 可撤销：`cancel_drain()` 让心跳的 `drain=false` 真正解除
  摘流，drain 循环每轮检查该位并提前退出；`drain_exits` 标记 admin/SIGTERM 那
  条要退进程的 drain（不可撤销，且在 drain 已结束后再收到 SIGTERM 时仍能起新
  循环退出）。新增回归测试 `tests/edge_undrain.rs`。
- **生产故障修复：edge 释放客户端后整进程 abort**（`edge/server.rs::session`）。
  console 自动均衡 / 管理端 release / drain 让 writer 先于 reader 结束时，
  `select!` 已经把 writer 的 `JoinHandle` poll 到完成，收尾又对同一个句柄做
  `timeout(2s)` 等待，tokio 直接 panic "JoinHandle polled after completion"；
  release 构建 `panic = "abort"`，一次 20 个连接的均衡把整个节点几百个客户端
  一起打掉，systemd 拉起后再被均衡再崩，2026-09-07 下午五台 slave 累计崩了
  14 次。现在记录 writer 是否已完成，只在 reader 先退出时才等 writer。新增
  集成测试 `tests/edge_release.rs` 复现该路径（去掉修复即失败）。

## v0.6.0（2026-09-06，95af0bb）
- 延迟分析后的两项热路径周边优化。**catalog 落盘不再占 tokio worker**：
  `Catalog::snapshot()` 改为只克隆 `Arc`（持读锁从几十毫秒降到几毫秒），排
  序/序列化 46MB/fsync/游标写入整体放 `spawn_blocking`（新的
  `persist_catalog`，三个调用点统一走它，"catalog 先落盘、游标后推进"不变）。
  生产只有 2 个 worker，之前每分钟一次几百毫秒的同步落盘直接挡热路径，且
  Linux std `RwLock` 写者优先，长 snapshot 后排一个 reconcile 的 `upsert`
  会把热路径 `resolve` 的读锁一起挡住。同步日志新增 `snapshot_ms`/`save_ms`。
- **重连退避复位 + 重连后补拉断线窗口**（`uma/rpc.rs::live_worker`）：之前
  backoff 只翻倍从不复位，几次供应商例行断连后每路重连永久等 30s；且补拉只
  在启动跑一次，两路同时断线的窗口内事件会永久漏掉。现在会话跑满 30s 视为健
  康、下次重连回到 1s；重连订阅成功后 spawn gap-fill（`latest_block+1` 到新
  链头，走正常 `Processor` 去重，不阻塞实时流，来源 `gapfill[N]`）。
- `internal/api/llms.txt` 新增「延迟相关的下游建议」：就近部署（服务在法兰
  克福）、客户端 TCP_NODELAY、读循环不阻塞、按帧处理、延迟口径（不要用区块
  时间戳，实测超前真实时间 0.6~1.4s）等。服务端发送方向的 Nagle 本次未改。

## v0.5.0（2026-09-04，655c555）
- `UmaEvent` 新增 `neg_risk` 字段（纯加法），原样透传 Gamma 市场记录自己的
  `negRisk` 布尔值——同一个已经在拉的 `/markets/keyset` 响应体里本来就有这
  个字段，零新增请求。`catalog.bin` 魔数随之升到 `UMACAT3`。
- 顺带修了排查这次改动时发现的一个真实 bug：`catalog.bin` 旧格式自愈套路
  （认到旧魔数就丢弃、触发全量重同步）只丢了 catalog，没清掉
  `enrichment.cursor`/`enrichment_closed.cursor` 两个增量游标——游标是重启
  前几秒才落盘的、几乎最新，导致"自愈"后的全量重同步实际几乎不拉数据，内
  存 catalog 静默留空，`/healthz` 照样是 `ok`，真正补救要等
  `run_catalog_reconcile` 的全量重扫（默认 6 小时一次）。也就是说任何一次
  存储格式升级部署后，最长可能有 6 小时富化系统性 miss（不广播）且没有报
  错信号。现在 `discard_stale_catalog` 丢弃旧格式 catalog 时把两个游标一并
  删掉，让下一次同步是真正的全量冷启动。

## v0.4.0（2026-09-03，428273b）
- `BetType` 新增三组二级下注类型：`3xxx` Crypto（触价/定档/涨跌/兜底）、
  `4xxx` Politics（选举获胜/美联储利率决议/推文数量分档/兜底）、`5xxx`
  Culture（夺魁登顶/票房播放量分档/兜底）——规则和测试都来自实测抓取的真实
  Gamma 数据（Hit Price/Multi Strikes/Up or Down/Elections/Fed Rates/Tweet
  Markets 等 tag 都是 Polymarket 自己打的）。`Category` 现在把
  Sports/Esports/Weather/Crypto/Politics/Culture 六个分类都算"可下注"。
- 顺带修了一个真实 bug：体育组的 "Will X win the Y?" 文本规则以前是全分类
  共享的，会误判到措辞相似的政治选举市场上；现在按分类分组匹配，每组只用
  自己的规则，不会跨组误判。
- 面板"类型"/"富化"两列翻成中文（之前漏翻了）；`internal/api/llms.txt` 补
  上 `category`/`bet_type` 的完整下游文档。

## v0.3.0（2026-09-03，e150823）
- 富化 miss 的事件不再经 WSS 广播——没有 `token_ids` 下游拿到也没法下单，
  广播出去只是噪音；miss 事件仍然进 `EventHub` 去重环、写本地 `events.wal`、
  计入 `enrichment_misses_total`，并打一条 `WARN` 日志（原文案改成
  "not broadcasting, logged locally only"，跟实际行为对齐）。触发原因：观
  察到几条最近的 miss，是这次服务重启期间 Gamma 目录还没同步完那个窗口触
  发的，属于预期内的短暂现象，之前会被当成"广播了但没有 token_ids"的噪音
  事件推给下游。
- `pipeline.rs` 补了两条测试（之前完全没有测试）：miss 不进 `batch_tx` 但仍
  写 storage，hit 正常广播。
- `docs/WORKFLOW.md`/`internal/api/llms.txt`/`docs/ARCHITECTURE.md` 三处同步
  更新，之前都写着"miss 也会广播"。

## v0.2.0（2026-09-03）
- Tag 命名从 `YYYYMMDD-<commit短哈希>` 换成语义化版本号 `vX.Y.Z`，`Cargo.toml`
  的 `version` 字段跟 tag 保持一致；升级规则（PATCH/MINOR/MAJOR 怎么判、
  `0.y.z` 阶段的破坏性变更例外）写进了
  [docs/WORKFLOW.md](docs/WORKFLOW.md) 3.1 节。这个版本号本身对应的就是
  下面 `20260903-6fc36f8` 那次改动（`Category`/`BetType` 分类），只是补上语
  义化版本号作为新方案的起点，没有新增代码改动。

## 2026-09-03 20260903-6fc36f8
- `UmaEvent` 新增 `category`/`bet_type` 两个字段（一级分类：体育/电竞/政治/
  加密/文化/天气/其他；二级下注类型：胜负/让分/大小分/单局胜负/夺冠/最高
  温/最低温/降水/风暴等），独立映射规则文件 `config/category_rules.json` +
  `src/category.rs` 匹配逻辑，规则和回归测试都用实测抓到的真实 Gamma/链上
  数据。
- `BetType` 数值用 `CCCBBB` 编码：千位分组号 x1000 + 组内三位序号（体育/电
  竞共用 1xxx 段，天气用 2xxx 段），分组号跟 `Category` 自己的枚举值无关（
  Sports/Esports 是两个不同 Category 但共用同一个下注类型分组），每段各自
  有自己的兜底值（`SPORTS_PROP`/`WEATHER_OTHER`），不共享跨分组兜底——保证
  "某分组下的 BetType 都落在它自己的千位区间"这条不变式严格成立，以后加新
  下注类型/新可下注类目都只是加一个新分组号，不需要动已发布的值。
- `catalog.bin` 格式因为新增字段升版（`UMACAT1`->`UMACAT2`），`bet_type` 按
  4 字节存（`CCCBBB` 编码后数值超出 1 字节范围）；识别旧格式时自愈成空
  catalog 触发全量重新同步，不会导致升级后启动失败。
- 面板加"分类"/"下注类型"两列；Condition ID 跳转链接的查询键从 `market_id`
  改成 `condition_id`（更权威）。

## 2026-09-02 20260902-a2e74b5
- 面板 tag_ids 显示人类可读标签：改到纯客户端（浏览器直接查 Polymarket 公开
  Gamma API，服务端不参与），批量 `/tags` 接口实测不可靠后改成全量分页预加载
  + 按需单查 `/tags/{id}` 兜底。
- 面板 Condition ID 列加了跳转链接（懒查 `market_id` -> slug，指到对应
  Polymarket 市场页），端到端延迟统一只用 ms/s 两档。
- 富化命中率（`enrichment_hits`/`misses`）持久化到 `.cache/enrichment_stats.json`，
  跨重启续存不再清零；新增近 1000 例滚动命中率（进程内存，重启清零重新累积，
  跟总量刻意分开展示）。
- "收到于"列固定绝对时间戳，去掉相对/绝对切换按钮。
- `deploy.sh` 健康检查轮询加每次尝试的进度提示。
