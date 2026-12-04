# rust_uma 项目工作流规范

数据流、启动顺序、部署拓扑的图见 [ARCHITECTURE.md](ARCHITECTURE.md)。

本文档只对 `rust_uma` 这一个项目生效，覆盖开发、测试、提交、部署、升级五个环节。
目标始终是：**从链上事件到下游 WSS 广播的延迟最小化，且不能用速度换正确性**（见
"热路径铁律"）。任何改动先问一句：这会不会在事件处理的关键路径上多等一次网络
往返？

## 0. 项目现状速查

- 生产环境：`43.131.1.194`（阿里云/腾讯云主机，`ubuntu` 用户，免密 sudo），
  systemd 管理，服务名 `rust-uma.service`。
- 部署方式：**Mac 本机交叉编译**（`x86_64-unknown-linux-musl`，静态二进制，
  不依赖服务器上的 glibc 版本，也不需要在服务器装 Rust 工具链），产物用 `scp`
  推送，不使用 CI、不在服务器上编译。
- 对外端口：`8011`（HTTP 查询 + `/uma/v1/ws` Protobuf WSS 广播），已对公网开放
  （云安全组放行 `TCP:8000-8100`），服务本身没有认证 —— 这是当前的既定状态，
  不是遗漏；如果以后要收紧访问，需要显式决定（IP 白名单 / API Key / 换回
  127.0.0.1 + 反向代理），不要自作主张改回。
- 日志：`journalctl -u rust-uma.service`（2026-11-19 起落在磁盘 `/var/log/journal`；之前 journald
  只写内存盘，约 2 天就滚掉）。更早的看 `/var/log/syslog*`（rsyslog 转存，按周轮转留 4 份）。
- 数据目录：服务器上是 `/var/lib/rust-uma`（`enrichment.cursor` /
  `enrichment_closed.cursor` / `uma.cursor` / `catalog.bin` / `events.wal`），
  本地开发默认是 `./.cache`。
- `UMA_CONTRACT_ADDRESSES`（emitter 白名单）**生产必须配置**，2026-11-19 的值是
  `0x2c0367a9db231ddebd88a94b4f6461a6e47c58b1,0xee3afe347d5c74317041e2618c49534daf887c24`。
  - 历史：2026-09-02 起生产留空（只按 topic 收），理由是 Oracle 合约会迁移、写死地址会
    静默漏事件，并假设别的项目的事件会在富化阶段 miss。2026-11 这个假设被打破：合约
    `0x57827d48…a741` 用相同的 ancillary 格式和另一套 `market_id` 编号发事件，编号撞上目录
    就被广播成另一个 Polymarket 市场的信号（实测 22 小时 2 条）。
  - 现在的做法：名单外合约的事件不广播、不进去重环、不进 WAL，但照常解码并查目录，按合约
    统计事件数和命中数（`/healthz` 的 `off_list_emitters`）。命中的每一条打 WARN
    `off-allowlist UMA event resolves in the catalog`，带 tx 和区块。
  - 防漏：真的 Polymarket 合约命中率接近 100%，别的平台约 2%。uma-console 规则
    `off_list_emitter`：某个名单外合约近 1h 命中 ≥5 条且命中率 ≥50% 就发严重告警。收到后核对
    合约，加进名单重启，再用 `START_BLOCK` 从 WARN 日志里最早的区块补拉。
  - 不要改回留空。要换名单先扫一遍链上数据（方法见知识库
    `运维/rust_uma-emitter白名单始末与遗漏评估-2026-11-19.md`）。

- **V3 市场（OracleAggregator）由 `V3_MODE` 控制**，默认 `off`。调研和设计见知识库
  `Polymarket/rust_uma 接入 V3 调研与过渡设计-2026-12-04.md`。
  - V3 的 UMA 请求和旧市场在同一个 Managed OO 上，requester 是 UMA 的 OOReporter
    `0x53703dd6…8218`（`V3_REQUESTERS`）。ancillary 是 JSON，没有 `market_id`；`integration_id`
    就是 Gamma market id。
  - `off`：不识别，计入 `foreign_requests_skipped_total`。`shadow`：解码、查目录、计数、写日志和
    WAL，不广播。`on`：和 V2 一样广播。改 `/etc/rust-uma/rust-uma.env` 后重启生效。
  - 三道闸，任何一道不过就不广播：requester 在 `V3_REQUESTERS`；identifier 是
    `YES_OR_NO_QUERY` 且 JSON `type` 是 1 且 `integration` 是 `polymarket`；查到的市场是 V3 的
    结构化 condition id（`is_v3_condition_id`）。
  - **原子 NegRisk 由 `V3_ATOMIC` 单独控制**，默认 `false`（计入 `unsupported`，不推）。这类请求的
    identifier 是 `NUMERICAL`、JSON `type` 是 2，`integration_id` 是 Gamma **event** id（和旧的
    market id 撞号，绝不能按 market id 查）；价格是 `下标 × 1e18`。打开后一条事件带全部子市场
    （`UmaEvent.related_markets`，协议 v1.2.0），顶层是胜出的子市场。全有或全无：子市场个数取自
    condition id 的 arity 字节，目录缺任何一个就不推；超过 100 个不推；任何一个子市场在弃权名单
    里不推。
  - event 到子市场的关联来自 Gamma 行里的 `events[0].id`，存在数据目录的 `event_links.json`
    （`catalog.bin` 格式没有变）。新装或刚升级的实例要等一轮全量对账（最长 6 小时）才有关联，
    之前原子请求是 `misses`。先确认 `misses` 不再因为这个增长，再开 `V3_ATOMIC=true`。
  - **不要放宽第二道闸。** 原子 NegRisk（`NUMERICAL`，`type` 2）的 `integration_id` 是 Gamma 的
    event id，数值会撞上旧 market id（`1496120` 既是 2026-11 的票房事件，也是 2026-03 的 Valorant
    市场）。要支持它得按 event 展开，不能当 market id 查。
  - 从 `shadow` 切到 `on` 之前看 `/healthz` 的 `route_stats.v3`（或 uma-console 的“结算版本
    V2 / V3”卡）：近 24h `shadowed / (shadowed + misses)` 不低于 99%，`route_mismatch` 是 0；
    再抽查日志 `v3 shadow: resolved, not broadcasting` 里的 `price_outcome` 和 Gamma 最终结果
    一致。影子期间的事件已进去重环，切到 `on` 后不会补发。
  - uma-console 有三条 V3 告警（`v3_misses`、`v3_route_mismatch`、`v3_unsupported`），数据来自
    `route_stats.v3.total` 近 1 小时的增量，阈值在 console 的 `alerts.json`。
  - 切到 `on` 之前和下游确认：V3 授权已补齐；V3 的争议止损依赖这里推的 dispute；策略不要写死
    2 小时窗口（看 `expires_at_unix`）。

## 1. 开发

### 1.1 热路径铁律（改代码前先对照这条）

这是本项目唯一的核心业务目标：**下游要靠这条链路比别人更快地知道 UMA 的
propose/dispute 结果，才能吃到尾盘 share**。所有工程决策服从这一条：

- 事件解析（`uma/events/`）到广播（`hub.rs`/`wire.rs`）之间，**禁止**引入任何
  同步的网络请求（Gamma HTTP、额外 `eth_call` 等）。富化数据必须来自已经预热
  好的本地内存（`Catalog`），miss 就是 miss，不要在热路径里补救。
- 批处理（`pipeline.rs::run_batcher`）永远不能加"攒够 N 条或等 N 毫秒"的定时
  窗口逻辑——现在的实现是"先阻塞等第一条，之后非阻塞尽量捎带"，单条事件不会被
  人为延迟，改动时保持这个语义。
- 新增 RPC 调用前，先确认它是否可以做成"启动时/后台预热到内存缓存"，而不是
  "事件来了再查"。上一次 Neg Risk 富化选型就是因为坚持了这一条，最后选了零
  额外请求的 `market_id → Gamma` 方案，而不是每条事件都发 `eth_call`。
- 允许为了正确性牺牲一点点延迟（比如 market_id 优先查、miss 才退化到链上推
  导），但绝不允许为了"看起来更完整"而加同步等待。

### 1.2 本地跑起来

```bash
git submodule update --init   # 首次；proto/ 是子仓库，缺了 build.rs 会直接报错
cp .env.example .env   # 首次；填入真实 WSS_RPC/HTTP_RPC，不要把 .env 提交上去
cargo run
```

- `proto/` 是 git submodule，指向 `git@github.com:polymas/proto.git`（polymas
  各项目共用的协议仓库），本项目的 schema 在 `proto/polyuma/wire/v1/uma.proto`。
  改协议前先读 `proto/AGENTS.md`（字段编号、版本号、CHANGELOG、tag 的统一规范）。
  改协议分两步：先在 `proto/` 里改 `.proto` + `polyuma/wire/v1/CHANGELOG.md`，
  commit、push 并打 `polyuma/wire/vX.Y.Z` tag，再回本仓库 `git add proto` 提交新
  的子仓库指针。只改了 `proto/` 没推远程就提交指针，别的机器
  `git submodule update` 会拉不到那个 commit。

- `.env` 永远不进 git（`.gitignore` 已排除），也不要在任何输出、commit
  message、日志截图里贴出其中的 RPC 地址/token。
- 本地验证 NegRisk/ancillary 解析这类"真实链上格式"相关的改动时，优先用
  `eth_getLogs` 抓一条真实交易做 fixture（历史上已经因为只用手写的合成样例，
  漏掉了几个真实数据才会触发的 bug，见 1.4）。

### 1.3 目录约定

按业务域组织，不要退回到按技术层平铺：

```
src/
├── uma/
│   ├── rpc.rs            # Polygon WSS 订阅（支持多路赛马）+ HTTP 补拉
│   └── events/            # ProposePrice / DisputePrice 两个独立解析器
│       ├── common.rs       # ChainLog / PriceRequest 等组合结构
│       ├── ancillary.rs    # ancillary_data 强类型解析
│       ├── propose_price.rs
│       └── dispute_price.rs
├── enrichment.rs   # Gamma 预热缓存（Catalog），market_id 优先解析
├── forfeit.rs      # 电竞弃权排除名单：订阅 forfeit-feed，命中名单的事件不广播
├── pipeline.rs     # 去重、富化、批处理
├── hub.rs          # 事件环 + 预编码帧环
├── wire.rs         # Protobuf + Zstd 编码
├── storage.rs      # 双 cursor + 紧凑快照 + WAL
├── api.rs          # HTTP 查询 / 健康检查 / WSS 广播
└── mempool/        # mempool-uma：pending calldata → 合成日志、推送前过滤、链上确认订阅
```

`src/bin/` 下三个二进制共用这套库：`uma-edge`、`uma-console`、`mempool-uma`（事件来自内存池，
部署在 polytest，见 `deploy/mempool-uma.service`；它依赖 `tools/p2p-mempool-probe` 的 Go 轻量节点
提供 pending 交易）。

新业务字段优先看它属于哪个域，不要在 `pipeline.rs` 里堆解析逻辑，也不要在
`uma/events/` 里塞富化/存储逻辑。

### 1.4 多路 RPC 与已知的四个"真实数据 bug"（避免重蹈覆辙）

- `uma/rpc.rs` 支持 `WSS_RPC_LIST`（逗号分隔多个 WSS 端点赛马，去重靠
  `EventHub` 的 `(tx_hash, log_index)`），只有一个地址时自动退化为单路。生产
  机上目前配了两路，后续要加节点直接编辑服务器 `/etc/rust-uma/rust-uma.env`
  的 `WSS_RPC_LIST` 并重启服务，不用重新部署二进制。
- **重连退避会复位，重连后会补拉断线窗口**（`live_worker`）：退避只在连续快速
  失败之间指数增长，一次健康会话（≥30s）之后回到 1s——之前的实现从不复位，
  几周里几次供应商例行断连就会把每路的重连等待永久堆到 30s。重连成功后
  spawn 一个 gap-fill（`latest_block+1` 到新链头的 `eth_getLogs`，走正常
  `Processor` 去重，不阻塞实时流）。两路赛马正常时另一路会兜底、补拉全是重
  复，但两路同时断（同一 CDN 边缘）时这段窗口以前是永久漏事件（补拉只在启
  动时跑一次）。`rpc_reconnects_total` 涨了之后，看日志
  `gap-fill after reconnect complete` 确认补拉跑了。
- **订阅“假活”看门狗**（`run_live_session` + `check_for_stall`）：2026-11-12 生产上
  getblock 的 WSS 连接没断、Ping 照回，但服务端不再推订阅日志，读循环一直等，13 小时
  零广播（`rpc_connected` 一直是 true）。现在每路会话连续 `RPC_IDLE_CHECK_SECONDS`
  （默认 60，0 关闭）没收到日志，就 **spawn** 一个后台任务：`eth_blockNumber` +
  `eth_getLogs`（本会话已覆盖的区块之后、链头减 5 块，窗口不超过
  `RPC_BACKFILL_BATCH_BLOCKS`）。链上有、本路没推 → 断开重连（走上面的 gap-fill
  补缺口），`rpc_stall_reconnects_total` +1，日志 `subscription stalled`；链上也没有
  → 继续等。只看空闲不核对不行：7 天实测 Polygon 上 ≥120s 没有任何 UMA 日志的空档
  每天约 78 次。核对请求不在读循环里 await，HTTP 挂了只打 `stall check failed`，不会
  因此断开订阅。
- **catalog 落盘不占 tokio worker**（`enrichment.rs::persist_catalog`）：
  `Catalog::snapshot()` 只克隆 `Arc`（持读锁几毫秒），排序/序列化/fsync/游标
  写入整体放 `spawn_blocking`。生产只有 2 个 worker，以前每分钟一次几百毫秒
  的同步落盘直接挡热路径；且 Linux std `RwLock` 写者优先，长 snapshot 后面
  排一个 reconcile 的 `upsert` 就会把热路径的 `resolve` 读锁一起挡住。
  同步日志里带 `snapshot_ms`/`save_ms`，部署后看真实数字。
- **`condition_id` 不能对所有 Adapter 无条件用二元公式推导**：Neg Risk 市场
  的 `keccak256(ancillary_data)` 只是一个 `requestId`，不是公式里的
  `questionId`，算出来的 `condition_id` 会和 Gamma 权威值不一致。现在的做法
  是 `Catalog::resolve()` 优先按 `market_id` 查（对二元和 Neg Risk 都成立，
  零额外请求），market_id 缺失才退化到链上推导。以后碰到新的 Adapter 类型，
  先假设"链上公式可能不通用"，别直接照搬二元公式。
- **`market_id` 的 ancillary 文本格式不统一**：有的市场是
  `market_id: 42, initializer:...`（逗号收尾），真实 Neg Risk 市场观察到的是
  `market_id: 907474 res_data: ...`（空格收尾，没有紧跟的逗号）。
  `ancillary.rs::field_number` 已经改成按连续数字截断而不是按逗号截断，新增
  字段解析时默认"不能假设分隔符统一"，尤其是数字字段要用专门的数字截断逻辑，
  不要复用逗号分隔的 `field_value`。
- **富化缓存只拉活跃市场，实际漏了大部分真实事件**：`ProposePrice`/
  `DisputePrice` 绝大多数发生在市场刚"结束"、Gamma 把它标成 `closed: true`
  的那一刻，而 Gamma 增量同步之前只查 `closed=false`——生产环境实测过 84%
  的 miss 率，抽样全部命中"该市场此时 `closed: true`"。现在
  `enrichment.rs::sync_both` 额外滚动缓存最近 `CLOSED_MARKET_LOOKBACK_DAYS`
  （默认 3）天内关闭的市场，用独立的 `enrichment_closed.cursor` 水位、按
  `updatedAt` 早停，不拉全部历史关闭市场（那些不会再产生新事件，缓存了也没
  用）。以后新增任何"缓存注定要被查询的实体"，先想清楚触发查询的时刻这个实
  体处于什么状态，不要想当然认为"活跃"等于"会被查询"。
- **Gamma 的 keyset 翻页会静默漏项**：修完上一条后生产实测仍有约 40% miss，
  抽样发现全部集中在"同一秒内批量创建的 Neg Risk 兄弟市场"（`updatedAt` 精确
  到毫秒级几乎相同），高度符合"翻页边界落在并列排序键中间、部分记录被跳过"
  的经典 keyset 分页问题。更麻烦的是：一旦增量水位推进过了这个时间点，
  `sync_incremental` 的 `is_older` 判断会让这条市场永久不可达——快路径没有
  "回头补漏"的能力。修复是 `run_catalog_reconcile`：独立的后台任务（不是
  `run_catalog_sync` 循环里的一个分支，避免几十分钟的全量扫描拖慢 60s 级的
  增量刷新），每隔 `CATALOG_RECONCILE_INTERVAL_HOURS`（默认 6 小时）忽略游标
  做一次全量重扫，只增量合并（`catalog.upsert` 本身幂等），**绝不写回**增量
  cursor 文件——它只负责查漏补缺，不参与、不干扰快路径的正常推进。
  `catalog_reconcile_gaps_closed_total`（`/healthz`、`/metrics`）应该趋向于
  0；如果长期非零，说明 Gamma 分页丢失是持续性的，不是偶发。
- **新建市场不能只靠 `updatedAt` 增量拉**：2026-09-26 起 Gamma 周期性地把约 4 万个
  未关闭市场的 `updatedAt` 刷成同一时刻，增量刷新每轮要翻 400+ 页（约 2 分钟）才碰到
  游标，任一页失败就整轮作废（生产失败率约 85%），并列排序键里还会漏项。体育/电竞
  短盘创建后 2–4 分钟就被 Propose，这时还不在目录里 → 富化 miss、不广播（三天 37 个
  活跃市场，8 个有成交）。修复两处：`keyset_with_retry` 单页失败重试（退避 0.5/1.5/4s，
  只重试网络错误、5xx、429、截断的 body）；独立任务 `run_new_market_watch` 每
  `GAMMA_NEW_MARKET_INTERVAL_SECONDS`（默认 10）秒按 `order=id&ascending=false` 拉最
  新市场，拉到目录已知的最大 id 就停，只写内存不落盘（落盘交给下一轮常规刷新）。
  `catalog_new_markets_added_total` 是它提前收录的市场数；刷新失败日志现在带完整的
  error source 链。
- **目录必须有出口，不能只进不出**：`Catalog` 以前只有 `upsert`，市场关闭后永远留在目录里。
  生产从 2026-09 的约 35 万条涨到 2026-11-18 的 311 万条（`catalog.bin` 409 MB，2 GB 主机用到
  swap）。现在每次同步见到一个市场就记当天日期，`run_catalog_reconcile` 每次全量对账成功后调
  `Catalog::evict_unseen`，淘汰连续 `CATALOG_RETENTION_DAYS`（默认 14，0 关闭）没被 Gamma 列出
  的市场。只在全量对账之后淘汰：只有全量对账会重新见到全部活跃市场，增量刷新见不到“活跃但
  很久没更新”的市场。对账见到的市场数不到上一次的一半时不淘汰。日期存在 `catalog.bin` 记录区
  之后的 `UMASEEN1` 尾部，记录区格式不变，旧二进制仍能读。`catalog_markets_evicted_total` 是
  累计淘汰数；`catalog_markets` 应稳定在几十万。
- **任何 `tokio::time::interval` 的周期都不能来自未夹紧的用户配置**：验证这
  条自愈任务时，临时把 `CATALOG_RECONCILE_INTERVAL_HOURS` 设成 `0` 想让它立
  刻触发，结果 `tokio::time::interval(Duration::ZERO)` 直接 panic——而
  `Cargo.toml` 的 `[profile.release] panic = "abort"` 让任何一个 tokio 任务
  的 panic 直接终止整个进程，systemd `Restart=always` 又立刻拉起、再次读到
  同一个 0 配置、再次 panic，生产服务在 43.131.1.194 上进了几十秒的重启死循
  环。现在 `config.rs` 里所有喂给 `tokio::time::interval` 的时长都
  `.max(1)`；新增任何周期性任务前，先确认它的间隔配置不会因为一个整数 0 就
  让进程死循环崩溃，不要假设"运维不会填 0"。

## 2. 测试

提交前必须本地跑过，任何一步不过不允许提交：

```bash
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test
```

`deploy/deploy.sh` 默认也会先跑这三步（`--skip-checks` 才会跳过，只允许用于
"这个会话里已经手动验证过"的紧急热修复）。

补充规则：

- 凡是涉及链上事件解析（`uma/events/`）、ancillary 格式、Adapter 类型识别的
  改动，光靠手写合成样例不够，必须用真实 `eth_getLogs` 抓到的原始日志做一条
  回归测试（参考 `uma/events/mod.rs` 里
  `neg_risk_event_binary_formula_yields_wrong_condition_id` 的写法：注明来源
  交易哈希，交叉核对 Gamma API 返回值）。这条规则是用真金白银的教训换来的——
  前两个是合成样例测试全绿、换成真实数据才暴露的；第三个（富化覆盖率）是合成
  测试根本无法覆盖的一类问题——数据形状是对的，但"该缓存哪些实体"这个业务判
  断错了，只有拿生产真实流量核对命中率才能发现，见 4.4 的部署后检查清单。
- 涉及富化/广播链路的改动，尽量补一条端到端测试（解码 → `Catalog::resolve`
  → `EventRecord::resolved_condition_id`/`to_proto`），不要只测中间某一层。
- 不为了追求覆盖率去测无关紧要的 getter/Display；重点覆盖"链上数据形状会不会
  和预期不一样"这一类风险。

## 3. 代码提交

- commit message 用中文，准确概括本次改动，禁止空泛的 "fix bug"、"update"。
- 仅提交本次任务相关文件；不主动纳入无关改动；不提交 `.env`、密钥、`AGENTS.md`、
  `codex.md`（均已在 `.gitignore`）。
- 提交前完成第 2 节的验证门禁；验证失败先修复本次改动引入的问题，无法安全修
  复就说明阻碍，不带着已知失败提交。
- 结尾固定加：

  ```
  Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>
  ```

- 单次改动如果同时包含"结构性重构"和"行为修复"，尽量拆成独立 commit（参考本
  仓库把"多路 WSS 赛马"和"NegRisk 富化修复"分开提交的做法），方便以后
  `git bisect`。

### 3.1 重要变更必须打 tag 并推送远程

本地 commit 完不算完——下面这几类"重要变更"，验证门禁过了之后必须
`git push` 到 `origin/main`，并在这次改动的提交上打一个 tag 一并推送：

- 会影响 `proto/polyuma/wire/v1/uma.proto` 的 wire schema 改动（加字段、删字段、改字段号、
  加新的 `enum`……即第 5 节"升级"覆盖的范围）
- 富化/条件 ID 解析逻辑、去重逻辑这类热路径正确性改动
- `storage.rs` 的本地存储格式改动
- 真实生产故障的修复（不管故障是不是这次会话自己引入的）
- 任何单次改动导致过生产环境重启/宕机的

不确定算不算"重要"，就打；漏打的代价（多一个不必要的 tag）远小于漏推的代价
（本地一堆没推的 commit，回滚/复盘时找不到对应点，或者换一台机器/找别人接手
时看到的代码跟服务器上跑的对不上）。

Tag 命名：语义化版本号 `vX.Y.Z`（例如 `v0.2.0`），打在验证通过、决定要推的
那个 commit 上，同时把 [Cargo.toml](../Cargo.toml) 的 `version` 字段改成同一
个号（不带前导 `v`，例如 `0.2.0`）跟 tag 保持一致：

```bash
git push origin main
git tag "v0.2.0"       # 号怎么定见下面的升级规则，改完 Cargo.toml 再打 tag
git push origin --tags
```

**升级规则**（X.Y.Z 怎么定，别拍脑袋）：

- **PATCH（Z）**：纯 bug 修复（含生产故障修复）、不改变外部可见行为的重构/
  整理、面板样式或文档这类改动。
- **MINOR（Y）**：符合第 5 节"升级"纪律的正常演进——新增 Protobuf 字段（只
  加不改）、可自愈的存储格式改动（旧格式能被识别并优雅降级/重新同步，不是
  硬报错拒绝启动）、富化/条件 ID 解析逻辑变更、新功能但不破坏现有下游兼容性。
- **MAJOR（X）**：第 5 节点名的"破坏性升级"——Protobuf 字段号复用/删除导致
  下游读错数据而不是报错、存储格式改了但不能自愈迁移（旧数据只能报错拒绝或
  丢弃，没有优雅降级路径）、需要下游消费者协同升级才能完成的改动。
- **`0.y.z` 阶段的例外**：只要这个项目还没有真实生产下游消费者（现状——见
  `proto/polyuma/wire/v1/uma.proto` 里"目前没有生产消费者，字段号可以自由排布"那条注释），
  破坏性改动允许只跳 MINOR、不用跳到 `1.0.0`——这是标准语义化版本的约定
  （`0.y.z` 阶段本身就允许破坏性变更不必等大版本号），不用为了"这算不算破
  坏性"纠结着要不要提前把大版本号跳到 1。等项目第一次有真实下游依赖接入，
  从那一刻起切到 `1.0.0`，之后严格执行"破坏性=MAJOR"。

日常的小修小补（文档措辞、面板样式微调这类）不必每次都推+打tag，攒到下一个
"重要变更"一起推也可以，但本地不要攒太久——`deploy.sh` 允许把未提交的
"-dirty"改动直接部署上生产，这本身就是一个"本地和远程/服务器三方不一致"的
风险敞口，重要变更走完验证就尽快推，不要让服务器上跑的代码只存在于本地
working tree 里。

打 tag 推送的同一个 commit 里，顺手在 [CHANGELOG.md](../CHANGELOG.md) 加一条
（见该文件里的格式说明）——这是给人看的、比 git log 更好读的重要变更记录，
git tag 本身只解决"能不能 bisect 找到点"，不解决"一眼看出这个项目改过什么"。
不方便在同一个 commit 里加的话（比如 tag 依赖的哈希只有提交完才知道），紧跟
着单独提一个只改 `CHANGELOG.md` 的 commit 补上，不需要再打 tag（参考仓库里
`a2e74b5`/`a6ee2d9` 这一对的先例）。

### 3.2 TODO 与跨会话的持久记忆

`.claude/TODO.local.md`（不进 git，见 `.gitignore`）是本机的草稿纸，放还没到
commit/tag 门槛的待办、想法、"下次记得改"。每次开始新任务前先扫一眼，任务做
完直接删条目，不追求保留历史。要不要进 git 看内容性质：会影响项目/值得团队
知道的进 `CHANGELOG.md` 或直接写进代码注释/commit message，纯个人草稿留在
`.claude/TODO.local.md`。

Claude Code 每个会话开始时会加载一份项目级持久记忆（`~/.claude/projects/`
下按项目路径隔离，不随某个对话窗口归档而丢失）。这份记忆里有一条指向本节和
上述两个文件的指针——如果某次对话积累了值得留到下次会话的待办或既定决策，
应该写回 `.claude/TODO.local.md` / `CHANGELOG.md`（文件是唯一真相来源，人和
其他工具也能看到），而不是只指望塞进那份记忆里；记忆本身只做"提醒来看这两
个文件"，不重复存内容，避免两处不同步。

## 4. 部署

### 4.1 首次搭建 Mac 交叉编译环境（一次性）

```bash
rustup target add x86_64-unknown-linux-musl
brew install messense/macos-cross-toolchains/x86_64-unknown-linux-musl
```

`.cargo/config.toml` 已经把该 target 的 linker 指到
`x86_64-unknown-linux-musl-gcc`，装完工具链直接能 `cargo build --release
--target x86_64-unknown-linux-musl`，不需要 Docker、不需要 `cross`。

### 4.2 日常部署

```bash
./deploy/deploy.sh              # 完整门禁 + 交叉编译 + 部署 + 健康检查
./deploy/deploy.sh --skip-checks  # 只在紧急热修复且已手动验证时使用
```

脚本做的事（详见 `deploy/deploy.sh` 注释）：

1. 本机跑 `cargo fmt --check && cargo clippy -D warnings && cargo test`。
2. 交叉编译 `x86_64-unknown-linux-musl` release 静态二进制。
3. `scp` 到服务器 `/opt/rust-uma/rust-uma.new`，保留上一个二进制为
   `rust-uma.prev`（供回滚），再原子替换。
4. 安装/更新 `deploy/rust-uma.service`（非 root 运行，
   `ProtectSystem=strict`，运行数据在 systemd `StateDirectory`）。
5. `systemctl restart` 后轮询 `/healthz`（首次冷启动要等 Gamma 全量目录同步，
   可能需要几分钟，脚本会等最多 3 分钟）。

**服务器上的 `/etc/rust-uma/rust-uma.env` 只在首次部署时从本地 `.env`
派生一次**（会强制覆盖 `API_ADDR=0.0.0.0:8011`、
`DATA_DIR=/var/lib/rust-uma`），之后 `deploy.sh` 不会再碰它。要改 RPC 端点、
`WSS_RPC_LIST`、`UMA_CONTRACT_ADDRESSES` 等运行参数，直接登服务器编辑这个文
件，然后 `sudo systemctl restart rust-uma.service`，不需要重新部署代码。

### 4.3 回滚

```bash
./deploy/rollback.sh
```

只保留一代回滚（`rust-uma.prev`），连续两次部署都出问题时这个脚本救不了，要
手动从上一个已知良好的 git commit 重新交叉编译部署。

### 4.4 部署前后的检查清单

- 部署前：确认 `git status` 干净（`deploy.sh` 会在脏工作区打印警告但不阻
  塞——这是有意为之，允许紧急情况下带着未提交改动部署，但正常流程应该是先
  提交再部署）。
- 部署后：`curl http://43.131.1.194:8011/healthz`，关注
  `rpc_connected`、`rpc_sources_connected`（应等于配置的 WSS 路数）、
  `enrichment_hits_via_market_id_total` 是否在增长（富化没坏掉的信号）、
  `catalog_markets` 冷启动后是否稳定在几十万量级（活跃 + 最近关闭窗口）、
  `catalog_reconcile_gaps_closed_total` 长期趋势（应该趋向 0，非零说明还在
  查漏补缺）；`decode_errors_total` 涨得快是正常的——UMA 的
  `ProposePrice`/`DisputePrice` topic 是全 Polygon 共用的，非 Polymarket 的
  UMA 请求也会先收到，解析/富化阶段自然过滤掉，这部分误差不代表故障。
  `v3_mode` 是预期的值，`route_stats.v2.last_24h.events` 在涨；
  `emitter_allowlist_size` 应为 2（白名单生效）；`off_list_emitters` 里出现命中率高的
  合约说明 Oracle 合约迁移了（见第 0 节）。
- 富化 miss 的事件**不会经 WSS 广播下去**（`pipeline.rs::Processor::process`
  里 `batch_tx.send` 只在 `enriched` 为真时才调用）——没有 token_ids，下游
  拿到也没法用，广播出去只是噪音。它仍然会入 `EventHub` 去重环、写进本地
  `events.wal`（照样能在 `/uma/v1/ws` 之外的场景本地追溯），并且每一条都在
  默认日志级别打一条 `WARN enrichment miss: not broadcasting, logged locally
  only`，带 `market_id`/`derived_condition_id`/`requester`/`tx`/`block`，不
  需要开 `RUST_LOG=debug` 就能看到：
  `sudo journalctl -u rust-uma.service -f | grep "enrichment miss"`。这是排
  查"为什么这条事件没富化"的第一手数据源，比事后翻监控面板更直接——而且面板
  解析的是 WSS 帧，miss 事件现在压根不会出现在面板的实时事件表里，只能从这
  条日志或 `enrichment_misses_total` 这类计数器排查。

## 5. 升级

"升级"在这个项目里特指：换 Protobuf 协议字段、换富化/条件 ID 解析逻辑、换
存储格式这类**会影响正在运行的下游消费者或本地持久化数据**的改动，比日常部
署多几条约束：

- **Protobuf 字段只做加法**：`proto/polyuma/wire/v1/uma.proto` 新增字段用新的字段号，不复用
  旧字段号，不删除旧字段（除非确认所有下游消费者已经切换）。已连接的下游按
  `after_sequence` 断点续传（`FrameHub::after`），协议不兼容会让它们直接读错
  数据而不是报错，风险比进程崩溃更隐蔽，升级 Protobuf 前必须人工确认下游兼容。
- **`.cache` 数据不能跨版本静默失效**：`storage.rs` 里 `catalog.bin`、
  `events.wal`、两个 cursor 文件的格式如果要改，必须能识别旧格式并给出明确
  报错或迁移路径，不能让服务用错误反序列化的数据静默启动。改存储格式前，先
  在本地用一份从生产 `scp` 下来的 `catalog.bin` 副本验证新代码能正确处理（或
  明确拒绝）旧格式。
- **富化/条件 ID 解析逻辑变更走第 2 节"真实数据回归测试"流程**，且升级后要
  像 4.4 一样盯 `enrichment_hits_via_market_id_total` 的增长趋势，不能只看
  `/healthz` 是 `ok` 就算过。
- **允许短暂重启造成的广播中断**，不追求热升级/零停机——下游本来就要实现重
  连 + `after_sequence` 续传（`/uma/v1/ws?after_sequence=N`）来应对网络抖动，
  几秒的重启窗口不是新增风险；但如果以后要做真正的滚动升级（比如两台机器切
  流量），需要先确认下游能不能接受同一批事件从两个 `sequence` 序列源收到（
  当前 `sequence` 是进程内自增，不是全局唯一，多实例部署前要先解决这个）。
- 破坏性升级（协议不兼容、无法回退的存储格式变更）之前，先确认
  `deploy/rollback.sh` 的"只保留一代"够不够用——真正高风险的升级应该手动多
  留几代二进制，而不是只依赖脚本默认行为。
