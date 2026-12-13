# M3 发布操作

当前状态：本地实现与离线验证，不代表实机或公网验收通过。旧锁测争议已仲裁，指定本地验收全绿；stock 和远端批接口仍须完成 staging 前置验收。

## 环境与启动

固定 2 CPU / 3 GiB 内存、6 GiB 工作空间，保留上一同来源已验证代次。记录版本、快照、冷热缓存、页大小、同步来源、操作人、观察窗口和回滚演练；这些原始材料留在受控目录，不放入匿名报告。沿用 M2 的开环到达计划和 nearest-rank 百分位口径，不从成功样本中剔除超时或回退。

M3 的生产入口为 `uvicorn app.subsonic_runtime:create_app --factory`。它复用原 `app.proxy.create_app` 的路由与 T08 工厂加载点，在原 lifespan 内启动独立回环管理服务，退出时先停止管理服务与别名任务，再关闭在线连接池。旧入口仍会关闭可选 worker，但不会启动独立管理监听，不能据此声称生产接线完成。单进程部署，避免多个进程分别拥有独立队列及并发名额。

`M3_OBSERVE_BIND=127.0.0.1:9091` 指定独立管理端口（默认 `127.0.0.1:0` 使用临时端口）。详细 `GET /readyz` 只返回 `{ready,reason}`；`GET /metrics` 仅匿名枚举。公网入口拒绝 `/readyz`、`/readyz/`、`/metrics`，网关也必须拒绝；存活探针使用 `/healthz`。管理就绪不替代调用者鉴权。就绪校验来源、已验证代次、db/api 来源证明、配置的库覆盖及近期失败；同步采集器须定期调用 `runtime.observe_sync(source=..., revision=..., libraries=frozenset(...), lag=..., successful=True)`，同时提供真实来源、版本与库覆盖证明。未接信号时 gauge 为 NaN、就绪为 503；lag 超过 INDEX_REFRESH_SECONDS 或信号超过两倍该周期未更新同样拒绝就绪。当前白名单不含同步调度器，接入该健康信号是部署前置，禁止用常量零冒充真实同步状态。

## 开关与迁移

- `SUBSONIC_SEARCH_MODE=passthrough|legacy|ids`；默认策略沿用 Settings。只有矩阵通过的版本才启用 ids。`NATIVE_SEARCH_MODE` 和 `NATIVE_M3_METHODS` 沿用 T08，不把 Subsonic 凭据转换成 Native 凭据。
- `M3_STOCK_VERIFIED_VERSION` 是运维对实际 Navidrome 版本矩阵的断言。默认空，禁止 stock 按 ID 增强；必须与本次 getMusicFolders 的 serverVersion 精确匹配。设置此项不能代替验收。stock 无法证明真子集范围时仍旁路，旧 search 受控失败。
- `SUBSONIC_BATCH_ENABLED=false` 默认关闭。启用还需 `BATCH_ORIGIN`、`BATCH_CLIENT_CERT`、`BATCH_CLIENT_KEY`（独立 key 时）、`BATCH_CA_BUNDLE`、`BATCH_SOURCE_IDENTITY`。最后一项是与 reader 来源 `to_dict()` 精确一致的 JSON；固定私网 HTTPS 与双向证书校验由批客户端执行。证书来源和服务实例绑定必须在部署窗口独立核实，不能仅信任环境变量自报。未部署 Go 服务时明确标为 unavailable。
- `M3_AI_ENABLED=false` 默认关闭。旧 AI API key 不会启用新队列。新队列不读旧 AIAliases 缓存；只做本地保守词形建议，16 槽、单 provider 在途、同一 Python 进程全部生产实例共享 10 次/分钟滑窗，满即弃、超时熔断。远端适配器必须声明 remote，只允许独立公共白名单词；内置工厂不创建远端 provider。多进程/多主机全局限速尚需外部协调，未实现时不得开多个 worker 宣称全局限速。
- T10 增量开关由其独立命令读取，旧 SearchIndexer 不负责 v5 同步。配置在启动时快照，变更滚动重启。不存在从旧 AI 缓存向正式 v5 词库的自动迁移。

初始化错误阻断启动，缺失 reader、来源不符或不可信批配置不得静默退回旧扩词。运行期高负载依次标记 stop_ai、stop_weak_recall、stop_build、bypass；前两级已接查询与队列，stop_build 尚无跨进程调度器接线；请求路径不执行索引构建。拒绝增强不会放松上游鉴权。所有候选在 T09 的作用域租约内召回，在线回源及重新鉴权后才渲染；返回前复核 generation/revision。

## 匿名证据与复跑

`scripts/m3_e2e.py --profile stock --fixtures tests/fixtures/m3 --output <private-dir>/e2e.json` 使用仓库 mock 夹具时必定非零。batch 模式还单列缺失部署。要执行网络回放，另提供 `--evidence <private-oracle.json>`，在受控环境设置 `M3_E2E_ORIGIN` 和 `M3_E2E_CREDENTIALS_JSON`，只接受 HTTPS 或回环 HTTP，不跟随重定向、不读取代理环境、不继承其他请求 Cookie。

原始 oracle 格式 `m3.live/1`：`source=hardware`、`profile`、`legacy_verified=true`、`batch_deployed` 和 `cases`。每条为 `case`（0–26）、`role`（UA/UB/UAB/U0）、`scenario`（1–7）、`request`（params/form/headers）、`expected`（status/body/headers）。`matrix_cases()` 给出固定编号顺序。预言机必须独立从同调用者、同范围权威环境采集，包含全部递归字段、计数及 Native 刷新头，不能从待测增强输出录期望。身份材料只从环境中的 run_id→scenario字符串→角色→协议→params/headers 映射注入。负向场景可在受控角色配置中使用故意无效身份。Native 请求的真实筛选、排序、分页由私有 request 明确提供。

覆盖必须为 27×4×7。脚本逐请求比较完整树和指定响应头，不输出树、原词、ID、用户名、URL、凭据或稳定散列。每个请求独立客户端，并发最多 4。动态撤权、切代、慢流、断开和 429 的故障注入需部署侧编排；静态 oracle 标签不证明这些故障发生，应另保存故障注入及服务端观测证据。至少两款真实第三方客户端的版本、脱敏请求响应应存入 `m3.clients/1`，source 标 hardware；仓库 DSub/Symfonium mock 不算实机证据。

`scripts/m3_benchmark.py --profile local|wan|batch --duration 1800 --workload <private-load.json> --evidence <private-telemetry.json> --output <private-dir>/bench.json` 执行 5 QPS、并发 4 的真实请求，计时包含排队。缺私有 workload、独立遥测或窗口不足时快速非零。`m3.load/1` 含 source=hardware、profile、cpu_count=2、memory_gib=3、page_size=20、version、snapshot、cache=cold|warm、cases；case 沿用 oracle 结构并加 kind=song|album|artist。脚本按协议合计通过完整 oracle 比对的实际首屏实体数，超过20即硬失败；不只信 page_size 声明。

采样期间由受控独立采集器产生 `m3.measurements/1`，脚本在压测结束后读取：source=hardware、profile、duration_seconds、samples（sequence、outcome=ok|timeout|fallback、enhanced/eligible/full_page 布尔值、local_ms/authorize_ms/upstream_ms、acl_errors、wrong_user_state）。sequence 必须完整对应 0 起的所有到达，不从 HTTP 200 推断 enhanced。另需 write_samples.baseline_ms/loaded_ms 原始样本数组（各至少20项）；resources 含 workspace_peak_gib、memory_peak_gib、oom_count、sustained_swap、wal_blocked、previous_generation_retained、connection_samples、connection_peak；scattered_reads 含三组各20项 requested_ids、returned_ids、latencies_ms；pagination 含 total、expected_ids、pages（ids/total/offset，offset 从0按实际页长连续递增）；build_concurrent、restart_resumed、delta_two_sources_passed、m2_quality_passed、m2_performance_passed 必须为真并有独立原始证据。工具验证提交的遥测一致性，不能证明人为声明的真实性；版本、快照、时间窗口和采集器关联由验收人复核。

应用的 M3 访问日志在旧凭据过滤器后只保留匿名客户端、枚举方法、白名单路径、协议版本和状态五节点；清除 query、异常链和自定义 extras。上线关闭其他原始访问日志，并对网关、应用、Navidrome 三处联合哨兵检漏，应用过滤不能替代外部日志治理。

## 回滚

先停切流并关 AI、批接口、增量附加功能，`SUBSONIC_SEARCH_MODE=passthrough` 恢复原生行为（旧 search 可能恢复 410）。只恢复来源相同、验证通过的上一代；禁止拿其他实例或未验证快照替换。保留匿名失败报告与受控原始证据，复核撤权对象、旧代 ID、用户态字段均未出站后重新灰度。未完成真实远端多库、完整窗口和回滚演练时，不宣称 M3 已发布。


## R1 实现与证据约束

运行 profile 使用 M3_DEPLOYMENT_PROFILE=local|wan|batch，分别把同一入口绝对期限封顶为400/1500/800ms；还受 SEARCH_ENHANCEMENT_TIMEOUT_SECONDS 更小值约束。读体、鉴权、召回、回源、编码与 fallback header IO 消耗剩余期限，不重新起算。batch profile 必须已部署批接口。M3_REQUIRE_ATOMIC_ACL=true 时没有 batch 能力禁止增强；stock 的重复末次鉴权不能提供与 ACL 写入线性化的事务语义，需要原子保证的部署必须强制该门。文件发布锁内只做本地投影/删除/来源复核和编码，不执行网络 IO。

同代删除库的只读 WAL 并发竞态位于 sqlite_backend，当前白名单不能修复；适配器捕获失败并拒绝增强，不重试放松一致性。stop_build 仍只有退化级别标签，没有跨进程调度接线，不可宣称停建已验证。同步采集器须调用 runtime.observe_sync，提供 source/revision/frozenset(libraries)/lag/successful；未接、过期、失败或覆盖不符保持503。

私有 m3.live/1 和 m3.load/1 必须提供非空 run_id。每条 case 含相同 run_id 和 injection={run_id,scenario,applied:true,observation_id}，凭据环境按 run_id → scenario字符串 → role → protocol 分层。request.params/form 及凭据 params 都是有序二元字符串数组，允许重复键。JSON重复键一律拒绝；XML有意义 text/tail 保留原空白。expected.headers 必含 content-type，Native还须 x-total-count；任何返回的身份头都须有明确预期，缺项或额外身份头失败。

m3.measurements/1 必须关联 workload.run_id。固定 workload 全部 eligible=true；总增强率和 eligible增强率均须≥95%，oracle不匹配即使 telemetry标fallback也硬失败。write_samples.baseline_ms/loaded_ms 各至少20项，从原始样本重算P95。resources.connection_samples 至少每秒一项且最大值等于非零 connection_peak。scattered_reads 三组各20项 requested_ids/returned_ids/latencies_ms，组间无重复且逐ID一致。pagination 非空，每组提供 total、expected_ids、pages（ids/total/offset，offset 从0按实际页长连续递增），逐页总数、汇总唯一数及有序ID都须一致。公开报告不含这些私有ID与路径。输入自报证据仍须验收方独立核实采集来源和故障关联，不能代替现场注入。

上线前 staging 必验：真实2C3G完整1800秒、Navidrome 0.64.2非管理员权限矩阵、Go batch mTLS与ACL事务边界、两款真实客户端及动态撤权/切代/删除/缺投影/取消。以上尚未实测，当前代码及本地测试不得作为上线通过声明。
