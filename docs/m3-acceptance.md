# M3 验收与放量门禁

当前结论：尚未实机验收，不可放量。仓库三份 m3 夹具均为脱敏合成样本。T11 旧锁测争议已仲裁且指定本地验收全绿，证据见 `.pipeline/handoff/T-11.md`，冻结测试未修改。

## 零越权

建立非管理员 UA、UB、UAB、U0，同名不同 ID、共享歌手、跨库移歌和不同 starred/userRating/playCount/播放器字段。27 个入口组合覆盖 Native 三类和 Subsonic 三端×两路径×两方法×两格式，每个调用者逐树比对独立权威结果，不以 HTTP 200 或 ID 集相同代替字段隔离。

七类场景必须分别留证：未登录/错误身份/200 failed；空库/非法及混合库；AB 显式 A/跨库移歌/共享聚合；删除/来源缺失/滞后/切代/动态撤权；并发交错用户/连接复用/伪造外置头；离线/429/慢流/取消/错误批包；重复/深页/零 count/聚合多余对象。动态故障由受控部署注入并记录时间，不以静态标签代证。

要求多出对象数=0、未授权计数=0、跨用户字段污染=0。失败不得继续灰度。stock 按 ID 行为必须在部署版本以非管理员验证，未验证保持门禁关闭；真子集无批接口时 search2/3 仅原请求旁路一次，旧 search 受控失败。批接口只有固定私网来源、双向证书、来源绑定及实际服务全部就绪时才能算可用。

## 客户端与观测

至少两款真实第三方客户端，记录版本、平台、GET/POST 和 XML/JSON 脱敏请求响应，另有 legacy 回放。fixture 的 mock 字段不得改成 hardware 代替实机。`m3_e2e` 缺这些证据必须非零；详细格式和受控环境变量见发布文档。

阻塞 provider 下首屏不等待；无已验证实体、强命中≥3、AI 开关关闭时不投递。验证多实例共同消耗每分钟 10 次的预算及 provider 单在途；队列满弃；超时熔断；恶意指令、URL、新 ID 不写待审。待审队列只含独立公共词形，不携带授权引用，不写正式词库，不跨请求复用授权。默认本地；多进程或远端边界未独立验证时禁止开启。

私网管理 `/readyz` 200/503 仅 ready/reason，不能代用户鉴权；公网拒绝管理路径。指标只能有限枚举。将用户、库、ID、原词、稳定散列、完整 URL、异常链、Cookie/Authorization 哨兵注入网关、应用、上游日志及最终 sink，要求零泄露。旧五节点凭据过滤行为独立保留。同步滞后需真实同步采集器驱动 gauge；未接信号为 NaN/503，信号过期、滞后超限或配置库缺少来源覆盖均不得就绪。

## 性能与灰度

每 profile 2C3G、6 GiB 空间、5 QPS/并发4、1800秒完整窗口，固定版本/快照/缓存/首屏总量≤20，含全建并发与重启续传。全部到达（含超时/旁路）进入总增强率分母，另报合格流量增强率；不得筛除慢请求。报告本地、验权、回源、端到端 P50/P95/P99、满页率、完成率、回退率、连接峰值，三组各20个分散 ID 单列压力结果。

同机 stock P95≤400ms；公网 stock≤1500ms；公网多库 batch≤800ms；增强率≥95%；同负载上游写 P95 增幅≤20%；无长 WAL checkpoint 堵塞、持续 swap 或 OOM，保留上一可用代。T10 两源门槛、M2 固定质量与性能回归都需独立通过。没有真实遥测时 benchmark 必须非零，不用模拟数据宣称达标。

放量顺序：离线矩阵 → 单库 search3 → search2 → 旧 search → 多库；受控入口 1% → 10% → 100%，每级至少完整观察窗口。记录操作人和匿名报告，权限/字段隔离失败立即停止切流并回滚。回滚先 passthrough 恢复上游，再隔离问题代，只恢复同来源已验证快照。回滚演练未完成、实机/批部署/压测任一缺证据，均保持发布阻断。


## R1 实现与证据约束

运行 profile 使用 M3_DEPLOYMENT_PROFILE=local|wan|batch，分别把同一入口绝对期限封顶为400/1500/800ms；还受 SEARCH_ENHANCEMENT_TIMEOUT_SECONDS 更小值约束。读体、鉴权、召回、回源、编码与 fallback header IO 消耗剩余期限，不重新起算。batch profile 必须已部署批接口。M3_REQUIRE_ATOMIC_ACL=true 时没有 batch 能力禁止增强；stock 的重复末次鉴权不能提供与 ACL 写入线性化的事务语义，需要原子保证的部署必须强制该门。文件发布锁内只做本地投影/删除/来源复核和编码，不执行网络 IO。

同代删除库的只读 WAL 并发竞态位于 sqlite_backend，当前白名单不能修复；适配器捕获失败并拒绝增强，不重试放松一致性。stop_build 仍只有退化级别标签，没有跨进程调度接线，不可宣称停建已验证。同步采集器须调用 runtime.observe_sync，提供 source/revision/frozenset(libraries)/lag/successful；未接、过期、失败或覆盖不符保持503。

私有 m3.live/1 和 m3.load/1 必须提供非空 run_id。每条 case 含相同 run_id 和 injection={run_id,scenario,applied:true,observation_id}，凭据环境按 run_id → scenario字符串 → role → protocol 分层。request.params/form 及凭据 params 都是有序二元字符串数组，允许重复键。JSON重复键一律拒绝；XML有意义 text/tail 保留原空白。expected.headers 必含 content-type，Native还须 x-total-count；任何返回的身份头都须有明确预期，缺项或额外身份头失败。

m3.measurements/1 必须关联 workload.run_id。固定 workload 全部 eligible=true；总增强率和 eligible增强率均须≥95%，oracle不匹配即使 telemetry标fallback也硬失败。write_samples.baseline_ms/loaded_ms 各至少20项，从原始样本重算P95。resources.connection_samples 至少每秒一项且最大值等于非零 connection_peak。scattered_reads 三组各20项 requested_ids/returned_ids/latencies_ms，组间无重复且逐ID一致。pagination 非空，每组提供 total、expected_ids、pages（ids/total/offset，offset 从0按实际页长连续递增），逐页总数、汇总唯一数及有序ID都须一致。公开报告不含这些私有ID与路径。输入自报证据仍须验收方独立核实采集来源和故障关联，不能代替现场注入。

上线前 staging 必验：真实2C3G完整1800秒、Navidrome 0.64.2非管理员权限矩阵、Go batch mTLS与ACL事务边界、两款真实客户端及动态撤权/切代/删除/缺投影/取消。以上尚未实测，当前代码及本地测试不得作为上线通过声明。
