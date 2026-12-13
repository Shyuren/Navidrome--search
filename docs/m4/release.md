# M4 发布准入

百万曲库、2,000 用户、连续 1,800 s 的实机压测是上线前置条件。本地单测不能替代实机证据。冻结 Git SHA、词典、平台、容器 digest、快照、S 与 W、删除 epoch 和授权清单。每档冷建、热查、带载重建各跑三次，取最差值。缺 CI 或任一实测证据不得升档。保留 M2 的 2C3G 单 worker、5 QPS、并发 4 独立门禁。

## 独立负载机复现

在仓库根目录用 Python 3.11+ 和项目依赖，固定 Python 与 SQLite 版本。用新目录保存每轮输出。先跑模拟源，再用隔离的 0.64.2 实例与非管理员矩阵复核，禁止对生产发压。

```bash
set -eu
export PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=. PYTEST_ADDOPTS='-p no:cacheprovider'
/root/.pipeline/bin/verify-locked.sh python -m pytest -q tests/m4/bench/ tests/test_t07_*.py
for libs in 1 8; do
  python scripts/m4/generate.py --seed 93863 --songs 1000000 --albums 160000 --artists 195000 --users 2000 --libraries "$libs" --out "scale-$libs"
done
```

核对 manifest 的 SHA256、直方图与主键数。每个授权库的歌曲 ID 从 first 起按 stride 递增，共 songs 个，按 auth.jsonl 取并集。模拟源按 changes.seq 重放删除再添加。禁止导入生产用户表。对每个库规模分别部署逐项和 batch 两组驱动，复核 batch mTLS、ACL 事务内撤权、跨库同名与真实手机结果。

以下 TARGET 由隔离环境提供，指向实验驱动的 POST 端点。每个场景前重置驱动并核对服务 worker 数。仅查看计划时去掉 target 改用 --plan-only。无目标、遥测缺失或短窗均不能通过正式门禁。

```bash
run_load() {
  name=$1
  shift
  python scripts/m4/load.py --target "${TARGET:?}" --users 2000 --warmup 300 --seconds 1800 --burst 2000 --seed 93863 --report "$name.json" "$@"
}
run_load base --workers 4 --qps 100
run_load eight --workers 8 --qps 100
run_load sixteen --workers 16 --qps 50
run_load rpc --workers 4 --rpc-only --qps 200
run_load build --workers 4 --qps 100 --during-build
run_load delta --workers 4 --qps 100 --delta-rate 100
run_load rollback --workers 4 --qps 100 --rollback
```

驱动收到 JSON 的 request、experiment、warmup，按 entry 分发到六入口或 RPC，按 authorized 与 revoked 注入无权与末次撤权。experiment 中的 during_build、delta_rate、rollback 由驱动按轮幂等执行，须另存实际运行时间线。响应含模拟 user、布尔 acl_ok、outcome（success、refused、timeout 或 errors）、回切时的 recovery_ms，以及 telemetry 对象。对象内 real 必须为 true，source_requests 是本次源请求数，queue_len、cpu_percent、pss_mb、disk_peak_mb、wal_mb、io_bytes 为实测值，报告取峰值。不得从计划推造这些值。计划中点每个模拟用户突发一次。延迟从计划发出时刻算至末字节，包含排队、超时与慢样本。逐项审计成功、拒绝、超时、恢复、越权人数和资源直方图。

## 质量与盲审

挂载冻结 manifest（version 1、stage formal、snapshot_hash、cases），至少 260 请求、220 正例、40 负例或缺失，拼音、首字母、错拼、混输各至少 45 正例。保留原始 M2 分级和固定 15 输入的全部断言。独立采集两端最终授权排名，禁 AI、禁热身。两份 JSON 含 stage=authorized、backend、snapshot_hash、manifest_sha256（原文件字节摘要）、binding、results（按 case_id 存 ranked 和 candidates）、unauthorized、wrong_folds、negative_false_hits 和 fixed_failures。binding 含 source_hash、snapshot_hash、watermark、deletion_epoch、generation_map（两个后端名对应的物理代次）、scope（全部测试库）、ai=false 和 warmup=0。逐例携带原始匹配证据、错折叠标志 wrong_fold 和授权审计。

```bash
python scripts/m2_replay.py --snapshot "$SNAPSHOT" --labels frozen.json --results sqlite.json --config replay.json --seed 93863 --report m2.json
python scripts/m4/ab.py --manifest frozen.json --backends sqlite,tantivy_sidecar --require-binding --baseline sqlite.json --candidate sidecar.json --report ab.json --details private/top10.json
```

先创建权限 0700 的 private 目录。逐条差异仅留隔离区。旧观测格式只可离线比对，release_passed 仅表示该格式下分数达标。发布必须同时核对 binding_verified 和 quality_gate_passed 为 true 且两端 m2_failures 为空。--smoke 可用 tests/fixtures/m2_smoke_replay.jsonl 与对应观测，只含 ID 时无法验证 spans 与主艺人。smoke 永不放行。

检查 Hit@3 ≥0.90、四桶各 ≥0.85、nDCG@10 ≥0.80、全体与反例误补率各 ≤5%，另报 Recall@64/300。空排名保留在分母。总体及各桶 Recall、MRR、nDCG@10 不退化，核查零结果率、拒答正确率与误折叠。固定断言、ACL、用户态零错误，新增负例误召或错折叠即停。争议独立盲审，不得迁就输出修改答案。

## 放量

1. SQLite 主用，影子 1% 随机抽样 24 h，再影子 10% 24 h。仅比候选，不重复回源、不启 AI，积压先丢影子。仅汇总语种、版本类别、排名区间。中文或拼音退化退回词典工单，固定输入一例失败即停。
2. 协调器签发一致路由 epoch，Python 按账号稳定分桶放量 1% → 10% → 50% → 100%。每档至少 24 h 且满 10,000 请求，保留双写热备。每档按 runbook 在等规模隔离副本演练。
3. 归档命令、平台版本、锁测日志、匿名差异、压测直方图、故障时间线与回滚签字，缺项阻塞。
