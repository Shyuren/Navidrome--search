# M2 回放与 2C3G 基准验收

本文对应 T-07，锁定基线为 `92d8403`。验收分为脚本契约验证、冻结真库质量回放和目标机器性能测量。2026-12-12 本工单完成了第一项：两份锁测共 **62/62 通过**，指定四文件 **Ruff 零错误**。本次没有取得真实生产快照、完整私有标注集或目标 2C3G 机器性能证据，因此不能据此宣布搜索质量或性能发布通过。

## 1. 环境、边界与验证命令

在原生独立 worktree 中执行，项目根目录为工作目录。锁测与烟雾 fixture 只读，不修改 `tests/**`、`.pipeline/tasks/*`；实现限于两个脚本及本文件，必要时才涉及召回/排序模块。本次未修改 `app/**`。

Python 要求见 `pyproject.toml`（>=3.11），依赖包括项目运行依赖与 dev 依赖。本机复用 `/tmp/opencode/navidrome-venv`。所有测试和 lint 均经全局锁串行运行；显式覆盖 `PYTEST_ADDOPTS`，避免 wrapper 默认的 `-n 0` 在未安装 xdist 的共享环境中报错。

```bash
/root/.pipeline/bin/verify-locked.sh env PATH=/tmp/opencode/navidrome-venv/bin:/usr/bin:/bin PYTHONPATH=. PYTEST_ADDOPTS='-p no:cacheprovider' PYTHONDONTWRITEBYTECODE=1 pytest -q tests/test_t07_replay_metrics.py tests/test_t07_benchmark_contract.py
/root/.pipeline/bin/verify-locked.sh env PATH=/tmp/opencode/navidrome-venv/bin:/usr/bin:/bin ruff check scripts/m2_replay.py scripts/m2_benchmark.py tests/test_t07_replay_metrics.py tests/test_t07_benchmark_contract.py
git diff --exit-code 92d8403 -- tests/
git diff --check
git status --short
```

脚本没有独立前端构建步骤或单独类型检查配置；本工单按契约执行以上 pytest 与 Ruff。输出文件使用排他创建、权限 `0600`，不能复用已有文件名；每次复现使用新目录。CLI 返回码：`0` 门禁通过，`1` 正常产出报告但门禁未通过，`2` 输入/执行错误。异常报告仅记录错误类别，不公开异常消息。`--output` 省略或为 `-` 时输出 JSON 到标准输出；私有逐请求明细必须指定文件路径。

## 2. 冻结数据与标注协议

`scripts/m2_replay.py --snapshot` 接受受控代次目录、`catalog.db`，或冻结的最终排序 JSON/JSONL。微型普通 SQLite 数据库供 benchmark `--snapshot` 使用；不能作为 replay 的代次目录。代次读取通过项目 `SQLiteSearchBackend` 的来源绑定、读租约及删除视图，运行前后复核 generation/revision/deletion epoch。哈希、代次或请求作用域不匹配均阻断评分。

标注文件支持 JSON 数组、JSONL，或含 `cases` / `queries` 的对象。每个请求至少包含：

| 字段 | 含义 |
| --- | --- |
| `case_id` | 唯一请求标识 |
| `query`, `kind` | 查询及 `song` / `album` / `artist` 集合 |
| `scope`, `caller_group` | 授权 library ID 列表及可选调用者分组 |
| `snapshot_hash` | 对应快照的 64 位小写 SHA-256 |
| `primary_bucket`, `tags` | 主桶、交叉统计标签；每个请求仅有一个主桶 |
| `target_status` | `present`、`negative` 或 `absent` |
| `relevance` | 实体 ID 到 0–3 级相关性或标签对象的映射 |
| `ordering_assertions` | `top3`、`first_page`、`spans`、`main_artist`、`before`、`distinct`、`exclude_top3` 等断言 |
| `absent_reason` | `absent` 必填的缺失原因 |

相关性对象可含 `grade`、`group`、`acceptable`、`should_return`。`group` 只能绑定已经证明相同的录音家族；不同现场、伴奏、翻唱等版本需按标注分别处理。不能仅凭名字近似折叠。Top-10 所有返回 ID 必须经人工判断；未知 ID 不得自动当作 0 级。

正式覆盖要求：至少 260 请求，其中 `present >=220`，`negative + absent >=40`；`pinyin`、`initials`、`typo`、`mixed` 各有至少 45 个正例。还需覆盖 literal、traditional、prefix、short、version、long_tail，以及固定查询和三种集合。完整回放会拒绝重复 case ID 和相同 query/kind/scope/caller 的重复请求。

`tests/fixtures/m2_smoke_replay.jsonl` 是 22 条公开烟雾标注，包含虚拟 ID 与快照标识，用于验证格式、固定查询与断言路径。它不足以满足正式覆盖；不得将其替换成真库标签，也不得把烟雾分数当作真库质量分数。

冻结最终结果的外层格式示例：

```json
{
  "snapshot_hash": "<真实快照 SHA-256>",
  "stage": "authorized",
  "results": [
    {
      "case_id": "<与标注一致>",
      "ranked": [{"id": "<已判断的实体 ID>", "reasons": ["literal"], "spans": ["<命中片段>"]}]
    }
  ]
}
```

`ranked` 必须来自最终授权排序；候选集只能用于独立 Recall@64/300 诊断。只有候选、缺少最终排名、未知 Top-10、缺少匹配证据、作用域错配时，报告 `blocked=true`，质量 `metrics=null`。Native 观测另设 `stage=native`，每条带 `acl_errors` 与 `wrong_user_state`；不能用 HTTP 200 推定授权和调用者状态正确。

## 3. 质量指标和发布门禁

设正例集合为 P，反例/缺失集合为 N，全部请求集合为 Q。缺失返回作为空结果保留在简明统计的分母；正式发布入口对缺少观测另外阻断，不能删掉失败请求提高分数。

- **Hit@3**：每个正例的 Top-3 存在 `grade >=2` 即记 1，最终除以 `|P|`。1 级相关不能算命中。
- **nDCG@10**：`DCG = Σ (2^grade_i − 1) / log2(i+1)`，位置 i 从 1 开始；除以相同标注构造的 IDCG。实际列表中同一 `group` 只在首次出现获得收益，后续重复占原位置、收益记 0。IDCG 每个组取最高 grade 并降序取前十；IDCG 为 0 时记 0。
- **全体误补率**：`Σ false_top3(q) / |Q|`。正例 Top-3 出现增强的 0 级弱匹配即为误补；明确 acceptable 的结果豁免。不能把所有 0 级原生结果一律当作弱增强误补。
- **反例误补率**：仅在 N 中计算；Top-3 增强结果被标注为不应返回即记 1。`absent` 仍参与此分母，但不进入 Hit/nDCG 正例分母。
- **Recall@64/300**：正例在候选前 K 项是否命中 `grade >=2`，与最终排序评分分开报告。
- **排序断言**：目标 Top-3、首屏主艺人、组合词 spans、原版优先、版本区分等逐条检查。组合 spans 必须由同一个高相关命中提供，不能拼接不同命中的证据。

| 项目 | 通过条件（含等号） |
| --- | --- |
| 全体正例 Hit@3 | >=0.90 |
| 全体正例 nDCG@10 | >=0.80 |
| 四个主桶各自 Hit@3 | >=0.85 |
| 全体误补率 | <=0.05 |
| 反例误补率 | <=0.05 |
| 固定查询/排序断言 | 全覆盖且零失败 |
| 授权错误、调用者状态错配 | 0 |
| 数据覆盖、标签完整性、快照绑定 | 全部满足 |

汇总 API `summarize` 使用 `false_top3_rate`、`negative_false_top3_rate`；完整回放报告在 `metrics` 中使用同义的 `false_supplement_rate`、`negative_false_supplement_rate`。`quality_passed` 仅表示数值质量条件；不能替代数据覆盖和完整 `passed` 判定。

真实回放命令（`/srv/m2-validation` 中的文件由验收方预先冻结）：

```bash
/root/.pipeline/bin/verify-locked.sh env PATH=/tmp/opencode/navidrome-venv/bin:/usr/bin:/bin PYTHONPATH=. PYTHONDONTWRITEBYTECODE=1 python scripts/m2_replay.py --snapshot /srv/m2-validation/generations/gen-001 --labels /srv/m2-validation/labels.jsonl --config /srv/m2-validation/replay-config.json --results /srv/m2-validation/authorized.json --native /srv/m2-validation/native.json --seed 7 --output /tmp/m2-run-new/replay.json --details /tmp/m2-run-new/replay-private.jsonl
```

`replay-config.json` 可绑定 `source_key`、`index_path`、`generation_id`、`revision`、`deletion_epoch`、`snapshot_hash`。省略 `--results` 时由 Catalog 调用项目检索和授权排序；若当前后端未提供最终排序入口，必须保留 `missing_final_ranking`，不能把 candidates 冒充 ranked。`--native` 可省略，但省略就没有 Native 回放验收证据。报告保存 git SHA、随机种子、快照及输入文件哈希。

## 4. 2C3G 开环基准

目标环境：2 vCPU、3 GiB RAM、SSD、单 ASGI worker、最多 4 个连接。查询集合按 `(primary_bucket, kind)` 分层轮转，层内按固定 seed 打乱。固定 **5 QPS、并发槽 4、预热至少 300 秒、正式窗口至少 1800 秒**；正式到达数 `ceil(QPS × duration)`，标准窗口是 9000 次，不含预热的 1500 次。

开环按 `t0 + i/QPS` 安排请求，提交不等待上一个请求完成。所有排队、拒绝、异常、超时、hard deadline 和可用高置信 partial 都留在原始样本。延迟为 `finished_at − scheduled_at`，包括队列；`queue_ms = started_at − scheduled_at`。分位数使用 nearest-rank：排序后取第 `ceil(p×n)` 项，`p ∈ (0,1]`，不插值。空窗口无有效分位数，不能通过门禁。

`availability = (complete + usable_high_confidence_partial) / arrivals`；`hard_deadline_rate = hard_deadline_count / arrivals`。普通 partial 不得计作可用；有高置信证据的 partial 可计可用，仍独立报告硬截止。原始状态 `complete` / `hard` 保留；汇总归一到 success / timeout。高置信 partial、拒绝和硬截止有独立计数；固定计划中的到达不能被遗漏。

| 场景 | 门禁 |
| --- | --- |
| hot | P95 <=80 ms，P99 <=150 ms，availability >=99% |
| cold | 多个独立冷进程首查 P95 <=250 ms；报告 first_query_ms，证据 cold_verified；不能用热缓存循环代替 |
| build / build_concurrent | 并建窗口 P95 <=120 ms，写入 P95 相对基线上升 <=20% |
| native local | 普通可增强请求端到端 P95 <=220 ms |
| native public | 端到端 P95 <=650 ms，记录实际网络 RTT |
| native 增强 | 普通可增强请求增强率 >=95%，song/album/artist 分别达标；ACL 和调用者状态错误为 0 |
| 稳态搜索进程总 PSS | <=320 MiB |
| 并建峰值总 PSS | <=650 MiB |
| 稳态 cgroup memory.current P95 | <=550 MiB |
| 并建 cgroup 峰值 | <=900 MiB |
| 活跃代次逻辑字节 | <=1.4 GiB（整数门限 `int(1.4 * 1024**3)`） |
| 全工作区峰值逻辑字节 | <=6 GiB |

PSS 每次先对全部相关 PID 求和，再在窗口取峰值和分位数，不能把各 PID 的峰值相加。cgroup 内存含文件页缓存，不能用进程 RSS 替代。每秒采样进程 PSS、memory.current 和磁盘。磁盘须覆盖 active、previous、stage、rollback、validation、WAL/SHM、词表、manifest 等旁文件；避免重叠路径重复计数，符号链接使核算失败。WAL 分项只作诊断，不与所属目录重复相加。并建还需记录完整构建、暂停/恢复、WAL 正常、无 swap/OOM、写入基线和并建 P95。

### 4.1 普通 SQLite 烟雾路径

`--snapshot` 为锁测和小库 I/O 复现入口，接收普通 SQLite 文件。表名为 song/album/artist，列为 `id`、`library_id` 及 `title`（song）或 `name`（其余）。只读、按授权 scope 精确查询，不实现最终搜索排序。此入口始终 `release_passed=false` 并给出 `incomplete_release_evidence`；即使延迟低也不能发布。配置校验通过也不代表真实机器和场景已验证。

先在新目录创建可复现的微型数据库和明确为空的最终观测；此处的空结果用于证明门禁不会误报通过：

```bash
/root/.pipeline/bin/verify-locked.sh env PATH=/tmp/opencode/navidrome-venv/bin:/usr/bin:/bin PYTHONPATH=. PYTHONDONTWRITEBYTECODE=1 python - <<'PY'
import json
import sqlite3
from pathlib import Path

root = Path('/tmp/m2-smoke-new')
root.mkdir(mode=0o700)  # 已存在时请换新目录，避免覆盖旧证据。
cases = [json.loads(line) for line in Path('tests/fixtures/m2_smoke_replay.jsonl').read_text().splitlines() if line.strip()]
with sqlite3.connect(root / 'catalog.sqlite') as db:
    for kind in ('song', 'album', 'artist'):
        column = 'title' if kind == 'song' else 'name'
        db.execute(f'CREATE TABLE "{kind}" (id TEXT PRIMARY KEY, "{column}" TEXT, library_id INTEGER)')
    db.execute('INSERT INTO song VALUES (?, ?, ?)', ('smoke-only-id', cases[0]['query'], cases[0]['scope'][0]))
with (root / 'authorized-empty.json').open('x') as stream:
    json.dump({'snapshot_hash': cases[0]['snapshot_hash'], 'stage': 'authorized', 'results': [
        {'case_id': case['case_id'], 'ranked': []} for case in cases
    ]}, stream)
PY
/root/.pipeline/bin/verify-locked.sh env PATH=/tmp/opencode/navidrome-venv/bin:/usr/bin:/bin PYTHONPATH=. PYTHONDONTWRITEBYTECODE=1 python scripts/m2_replay.py --snapshot /tmp/m2-smoke-new/authorized-empty.json --labels tests/fixtures/m2_smoke_replay.jsonl --output /tmp/m2-smoke-new/replay.json
```

该回放预期退出 1，报告含 coverage、hit_at_3、ndcg_at_10、ordering_assertions 等失败；它已有完整空观测，故 `blocked=false`，但 `passed=false`。没有最终观测与已经证实空返回是不同情形。

```bash
/root/.pipeline/bin/verify-locked.sh env PATH=/tmp/opencode/navidrome-venv/bin:/usr/bin:/bin PYTHONPATH=. PYTHONDONTWRITEBYTECODE=1 python scripts/m2_benchmark.py --snapshot /tmp/m2-smoke-new/catalog.sqlite --queries tests/fixtures/m2_smoke_replay.jsonl --scenario hot --qps 5 --concurrency 4 --warmup 0 --duration 0.01 --seed 7 --output /tmp/m2-smoke-new/hot.json
```

使用 `cold`、`build_concurrent`、`native` 重复短跑时，每次更换输出文件。预期返回码为 1，报告应包含非空 samples、arrival_count、状态计数、latency_ms、coverage_passed、release_passed、failure_reasons 与运行元数据。Native 短跑包含 song/album/artist/total 的阶段字段；没有上游遥测时不应推断增强成功。

### 4.2 受控代次与完整场景路径

真实性能使用 `--generation`，读取受控代次和冻结查询集。配置示意（硬件限制必须由外部真实配置并核验，不能只写布尔值）：

```json
{
  "workers": 1,
  "connections": 4,
  "target_2c3g": true,
  "ssd": "<设备与挂载信息>",
  "source_coverage": "<真库规模、来源与标注覆盖>",
  "source_key": "<来源绑定>",
  "workspace": "/srv/m2-validation/index-workspace",
  "cgroup": "/sys/fs/cgroup/m2-search",
  "process_cgroup": "/sys/fs/cgroup/m2-search",
  "native_url": "http://127.0.0.1:4533",
  "rtt_ms": 0
}
```

公开配置校验 API `validate_run_config` 使用 `asgi_workers=1`、`cpu_cores=2`、`memory_bytes=3221225472`、`qps=5`、`concurrency=4`、`warmup_seconds>=300`、`duration_seconds>=1800`。代次 CLI 使用上例的 workers/target_2c3g 与实际 cgroup 观测；两种 schema 不应混淆。

```bash
/root/.pipeline/bin/verify-locked.sh env PATH=/tmp/opencode/navidrome-venv/bin:/usr/bin:/bin PYTHONPATH=. PYTHONDONTWRITEBYTECODE=1 python scripts/m2_benchmark.py --generation /srv/m2-validation/generations/gen-001 --queries /srv/m2-validation/queries.jsonl --config /srv/m2-validation/benchmark-config.json --scenario hot --qps 5 --concurrency 4 --warmup 300 --duration 1800 --seed 7 --output /tmp/m2-run-new/hot.json --raw /tmp/m2-run-new/hot-private.jsonl
/root/.pipeline/bin/verify-locked.sh env PATH=/tmp/opencode/navidrome-venv/bin:/usr/bin:/bin PYTHONPATH=. PYTHONDONTWRITEBYTECODE=1 python scripts/m2_benchmark.py --generation /srv/m2-validation/generations/gen-001 --queries /srv/m2-validation/queries.jsonl --config /srv/m2-validation/benchmark-config.json --scenario build_concurrent --evidence /srv/m2-validation/build-evidence.json --qps 5 --concurrency 4 --warmup 300 --duration 1800 --seed 7 --output /tmp/m2-run-new/build.json
/root/.pipeline/bin/verify-locked.sh env PATH=/tmp/opencode/navidrome-venv/bin:/usr/bin:/bin PYTHONPATH=. PYTHONDONTWRITEBYTECODE=1 python scripts/m2_benchmark.py --generation /srv/m2-validation/generations/gen-001 --queries /srv/m2-validation/queries.jsonl --config /srv/m2-validation/benchmark-config.json --scenario native --network local --telemetry /srv/m2-validation/native-telemetry.jsonl --qps 5 --concurrency 4 --warmup 300 --duration 1800 --timeout-ms 5000 --seed 7 --output /tmp/m2-run-new/native-local.json
```

脚本不会启动构建或施加硬件限额。由独立构建进程生成 evidence：`build_windows` 使用同一 monotonic 时间轴，另有 `full_build`、`resumed`、`wal_ok`、`no_swapping`、`no_oom`、`write_baseline_p95_ms`、`write_build_p95_ms`、`build_pause_ms`。数据缺失不能默认为通过。

公网 Native 重跑时使用 `--network public`、真实外网测试网关和实测 RTT 配置，不能仅更换 network 标签。Native 测试网关须提供隔离调用者上下文，按 sequence 关联遥测：enhanced、fallback、saturated、local_ms、upstream_ms、assembly_ms、wrong_user_state、acl_errors。分别报告本地、上游、组装、端到端分位数及增强率、窗口饱和率、满页率、回退率。覆盖 normal 以及 deep、sort、capacity、refresh、large、high_rtt，不能从首屏正常流量推断深页/显式排序等行为。

冷启动每次开新进程、验证冷缓存，使用 `--scenario cold --warmup 0 --duration 0.2 --evidence <含 cold_verified 的 JSON>`；首次报告单独记录首查，尚不足多次覆盖时返回 1。后续用 `--cold-trial <前次 JSON>` 合并，每个先前报告须绑定相同代次、查询哈希及独立 verified 首查。脚本在测量后计算哈希/dbstat，避免提前暖库。

发布归档至少包含 hot、cold、build_concurrent、native-local、native-public 全部报告和原始样本，资源窗口、私有 ACL 审计及冻结质量报告。`evaluate_thresholds` 可以复核聚合后的 hot/cold/build_concurrent/native/resources 数值，缺字段、非有限值或负值均失败；它不替代环境与覆盖验证。代次 CLI 单场景 `passed` 也不能代表整套场景通过。

## 5. 验收证据与复现顺序

1. R1 核对 worktree、契约及合并基准 `57dedc90cdab37bce039c5f11349b0210a4cf72c`，使用第 1 节锁入口确认 65/65 和 Ruff 零错误；原有 62 条锁测内容逐字保留，仅在两个 T-07 文件末尾追加共 3 条回归。
2. 复用只读 22 条 fixture 做小库短跑和回放阻断检查：必须输出 JSON、保留失败原因，不能宣称正式覆盖通过。锁测还验证空返回分母、录音组 nDCG、误补边界、独立 spans、门禁等号、所有到达计数、资源汇总及磁盘旁文件。
3. 在受限环境冻结真库、删除视图、私有标注和最终授权/Native 观测；记录 SHA-256、generation ID、来源规模及 query/config 哈希。补齐未知 Top-10 后重跑质量评分。
4. 核验真实 2C3G/SSD/worker/连接配置，顺序测量所有性能场景；每次至少保存 git SHA、seed、Python/SQLite/FTS5、page size/dbstat、CPU/内存/cgroup、磁盘、RTT、并建信息与原始样本。普通 snapshot 报告缺失的来源/硬件字段仍是缺失证据。
5. 独立检查数值门禁、覆盖、排序、授权、调用者隔离与资源边界后才能给出整套发布结论。报告中的失败码与 null 指标必须保留，不得通过改标签、丢请求、改 fixture、填造遥测或仅展示成功样本消除失败。

本工单实现检查点 `65b3716` 已记录锁测 `62 passed in 0.48s` 和 Ruff `All checks passed!`；最终文档提交的 SHA 由交付回复给出。完整执行与护栏记录在 `.pipeline/handoff/T-07.md`。本机 Git 元数据写入使用平台正规授权通道；曾有一次测试源码读取被 guard 拒绝，未重试该读取或改动锁测。

额外 CLI 烟雾实测：使用上述同构微型数据库和 22 条 fixture，hot/cold/build_concurrent/native 四次 0.01 秒测量各保留 1 次到达，均退出 1、`release_passed=false`，失败原因包含缺失环境/时长覆盖和 `incomplete_release_evidence`；空最终观测回放同样退出 1，符合预期。它们通过的是烟雾检查中的失败关闭断言，没有取得性能发布绿灯。

### R1 定向修复与验证

回放直接使用真实 T-05 的 `search_ids` / `rank_ids`，授权集合及返回值以 `EntityRef(kind, upstream_id)` 对接。通过真实 T-05 builder 创建并发布的小库冒烟召回 15 个候选，授权 `main` 后最终排序保留该歌曲，`ranking_source=catalog`、`Hit@3=1`，冻结检查通过。这是调用链正确性证据，不能代替真库质量与性能发布验收。

hot、cold、build、build_concurrent、native 全部检查成功率至少 99%，任何错权或调用者状态错误均失败；Native 总体及每类还检查成功率至少 99%、正常请求增强率至少 95%，并保留原有延迟、资源及覆盖门禁。9000 次 Native 全失败即使延迟低、增强遥测为真，也必须得到 `passed=false`、`release_passed=false` 和 CLI 非零。

公开 JSON/stdout 的配置仅输出固定数值白名单及 SHA-256 指纹，不输出私有配置键、来源绑定、Native 地址、凭据或路径。代次标识、版本及自由文本来源/设备描述使用指纹；样本 ID 同样使用指纹，状态/类型采用固定枚举。`--raw` 的样本输出也执行相同脱敏。冷启动合并使用代次指纹绑定，旧格式含明文代次标识的报告须重新生成。

R1 锁入口结果：两个 T-07 测试文件共 `65 passed in 2.04s`，指定四文件 Ruff `All checks passed!`；测试文件相对合并基准仅追加 3 个函数，`app/**`、`tests/fixtures/**` 零差异。完整命令与提交见 `.pipeline/handoff/T-07.md`。
