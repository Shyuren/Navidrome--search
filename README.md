# Navidrome 双引擎中文与多语言搜索增强 · v2.0.0

在 Navidrome Web UI 或 Subsonic 客户端中，用拼音、首字母、译名或作品名找到曲库里的歌。部署搜索代理即可，无需修改音乐文件标签、Navidrome 源码或客户端协议。登录、播放、下载和封面可由网关直接交给 Navidrome。

[快速启动](#轻量单容器) · [网关分流](#网关分流) · [生产部署](#生产容器编排) · [热回切](#热降级与回切) · [配置参考](#配置参考) · [知识库](#知识库工具链) · [开发验证](#本地开发与验证)

| 选择 | 搜索路径 | 适用场景 |
| --- | --- | --- |
| 轻量模式 | Python 单容器 + 本地 SQLite FTS5 | 个人与中小曲库。除上游外，无需外部数据库、搜索服务或 AI |
| 生产模式 | 多 Worker Edge + Coordinator + Rust Tantivy Sidecar | 面向数十万至百万曲、多用户并发。保留 SQLite 影子热备，按代次切换 |
| 可选增强 | Work-KB 同代旁索引 + M6 候选流水线 | 需要按作品、系列或创作者找歌，并能维护离线快照与灰度验证的部署 |

- **多语言检索**支持中文简繁互搜、全拼和首字母、常见日文汉字归一化，以及多语言歌手、专辑和曲目别名。Work-KB 还处理假名与罗马音。Rust 的 Typo 模糊召回对歌手、专辑、歌曲合并扫描一次，再按类型分配候选。
- **作品检索**可从“未闻花名”这样的作品名找到内置规则列出的代表曲。启用 Work-KB 后，可用影视、动漫、游戏的原名、译名、系列名或词曲作者检索已绑定的 OP、ED、OST 和角色曲。结果受本地曲库与当前用户权限约束。
- **M6 自动流水线**支持公开作品候选发现、去重缓存、受控专辑与系列绑定、统一隔离检查、候选灰度和异常回滚。Work-KB、自动发布和远端 AI 都需要显式配置或接入。

> **性能口径**｜项目实库抽样中，45 万+ 曲目、62 万+ 实体的常见中英日与模糊查询热延迟约为 **10–35 ms**。这是特定环境的观测范围，未给出端到端分位数保证。百万曲发布仍需完成 2,000 用户、连续 1,800 s 的独立实机压测及[发布门禁](docs/m4/release.md)。[M5 小规模验收](docs/m5-acceptance.md)仅覆盖其列明的场景。

## 架构总览

```mermaid
flowchart LR
    Client["Web UI / Subsonic"] --> GW["Nginx / Caddy"]
    GW -->|"登录、音频、封面"| ND["Navidrome :4533"]
    GW -->|"搜索 :4534"| E["轻量代理 / 多 Worker Edge"]
    E -->|"调用者鉴权与回源"| ND
    E -->|"轻量查询或热回切"| SQL[("SQLite FTS5")]
    E -->|"query.sock · 读租约"| R["Rust Sidecar · Tantivy"]
    R --> IDX[("MmapDirectory 主索引")]
    R --> KB[("可选 Work-KB 同代旁索引")]
    E <-->|"owner.sock · 路由与提交复核"| C["Coordinator"]
    C -->|"admin.sock · 写入与发布"| R
    C -->|"影子同步与校验"| SQL
    ND -.->|"元数据"| C
    M["离线构建 / M6 候选验证"] -.->|"已验证的代次"| C
```

**请求如何返回**。网关匹配 Subsonic `/rest/search`、`/rest/search2`、`/rest/search3`（含 `.view`、GET 和 POST 表单）以及 Web UI 的 `/api/song`、`/api/artist`、`/api/album`。本地索引只提供候选。代理使用当前调用者的身份回源，后台索引账号不参与用户授权。

**两种模式如何降级**。轻量代理自己同步元数据，首次完整同步前或扩词预算耗尽时可透传原搜索。生产 Edge 在请求开始时取得路由代次，发送响应头前由 Coordinator 复核引用、删除状态和路由版本。租约、并发上限和请求期限限制排队与回源开销。缺少可信状态或提交复核失败时，Edge 可返回 `503`，避免交付旧代数据。

## 部署指南

### 网关分流

生产推荐只把六个搜索入口和 `/healthz` 交给 `:4534`。其余路径直连 `:4533`，音频拖动所需的 Range、If-Range 和 206 响应沿原路径传递。保留查询串、表单、Authorization 和 Cookie，关闭或脱敏包含原始请求的访问日志。`/readyz` 和 `/metrics` 仅供内部探针使用。

| 网关位置 | 搜索上游 | Navidrome 上游 |
| --- | --- | --- |
| 与根 Compose 同网络 | `proxy:4534` | `navidrome:4533` |
| 宿主机，使用默认端口 | `127.0.0.1:4534` | `127.0.0.1:4533` |
| 与生产 Edge 同网络 | `edge:4534` | 该网络内可达的 Navidrome 地址 |

以下模板假设域名根路径部署。使用子路径时同步调整路径匹配与前缀。`NAVIDROME_URL` 必须直指真实上游，指向网关或代理自身会造成循环。

<details>
<summary><strong>Nginx 配置</strong></summary>

[完整模板](deploy/nginx.conf.example) 可挂到 `/etc/nginx/conf.d/default.conf`。示例使用 HTTP，公网需在外层终止 TLS 或自行配置 HTTPS。`proxy_pass` 保持无 URI 后缀，重载前运行 `nginx -t`。

```nginx
upstream navidrome_search {
    server proxy:4534;
    keepalive 16;
}
upstream navidrome_direct {
    server navidrome:4533;
    keepalive 32;
}

server {
    listen 80;
    server_name music.example.com;

    client_max_body_size 0;
    proxy_http_version 1.1;
    proxy_set_header Connection "";
    proxy_set_header Host $http_host;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_connect_timeout 3s;
    proxy_read_timeout 3600s;
    proxy_send_timeout 3600s;
    proxy_buffering off;
    proxy_request_buffering off;
    proxy_cache off;

location ~ ^/(?:rest/search(?:2|3)?(?:\.view)?|api/(?:song|artist|album)|healthz)/?$ {
    proxy_pass http://navidrome_search;
}

location / {
    proxy_pass http://navidrome_direct;
}
}
```

</details>

<details>
<summary><strong>Caddy 配置</strong></summary>

[完整模板](deploy/Caddyfile.example) 使用 `handle` 保留完整路径。替换域名并配置 DNS，开放 80/443，持久化 `/data` 和 `/config`。重载前运行 `caddy validate --config /etc/caddy/Caddyfile --adapter caddyfile`。

```caddyfile
music.example.com {
    @search path_regexp search ^/(rest/search(2|3)?(\.view)?|api/(song|artist|album)|healthz)/?$
    handle @search {
        reverse_proxy proxy:4534
    }

    handle {
        reverse_proxy navidrome:4533
    }
}
```

</details>

### 轻量单容器

已有 Navidrome 时只需部署 `proxy`。在 [docker-compose.yml](docker-compose.yml) 中移除示例 `navidrome` 服务及 `proxy.depends_on`，将 `proxy.environment.NAVIDROME_URL` 改为容器内可达的上游地址。容器中的 `127.0.0.1` 指向容器自身。

**首次启动示例栈时**，在仓库根目录准备 `./music` 或修改只读挂载。已有 `.env` 时保留原文件，参照 [.env.example](.env.example) 补充配置。

```sh
test -f .env || cp .env.example .env
docker compose up -d --build
curl --retry 10 --retry-connrefused --retry-delay 2 -fsS http://127.0.0.1:4534/healthz
```

1. 在 `http://127.0.0.1:4533` 完成 Navidrome 初始化，等待扫描。创建仅能读取目标曲库的索引账号。
2. 在私有 `.env` 填写 `NAVIDROME_USER` 和 `NAVIDROME_PASSWORD`，执行 `docker compose up -d --force-recreate proxy`。缺少凭据时不会自动同步。
3. 用 `docker compose logs --tail=50 proxy` 检查同步进度。首次完整同步后，用普通账号对照原名和拼音查询。个人使用可直接连接 `http://127.0.0.1:4534`，多人使用建议连接网关。

<details>
<summary><strong>完整 Compose 示例</strong>（含可选 Navidrome 服务）</summary>

```yaml
services:
  navidrome:
    image: deluan/navidrome:0.58.0
    # Host Nginx/Caddy can reach Navidrome; it remains private to this host.
    ports:
      - "127.0.0.1:${NAVIDROME_HTTP_PORT:-4533}:4533"
    environment:
      ND_ENABLEINSIGHTSCOLLECTOR: "false"
      ND_SCANSCHEDULE: "@every 5m"
    volumes:
      - ./music:/music:ro
      - navidrome-data:/data
    restart: unless-stopped

  proxy:
    build: .
    ports:
      - "${PROXY_BIND:-127.0.0.1}:4534:4534"
    environment:
      NAVIDROME_URL: http://navidrome:4533
      NAVIDROME_USER: ${NAVIDROME_USER:-}
      NAVIDROME_PASSWORD: ${NAVIDROME_PASSWORD:-}
      INDEX_REFRESH_SECONDS: ${INDEX_REFRESH_SECONDS:-300}
      SYNC_PAGE_SIZE: ${SYNC_PAGE_SIZE:-500}
      SYNC_PAGE_DELAY_MS: ${SYNC_PAGE_DELAY_MS:-0}
      FULL_RECONCILE_HOURS: ${FULL_RECONCILE_HOURS:-24}
      NAVIDROME_DB_PATH: ${NAVIDROME_DB_PATH:-}
      STRIP_AUTH_HEADERS: ${STRIP_AUTH_HEADERS:-remote-user,x-forwarded-user,x-auth-request-user}
      READYZ_EXPOSE_DETAILS: ${READYZ_EXPOSE_DETAILS:-false}
      REQUEST_TIMEOUT_SECONDS: ${REQUEST_TIMEOUT_SECONDS:-60}
      INDEX_DB_PATH: ${INDEX_DB_PATH:-/data/search_index.db}
      MAX_QUERY_VARIANTS: ${MAX_QUERY_VARIANTS:-8}
      MAX_SEARCH_RESULTS: ${MAX_SEARCH_RESULTS:-5000}
      MAX_CONCURRENT_SEARCHES: ${MAX_CONCURRENT_SEARCHES:-4}
      SEARCH_ENHANCEMENT_TIMEOUT_SECONDS: ${SEARCH_ENHANCEMENT_TIMEOUT_SECONDS:-5}
      LOCAL_QUERY_TIMEOUT_SECONDS: ${LOCAL_QUERY_TIMEOUT_SECONDS:-1}
      CUSTOM_ALIASES_PATH: ${CUSTOM_ALIASES_PATH:-}
      AI_ALIAS_BASE_URL: ${AI_ALIAS_BASE_URL:-https://api.deepseek.com/v1}
      AI_ALIAS_API_KEY: ${AI_ALIAS_API_KEY:-}
      AI_ALIAS_MODEL: ${AI_ALIAS_MODEL:-deepseek-chat}
      AI_ALIAS_WIRE_API: ${AI_ALIAS_WIRE_API:-chat_completions}
      AI_ALIAS_EXTRA_HEADERS_JSON: ${AI_ALIAS_EXTRA_HEADERS_JSON:-}
      AI_ALIAS_EXTRA_BODY_JSON: ${AI_ALIAS_EXTRA_BODY_JSON:-}
      AI_ALIAS_TIMEOUT_SECONDS: ${AI_ALIAS_TIMEOUT_SECONDS:-2.5}
      AI_ALIAS_MAX_CONCURRENT: ${AI_ALIAS_MAX_CONCURRENT:-2}
      AI_ALIAS_REQUEST_BUDGET: ${AI_ALIAS_REQUEST_BUDGET:-30}
      AI_ALIAS_BUDGET_WINDOW_SECONDS: ${AI_ALIAS_BUDGET_WINDOW_SECONDS:-60}
      AI_ALIAS_FAILURE_BACKOFF_SECONDS: ${AI_ALIAS_FAILURE_BACKOFF_SECONDS:-15}
      AI_ALIAS_MIN_LOCAL_HITS: ${AI_ALIAS_MIN_LOCAL_HITS:-3}
      AI_ALIAS_CACHE_PATH: ${AI_ALIAS_CACHE_PATH:-/data/ai_alias_cache.db}
    volumes:
      # Optional persistence: remove this mount for a disposable container index.
      # Docker initializes this named volume from the UID 10001-owned /data.
      - search-index-data:/data
      # Optional: mount the directory to make atomic alias replacements visible.
      # Set CUSTOM_ALIASES_PATH=/aliases/aliases.json in .env to enable it.
      # - ./custom-aliases:/aliases:ro
    depends_on:
      - navidrome
    stop_grace_period: 15s
    restart: unless-stopped

volumes:
  navidrome-data:
  search-index-data:
```

</details>

**持久化与升级**。挂载整个 `/data`，让 UID/GID `10001:10001` 可写，保留 SQLite 的 WAL 和共享内存文件。索引卷与 Navidrome 数据卷分开。升级前停写备份或使用 SQLite 在线备份，保留旧镜像与配置。更换上游或索引账号后重新核对来源。多 Worker 模式使用独立的 `.generations-v5` 代次目录，不能把轻量索引文件直接当作已验证热备。

### 生产容器编排

[deploy/m4/compose.yaml](deploy/m4/compose.yaml) 提供 Linux 部署模板。它依赖已有的 Navidrome、私有环境文件和本地索引发布流程。先在隔离环境准备下列角色，共享组为 `10004`，套接字位于 `/run/nd-search`。用文件权限和 `SO_PEERCRED` 对端 UID 双重限制访问。

| 服务 | UID | 职责与边界 |
| --- | ---: | --- |
| `edge` | 10001 | 默认 4 个 Worker。只读挂载运行目录和 SQLite，连接控制口与查询口，向网关提供 `:4534` |
| `coordinator` | 10002 | 唯一控制写入者。持有 `control/owner.sock`、控制日志和 SQLite 写权限，负责租约、路由与发布复核 |
| `sidecar` | 65532 | 无外网，根文件系统只读。独占 Tantivy 数据目录，`rust/query.sock` 允许 UID 10001、10002、65532，`rust/admin.sock` 仅允许 10002 |
| `importer` | 10003 | 独立组 10003，按需启用 `import` profile。只读源库，向标准输出写 NDJSON 批次和摘要，无服务网络 |

**启动前检查**

1. 按 [nd-search.conf](deploy/m4/systemd/nd-search.conf) 准备运行目录和 `/var/lib/nd-search` 下的持久目录，保留属主和权限。使用导入器时另备 `/var/lib/nd-search/source/navidrome.db` 一致性副本，仅允许导入器读取。
2. 在 `/etc/nd-search/` 准备 `edge.env`、`coordinator.env`、`sidecar.env`。Edge 和 Coordinator 使用相同的 `NAVIDROME_URL`、`NAVIDROME_USER` 和源路径身份。仅给同步进程所需的上游凭据。创建普通文件 `/etc/nd-search/config/search.env`，初始写入唯一一行 `SEARCH_BACKEND=sqlite`。
3. 首次在空控制目录初始化 owner。将命令输出的 owner 私下写入 `sidecar.env` 的 `SEARCH_SIDECAR_OWNER`。保留原有部署的 owner 与日志，禁止重复初始化。

```sh
docker compose -f deploy/m4/compose.yaml build edge sidecar
# 仅首次初始化执行下一行
docker compose -f deploy/m4/compose.yaml run --rm --no-deps coordinator python -m app.m4_control bootstrap
```

保存 owner 后启动 Sidecar 与 Coordinator。首次发布需接入 [Coordinator](app/m4_sync/coordinator.py) 的 `begin`、`batch`、`publish` 流程，核验发布回执和同来源 SQLite 代次，再让 Edge 接流量。空卷启动不会自动完成双端发布。

```sh
docker compose -f deploy/m4/compose.yaml up -d sidecar coordinator
# 完成索引发布及热备校验后继续
docker compose -f deploy/m4/compose.yaml up -d edge
docker compose -f deploy/m4/compose.yaml ps
curl -fsS http://127.0.0.1:4534/readyz
```

- 走 API 同步时，在 `coordinator.env` 配置 `M3_DELTA_ENABLED=true`、`M3_DELTA_API_USER`、`M3_DELTA_API_PASSWORD`。由 Coordinator 托管 [v5 同步任务](scripts/m3_delta.py)，避免另启同目录写入者。切至 Tantivy 前另行核对 Sidecar 发布回执、双端水位及回切证明。
- 离线导入时，先在 Compose 插值环境提供 `IMPORT_TX` 和 `IMPORT_INSTANCE`。在受保护的目录接收 `docker compose -f deploy/m4/compose.yaml --profile import run --rm -T importer` 的输出。退出非零时丢弃整批，成功后核验尾部摘要，再由授权写入者发布。
- 放量前按 [M3 验收矩阵](docs/m3-acceptance.md) 核实上游版本、按 ID 回源能力、非管理员授权和撤权行为。逐项开启 Native 白名单。按 [M4 发布流程](docs/m4/release.md) 验证影子结果，再修改路由文件为 `SEARCH_BACKEND=tantivy_sidecar` 并重载 Coordinator。

### 宿主机 systemd 部署

沿用上表 UID 和目录，预先创建独立系统身份。在 `/opt/nd-search` 安装项目及 `venv`，把 `search-sidecar` 和 `importer` 安装到 `/usr/local/bin/`。将 [systemd 模板](deploy/m4/systemd/) 的 `.service` 文件放入 `/etc/systemd/system/`，`nd-search.conf` 放入 `/etc/tmpfiles.d/`。准备与容器版一致的环境文件和路由文件。可选导入任务另读 `/etc/nd-search/importer.env`。

```sh
systemd-tmpfiles --create /etc/tmpfiles.d/nd-search.conf
systemctl daemon-reload
```

首次初始化时，按 [Coordinator 单元](deploy/m4/systemd/nd-search-coordinator.service) 的用户、组、工作目录和完整环境执行 `/opt/nd-search/venv/bin/python -m app.m4_control bootstrap`，保存 owner。已初始化的实例跳过此步。以下为依赖顺序，先核实索引与发布状态，再开放网关。

```sh
systemctl start nd-search-sidecar.service
systemctl start nd-search-coordinator.service
systemctl start nd-search-edge.service
systemctl is-active nd-search-sidecar nd-search-coordinator nd-search-edge
curl -fsS http://127.0.0.1:4534/healthz
curl -fsS http://127.0.0.1:4534/readyz
```

| 探针 | 判断依据 |
| --- | --- |
| `/healthz` | HTTP 进程存活。索引仍可能在构建 |
| 生产 Edge 的 `/readyz` | 控制面快照可用时返回 200，否则返回 503。仅从本机或内网检查 |
| 轻量镜像的管理端点 | 业务端口对 `/readyz`、`/metrics` 返回 404。启用 M3 Runtime 时使用独立回环监听 `M3_OBSERVE_BIND` |
| `search-sidecar probe --sock /run/nd-search/rust/query.sock --timeout-ms 1000` | 以查询白名单中的 UID 和共享组执行，检查 Rust 查询端。仍需实查六个入口和权限隔离 |

### 热降级与回切

**仅关闭 Work-KB**。确认 Sidecar 已启用并加载知识库，先将增强查询导回基础 socket，再向该 Sidecar 发 `SIGUSR1`。此信号用于秒级停用知识库，效果持续到进程重启。未启用 Work-KB 的进程没有安装该信号处理器。两种部署方式任选其一。

```sh
systemctl kill --kill-whom=main --signal=SIGUSR1 nd-search-sidecar.service
# Compose
docker compose -f deploy/m4/compose.yaml kill -s SIGUSR1 sidecar
```

**切回 SQLite**。无损热回切的演练目标为 **≤ 3 秒**。先冻结放量，核对 `M4_STATE_DIR` 下的 `rollback.json`、owner、schema、代次、水位、删除 epoch 和最新 ACL。证明缺失或失配时维持隔离，禁止手工伪造证明。

1. 记录单调时钟 T0。原子替换宿主机 `/etc/nd-search/config/search.env`，保留正确属主与权限，确保只有一行 `SEARCH_BACKEND=sqlite`。
2. 向 **Coordinator** 发 `SIGHUP` 以重读路由文件。按部署方式选一条命令。

   ```sh
   systemctl reload nd-search-coordinator.service
   docker compose -f deploy/m4/compose.yaml kill -s SIGHUP coordinator
   ```

3. 确认 Worker 已切换至新 epoch，记录最后旧响应 T1 和首个安全新响应 T2。隔离 Rust 后用六入口复核授权、撤权、删除和重加。要求 `max(T1, T2) − T0 ≤ 3 s`，且 T2 后无旧响应、越权或删除复活。任何一项失败立即停止放量，按[值班手册](docs/m4/runbook.md)处置。

## 配置参考

默认值来自 [Python Settings](app/config.py)、[Rust CLI](rust/search-sidecar/src/main.rs) 和部署模板。根 Compose 的 `.env` 用于变量插值，只有在服务 `environment` 中声明的项才会传入容器。新增开关需在对应服务显式注入。除路由重载、别名热加载等专用机制外，修改后重新创建容器或重启对应进程。

### 基础与上游连接

| 变量 | 默认值 | 用途 |
| --- | --- | --- |
| `NAVIDROME_URL` | `http://127.0.0.1:14533` | 根 Compose 固定为 `http://navidrome:4533`，禁止在 URL 中嵌入凭据 |
| `NAVIDROME_USER` / `NAVIDROME_PASSWORD` | 空 | 轻量索引账号与密码，按最小权限授权 |
| `PROXY_BIND` / `NAVIDROME_HTTP_PORT` | `127.0.0.1` / `4533` | 根 Compose 的代理绑定地址和宿主机上游端口 |
| `INDEX_DB_PATH` | `/data/search_index.db` | 持久化文件路径。生产模板为 `/var/lib/nd-search/sqlite/index.db` |
| `NAVIDROME_DB_PATH` | 空 | 轻量同步仍走 HTTP。v5 增量任务可选用只读本地源，须与索引分开 |
| `INDEX_REFRESH_SECONDS` / `FULL_RECONCILE_HOURS` | `300` / `24` | 轻量扫描检查间隔（秒）和全量对账周期（小时） |
| `SYNC_PAGE_SIZE` / `SYNC_PAGE_DELAY_MS` | `500` / `0` | 同步分页条数和页间延迟（毫秒） |
| `STRIP_AUTH_HEADERS` | `remote-user,x-forwarded-user,x-auth-request-user` | 移除外部身份头 |
| `READYZ_EXPOSE_DETAILS` / `M3_OBSERVE_BIND` | `false` / `127.0.0.1:0` | 就绪详情开关与独立管理监听。端口 0 由系统分配 |

### 检索预算与缓存

| 变量 | 默认值 | 用途 |
| --- | --- | --- |
| `REQUEST_TIMEOUT_SECONDS` | `60` | 上游请求超时（秒） |
| `SEARCH_ENHANCEMENT_TIMEOUT_SECONDS` / `LOCAL_QUERY_TIMEOUT_SECONDS` | `5` / `1` | 增强总预算与本地查询预算（秒），各部署模式可进一步收紧 |
| `MAX_QUERY_VARIANTS` / `MAX_SEARCH_RESULTS` | `8` / `5000` | 轻量扩词数含原词，限制合并结果量 |
| `MAX_CONCURRENT_SEARCHES` | `4` | 每进程增强并发限制，轻量模式满载时旁路 |
| `NATIVE_SEARCH_MODE` / `SUBSONIC_SEARCH_MODE` | 均为 `legacy` | 可选 `ids`、`passthrough`。生产 Edge 在内部为两个后端选择 `ids` |
| `NATIVE_SEARCH_ENTITY_ALLOWLIST` | 空 | 验证后按需填入 `song,album,artist` 的子集 |
| `M3_LIBRARY_IDS` / `M3_STOCK_VERIFIED_VERSION` | `*` / 空 | 限定库范围和已验证的上游版本，仍须逐请求鉴权 |
| `SUBSONIC_BATCH_ENABLED` | `false` | 启用前部署并验证[私网批接口与双向 TLS](docs/m3-private-batch.md) |
| `AI_ALIAS_CACHE_PATH` | `/data/ai_alias_cache.db` | 轻量 AI 别名缓存，独立于检索索引 |

### Rust Sidecar 与多 Worker 协调

| 变量 | 默认值或模板值 | 用途 |
| --- | --- | --- |
| `SEARCH_BACKEND` | `sqlite` | 另支持 `tantivy_sidecar`。Coordinator 以路由文件为准 |
| `M4_WORKERS` | 模板 `4` | Uvicorn 工作进程数 |
| `M4_CONFIG` | `/etc/nd-search/search.env` | Compose 将宿主 `config/` 挂到容器 `/etc/nd-search/`。systemd 显式使用 `/etc/nd-search/config/search.env` |
| `M4_STATE_DIR` | `/var/lib/nd-search/control` | 单写者状态、日志和回切证明 |
| `M4_LISTEN` / `M4_CONTROL_SOCKET` | 模板均为 `/run/nd-search/control/owner.sock` | Coordinator 监听与 Edge 连接地址 |
| `M4_EDGE_UID` / `M4_CONTROL_UID` | 模板 `10001` / `10002` | 控制连接双方核验对端 |
| `SEARCH_SIDECAR_SOCKET` / `SEARCH_SIDECAR_UID` | Python 默认 `/run/nd-search/query.sock` / 当前有效 UID | 生产模板改为 `/run/nd-search/rust/query.sock` / `65532` |
| `SEARCH_SIDECAR_DATA_DIR` / `SEARCH_SIDECAR_OWNER` | 模板 `/var/lib/nd-search/tantivy` / 必填 | Rust 存储目录与 bootstrap 生成的身份 |
| `SEARCH_SIDECAR_QUERY_SOCK` / `SEARCH_SIDECAR_ADMIN_SOCK` | 模板 `/run/nd-search/rust/` 下的 `query.sock` / `admin.sock` | Rust 读写分离的 Unix 域套接字（UDS） |
| `SEARCH_SIDECAR_QUERY_UIDS` / `SEARCH_SIDECAR_ADMIN_UIDS` | 未指定时各限自身 UID | 生产白名单见[服务表](#生产容器编排) |
| `SEARCH_SIDECAR_SCHEMA` | 模板固定 | 与[协议定义](contracts/m4/README.md)配套，CLI 参数优先于同名环境变量 |
| `M3_DELTA_ENABLED` | `false` | Coordinator 托管 v5 增量同步，API 账号变量默认空 |

### Work-KB 作品知识库与 M6 自动流水线

| 变量 | 默认值 | 用途 |
| --- | --- | --- |
| `WORK_KB_ENABLED` | `false` | 双端使用 `true` 或 `1` 启用，下列路径和身份须完整 |
| `WORK_KB_SNAPSHOT_DIR` / `WORK_KB_BINDINGS` | 空 | 包含 `CURRENT` 的快照目录与绑定库绝对路径。Rust 另接受 `WORK_KB_BINDINGS_PATH`，两者同时设置时必须一致 |
| `WORK_KB_SOURCE_INSTANCE` / `WORK_KB_VERSION` | 空 | 绑定所用来源实例与快照版本，版本为 64 位小写十六进制串 |
| `WORK_KB_BASE_SOCKET` / `WORK_KB_ENHANCED_SOCKET` | 空 | 两个不同的绝对查询路径。基础口与部署的查询口对齐，增强口独立，均与管理口分离 |
| `M5_TMDB_TOKEN` / `M5_BANGUMI_TOKEN` | 空 | 公开源抓取认证。M6 的 TMDB 客户端也可读取前者 |
| `M6_AI_BASE_URL` / `M6_AI_API_KEY` / `M6_AI_MODEL` | 空 | L3 作品名建议，默认关闭 |
| `M6_AI_APPROVED_ENDPOINTS` | 空 | 逗号分隔的获准端点，配置不完整时保持关闭 |

### 自定义别名与可选受控 AI 门禁

| 变量 | 默认值 | 用途 |
| --- | --- | --- |
| `CUSTOM_ALIASES_PATH` | 空 | 轻量代理自定义 UTF-8 JSON 文件 |
| `AI_ALIAS_API_KEY` | 空 | 留空禁用轻量远端别名。启用后符合条件的查询文本可能发送给服务商 |
| `AI_ALIAS_BASE_URL` / `AI_ALIAS_MODEL` | `https://api.deepseek.com/v1` / `deepseek-chat` | 兼容接口根地址与模型 |
| `AI_ALIAS_WIRE_API` | `chat_completions` | 也支持 `responses` |
| `AI_ALIAS_EXTRA_HEADERS_JSON` / `AI_ALIAS_EXTRA_BODY_JSON` | 空 | 受限 JSON 对象，禁止覆盖认证和协议控制字段 |
| `AI_ALIAS_TIMEOUT_SECONDS` / `AI_ALIAS_MAX_CONCURRENT` | `2.5` / `2` | 请求超时（秒）与并发上限 |
| `AI_ALIAS_REQUEST_BUDGET` / `AI_ALIAS_BUDGET_WINDOW_SECONDS` | `30` / `60` | 滑动窗口内的请求预算 |
| `AI_ALIAS_FAILURE_BACKOFF_SECONDS` / `AI_ALIAS_MIN_LOCAL_HITS` | `15` / `3` | 失败退避秒数，本地命中达到阈值时跳过 AI |
| `M3_AI_ENABLED` | `false` | 独立的本地候选建议队列，详见 [M3 发布说明](docs/m3-release.md) |

#### 外部别名与热加载

复制 [示例 JSON](deploy/custom-aliases.example.json) 为 `custom-aliases/aliases.json`，在根 Compose 取消目录挂载 `./custom-aliases:/aliases:ro` 的注释，设置 `CUSTOM_ALIASES_PATH=/aliases/aliases.json` 并重建代理。此后原子替换该文件，查询时按修改时间加载，无需重扫音乐库。

- `artists`、`albums`、`songs` 分类型追加双向别名。`song_queries` 把作品名或俗称单向展开为 1–3 个核心歌名，同名触发词覆盖内置规则。详见[代表曲清单](docs/work-aliases.md)。
- 轻量 AI 返回的建议还需通过本地曲库验证。M3 队列和 M6 作品发现各有独立门禁。密钥只通过私有环境注入，禁止写入仓库、请求 URL 或日志。

## 知识库工具链

### 离线构建与绑定

1. **获取公开资料**。只挂载经审核的公开种子和缓存，支持 Bangumi、VGMdb、TMDB 和 MusicBrainz。不要把私有曲库传给抓取进程。
2. **断网构建**。以冻结缓存、[人工修订](scripts/m5/curated_overrides.yaml)和固定词典生成确定性快照。保留命令返回的版本，核对 `CURRENT`。
3. **本地绑定**。私有 JSONL 每行包含 `doc` 与 [Song](app/m5_kb/match.py) 对应的 `song` 字段。默认全量替换，增量更新时追加 `--incremental`。以下变量分别指向预先准备的输入、输出路径和来源标识。

```sh
# 公开环境
python scripts/m5/fetch.py "$PUBLIC_SEEDS" "$PUBLIC_CACHE"
# 离线环境
python scripts/m5/build.py kb "$PUBLIC_CACHE" "$KB_ROOT"
python scripts/m5/build.py bind "$KB_ROOT" "$BINDINGS" "$SOURCE_INSTANCE" "$SONGS_JSONL"
```

**匹配与排序**。录音评分匹配要求置信度 ≥850、领先次选 ≥120，标题、艺人和发行信息各有最低分，并检查版本与时长。证据不足时放弃绑定。Tantivy 将作品和创作者投影保存到同代旁索引，第六路召回（Lane 6，`work_kb`）在精确字面命中之后补充候选。

**接入前检查**。封存快照和绑定库，核验版本、词典、实例及绑定摘要。向需要它们的进程提供只读挂载，配置双查询口，接入 [Work-KB Runtime](app/m5_kb/runtime.py) 的代次选择与写入增强。默认生产模板未挂载知识库，也未编排 M6 任务。单独设置 `WORK_KB_ENABLED` 不会自动完成这些步骤。

### M6 候选发现与灰度

| 环节 | 如何限制错误传播 |
| --- | --- |
| [L1–L3 公开作品发现](app/m5_kb/m6_discovery/) | 隐私检查后清洗名称，优先本地事实，再查公开源，按版本缓存去重。可选 L3 仅发送清洗后的单个公开名，提案须回到 L2 验证 |
| [L4 专辑与系列绑定](app/m5_kb/m6_album.py) | 核对原声发行与作品类型，检查系列父子关系、歧义和闭包上限 |
| [增量轮询](app/m4_sync/m6_poll.py)与 [Quarantine](app/m4_sync/m6_quarantine.py) | 从已核验的全量检查点开始。全量、增量和发布清单共用隔离门禁，隔离规则绑定来源，不能跨库照搬 |
| [候选切换与回滚](app/m6_rollout/) | 合并受影响专辑，独立验证候选。各阶段检查轮询与授权探针，异常时熔断回滚，无法证明回滚安全则阻断 |

[M6 路由器](app/m6_rollout/router.py)的阶段为影子 → 1% → 10% → 100%。[M5 验收规范](docs/m5-acceptance.md)另要求 50% 档，每档至少 24 h 且满 10,000 请求。按该规范发布时需在外部补齐验收档位和观察窗口。发现泄露、越权、混代或热备失配立即停止放量。

## 文档导航

| 任务 | 手册与工具 |
| --- | --- |
| 冻结查询与回放 | [M2 验证](docs/m2-validation.md) · [质量回放](scripts/m2_replay.py) · [基准测量](scripts/m2_benchmark.py) |
| 核实上游权限与版本 | [M3 验收](docs/m3-acceptance.md) · [M3 发布与回滚](docs/m3-release.md) · [私网批接口](docs/m3-private-batch.md) |
| 大规模部署与止损 | [M4 值班手册](docs/m4/runbook.md) · [发布与灰度](docs/m4/release.md) · [UDS 协议](contracts/m4/README.md) |
| 构造隔离负载 | [M4 工具目录](scripts/m4/) · [模拟曲库](scripts/m4/generate.py) · [开环负载](scripts/m4/load.py) · [双引擎 A/B](scripts/m4/ab.py) |
| 维护作品知识库 | [内置作品别名](docs/work-aliases.md) · [M5 工具目录](scripts/m5/) · [公开抓取](scripts/m5/fetch.py) · [构建与绑定](scripts/m5/build.py) |
| 验证知识库收益 | [M5 验收与灰度](docs/m5-acceptance.md) · [三路对比](scripts/m5/ab.py) · [小规模基准](scripts/m5/bench.py) |

## 本地开发与验证

**Python 3.11+**。使用支持 FTS5 和 trigram 的 SQLite。在仓库根目录创建虚拟环境，安装 [开发依赖](pyproject.toml)。下面的测试覆盖部署、文档和基准脚本。

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[dev]'
python -m pytest -q -p no:cacheprovider tests/test_deployment.py tests/m5/t24/test_docs.py tests/m4/bench/
python -m ruff check --no-cache app tests scripts
```

**Rust Sidecar**。在 Linux 上使用[固定工具链](rust/search-sidecar/rust-toolchain.toml)（rustc 1.90.0，含 rustfmt 和 Clippy）。以下命令独立于上述 Python 检查。

```sh
cd rust/search-sidecar
rustc --version
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
cargo build --release --locked --bins
```
