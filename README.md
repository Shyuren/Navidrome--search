# Sonara v3.0

**High-performance CJK & Anime-aware Search Engine for Navidrome / OpenSubsonic**

Sonara 在客户端与 Navidrome 之间提供简繁、拼音、日文别名和作品关系搜索。ADR-09 按规范录音身份去重，并打散同一作品的录音。在线只有一个 Rust 二进制，无 Python、FastAPI、uvicorn、OpenSSL 或日文形态学词典依赖。45.8 万曲库的既有实测稳态 RSS 为 **135 MiB**；首次建索引的峰值和耗时取决于曲库、磁盘与来源。

### 3 分钟懒人接入指南

1. 复制 `.env.example` 为 `.env`，填 `NAVIDROME_URL`、`NAVIDROME_SYNC_USER`、`NAVIDROME_SYNC_PASS`。使用非管理员同步账号，仅授权需要索引的曲库。容器里可用 `host.docker.internal`（上游需监听容器可达地址）、共享网络中的服务名或远程 HTTPS 地址。
2. 运行 `docker compose up -d`。默认只启动 `sonara`。空状态目录会自动同步、验证并发布首代索引，无需运行初始化脚本。用 `curl -f http://127.0.0.1:4534/readyz` 查看就绪状态；首次建索引时返回 503，`/healthz` 仍可检查进程是否存活。
3. 就绪后，把原反代的后端改成 Sonara：Caddy 用 `reverse_proxy 127.0.0.1:4534`，Nginx 用 `proxy_pass http://127.0.0.1:4534;`。保留已有域名和 TLS 配置，客户端地址、登录和播放路径无需改动。参考 [Caddy](deploy/Caddyfile.example) 和 [Nginx](deploy/nginx.conf.example) 模板。

**本机 DB 模式：** 在 `docker-compose.yml` 启用只读 DB 目录挂载和 `SONARA_DB_PATH` 两行，在 `.env` 设置 `NAVIDROME_DB_DIR`。目录须包含运行中的 `navidrome.db`、`navidrome.db-wal`、`navidrome.db-shm`，且容器 UID 10001 可读。保留 URL 供客户端请求透传；无需同步账号和密码。Sonara 用只读连接和 WAL 一致性检查，绝不以 `immutable=1` 打开运行中的库。

### 公共 Work-KB 和离线补绑

从发布方分别取得压缩包和 SHA-256，导入本地文件或 HTTPS 地址：

```sh
./scripts/import-work-kb.sh ./work-kb-v3.tar.gz "$WORK_KB_SHA256" ./work-kb
```

包为 tar.gz，根目录恰好包含已封存的 `work_kb.sqlite` 和单行 `manifest.json` 两个普通文件。清单格式为 `{"schema":"sonara-work-kb/v1","sha256":"<SQLite SHA-256>","kb_version":"<64 位小写十六进制版本>"}`，键顺序固定。导入器先核对包校验和，再核对清单、数据库校验和与封存格式；保留旧快照，通过原子替换 `CURRENT` 切换。启用 Compose 的 `/work-kb:ro` 挂载和 `SONARA_WORK_KB_DIR` 后启动或重启；在线还会复核快照 schema、规则、词典与内容。

预制包须由匹配的 Work-KB 构建环境生成。在线接受既有快照和 Sonara Python 3.12 镜像固定词典版本的快照；补绑须使用与快照相同的版本，旧快照可先用新构建环境重新生成。

如需给本地曲库录音补绑，在 `.env` 加上 `SONARA_REBIND_DIR=/data/rebind` 并启动 Sonara，待索引就绪并生成任务，再执行：

```sh
docker compose --profile rebind run --rm sonara-rebind
```

离线服务不联网，读取同一个 Work-KB 和在线生成的任务，每次最多处理 256 首，输出不可变 `nd-search-bundle/v1` 候选后退出。Sonara 在后续轮询用原始任务、曲库身份与修订、版本与文件哈希、投影与引用、最终发布围栏核验后热加载。曲库有新修订时旧任务失效，等下一轮重跑即可。可重复运行处理剩余曲目。若换到不同版本的 Work-KB 并要重新补绑，使用独立的新状态目录，避免复用旧绑定。

### 单二进制与 systemd

在仓库 `rust/` 目录用 Rust 1.90 构建：

```sh
cargo +1.90.0 build --release --locked --bin sonara
sudo install -m 0755 target/release/sonara /usr/local/bin/sonara
sudo install -d -m 0755 /etc/sonara
sudo install -m 0600 ../deploy/systemd/sonara.env.example /etc/sonara/sonara.env
sudo install -m 0644 ../deploy/systemd/sonara.service /etc/systemd/system/sonara.service
# 填好 /etc/sonara/sonara.env 再启动：
sudo systemctl daemon-reload
sudo systemctl enable --now sonara
```

服务使用独立身份、只读系统目录、systemd 管理的状态目录，收到 SIGTERM 后有 40 秒停机窗口。DB 模式需给服务身份授予目录遍历及 DB/WAL/SHM 读取权限。宿主机默认只暴露回环端口。公网反代使用 TLS，可设 `SONARA_PROFILE=wan`。

### 配置速查

| 配置 | 用途 |
| --- | --- |
| `SONARA_URL` | 兼容 `NAVIDROME_URL`；支持 HTTP(S)，HTTPS 校验证书；禁止内嵌账号、密码或查询参数。 |
| `SONARA_SYNC_USER` / `SONARA_SYNC_PASS` | API 同步账号和密码，兼容 `NAVIDROME_SYNC_USER` / `NAVIDROME_SYNC_PASS`。 |
| `SONARA_SYNC_MODE` / `SONARA_DB_PATH` | 默认 `auto`，可用的只读 WAL DB 优先，其次是完整的 API 配置。可显式指定 `db`、`api` 或 `off`（仅代理），不跨模式回退。兼容 `SEARCH_SYNC_MODE` / `NAVIDROME_DB_PATH`。 |
| `SONARA_LISTEN_ADDR` / `SONARA_PORT` | 二进制默认 `127.0.0.1:4534`，容器内默认 `0.0.0.0:4534`。完整地址优先于独立端口。Compose 用 `SONARA_PUBLISH_IP` 控制宿主绑定地址。 |
| `SONARA_STATE_DIR` / `SONARA_INDEX_DIR` | 默认 `./sonara-state` 和其中的 `index`，容器保存在 `sonara_data` 卷。 |
| `SONARA_POLL_SECONDS` | 同步轮询秒数，范围 1–86400。 |
| `SONARA_ALLOWLIST_PATH` / `SONARA_BETA_REGISTER_URL` | 可选内测白名单及登记链接（默认 `https://virtue.qzz.io/beta`）。路径留空关闭门禁；启用后每秒检查只读 JSON，首次加载失败时拒绝，后续失败时保留上一次有效配置。 |
| `SONARA_WORK_KB_DIR` / `SONARA_REBIND_DIR` | 只读快照根目录和可选的离线补绑工作目录。 |
| `SONARA_CUSTOM_ALIASES_PATH` / `SONARA_ALIASES_DIR` | 自定义别名文件（[示例](deploy/custom-aliases.example.json)）和内置词典覆盖目录。 |
| `SONARA_PROFILE` / `SONARA_LOG_LEVEL` | `lan`（默认）或 `wan`；日志 `info`（默认）、`error` 或 `off`。启动日志仅给出二进制、来源和安全约束。 |

内测白名单按用户名匹配。启用且处于 `allowlist` 模式时，Subsonic 客户端须使用用户名认证（不接受单独决定账号的 `apiKey`），Native API 须携带 Bearer JWT。Navidrome 仍负责验证凭据。

优先级：规范 `SONARA_*` 名称、加了 `SONARA_` 的兼容名、旧变量（包括已有的 `SEARCH_*`、`M4_*` 和 `M6_*`）。空值视为未配置；要求等值的历史别名有冲突且没设规范名时拒绝启动。来源不足或 URL 无效时退出码为 2。Compose 仅透传常用项；其余可在服务的 `environment` 中添加。

### 从 v2.x 升级

保留旧配置和旧索引便于回退。把 Sonara 指向新的空状态目录，沿用上游地址和同步账号；自动建索引且 `/readyz` 成功后切换反代。无需迁移旧 Python 在线数据库；原有自定义 JSON 可直接挂载。Rust 仍构建兼容名 `navidrome-search`，线上容器也提供同名软链。新部署建议使用 `sonara` 和规范配置名。旧在线 Python 服务和 M4 部署模板已退役，离线工具仍可独立运行。
