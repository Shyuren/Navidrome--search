# Sonara v3.3

Sonara **v3.3.0** 是 Navidrome 的搜索与专辑聚合代理，兼容 OpenSubsonic 和 Navidrome Native API。把反代指向 Sonara，客户端仍用原来的地址和账号。Navidrome 继续负责认证、权限和音频流。

在线服务是纯 Rust 单二进制，使用 rustls，运行时无需 Python 或 OpenSSL。在 **45.8 万首曲目** 的曲库中，从已有索引冷恢复约 **86 秒**，稳态 RSS 约 **241 MiB**。首次建索引需另计时间，实际耗时和内存取决于曲库、磁盘和同步方式。

## 跨语言搜索与专辑合并

- **跨文字搜索**支持 CJK、简繁转换、拼音与日文别名。启用 Work-KB 并绑定录音后，可用作品名召回关联歌曲。搜索结果按录音身份去重，并打散同一作品的录音。
- **合并拆散的专辑**时，Sonara 在同一曲库内按规范化标题分组，优先选择有封面、曲目较多的成员作为代表，沿用其真实 Navidrome `albumId`。合并只改变返回结果，保留原始音频、标签和上游记录。
- **列表与详情**使用同一组专辑。`search2`、`search3`、`getAlbumList` 和 `getAlbumList2` 折叠同组专辑。`getAlbum` 可用任一成员 ID 打开，按碟号和音轨号汇总、去重并重算曲数与时长。Native 支持 `/api/album`、`/api/album/{id}` 和按 `album_id` 查询的 `/api/song`。合并专辑的 JSON 字段 `sonaraMergedCount` 表示原专辑数，XML 保持标准格式，不添加该字段。
- **多碟套装**中，署名不同的完整专辑必须有明确且不同的碟号，Sonara 还会核对艺人等关联证据。用 Various Artists（VA）认定跨艺人套装时，所有成员须有碟号、至少有两个不同碟号，且至少一张合辑碟含 4 首或更多曲目。仅有 1–3 首的 VA 碟不能单独作为合并依据。泛名专辑仅在专辑艺人非空且一致时合并。不同的已知发行 MBID 分开处理，缺失 MBID 不会连接冲突版本。详情取不全或上游 MBID 冲突时回退到原始响应。

## 3 分钟接入 Docker Compose

准备好可访问的 Navidrome 和 Docker Compose。以下步骤在仓库根目录执行，镜像构建与首次同步时间另计。

1. 运行 `cp .env.example .env` 和 `chmod 600 .env`。填写 `NAVIDROME_URL`、`NAVIDROME_SYNC_USER` 和 `NAVIDROME_SYNC_PASS`，使用仅能读取目标曲库的非管理员账号。上游地址须从容器可达，可用 `host.docker.internal`、共享网络中的服务名或 HTTPS 地址。
2. 为启用标准 Navidrome 的 Subsonic 搜索增强，在 `.env` 中设置 `SONARA_SERVER_VERSION` 为已验证的上游 `serverVersion`，在 [Compose 文件](docker-compose.yml) 的 `services.sonara.environment` 下添加 `SONARA_SERVER_VERSION: "${SONARA_SERVER_VERSION:-}"`。未设置或版本不匹配时，默认模式会回退到上游搜索。**Compose 只传入已列出的变量**，其他可选项也要显式添加。
3. 运行 `docker compose up -d --build`。默认仅启动 `sonara`，自动同步并发布首代索引。`curl -fsS http://127.0.0.1:4534/healthz` 检查存活，`curl -fsS http://127.0.0.1:4534/readyz` 检查就绪。等就绪后，按 [Caddy](deploy/Caddyfile.example) 或 [Nginx](deploy/nginx.conf.example) 模板将现有 TLS 站点转到本机 4534 端口，替换示例域名 `music.example.com`。公网访问 `/statusz` 和 `/metrics` 应返回 404。

使用**本机 DB 模式**时，在 `docker-compose.yml` 启用只读 DB 目录挂载和 `SONARA_DB_PATH` 两行，在 `.env` 设置 `NAVIDROME_DB_DIR`。目录须包含运行中的 `navidrome.db`、`navidrome.db-wal`、`navidrome.db-shm`，且容器 UID 10001 可读。保留 URL 供客户端请求透传。无需同步账号和密码。Sonara 用只读连接和 WAL 一致性检查，绝不以 `immutable=1` 打开运行中的库。

## 单二进制与 systemd

首次安装时，在仓库根目录执行以下命令。已有部署请保留原环境文件，跳过复制环境文件的步骤。

```sh
cd rust
cargo +1.90.0 build --release --locked --bin sonara
sudo install -m 0755 target/release/sonara /usr/local/bin/sonara
sudo install -d -m 0755 /etc/sonara
sudo install -m 0600 ../deploy/systemd/sonara.env.example /etc/sonara/sonara.env
sudo install -m 0644 ../deploy/systemd/sonara.service /etc/systemd/system/sonara.service
# 按上文填写上游、同步方式和 SONARA_SERVER_VERSION，保存后再启动
sudoedit /etc/sonara/sonara.env
sudo systemctl daemon-reload
sudo systemctl enable --now sonara
curl -fsS --retry 30 --retry-connrefused --retry-delay 5 http://127.0.0.1:4534/readyz
```

服务使用独立身份、只读系统目录、systemd 管理的状态目录，收到 SIGTERM 后有 40 秒停机窗口。DB 模式需给服务身份授予目录遍历及 DB/WAL/SHM 读取权限。宿主机默认只暴露回环端口。公网反代使用 TLS，可设 `SONARA_PROFILE=wan`。

## 访问白名单与内部 Web 请求

白名单默认关闭。启用时请显式设置 `SONARA_ALLOWLIST_PATH` 和自己的登记页 `SONARA_BETA_REGISTER_URL`。将以下 JSON 保存到指定路径，替换示例用户名。容器部署可将父目录只读挂载到 `/config`，并在 Compose 的 `environment` 中传入这两个变量。

```json
{
  "schema_version": 1,
  "mode": "allowlist",
  "max_seats": 100,
  "users": ["demo-user"],
  "updated_at": "2026-01-01T00:00:00Z",
  "revision": 1
}
```

Sonara 每秒检查一次，只读热加载。维护者可在同一目录写好新文件后原子替换。首次读取失败时拒绝受保护请求，后续失败保留上次有效名单。`open` 模式放开名单限制，清空路径并重启则关闭白名单。可在本机直连 `/statusz` 查看版本、人数和加载错误数。

`allowlist` 模式按用户名匹配，忽略大小写。Subsonic 需要用户名认证，不接受 `apiKey`。Native 登录检查用户名，后续 API 请求需携带 Bearer JWT。凭据仍由 Navidrome 验证。

**本机受信任的 Web 后端**可选配 `SONARA_INTERNAL_WEB_TOKEN`，留空禁用。仅当实际 TCP 对端为回环地址且唯一的 `X-Sonara-Internal-Token` 请求头与配置完全匹配时，Sonara 才跳过白名单检查。转发头无法证明回环身份，Docker 网桥连接也未必是回环。Sonara 会在上游请求中移除此头。

令牌仅保存在服务端，不下发浏览器。公网反代即使通过回环连接 Sonara，也必须剥离所有客户端传入的同名头。两个反代模板均已包含此规则。

## 公共 Work-KB 和离线补绑

从发布方分别取得压缩包和 SHA-256。在仓库根目录运行导入脚本，首个参数可用本地文件或 HTTPS 地址。

```sh
./scripts/import-work-kb.sh ./work-kb-v3.tar.gz "$WORK_KB_SHA256" ./work-kb
```

包为 tar.gz，根目录恰好包含已封存的 `work_kb.sqlite` 和单行 `manifest.json` 两个普通文件。清单格式为 `{"schema":"sonara-work-kb/v1","sha256":"<SQLite SHA-256>","kb_version":"<64 位小写十六进制版本>"}`，键顺序固定。导入器先核对包校验和，再核对清单、数据库校验和与封存格式。保留旧快照，通过原子替换 `CURRENT` 切换。启用 Compose 的 `/work-kb:ro` 挂载和 `SONARA_WORK_KB_DIR` 后启动或重启。在线还会复核快照 schema、规则、词典与内容。

预制包须由匹配的 Work-KB 构建环境生成。在线接受既有快照和 Sonara Python 3.12 镜像固定词典版本的快照。补绑须使用与快照相同的版本，旧快照可先用新构建环境重新生成。

如需给本地曲库录音补绑，先挂载并启用 Work-KB，在 `.env` 加上 `SONARA_REBIND_DIR=/data/rebind` 并启动 Sonara，待索引就绪并生成任务，再运行以下命令。

```sh
docker compose --profile rebind run --rm sonara-rebind
```

可选的 Python 离线服务不联网，读取同一个 Work-KB 和在线生成的任务，每次最多处理 256 首，输出不可变 `nd-search-bundle/v1` 候选后退出。Sonara 在后续轮询中核对原始任务、曲库身份和修订、版本和文件哈希，并在发布前复核投影与引用。通过后自动热加载。曲库有新修订时旧任务失效，等下一轮重跑即可。可重复运行处理剩余曲目。

### 本地重投影与增量热补绑

- **切换封存绑定**时，配套设置 `SONARA_WORK_KB_DIR`、`SONARA_WORK_KB_VERSION`、`SONARA_WORK_KB_BINDINGS_PATH` 和 `SONARA_WORK_KB_SOURCE_INSTANCE`。重启后，若绑定与当前代不同，Sonara 会校验已有检查点和授权范围，利用本地曲库数据重投影并发布新索引。DB 模式重新核对本地来源，API 模式要求范围相同且不足 300 秒的本地授权记录。校验失败时停止切换。配置封存绑定后不再生成上述离线任务。
- **修正当前版本的部分曲目**时，启用 `SONARA_REBIND_DIR`，将生成好的 `nd-search-delta-rebind/v1` 文件原子移入 `$SONARA_REBIND_DIR/delta/*.json`。每包 1–512 条、最多 1 MiB。每条替换该曲目的完整绑定，支持移除。Sonara 轮询校验来源实例、曲库、曲目、基础投影摘要、活动 KB 版本和包校验和，通过后热加载，无需重启。目录只允许可信进程写入，差异报告留在目录外。

## 配置速查

| 配置 | 用途 |
| --- | --- |
| `SONARA_URL` | 兼容 `NAVIDROME_URL`。支持 HTTP(S)，HTTPS 校验证书。禁止内嵌账号、密码或查询参数。 |
| `SONARA_SYNC_USER` / `SONARA_SYNC_PASS` | API 同步账号和密码，兼容 `NAVIDROME_SYNC_USER` / `NAVIDROME_SYNC_PASS`。 |
| `SONARA_SYNC_MODE` / `SONARA_DB_PATH` | 默认 `auto`，可用的只读 WAL DB 优先，其次是完整的 API 配置。可显式指定 `db`、`api` 或 `off`（仅代理），不跨模式回退。兼容 `SEARCH_SYNC_MODE` / `NAVIDROME_DB_PATH`。 |
| `SONARA_LISTEN_ADDR` / `SONARA_PORT` | 二进制默认 `127.0.0.1:4534`，容器内默认 `0.0.0.0:4534`。完整地址优先于独立端口。Compose 用 `SONARA_PUBLISH_IP` 控制宿主绑定地址。 |
| `SONARA_STATE_DIR` / `SONARA_INDEX_DIR` | 同步时默认 `./sonara-state`，索引须为其 `index` 子目录。容器使用 `sonara_data` 卷内的 `/data/state`。 |
| `SONARA_POLL_SECONDS` | 同步轮询间隔，默认 300 秒，范围 1–86400 秒。 |
| `SONARA_LIBRARY_IDS` | 预期的曲库 ID 集合，逗号分隔的正整数，须与同步范围一致。 |
| `SONARA_SERVER_VERSION` / `SONARA_REQUIRE_ATOMIC_ACL` | 已验证的上游版本。默认不强制原子权限检查，设为 `true` 时不使用无法提供该保证的搜索增强。 |
| `SONARA_ALLOWLIST_PATH` / `SONARA_BETA_REGISTER_URL` | 只读名单文件和拒绝时显示的登记链接。 |
| `SONARA_INTERNAL_WEB_TOKEN` | 可信回环 Web 后端专用，默认禁用。 |
| `SONARA_SUBSONIC_SEARCH_MODE` / `SONARA_NATIVE_SEARCH_MODE` | 各协议分别支持 `ids`（默认）、`legacy`、`passthrough`。 |
| `SONARA_REQUEST_TIMEOUT_SECONDS` / `SONARA_ENHANCEMENT_TIMEOUT_SECONDS` / `SONARA_SHUTDOWN_TIMEOUT_MS` | 请求、增强和停机超时，默认依次为 60 秒、5 秒、30000 毫秒。 |
| `SONARA_STRIP_AUTH_HEADERS` | 转发前移除的认证头，逗号分隔，指定后替换默认列表。内部令牌头始终移除。 |
| `SONARA_WORK_KB_DIR` / `SONARA_REBIND_DIR` | 只读快照根目录和可选的离线补绑工作目录。 |
| `SONARA_CUSTOM_ALIASES_PATH` / `SONARA_ALIASES_DIR` | 自定义别名文件（[示例](deploy/custom-aliases.example.json)）和内置词典覆盖目录。 |
| `SONARA_PROFILE` / `SONARA_LOG_LEVEL` | `lan`（默认）或 `wan`。日志 `info`（默认）、`error` 或 `off`。启动日志仅给出二进制、来源和安全约束。 |

配置按规范 `SONARA_*` 名称、带 `SONARA_` 前缀的兼容名、旧变量的顺序读取。空值视为未配置。要求等值的历史别名有冲突且没设规范名时拒绝启动。来源不足或 URL 无效时退出码为 2。Compose 仅透传常用项。其余可在服务的 `environment` 中添加。

## 从 v2.x 升级

保留原配置和索引以便回退。将 Sonara 指向新的空状态目录，沿用上游地址和同步账号，挂载已有的自定义别名 JSON。等待索引建成且 `/readyz` 返回成功后再切换反代。
