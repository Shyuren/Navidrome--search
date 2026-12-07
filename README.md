# Navidrome 中文搜索增强代理

Python 3.11+ / FastAPI / httpx 实现的轻量搜索代理。无需改动音乐文件或客户端，支持中文简繁互搜、常见日文汉字归一化、全拼 / 首字母以及常见日欧美歌手和歌曲的中文别名。元数据与检索词保存在本地 SQLite FTS5 数据库，重启可直接复用，适用于中小曲库与 45 万首级大曲库。

支持两种部署方式，**同一份代码，无需切换运行参数**：生产多人服推荐让 Nginx / Caddy 仅转发搜索请求；个人小服可以让所有请求都经过本代理。两种方式均由 `NAVIDROME_URL` 指向真正的 Navidrome，不能指向网关或代理自身，以免请求循环。

## 方案一：按路径分流（推荐，生产 / 多人服）

搜索走 Python 服务，其余请求由 Nginx / Caddy 直连 Navidrome。音频不经过 Python，减少转发开销；代理重启期间，现有播放、下载、登录和封面不受影响，增强搜索暂时不可用。所有客户端仍使用同一个域名。

```text
客户端 → Nginx / Caddy ─┬─ 搜索 → proxy:4534 → navidrome:4533
                       └─ 登录 / 封面 / 音频 → navidrome:4533
```

精确分流 `/rest/search`、`/rest/search2`、`/rest/search3`（每种均含 `.view`）及网页 `/api/song`、`/api/artist`、`/api/album`，同时保留 GET 查询、POST 表单和鉴权。`/healthz` 也指向代理，用于进程存活检查。`/readyz` 会返回曲库规模，**不纳入默认公网转发规则，仅供本机或内网探针直接调用代理**。不要去掉 `/rest` 前缀或改写请求体。

先按下方 Compose 启动服务。若网关运行在宿主机，在 `.env` 设置 `PROXY_BIND=127.0.0.1`，将两个模板中的 `proxy:4534`、`navidrome:4533` 分别改成 `127.0.0.1:4534`、`127.0.0.1:4533`。Compose 默认仅将 Navidrome 发布到宿主机回环地址。

若网关运行在容器中，将它连接到与这两个服务相同的 Docker 网络，模板中的服务名可以直接使用；此时可移除 Compose 的宿主机端口映射，仅对外发布网关 80/443。容器内的 `127.0.0.1` 代表容器自身。

### Nginx

完整模板：[deploy/nginx.conf.example](deploy/nginx.conf.example)，可挂载到 `/etc/nginx/conf.d/default.conf`。模板是 HTTP 服务配置；公网需在现有 HTTPS 网关后使用，或自行加上 `listen 443 ssl` 和证书。核心片段放在同一个 `server` 中：

```nginx
proxy_http_version 1.1;
proxy_set_header Connection "";
proxy_set_header Host $http_host;
proxy_set_header X-Real-IP $remote_addr;
proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
proxy_set_header X-Forwarded-Proto $scheme;
proxy_buffering off;
proxy_request_buffering off;
proxy_connect_timeout 3s;
proxy_read_timeout 3600s;
proxy_send_timeout 3600s;

location ~ ^/(?:rest/search(?:2|3)?(?:\.view)?|api/(?:song|artist|album)|healthz)/?$ {
    proxy_pass http://proxy:4534;
}
location / {
    proxy_pass http://navidrome:4533;
}
```

`proxy_pass` 后不加 URI，保留原始路径和查询参数。默认透传 POST、Authorization、Cookie、Range、If-Range、Content-Range 和 Accept-Ranges。完整模板关闭缓存及代理缓冲，适合音频拖动与长连接。Nginx 重载前先执行 `nginx -t`。

### Caddy

完整模板：[deploy/Caddyfile.example](deploy/Caddyfile.example)。替换域名，将 DNS 指向服务器，开放 80/443 并持久化 Caddy 的 `/data`、`/config`，即可自动获取 HTTPS 证书：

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

使用 `handle` 保留完整路径；不要改成会剥离路径的 `handle_path`。Caddy 默认流式转发并保留 Range 等头。重载前运行 `caddy validate --config /etc/caddy/Caddyfile --adapter caddyfile`。

## 方案二：全流量透明代理（快速上手，个人小服）

客户端全部指向代理 `:4534`，即可让使用上述搜索接口的客户端获得增强。普通请求、音频、封面、下载采用异步流式转发，不将整个文件读入内存，保留 Range 与 206 响应以支持拖动进度条。此方式下代理重启会影响经过它的连接。

项目根目录提供完整 [docker-compose.yml](docker-compose.yml)：

```yaml
services:
  navidrome:
    image: deluan/navidrome:0.58.0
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
      - "${PROXY_BIND:-0.0.0.0}:4534:4534"
    environment:
      NAVIDROME_URL: http://navidrome:4533
      NAVIDROME_USER: ${NAVIDROME_USER:-}
      NAVIDROME_PASSWORD: ${NAVIDROME_PASSWORD:-}
      INDEX_REFRESH_SECONDS: ${INDEX_REFRESH_SECONDS:-300}
      SYNC_PAGE_SIZE: ${SYNC_PAGE_SIZE:-500}
      SYNC_PAGE_DELAY_MS: ${SYNC_PAGE_DELAY_MS:-0}
      FULL_RECONCILE_HOURS: ${FULL_RECONCILE_HOURS:-24}
      NAVIDROME_DB_PATH: ${NAVIDROME_DB_PATH:-}
      REQUEST_TIMEOUT_SECONDS: ${REQUEST_TIMEOUT_SECONDS:-60}
      INDEX_DB_PATH: ${INDEX_DB_PATH:-/data/search_index.db}
      MAX_QUERY_VARIANTS: ${MAX_QUERY_VARIANTS:-8}
      MAX_SEARCH_RESULTS: ${MAX_SEARCH_RESULTS:-5000}
      MAX_CONCURRENT_SEARCHES: ${MAX_CONCURRENT_SEARCHES:-4}
      CUSTOM_ALIASES_PATH: ${CUSTOM_ALIASES_PATH:-}
      AI_ALIAS_BASE_URL: ${AI_ALIAS_BASE_URL:-https://api.deepseek.com/v1}
      AI_ALIAS_API_KEY: ${AI_ALIAS_API_KEY:-}
      AI_ALIAS_MODEL: ${AI_ALIAS_MODEL:-deepseek-chat}
      AI_ALIAS_WIRE_API: ${AI_ALIAS_WIRE_API:-chat_completions}
      AI_ALIAS_EXTRA_HEADERS_JSON: ${AI_ALIAS_EXTRA_HEADERS_JSON:-}
      AI_ALIAS_EXTRA_BODY_JSON: ${AI_ALIAS_EXTRA_BODY_JSON:-}
      AI_ALIAS_TIMEOUT_SECONDS: ${AI_ALIAS_TIMEOUT_SECONDS:-2.5}
      AI_ALIAS_MIN_LOCAL_HITS: ${AI_ALIAS_MIN_LOCAL_HITS:-3}
      AI_WORK_MIN_TARGETS: ${AI_WORK_MIN_TARGETS:-8}
      WORK_FIRST_PAGE_SONGS: ${WORK_FIRST_PAGE_SONGS:-0}
      AI_ALIAS_CACHE_PATH: ${AI_ALIAS_CACHE_PATH:-/data/ai_alias_cache.db}
    volumes:
      - search-index-data:/data
      # 可选外部别名目录；在 .env 设置容器内路径。
      # - ./custom-aliases:/aliases:ro
    depends_on:
      - navidrome
    stop_grace_period: 15s
    restart: unless-stopped

volumes:
  navidrome-data:
  search-index-data:
```

1. 修改音乐目录挂载，或把已有音乐放到 `./music`。
2. 复制环境变量示例并启动：

   ```sh
   cp .env.example .env
   docker compose up -d --build
   ```

3. 首次访问 `http://localhost:4534` 创建 Navidrome 管理员，等待曲库扫描。建立可读取目标曲库的独立索引账号，并在 `.env` 填写：

   ```dotenv
   NAVIDROME_USER=search-indexer
   NAVIDROME_PASSWORD=replace-with-your-password
   ```

4. 重新创建代理，让环境变量生效：

   ```sh
   docker compose up -d --force-recreate proxy
   ```

5. 客户端地址由 Navidrome 的 `:4533` 改为代理的 `:4534`；如使用域名，只需让现有网关的上游端口改为 4534。公网 HTTPS 由现有网关提供。

索引凭据只用于后台读取元数据。每次增强搜索仍携带**当前调用者的凭据**访问上游，代理不会使用索引账号替用户搜索或播放。索引账号不可见的曲目仍可通过原始搜索找到，但没有拼音增强。缺少索引账号或密码时不自动同步；保留相同 `NAVIDROME_URL` 和 `NAVIDROME_USER`、仅清空密码时，仍可复用已有完整索引。清空或更换账号会使旧索引的来源校验不匹配；没有可复用索引时请求正常透传。

已有 Navidrome 时，只部署 `proxy`，删除对示例 `navidrome` 服务的依赖，将 `NAVIDROME_URL` 改为已有实例在代理容器内可达的地址。URL 可带部署前缀，例如 `http://navidrome:4533/music`；代理外部路径应为 `/rest/...`、`/api/...`，网关需负责剥离外部前缀。上述分流模板假设部署在域名根路径；使用子路径时需同步调整匹配和路径映射。

## 持久化索引与大曲库

- `INDEX_DB_PATH` 默认 `/data/search_index.db`，必须是文件路径，不能使用空路径或 `:memory:`。启动只初始化或打开数据库，不把全库加载进 Python，也不等待上游扫描；已有来源匹配的完整索引立即可查，后台再刷新。首次没有数据库时，在第一次完整同步前搜索透明透传。
- Compose 默认挂载独立的 `search-index-data:/data` 命名卷，容器重建不会丢失索引；不需要持久化时可移除该挂载。镜像预先创建 UID / GID `10001:10001` 可写的 `/data`，新命名卷继承其权限。若换成宿主机目录，例如 `./data:/data`，先创建目录并执行 `sudo chown 10001:10001 ./data`；已有卷也须确认相同权限。不要与 Navidrome 自身的 `/data` 共用同一目录。
- 使用 WAL 模式；必须挂载**整个目录**，不能仅挂载 `.db` 文件，因为 SQLite 还要创建 `-wal` / `-shm` 文件。目录须可写，建议使用本机磁盘而非 NFS / SMB。备份时停止代理后复制目录，或使用 SQLite 在线备份接口，不要在运行中只复制主文件。数据库包含曲库名称，应按私有元数据保护，不含索引密码或认证令牌。
- 每轮先通过 Subsonic `getScanStatus` 检查 `lastScan` / `count`。已有完整索引、两项标记均未变化、没有带扫描标记的待续传任务且未到 `FULL_RECONCILE_HOURS` 时跳过同步；上游扫描中或报告扫描错误时延后重试。若扫描标记恢复且与已完成索引一致，保留无标记的旧检查点至下次对账。扫描标记不可用时保守执行全量遍历，并禁用偏移续传。遍历结束再次校验标记：仅 `lastScan` 变化且 `count` 不变时正常完成、清理旧代次并保存最新标记；`count` 变化时仍发布本轮索引、首次同步也转为就绪，但本轮跳过旧代次删除并清空已完成扫描标记，让下一刷新周期通过增量补齐。收尾标记不可用、上游仍在扫描或报告错误时保留检查点重试。
- 优先通过 `/auth/login` 获取令牌，以 `X-ND-Authorization: Bearer ...` 访问 `/api/artist`、`/api/album`、`/api/song`，接收上游刷新令牌。按 `_start` / `_end` 分页；全量使用 `_sort=id&_order=ASC`，遍历时记录每类最大的 `updatedAt` 作为后续增量水位，避免大曲库反复按更新时间深分页排序。仅有可用水位的增量使用 `_sort=updated_at&_order=DESC`，同时间戳边界全部重读，严格更旧时停止。某类增量接口返回 4xx / 5xx、时间戳乱序或缺失时，仅该类从零改按 ID 全量拉取；其他类型继续原生同步。缺少水位的类别也按 ID 全量遍历。排序方式、总数与游标一起持久化；`X-Total-Count` 变化或分页不一致时，重置受影响类别的游标并报错，下轮从零重读该类，保留其他类型进度与已提交批次。登录不可用，或按 ID 读取仍返回 404 / 405 / 501 时，自动回退到 Subsonic `getArtists` / `getArtist` / `getAlbum` 全量遍历；其他读取错误保留进度并重试，避免将故障误判为空库。`SYNC_PAGE_SIZE=500` 控制每页条数，`SYNC_PAGE_DELAY_MS=0` 控制页间毫秒延时（Subsonic 为歌曲批次间延时）。
- 原生 ID 全量排序返回 HTTP 400 / 500 时，只将当前类型从零切换到 `_sort=created_at&_order=ASC`，逐页校验 `createdAt` 非递减并保存时间边界；若字段缺失、乱序或排序不受支持，再从零改用不传 `_sort` 的默认排序。默认排序不校验字段单调性，要求每页提供一致的 `X-Total-Count`，保留重复页面检测及同步前后的扫描标记校验；没有可用扫描标记时拒绝该策略。排序策略及偏移随批次持久化，其他已完成类型不重置。旧的限定主键排序检查点会将未完成类型从零迁移到创建时间排序，避免上游白名单静默忽略表前缀导致漏读。原生单页请求遇到 HTTP 429 / 502 / 503 / 504 或传输 / 超时错误时，按 1 / 2 / 4 秒最多额外重试 3 次；全量重试耗尽后保留检查点报错。
- 同步每批最多 500 条在线程中 upsert，将元数据、简繁 / 拼音检索词和本轮游标放在同一 WAL 事务中提交；别名只在查询期扩词，不参与元数据同步。已有完整索引的读者逐批看到已提交变更；失败或取消只回滚未提交批次，不恢复到整轮开始时的快照。进程重启后，仅当来源、数据源、扫描数量 `count`、页大小、全量标记和基准水位均匹配且扫描标记可用时才从检查点续传；仅 `lastScan` 推进不会重置偏移，其他条件不匹配时从头幂等重读。首次完整成功前仍不提供增强。
- 首次同步、扫描标记不可用或到达 `FULL_RECONCILE_HOURS=24` 周期时执行全量对账；Subsonic 回退也始终全量遍历。成功遍历并校验扫描标记后，才按 generation 分批删除未见的歌曲 / 歌手 / 专辑及无引用检索实体，清理游标也持久化；增量仅检查引用变更收集的孤立候选。两个外部内容 FTS5 表均先使用旧文本删除索引项，再修改源行。计数、UTC `last_sync` 和成功水位只在整轮完成后更新。缺少 ID 或标题为空白的歌曲跳过，子项计数偏差记录汇总告警，不输出脏记录原文。
- 不再常驻全库歌曲列表或 Python 倒排映射；同类同名元数据只保存一份检索词，通过带索引的关联列查找歌曲。写入缓存最多 8192 个元数据名称，拼音缓存最多 16384 项，SQLite 每连接页缓存目标为 8 MiB；读路径按工作线程复用只读连接（`mode=ro` 与 `query_only=ON`），每次查询结束释放 WAL 快照，关闭或重建数据库时回收连接。连接锁等待为 15 秒（`busy_timeout=15000`）。同步仍需保存歌手 / 专辑 ID 去重集合，以及单次上游响应，因此这些上游实体的数量和单张专辑大小仍会影响峰值内存。每次查询只读取有限个候选：先用 B-tree 精确匹配，再用 FTS5 trigram 子串检索和 BM25 相关性排序；1–2 字符另用编码短词 FTS5 表，避免退回全表 `LIKE` 扫描。短词表使用 `detail=column` 省去位置信息：拉丁 / 拼音串仅保留开头 2 字符前缀，中日韩等非拉丁片段保留 1–2 字符滑动窗口，额外保留 `k歌`、`a梦` 等跨中英边界的双字符片段，不保存单个 ASCII 字符或纯空白 / 标点。B-tree 精确匹配不受影响，3 字符及以上仍支持子串检索；单个 ASCII 英文字母不增强。
- 45 万首级曲库首次建立索引仍需遍历全部元数据，耗时取决于上游响应、磁盘及元数据长度，并非秒级同步；**秒级复用是指已有数据库的启动读取**。WAL 和检索词会额外占用磁盘，建议预留至少当前索引大小 2–3 倍的空间。默认每轮结束后等待 `INDEX_REFRESH_SECONDS=300` 秒，再检查扫描状态，不会叠加同步任务；无需为了避免重复全量遍历而拉长轮询间隔。可调小页大小或增加页间延时以降低同步负载。**45 万首曲库建议设置 `MAX_SEARCH_RESULTS=500`～`1000`**，降低网页端扩词回源的响应体积，避免触发每个搜索响应 16 MiB 的缓冲上限而回退原始搜索。空扫描仅推进 `lastScan` 时不会打断全量续传或阻止首次就绪；扫描期间数量变化则在成功遍历后先提供已有索引，下一轮补齐变化，旧数据删除留待后续稳定的全量对账。每处理约 5000 首输出一条 INFO 进度，完成时输出各实体计数。刷新失败日志保留 `IndexerError` 的安全原因，HTTP 状态错误只记录状态码，其他异常只记录类型；不记录含凭据的 URL、密码或 Token，上游自由文本错误消息不写入日志。
- `SyncSource.synchronize(writer)` 是可插拔数据源接口。`NAVIDROME_DB_PATH` 默认空，预留给未来同机只读适配器；当前未配置时以 DEBUG 日志说明使用 HTTP，配置后仍会告警并回退 HTTP，不打开或修改 Navidrome 数据库。仅填写路径不会启用本地数据库同步，也不需要挂载 Navidrome 数据目录。
- 数据库绑定上游 URL 与索引账号的不可逆指纹。换上游或账号时，旧数据不会作为该来源的索引提供增强，成功同步后替换；仅修改密码不影响复用。每份数据库供一个代理进程维护，多实例请各用独立数据库 / 卷。需要 SQLite FTS5 及 trigram tokenizer；镜像自带支持，本地 Python 可用 `sqlite3` 检查。数据库路径不可写、损坏或不支持 FTS5 时，代理仍存活并透传搜索，`/readyz` 显示未就绪；修复后自动重试。无法打开的损坏数据库不会被应用删除。
- 当前数据库结构版本为 **3**。打开可读取但版本不匹配的旧库时，记录警告，关闭缓存读连接，删除该数据库及其 `-wal` / `-shm` 文件并自动创建空库；不执行旧库迁移或同步遍历。升级后需等待后台首次完整同步才能恢复增强，此期间搜索透传、`/readyz` 为 503；没有索引凭据时需先补齐凭据。删除范围仅限配置的索引文件及其 WAL / SHM，不涉及 Navidrome 数据或音乐文件。

Uvicorn 访问日志会在格式化前将查询串中的 `t`、`s`、`p`、`password`、`token`、用户名及常见 API 密钥 / 令牌参数值替换为 `[REDACTED]`，支持重复参数、大小写和 URL 编码的参数名，保留请求路径、普通查询参数及状态码。该过滤仅作用于本代理的 `uvicorn.access`；其他网关或上游服务的访问日志需各自配置脱敏。

## 外部别名与热加载

设置 `CUSTOM_ALIASES_PATH` 指向 UTF-8 JSON 文件，格式见 [deploy/custom-aliases.example.json](deploy/custom-aliases.example.json)：

```json
{
  "artists": {"周杰伦": ["周董"]},
  "albums": {"葉惠美": ["叶专"]},
  "songs": {"晴天": ["Sunny Day"]},
  "song_queries": {"未闻花名": ["secret base", "青い栞"]}
}
```

所有分组均可省略。`artists`、`albums`、`songs` 保持原有格式：键为曲库名称，值为非空字符串组成的数组；自定义条目追加到同名内置别名，双向生效，并保持实体类型隔离。

`song_queries` 是**单向、一对多**规则：键为作品名、俗称或热梗，值为 1–32 个代表曲目标，兼容字符串和 `{"title":"閃光","artist":"Alexandros"}` 对象。对象的 `artist` 可省略，标题与歌手各最多 256 字符。作品目标必须命中歌曲标题。配置歌手时，按照归一化后的主歌手和合作歌手匹配。高辨识度标题只有在索引中找不到歌手匹配时才回退到标题匹配，短标题和常见单词仍须通过歌手校验。例如 `未闻花名`、`未聞花名`、`weiwenhuaming`、`wwhm` 都扩到 `secret base` 和 `青い栞`；搜原歌名不会反向引入作品名。每个目标先通过本地只读索引筛选标题与歌手，选出一个优先版本 ID，再使用调用者凭据读取曲目详情。每次作品搜索最多补齐 96 首，共用全局并发及增强阶段总时限，独立于 8 次宽泛搜索预算。未收录目标跳过。若同一规范名也在 `albums` 词表中，其专辑别名可以触发同一组代表曲。首屏优先展示各代表曲，再显示其他版本和作品原声。规则不递归扩展，也不改变歌手、专辑接口的含义。自定义文件中完全相同的触发词覆盖内置单向规则，双向词表仍采用追加语义。优先选不依赖全半角标点或版本后缀的核心标题；只有曲库实际存在的元数据才会成为回源候选，最终曲目仍由调用者权限决定。

内置作品规则位于 [app/work_aliases.json](app/work_aliases.json)，覆盖经典动漫、影视、游戏及常见热梗；分类清单与选择依据见 [docs/work-aliases.md](docs/work-aliases.md)。每个规则最多 32 首。高达总称覆盖八个子系列，每次从本地可用目标中按词表顺序选取，跨语言实体和代表曲共同受查询预算限制。歌曲按完整标题、完整目标短语、实体关联、字面命中排序；同曲的 Live、Remix、Piano、Off Vocal、Backing Tracks、Instrumental 版本降权。版本判断依赖标题标记。

每次增强查询以 mtime（同时校验 inode、文件大小）检查内置 `app/aliases.json`、`app/work_aliases.json` 和可选的自定义文件；变化时在轻量锁内构建并整体替换内存查找表，下一次查询即可生效，无需等待后台刷新或重启。别名自动生成归一化文本、简繁、全拼与首字母；例如 `四海一家`、`shyj`、`sihaiyijia` 都可查询到真实元数据 `We Are the World` 及包含同名的 `(Live)` / `(Remastered)` 版本。歌曲、歌手、专辑的别名保持类型隔离，网页歌曲接口按需展开歌手或专辑为歌曲。

**修改别名不再触发全库重扫，不清空已有索引，不修改版本 3 数据库的表结构，也不使同步检查点失效。** 别名与元数据同步完全独立，元数据刷新失败也不影响词表热重载。JSON 错误或文件不可读时静默保留上一份完整内存快照；初次加载自定义文件失败仍可使用内置词表。将文件改为 `{}` 可在下一次查询移除自定义映射。升级前已写入 SQLite 的历史别名词保留，移除映射不会立即回收这些旧词；它们随正常元数据更新或周期全量对账更新，不为此额外重扫。首次索引未完整建立时仍透传原始搜索。

Compose 使用步骤：创建 `custom-aliases` 目录，将示例复制为 `custom-aliases/aliases.json`；取消 `docker-compose.yml` 中代理的目录挂载注释；在 `.env` 设置 `CUSTOM_ALIASES_PATH=/aliases/aliases.json`，然后重新创建代理容器。该路径是容器内路径，文件需允许 UID 10001 读取。挂载整个目录可让编辑器采用原子替换保存的文件继续可见。初次配置后，后续修改 JSON 无需重建镜像或容器。运行时目录已从 Git 和镜像构建上下文排除。

## AI 长尾译名兜底（可选）

第 1 层是内存别名扩词，第 2 层沿用本地 SQLite 真实元数据检索，第 3 层使用 OpenAI 兼容模型补充长尾译名。未设置 `AI_ALIAS_API_KEY` 时，第 3 层完全关闭，不创建 AI 客户端、缓存文件，也不执行额外的本地命中计数或网络请求。

以 DeepSeek 为例，在部署环境中设置以下变量（API Key 通过私有环境文件或部署密钥注入，不要提交到 Git 或放在请求 URL 中）：

```dotenv
AI_ALIAS_BASE_URL=https://api.deepseek.com/v1
AI_ALIAS_MODEL=deepseek-chat
AI_ALIAS_WIRE_API=chat_completions
AI_ALIAS_EXTRA_HEADERS_JSON=
AI_ALIAS_EXTRA_BODY_JSON=
AI_ALIAS_TIMEOUT_SECONDS=2.5
AI_ALIAS_MIN_LOCAL_HITS=3
AI_WORK_MIN_TARGETS=8
WORK_FIRST_PAGE_SONGS=0
AI_ALIAS_CACHE_PATH=/data/ai_alias_cache.db
```

另行配置 `AI_ALIAS_API_KEY` 后，部署配置需在下次重新创建代理容器时生效。其他服务通过 `AI_ALIAS_BASE_URL` 和 `AI_ALIAS_MODEL` 配置，基础地址须包含所需版本前缀。默认 `AI_ALIAS_WIRE_API=chat_completions`，追加 `/chat/completions` 并发送 `messages`；设为 `responses` 时追加 `/responses`，发送 `input`、`store=false`，仅接收 `status=completed` 的 assistant 文本输出。拒答、不完整响应、工具调用及格式异常都视作失败，不写入七天负缓存。不自动切换协议或模型，避免额外付费调用。

`AI_ALIAS_EXTRA_BODY_JSON` 可选配置额外请求体，例如单引号包裹的 `'{"response_format":{"type":"json_object"},"reasoning_effort":"minimal"}'`。默认空值不添加字段；须为 JSON 对象，最多 8192 字符、32 个顶层字段、16 层嵌套，拒绝重复键和非有限数。禁止覆盖 model、messages、input、stream、store、instructions、tools、tool_choice、functions、function_call、previous_response_id、conversation、background、stream_options（含大小写及外围空白变体）。原始配置和字符串值在 repr／日志中隐藏；只发送给 AI 提供商。参数是否支持需按模型实测，不自动重试或降档。

响应允许完整包裹 JSON 的一对三反引号围栏（可带 json 标记）；围栏之外的解释、非法 JSON 和非目标结构均拒绝，不写负缓存。接受结构化作品对象或旧式 candidates 数组。

`AI_ALIAS_EXTRA_HEADERS_JSON` 可配置提供商要求的私有请求头，空值等同 `{}`。在 Compose 的 `.env` 中用单引号包住 JSON 对象，以免引号、美元符号被插值；名称和值必须符合 HTTP 头格式。最多 16 个头，不允许覆盖 Authorization、Host、Content-Type、传输分帧或 Cookie 等保留头；所有值均视为敏感信息，Settings repr 与日志隐藏。头仅发往 AI 提供商，不附加到 Navidrome 回源请求。不要把真实端点、私有头或密钥写入受 Git 跟踪的文件。

已知作品的词表少于 `AI_WORK_MIN_TARGETS`（默认 8）时，自动向模型请求补全。完整词表可在自定义 JSON 中声明 `"complete_works":{"作品名":[]}`。未知作品由模型判断，候选查询包括中文、日文假名和多词拉丁拼写。精确命中本地歌名或歌手名时跳过模型。较短查询仍受 `AI_ALIAS_MIN_LOCAL_HITS` 保护。启用后，符合条件的查询文本会发给配置的 AI 服务。

作品响应包含 `entity_aliases` 和 `song_queries`。模型最多提供 16 个正式名称或原声专辑名，以及 25 个核心 OP/ED、主题曲或插曲。曲目可写成 `{"title":"歌名","artist":"原唱"}` 或字符串。代理合并静态词表和模型目标，按当前 SQLite 索引校验标题、可选歌手及作品标签。曲目详情用调用者凭据回源，已校验的原声轨道排在核心曲之后。普通译名继续兼容 `{"candidates":["原名"]}`。

作品别名同时匹配本地歌曲标题、专辑名，专辑轨道无需再次通过核心曲标题校验。每次最多补齐 96 首，核心曲和不同原声专辑共享配额。Subsonic 在有足够同专辑候选时批量请求专辑详情，再校验候选 ID 和作品标签。所有补捞请求共用全局并发和增强阶段总时限。宽泛扩词仍受 `MAX_QUERY_VARIANTS` 控制。`WORK_FIRST_PAGE_SONGS` 默认 0，遵循客户端分页。设为 80 等正值时，仅在作品补捞成功、`songOffset=0` 且客户端请求歌曲时提高首批返回条数。该设置最高为 150，仍受实际候选数及合并结果上限约束。后续请求继续按客户端给出的偏移和条数返回。

结构化结果保存在独立的 `AI_ALIAS_CACHE_PATH`，按上游和索引账号隔离。v3 命名空间隔离旧版缓存，无需迁移主索引。作品响应永久保存，每次搜索都与当前曲库重新取交集。普通候选验证成功后永久保存，空结果负缓存 7 天。网络、HTTP、超时和解析失败保留本地搜索并按现有机制退避。按归一化查询合并同一时间的请求。模型的作品归属与选曲可能有遗漏，本地校验仅确认曲库确有对应记录。缓存目录须可由 UID 10001 写入，且缓存路径必须不同于 `INDEX_DB_PATH`。

## 健康检查

`GET /healthz` 返回 `200 {"status":"ok"}`，也支持 `HEAD`。端点只检查代理是否能够响应，不连接上游，不依赖索引账号或首次刷新完成；它不代表 Navidrome 可用或索引已经就绪。Nginx / Caddy 模板将它转发到代理，镜像通过同一端点提供 Docker `HEALTHCHECK`，并显式禁用环境代理以确保直接访问容器内的回环地址。索引同步的 HTTP 客户端同样忽略代理环境变量。

`/readyz` **仅供本机或内网探针调用**，应直接访问代理地址，例如宿主机的 `http://127.0.0.1:4534/readyz` 或 Docker 内网的 `http://proxy:4534/readyz`。默认 Nginx / Caddy 公网规则不转发该端点，避免泄露曲库规模。全流量部署仍保留此本地端点；如果直接对公网开放 `:4534`，应改为回环 / 内网绑定并经网关发布，或在入口限制 `/readyz` 和 `/readyz/` 的访问。

`GET /readyz`（也支持末尾 `/`）就绪时返回 `200`，尚未完整同步、来源不匹配或数据库不可用时返回 `503`。仅提供计数和同步状态，不返回凭据、上游地址、查询或具体曲目；不访问上游。首次同步中 `ready=false`，已有索引在后台刷新或刷新失败时仍为 `true`，与存活探针区分使用：

```json
{
  "ready": true,
  "counts": {"songs": 450000, "artists": 3000, "albums": 30000},
  "last_sync": "2026-12-06T12:00:00+00:00",
  "sync_status": "idle"
}
```

上例为字段示意，不代表实际曲库统计。`last_sync` 为上次成功提交的 UTC 时间，未完成时为 `null`；计数来自同次提交，刷新中仍显示上一版，歌曲按上游 ID 去重，歌手 / 专辑统计遍历到的上游实体 ID，合辑歌手关联不会重复计算歌曲。`sync_status` 为 `idle`、`syncing`、`failed` 或 `cancelled`；无法读取数据库时为 `unavailable`。就绪只表示存在完整本地索引，不保证上游可访问或索引绝对实时。

## 本地开发与自测

需要 Python 3.11+；真实 Navidrome 环境需要 Docker Engine 与 Compose 插件。MP3 使用 LAME Python 绑定生成，无需系统 ffmpeg。

```sh
python3 -m venv .venv
.venv/bin/pip install -e '.[dev]'
.venv/bin/python scripts/gen_mock_music.py
docker compose -f docker-compose.dev.yml up -d
# 访问 http://127.0.0.1:14533 创建测试账号并等待扫描

export NAVIDROME_URL=http://127.0.0.1:14533
export NAVIDROME_USER=your-test-user
export NAVIDROME_PASSWORD=your-test-password
# 本地可写目录，避免使用容器默认的 /data；已被 Git 忽略。
export INDEX_DB_PATH=./data/search_index.db
.venv/bin/uvicorn app.proxy:app --host 127.0.0.1 --port 4534
```

生成器将五首一秒静音 MP3 放入 `./mock_music`，含中文、日文、英文 ID3：晴天、紅豆、Lemon、夜に駆ける、Love Story。输出目录可通过 `--output` 修改。

在客户端使用 `http://127.0.0.1:4534`。示例查询：`晴天` / `qingtian` / `qt`、`红豆` / `紅豆` / `hongdou` / `hd`、`米津玄师`、`霉霉`。首次索引同步异步执行，不阻塞启动；完整成功后拼音和别名生效。默认每轮结束后等待 300 秒再检查扫描标记，未变化时跳过同步；失败保留已提交批次，已有完整索引仍可查询。

```sh
.venv/bin/pytest -q
.venv/bin/ruff check app tests scripts
docker compose config --quiet
```

测试使用模拟 HTTP 上游，无需运行 Navidrome。覆盖简繁、常见日文汉字归一化、全拼 / 首字母、多音字归一化、外部别名 mtime 热加载、简繁 / 拼音双向扩词与版本后缀匹配、六个 Subsonic 路径的 GET / POST 与 JSON / XML、网页歌曲 / 歌手 / 专辑分类筛选、分页去重、认证隔离、空查询和缓冲失败回退。持久化测试覆盖数据库重开复用、版本不匹配自动重建及 WAL / SHM 清理、线程独立只读连接复用与关闭、来源隔离、WAL 批次可见性、失败 / 取消保留已提交批次、FTS5 完整性、短词前缀与中日韩窗口、特殊字符查询、排序及候选数限制。增量同步测试覆盖扫描未变化跳过、原生分页与令牌刷新、时间戳边界、失败 / 重启续传、检查点失效重读、Subsonic 回退、脏数据、周期 generation 清理、别名变化免重扫、检查点续传及双 FTS5 一致性。另覆盖大曲库歌手候选保留、各组回源分页上限、成对引号查询及空查询无并发占用、空环境变量默认值、安全失败日志和不受环境代理影响的容器存活探针。并发测试覆盖全局候选请求及响应读取上限、满载透传、取消与失败后的资源释放；健康检查测试验证不依赖上游、数据库故障时存活与透传仍可用、SQLite 查询不阻塞事件循环。音频测试验证 Range 相关头与首块数据在上游完成前到达下游。实际客户端兼容性还应使用自己的曲库与客户端验证。

## 搜索行为与边界

- 拦截 `/rest/search`、`/rest/search2`、`/rest/search3`，均支持带 / 不带 `.view`、GET 查询和 POST URL 编码表单。保留 `f=json` / `f=xml`、`u` / `t` / `s` / `p` 等所有认证参数。JSONP 透传。
- 兼容旧版 `searchResult/match`、`offset/count` 与新版 `searchResult2/3` 的 artist / album / song 分页。上游不支持的接口或错误响应保持原样，不替上游补造接口。
- 网页 `/api/song` 支持 `title` / `q` / `query`，`/api/artist` 和 `/api/album` 支持 `name` / `q` / `query`；均支持 JSON 编码 `filter` / `_filter` 中对应字段，保留其他筛选、排序与认证参数。三类接口分别使用歌曲标题、歌手名、专辑名候选，歌曲候选还可通过所属歌手与专辑的拼音和别名找到。
- Subsonic 全类型搜索直接采用命中的歌曲、歌手、专辑原名作为候选；精确匹配按类型分别读取有限候选，再按歌手、专辑、歌曲轮询分配名额，避免大量同首字母歌名挤掉精确命中的歌手 / 专辑。不将歌手 / 专辑展开成大量单曲名挤占查询词限额；仅网页 `/api/song` 按需展开为歌曲标题。
- 每个候选词从零查询上游，再按 ID 去重、应用原分页。Subsonic `search2` / `search3` 各组回源条数为 `min(MAX_SEARCH_RESULTS, 该组 Offset + Count)`，未指定 Count 时为 20，避免每个候选都拉取 5000 条；禁用分组（Offset 与 Count 均为 0）回源条数也为 0。网页歌曲默认按相关性排序，显式 `_sort` / `_order` 优先、相关性用于同值排序，并更新 `X-Total-Count`；中文排序采用 Python 字符串规则，可能与数据库略有差别。
- 默认每次最多 8 个查询词（含原查询，由 `MAX_QUERY_VARIANTS` 控制）、每类最多 5000 条合并结果；查询识别与本地解析统一去掉首尾成对双引号及外围空白（例如 `query="qt"` 按 `qt` 增强）。空查询、纯空白、剥离引号后为空（包括客户端全库同步常用的 `query=""`）、原始查询超过 256 字符或 POST 表单超过 64 KiB 时原样透传，不占增强并发名额、不调用解析器或 FTS5。POST 表单中的空查询优先于 URL 中的旧查询。单个 ASCII 英文字母不增强；将 `MAX_QUERY_VARIANTS=1` 可禁用查询扩展。每个搜索响应最多缓冲 16 MiB；原始响应超限时转为流式透传，候选响应超限或增强失败时返回原始结果。宽泛查询可能截断，总数是当前候选集合数量。
- 原始搜索回源与完整响应缓冲由 `REQUEST_TIMEOUT_SECONDS` 限时。已识别的搜索在响应头到达前遇到连接或协议错误时可重试一次，共用原始回源期限。成功解析调用者的原始响应后启动 `SEARCH_ENHANCEMENT_TIMEOUT_SECONDS`，超时返回原始响应。
- `MAX_CONCURRENT_SEARCHES` 默认 4，在启动本地查询解析前占用增强名额，同时约束活跃增强搜索数及全局候选上游请求数，候选响应读取期间也占用名额。SQLite 查询在线程中执行，避免阻塞事件循环。达到增强搜索上限后，新请求只透传原始搜索，不排队增强；普通请求与音频不占用这些名额。
- 拼音先统一简体再按词组生成全拼和首字母，避免「重慶、長安、音樂、銀行」在繁体输入下产生错误读音；简繁原文仍可互搜。
- 普通请求不经过搜索缓冲。过滤 HTTP hop-by-hop 头，保留认证、Cookie、重复响应头和音频字节；支持 HTTP，当前不支持 WebSocket。
- 索引持久化在 `INDEX_DB_PATH`，重启复用来源匹配的完整数据库，后台检查扫描状态并按需增量或全量对账；同步失败或取消时保留已提交批次和待重试进度。内置别名位于 [app/aliases.json](app/aliases.json)；部署时用 `CUSTOM_ALIASES_PATH` 扩充并热加载，无需修改应用或镜像。

## 配置

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `NAVIDROME_URL` | `http://127.0.0.1:14533` | 真正上游地址；Compose 中为 `http://navidrome:4533` |
| `NAVIDROME_USER` | 空 | 索引账号 |
| `NAVIDROME_PASSWORD` | 空 | 索引密码 |
| `INDEX_DB_PATH` | `/data/search_index.db` | SQLite FTS5 文件路径；持久化整个所在目录，本地开发可设为 `./data/search_index.db` |
| `INDEX_REFRESH_SECONDS` | `300` | 每轮结束后等待的秒数，再检查扫描状态与别名；未变化时跳过同步 |
| `SYNC_PAGE_SIZE` | `500` | 原生 API 每页条数，须为正整数；SQLite 每批最多提交 500 条 |
| `SYNC_PAGE_DELAY_MS` | `0` | 原生页间 / Subsonic 歌曲批次间延时，单位毫秒，须为非负整数 |
| `FULL_RECONCILE_HOURS` | `24` | 周期全量对账间隔，检测删除和遗漏变更，须为正有限数 |
| `NAVIDROME_DB_PATH` | 空 | 预留同机只读适配器路径；当前配置后告警并回退 HTTP，不打开 Navidrome 数据库 |
| `REQUEST_TIMEOUT_SECONDS` | `60` | 建连、原始搜索回源与缓冲的期限。普通流不设读取超时 |
| `MAX_QUERY_VARIANTS` | `8` | 每次搜索最大查询词数，包含原查询；设为 `1` 禁用扩展 |
| `MAX_SEARCH_RESULTS` | `5000` | 各类合并结果上限 |
| `MAX_CONCURRENT_SEARCHES` | `4` | 活跃增强搜索数及全局候选请求并发上限；满载时仅透传原始搜索 |
| `CUSTOM_ALIASES_PATH` | 空 | 外部别名 JSON 路径，查询时按 mtime 热重载，不触发重扫；容器内须挂载可读文件 |
| `AI_ALIAS_BASE_URL` | `https://api.deepseek.com/v1` | AI 服务基础地址，按协议追加路径 |
| `AI_ALIAS_API_KEY` | 空 | 私有 API Key；未配置时完全关闭 AI，不写入日志或缓存 |
| `AI_ALIAS_MODEL` | `deepseek-chat` | 模型名称，可替换为端点支持的模型 |
| `AI_ALIAS_WIRE_API` | `chat_completions` | `chat_completions` 或 `responses`；空白回退默认值 |
| `AI_ALIAS_EXTRA_HEADERS_JSON` | 空 | 可选私有头 JSON 对象，空白等同 `{}`；凭据不出现在 repr 或日志 |
| `AI_ALIAS_EXTRA_BODY_JSON` | 空 | 可选请求体 JSON 对象；保留字段不可覆盖，配置及字符串值隐藏 |
| `AI_ALIAS_TIMEOUT_SECONDS` | `2.5` | AI HTTP 请求总时限，须为正有限数 |
| `AI_ALIAS_MIN_LOCAL_HITS` | `3` | 短查询的歌曲和歌手实体命中门槛，0 表示阻止短查询触发 |
| `AI_WORK_MIN_TARGETS` | `8` | 已知作品低于此数量时向 AI 请求补全 |
| `WORK_FIRST_PAGE_SONGS` | `0` | 首批作品歌曲数量下限，0 遵循客户端，最高 150 |
| `AI_ALIAS_CACHE_PATH` | `/data/ai_alias_cache.db` | 独立持久化缓存，不能与元数据索引路径相同 |
| `PROXY_BIND` | `0.0.0.0` | Compose 的代理宿主机绑定地址；本机网关用 `127.0.0.1` |
| `NAVIDROME_HTTP_PORT` | `4533` | Compose 中 Navidrome 回环地址端口 |

应用读取环境变量时，未设置、空字符串或纯空白值均回退到表中默认值（例如 `INDEX_REFRESH_SECONDS=` 使用 300）；非空但无效的数值、URL 等配置仍会拒绝启动。有效密码中的首尾空格保持原样。Compose 自身的端口 / 绑定变量仍按 Compose 的插值规则处理。

代理沿用 Navidrome 登录系统；公网请使用 HTTPS。依赖版本范围记录于 `pyproject.toml`，Docker 构建先安装元数据声明的依赖，再复制应用源码以复用依赖层缓存，运行镜像只保留一份应用代码。容器以非 root 用户运行，Uvicorn 优雅关闭等待为 10 秒，Compose 的 `stop_grace_period` 为 15 秒，为退出和数据库连接清理留出时间；生产环境可按自身发布流程锁定依赖与镜像摘要。

## 目录与开发规范

```text
app/config.py             环境变量配置与校验
app/proxy.py              流式反代、搜索识别与结果合并
app/indexer.py            扫描检测、原生分页增量 / Subsonic 回退与检索词生成
app/index_db.py           SQLite FTS5 持久化、分批续传、generation 清理与候选检索
app/aliases.json          常见外文歌手 / 歌曲中文别名
app/work_aliases.json     作品名 / 热梗到代表曲的单向规则
app/query_aliases.py      双向别名与单向作品规则的查询期热重载
app/search_text.py        共享简繁 / 拼音 / 首字母归一化
app/ai_aliases.py         OpenAI 兼容长尾联想与独立 SQLite 缓存
deploy/                   Nginx / Caddy 按路径分流模板
scripts/gen_mock_music.py 五首带 ID3 的静音 MP3 生成器
tests/                    索引、代理与音频测试
Dockerfile                非 root 代理镜像
docker-compose.yml        两种模式共用的服务示例
docker-compose.dev.yml    本机 14533 端口的测试 Navidrome
```

在 `feat/*` 分支开发，提交前运行测试；常规推送遵守 [CLAUDE.md](CLAUDE.md)。`CLAUDE.md` / `AGENTS.md` 均链接到 `SPEC.md`，规范修改保持一致。不提交环境密码、生成音频、虚拟环境和 Navidrome 数据。


### 搜索增强预算与 AI 费用保护

付费 AI 仅在调用者的原始回源响应验证成功后运行；Subsonic 同时校验响应体
`status="ok"`。同查询的 AI 请求共享在途任务；不同查询受独立并发上限与进程级
滑动时间窗口预算约束，缓存命中不消耗提供商请求预算。网络、HTTP 和解析故障
仅触发内存态短暂退避，不写七天负缓存。

| 环境变量 | 默认值 | 含义 |
|---|---|---|
| `SEARCH_ENHANCEMENT_TIMEOUT_SECONDS` | `5` | 成功解析原始响应后，搜索增强阶段的总期限，单位秒 |
| `LOCAL_QUERY_TIMEOUT_SECONDS` | `1` | 单次只读本地查询期限，单位秒；不作用于同步写入 |
| `AI_ALIAS_TIMEOUT_SECONDS` | `2.5` | AI 总期限，包含本地判断、缓存、HTTP 和候选校验 |
| `AI_ALIAS_MAX_CONCURRENT` | `2` | AI 在途任务上限，包含仍在结束中的线程工作 |
| `AI_ALIAS_REQUEST_BUDGET` | `30` | 每个预算窗口最多发出的提供商请求数 |
| `AI_ALIAS_BUDGET_WINDOW_SECONDS` | `60` | 提供商请求预算的滑动窗口，单位秒 |
| `AI_ALIAS_FAILURE_BACKOFF_SECONDS` | `15` | 提供商故障后的内存退避时间，单位秒 |

增强超时或失败时返回已取得的原始响应；若原始回源在总期限内尚未完整返回，
则返回 502。客户端取消或已收到回退响应时，正在运行的线程仍占用对应并发额度，
直至实际退出。音频与普通透传请求不使用增强期限。

慢模型的 AI 总期限可以高于搜索总期限：当前请求到达搜索预算后返回原响应，
已有 AI single-flight 任务仍可在自身预算内完成真实曲库验证并写入独立缓存，
供后续查询使用；该任务始终占用 AI 并发名额，服务退出时取消。
这不意味着首次搜索会等到 AI 返回。若提供商常需数十秒，优先选更快的模型或补充静态规则；
仅提高 `AI_ALIAS_TIMEOUT_SECONDS` 不会扩大搜索总预算，也无法保证首次命中。

AI 缓存只在首次实际访问时初始化一次表结构并开启 WAL，保持独立文件。
未就绪或验证故障不会写负缓存；确定无命中仍缓存七天；永久正缓存逐次重新校验，
全部失效后在预算允许时重新发现。AI 关闭时不初始化缓存。持久化缓存目录须包含
WAL/SHM 文件。查询期短缓存仅保存本地候选名，使用别名文件快照与 SQLite
`data_version` 失效，不保存调用者的回源曲目结果。

应用启动时为已有日志输出 handler 安装最终输出脱敏格式器，覆盖查询凭据、
敏感头和异常链，统一替换为 `[REDACTED]`，并默认关闭 HTTPX/HTTPCore 的
INFO/DEBUG 输出。若外部代码在启动后替换日志 handler，应重新调用
`install_log_redaction()`；网关日志仍需由网关独立配置脱敏。
