# Navidrome 中文搜索增强代理 (Navidrome--search)

## 项目目标

Python 3.11+、FastAPI、httpx 实现轻量透明反向代理，部署于 Navidrome 前，不修改原音乐文件，为所有使用搜索 API 的客户端提供中文简繁互搜、拼音 / 首字母和常见外文中文别名搜索。

## 架构

- 普通请求通过 httpx 流式转发请求和响应，保留 Range、认证、Cookie、重复响应头、音频与封面；过滤 HTTP hop-by-hop 头。仅 HTTP，不支持 WebSocket。
- 同一程序支持全流量透明反代和 Nginx / Caddy 搜索路径分流；`NAVIDROME_URL` 始终指向真正的 Navidrome。
- 拦截 `/rest/search`、`/rest/search2`、`/rest/search3` 及 `.view`，支持 GET、POST 表单、XML / JSON；网页端拦截 `/api/song`、`/api/artist`、`/api/album`，按实体选择候选，Nginx / Caddy 模板同步分流。
- 兼容旧版 `searchResult/match`、`offset/count` 与新版搜索各类结果分页；保留调用者的格式参数与认证参数。
- `SearchIndexer.resolve_query(raw_query, *, kind=None) -> list[str]` 同步返回原查询与有限个真实元数据候选，支持按歌曲、歌手、专辑分类；`kind=None` 直接收集命中的歌曲、歌手、专辑原名，仅网页 `kind="songs"` 按需将歌手 / 专辑展开为单曲名，避免大曲库歌手原名被挤出候选。模块级 `resolve_query(raw_query)` 由 `set_default_indexer` 绑定运行实例。ASGI 在线程中执行同步查询，避免 SQLite 阻塞事件循环。
- 每次增强查询仍使用调用者凭据访问上游。Subsonic `search2` / `search3` 每组扩词回源请求 `min(max_search_results, group_offset + group_count)` 条，从零开始，未指定 Count 默认为 20。按 ID 合并、去重并应用原分页，增强失败返回原始结果；本地索引不直接向调用者返回曲目记录。
- 后台以独立索引账号遍历 Subsonic `getArtists` / `getArtist` / `getAlbum`，用 zhconv、pypinyin、JSON 别名生成检索词，保存在 SQLite FTS5 数据库，不再常驻全库歌曲列表或 Python 倒排索引。支持简繁、常见日文汉字归一化、全拼和首字母；拼音先统一简体再按词组生成。
- `INDEX_DB_PATH` 默认 `/data/search_index.db`，须为可写的持久化文件路径；Compose 挂载独立的 `search-index-data:/data` 卷，镜像以 UID / GID `10001:10001` 运行。WAL 要求持久化整个目录，包括 `-wal` / `-shm` 文件；每份数据库仅由一个代理进程维护。
- 每次完整同步使用一个 WAL 事务，最多每 500 首在线程中批量写入；歌曲按上游 ID 去重，歌手 / 专辑按遍历到的有效实体 ID 统计。元数据、检索词、统计和 UTC 同步时间一起提交，失败或取消全部回滚，读请求在刷新期间使用上一版完整索引。`CUSTOM_ALIASES_PATH` 每次刷新重新读取，与内置别名合并后随本次索引原子提交。
- 启动仅初始化或打开数据库，不遍历已有曲库、不请求上游；同上游 URL、同索引账号的完整数据库可立即复用，来源以 SHA-256 指纹绑定，不保存密码或认证令牌。后台首次刷新异步执行；无索引凭据时不自动同步，仍可读取来源匹配的已有索引。数据库不可用时存活和搜索透传不受影响，后续访问或刷新会重试。
- SQLite 连接超时为 15 秒，设置 `busy_timeout=15000` 和每连接 8 MiB 页缓存；读路径通过 `threading.local()` 复用独立的只读连接（`mode=ro`、`query_only=ON`），读事务结束即释放快照，关闭 / 重建数据库时等待在途读取完成并回收全部缓存连接。结构版本为 2；可读取但版本不匹配的旧库记录警告后删除索引文件及 `-wal` / `-shm` 并自动重建空库，等待后台同步恢复增强。无法打开的损坏库保留，不阻断代理存活或透传。
- 查询先做 B-tree 精确匹配，再做 FTS5 trigram 子串检索并按 BM25 排序；1–2 字符使用 `detail=column` 的编码短词 FTS5 索引，不退回全表 `LIKE` 扫描。短词索引跳过单个 ASCII 字符，拉丁 / 拼音片段仅保留开头 2 字符前缀，中日韩等非拉丁片段保留 1–2 字符滑动窗口；精确匹配不受影响，3 字符及以上保留子串检索。默认 `MAX_QUERY_VARIANTS=8`，包含原查询；单个 ASCII 英文字母不增强。
- 搜索识别与查询解析统一剥离首尾成对双引号及外围空白；空查询、剥离后为空白（如客户端全库同步的 `query=""`）、超过 256 字符的原查询或超过 64 KiB 的 POST 表单原样透传，不占增强并发名额、不查 FTS5；每个搜索响应最多缓冲 16 MiB，各类合并结果默认最多 5000 条。`MAX_CONCURRENT_SEARCHES` 默认 4，先限制活跃查询解析 / 增强搜索，再限制全局候选请求及响应读取；满载时只透传原始搜索。其余边界见 README。
- `/healthz` 提供不依赖上游或索引就绪的 GET / HEAD 存活检查，镜像用它执行 `HEALTHCHECK`。`GET /readyz` 及 `/readyz/` 仅查询本地状态，返回 `ready`、实体计数、`last_sync` 和 `sync_status`；有来源匹配的完整索引时为 200，否则为 503。刷新中或刷新失败仍可使用旧索引。Nginx / Caddy 默认公网规则仅分流 `/healthz`；`/readyz` 仅供本机或内网探针直接调用代理，避免暴露曲库规模。

- 应用环境变量未设置、为空字符串或纯空白时回退到默认值，非空无效配置仍校验报错，有效凭据中的空格保留。索引 HTTP 客户端使用 `trust_env=False`；失败日志保留安全的 `IndexerError` 原因或 HTTP 状态码，其他异常仅记录类型，严禁记录密码、Token 或含凭据的 URL，不记录上游自由文本错误。
- Docker 先安装依赖再复制应用源码以复用缓存，镜像不保留重复应用副本；`HEALTHCHECK` 使用禁用代理的 urllib opener。Uvicorn 设置 `--timeout-graceful-shutdown 10`，Compose 为代理设置 `stop_grace_period: 15s`。

## 目录分工

- `app/proxy.py`：FastAPI lifespan、透明反代、搜索拦截和结果合并。
- `app/config.py`：环境变量配置与校验。
- `app/indexer.py`：Subsonic 元数据同步、简繁 / 拼音 / 别名检索词生成及刷新生命周期。
- `app/index_db.py`：SQLite FTS5 持久化、WAL 原子刷新、来源隔离与有界候选检索。
- `app/aliases.json`：常见日欧美歌手及歌名的中文别名。
- `docker-compose.dev.yml`：Navidrome 测试服务，仅绑定 `127.0.0.1:14533`。
- `scripts/gen_mock_music.py`：用 lameenc 与 mutagen 生成五首一秒静音 MP3，包含中日英文 ID3。
- `tests/`：索引、代理和音频生成测试；`test_persistent_index.py` 覆盖数据库复用、来源隔离、WAL 读取一致性、失败 / 取消回滚、FTS5 和就绪探针。
- `Dockerfile` / `docker-compose.yml`：非 root 代理镜像和服主部署示例。
- `deploy/nginx.conf.example` / `deploy/Caddyfile.example`：仅搜索走代理、其他请求直连 Navidrome 的分流配置。

## 运行

```sh
python3 -m venv .venv
.venv/bin/pip install -e '.[dev]'
.venv/bin/python scripts/gen_mock_music.py
docker compose -f docker-compose.dev.yml up -d
# 浏览器访问 http://127.0.0.1:14533 创建测试账号
NAVIDROME_URL=http://127.0.0.1:14533 NAVIDROME_USER=test NAVIDROME_PASSWORD=your-password \
  INDEX_DB_PATH=./data/search_index.db \
  .venv/bin/uvicorn app.proxy:app --host 127.0.0.1 --port 4534
.venv/bin/pytest -q
.venv/bin/ruff check app tests scripts
docker compose config --quiet
```

容器部署：复制 `.env.example` 为 `.env`，执行 `docker compose up -d --build`，在代理 `:4534` 创建账号后设置索引凭据并重建代理容器。完整配置、边界与操作步骤见 README。

## 协作与 Git 规范

- 禁止直接向 `main` 分支推送代码，所有开发在 `feat/*` 分支完成。
- 提交前必须确保本地测试通过，commit 信息简洁清晰。
- 不提交 `.env`、真实密码、生成的音乐、虚拟环境或 Navidrome 数据。
- `CLAUDE.md` 和 `AGENTS.md` 均链接到本文件，修改规范时编辑本文件以保持一致。
