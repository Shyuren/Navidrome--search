# Navidrome 中文搜索增强代理 (Navidrome--search)

## 项目目标

Python 3.11+、FastAPI、httpx 实现轻量透明反向代理，部署于 Navidrome 前，不修改原音乐文件，为所有使用搜索 API 的客户端提供中文简繁互搜、拼音 / 首字母和常见外文中文别名搜索。

## 架构

- 普通请求通过 httpx 流式转发请求和响应，保留 Range、认证、Cookie、重复响应头、音频与封面；过滤 HTTP hop-by-hop 头。仅 HTTP，不支持 WebSocket。
- 同一程序支持全流量透明反代和 Nginx / Caddy 搜索路径分流；`NAVIDROME_URL` 始终指向真正的 Navidrome。
- 拦截 `/rest/search`、`/rest/search2`、`/rest/search3` 及 `.view`，支持 GET、POST 表单、XML / JSON；网页端拦截 `/api/song`、`/api/artist`、`/api/album`，按实体选择候选，Nginx / Caddy 模板同步分流。
- 兼容旧版 `searchResult/match`、`offset/count` 与新版搜索各类结果分页；保留调用者的格式参数与认证参数。
- `SearchIndexer.resolve_query(raw_query) -> list[str]` 同步返回原查询与候选元数据词。模块级同名函数由 `set_default_indexer` 绑定运行实例。
- 每次增强查询仍使用调用者凭据访问上游。按 ID 合并、去重并应用原分页，增强失败返回原始结果。
- 后台以独立索引账号使用 Subsonic API 获取曲库，以 zhconv、pypinyin、JSON 别名构建内存索引。拼音先统一简体再按词组生成；`CUSTOM_ALIASES_PATH` 外部别名在每次刷新时与内置别名合并，完整刷新后一起原子替换，失败保留旧索引。
- 空查询直接透传；查询词、搜索结果及缓冲大小有限制。`MAX_CONCURRENT_SEARCHES` 限制活跃增强搜索和全局候选请求数，满载时只透传原始搜索；见 README 中搜索边界。索引首次刷新异步进行，不阻塞代理启动。
- `/healthz` 提供不依赖上游或索引就绪的 GET / HEAD 存活检查，镜像和网关模板同步支持。

## 目录分工

- `app/proxy.py`：FastAPI lifespan、透明反代、搜索拦截和结果合并。
- `app/config.py`：环境变量配置与校验。
- `app/indexer.py`：Subsonic 元数据同步、简繁 / 拼音 / 别名索引。
- `app/aliases.json`：常见日欧美歌手及歌名的中文别名。
- `docker-compose.dev.yml`：Navidrome 测试服务，仅绑定 `127.0.0.1:14533`。
- `scripts/gen_mock_music.py`：用 lameenc 与 mutagen 生成五首一秒静音 MP3，包含中日英文 ID3。
- `tests/`：索引、代理和音频生成测试。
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
  .venv/bin/uvicorn app.proxy:app --host 127.0.0.1 --port 4534
.venv/bin/pytest -q
.venv/bin/ruff check app tests scripts
```

容器部署：复制 `.env.example` 为 `.env`，执行 `docker compose up -d --build`，在代理 `:4534` 创建账号后设置索引凭据并重建代理容器。完整配置、边界与操作步骤见 README。

## 协作与 Git 规范

- 禁止直接向 `main` 分支推送代码，所有开发在 `feat/*` 分支完成。
- 提交前必须确保本地测试通过，commit 信息简洁清晰。
- 不提交 `.env`、真实密码、生成的音乐、虚拟环境或 Navidrome 数据。
- `CLAUDE.md` 和 `AGENTS.md` 均链接到本文件，修改规范时编辑本文件以保持一致。
