# Navidrome 中文搜索增强代理 (Navidrome--search)

## 1. 项目目标
用 Python (FastAPI + httpx) 编写一个轻量级透明反向代理，部署在 Navidrome 前方，实现不修改原音乐文件、全客户端通用的中文搜索增强（简繁互搜、拼音/首字母搜索、常见外文歌手/歌名中文别名映射）。

## 2. 目录与模块分工
- `app/proxy.py` (Claude Code 负责): FastAPI 入口与透明反向代理，流式透传所有普通请求（含音频流、封面、Header），拦截 `/rest/search3`、`/rest/search2` 和 `/api/song` 调用索引器改写查询词。
- `app/indexer.py` (Codex 负责): 定时调用 Subsonic API 拉取曲库元数据，使用 `zhconv` + `pypinyin` + 本地 JSON 别名表构建轻量索引，提供 `resolve_query(raw_query: str) -> list[str]` 函数。
- `docker-compose.dev.yml` & `scripts/gen_mock_music.py`: 本地测试用 Navidrome 容器（端口 14533）及假 MP3 生成脚本。
- `tests/`: 单元测试与接口测试。

## 3. 协作与 Git 规范
- 禁止直接向 `main` 分支推送代码，所有开发在各自的 `feat/*` 分支完成。
- 提交前必须确保本地测试通过，commit 信息简洁清晰。
