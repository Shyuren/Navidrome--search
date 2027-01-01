<div align="center">

# Sonara

**面向 Navidrome 与 OpenSubsonic 的轻量级多语言搜索增强与专辑合并代理。**

[![Release](https://img.shields.io/github/v/release/Shyuren/sonara?style=flat-square&color=0f172a)](https://github.com/Shyuren/sonara/releases)
[![Rust](https://img.shields.io/badge/Rust-1.90%2B-ea580c?style=flat-square&logo=rust&logoColor=white)](https://www.rust-lang.org/)
[![Runtime](https://img.shields.io/badge/Runtime-单二进制%20%C2%B7%20零%20Python%20依赖-15803d?style=flat-square)](#方式二linux-单二进制--systemd)
[![Protocol](https://img.shields.io/badge/Protocol-OpenSubsonic%20%26%20Navidrome-1d4ed8?style=flat-square)](#架构说明)

[English](./README.md) · **简体中文**

[核心特性](#核心特性) · [架构说明](#架构说明) · [快速开始](#快速开始) · [专辑合并与分页](#专辑合并与分页) · [进阶配置](#进阶配置)

</div>

---

## 简介

**Sonara** 部署在音乐客户端与现有 Navidrome 服务之间，为曲库提供开箱即用的多语言搜索增强（简体/繁体中文、拼音、日文别名、动漫与影视作品名反查）与精准的拆散专辑合并能力。

整个接入过程对原有曲库零侵入——不改动音频文件、标签或 Navidrome 数据库；Symfonium、音流、Feishin、Amperfy 等客户端无需更改服务器地址、账号、歌单或播放习惯。

## 核心特性

- **贴合直觉的多语言检索**
  支持简繁互通、全拼/首字母拼音、日文罗马音与假名别名匹配；导入可选的作品知识库后，即使不记得曲名，仅凭动漫、游戏或影视作品名也能直接找到对应主题曲与原声。
- **精准合并拆散专辑与多碟套装**
  自动将因标签不统一、多碟命名差异或同目录错标而拆散的专辑归并为一张完整卡片，按碟号与曲序重新排列，同时保持所有原始专辑 ID 完全可用。
- **单二进制运行，极低资源开销**
  采用纯 Rust 构建，运行时无 Python 或 OpenSSL 依赖。在 **45.8 万首曲目**的真实曲库环境中，稳态内存占用约 **250 MiB**（实际开销随曲库规模变化）。
- **零侵入接入，随时一键回退**
  用户认证、权限控制、封面、播放流与收藏歌单均由 Navidrome 原样负责；只需修改反向代理中的一行上游地址即可切换启用或随时回退。

### 接入前后体验对比

| 常见场景 | 原生 Navidrome | 接入 Sonara 后 |
| --- | --- | --- |
| 拼音搜中文（如 `zhoujielun`） | 通常无法命中 `周杰倫` / `周杰伦` | 同时命中简体与繁体曲目及艺人 |
| 简繁混搜 | 依赖文件原始字形，易漏结果 | 简繁自动互通召回 |
| 仅记得动漫 / 影视作品名 | 仅匹配曲目字面标签 | 结合作品知识库直接定位主题曲与原声 |
| 专辑拆散与多碟套装 | 一张专辑拆成十余张甚至数十张零散卡片 | 精准归并为单张完整专辑，碟号曲序完整 |

## 架构说明

```mermaid
flowchart LR
    C["音乐客户端<br/>(OpenSubsonic / 网页端)"] -->|HTTPS| P["反向代理<br/>(Caddy / Nginx)"]
    P -->|127.0.0.1:4534| S["Sonara<br/>搜索与专辑合并索引"]
    S -->|"搜索 / 专辑列表<br/>(增强召回与合并)"| P
    S -->|"登录 / 播放 / 封面 / 写入接口<br/>(原样透明透传)"| N["Navidrome<br/>(:4533)"]
    N -.->|"后台增量同步<br/>(Native API 或只读 DB)"| S
```

Sonara 在本地维护轻量级增量索引：客户端的搜索与专辑列表请求经索引增强后返回，其余登录、流媒体播放、收藏、歌单及管理操作均透明透传至 Navidrome。

## 快速开始

### 方式一：Docker Compose（推荐）

前置条件：已安装 Docker Compose，且现有 Navidrome 服务正常运行。以下命令均在仓库根目录执行。

#### 1. 配置环境变量

```sh
cp .env.example .env
chmod 600 .env
```

编辑 `.env`（完整说明见 [`.env.example`](./.env.example)），填写以下必填项：

| 配置项 | 说明 |
| --- | --- |
| `NAVIDROME_URL` | 容器内可直接访问的 Navidrome 上游地址（同一 Docker 网络可填服务名；若宿主机可访问则填 `http://host.docker.internal:4533`）。 |
| `NAVIDROME_SYNC_USER` / `NAVIDROME_SYNC_PASS` | 用于曲库同步的专用非管理员账号，仅授予需要建立索引的曲库只读权限即可。 |
| `SONARA_SERVER_VERSION` | 标准 Navidrome 登录后的 Subsonic `ping` 响应中的 `serverVersion` 精确值（注意区分协议字段 `version`）。 |

在 [`docker-compose.yml`](./docker-compose.yml) 的 `services.sonara.environment` 下补充这一行（与 `NAVIDROME_URL` 对齐）：

```yaml
SONARA_SERVER_VERSION: "${SONARA_SERVER_VERSION:-}"
```

> [!IMPORTANT]
> Docker Compose 仅会向容器注入 `environment` 中显式声明的变量。若未传递 `SONARA_SERVER_VERSION` 或版本不匹配，Subsonic 搜索请求可能会回退至 Navidrome 默认搜索。

#### 2. 构建并启动服务

```sh
docker compose up -d --build
curl -fsS http://127.0.0.1:4534/readyz
```

> [!TIP]
> 大型曲库的首次全量索引通常需要数分钟。可通过 `docker compose logs -f sonara` 观察同步进度；在 `/readyz` 返回 HTTP `200` 之前保持现有反向代理不变，不影响正常听歌。

#### 3. 切换反向代理上游

参照下方[反向代理配置](#反向代理配置)，将现有 HTTPS 站点的反向代理上游改为 `127.0.0.1:4534` 并重载即可生效，客户端无需任何修改。

---

### 方式二：Linux 单二进制 + systemd

需要安装 **Rust 1.90.0**。若为已有环境升级，请保留现有 `/etc/sonara/sonara.env`，跳过复制示例配置的一行。

```sh
(cd rust && cargo +1.90.0 build --release --locked --bin sonara)
sudo install -m 0755 rust/target/release/sonara /usr/local/bin/sonara
sudo install -d -m 0755 /etc/sonara
sudo install -m 0600 deploy/systemd/sonara.env.example /etc/sonara/sonara.env
sudo install -m 0644 deploy/systemd/sonara.service /etc/systemd/system/sonara.service
sudoedit /etc/sonara/sonara.env
```

按上方说明填写连接参数（同机部署时 `NAVIDROME_URL` 通常为 `http://127.0.0.1:4533`），随后启用并启动服务：

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now sonara
curl -fsS http://127.0.0.1:4534/readyz
```

可通过 `journalctl -u sonara -f` 查看首次索引状态，待 `/readyz` 返回 `200` 后切换反向代理。

## 反向代理配置

保留原有域名与 HTTPS 证书，仅将上游指向 `127.0.0.1:4534`：

- **Caddy**：参考 [`deploy/Caddyfile.example`](./deploy/Caddyfile.example)，将示例域名替换为实际域名。
- **Nginx**：将 [`deploy/nginx.conf.example`](./deploy/nginx.conf.example) 中的路由规则加入现有 HTTPS `server` 块。

> [!IMPORTANT]
> - `NAVIDROME_URL` 必须始终指向 Navidrome 直连地址，切勿填写对外代理域名，以免形成请求回环。
> - `4534` 端口应仅监听本机 `127.0.0.1`，不直接暴露公网。
> - 请保留模板中对公网 `/statusz` 与 `/metrics` 返回 HTTP `404` 的安全规则。

## 专辑合并与分页

Sonara 采用“精准优先、严防误合”的多层护栏策略，在清理碎片专辑的同时保护不同艺人及独立发行版本：

- **同名专辑与多碟套装归并**：自动聚合被拆散的同名专辑与多碟套装，完整保留碟号与曲序，并内置 MusicBrainz ID 隔离及泛用专辑名保护（如不同艺人的 `Greatest Hits` 绝不误合）。
- **独立发行叶目录归并（Native API 同步模式）**：通过 Navidrome Native API（`/api/song`）同步时，Sonara 基于真实相对目录路径，将同一独立发行文件夹内标签专辑名不一致的曲目（如 DJ Mix 或错标单曲）重新聚合为完整专辑；曲库根目录、艺人根目录、泛名目录及杂烩单曲目录均严格排除。本机 SQLite 同步模式保留同名与多碟归并，不启用目录路径合并。
- **版本边界保护**：标题末尾独立的 `(Explicit)` / `[Explicit]` 标记在同发行且曲目互补时可安全合并，而独立的 Clean 与 Explicit 发行版仍保持分离。
- **稳定分页与全量 ID 兼容**：在有序 `getAlbumList2` 列表中，合并后的专辑仅占一格；Sonara 会自动向后补页以填满请求数量，并按折叠后的可见列表计算分页偏移，翻页无重复条目。通过任意一张原始卡片 ID 均可直接打开合并后的完整专辑。

## 进阶配置

<details>
<summary><strong>本机只读 SQLite 数据库直读（同机部署免同步账号）</strong></summary>

当 Sonara 与 Navidrome 部署在同一台主机上时，可直接以只读模式读取 Navidrome 数据库，无需单独创建同步账号：

1. 将 `NAVIDROME_DB_DIR` 设为同时包含 `navidrome.db`、`navidrome.db-wal` 和 `navidrome.db-shm` 的目录。
2. 在 [`docker-compose.yml`](./docker-compose.yml) 中取消只读挂载与 `SONARA_DB_PATH` 两行注释，并确保容器 UID `10001` 对这三个文件具备读取权限。
3. 单二进制部署时，将 `SONARA_DB_PATH` 指向 `navidrome.db`，并为服务运行账号授予目录及 WAL/SHM 文件的读取权限。
4. 登录、封面与流媒体透传仍需保留 `NAVIDROME_URL`。

</details>

<details>
<summary><strong>导入作品知识库（按动漫 / 影视名搜歌）</strong></summary>

若希望通过动漫、游戏或影视作品名直接检索关联歌曲：

1. 从发布方获取作品知识库压缩包与 SHA-256 校验值，执行导入脚本：

   ```sh
   export WORK_KB_SHA256="<预期 SHA-256>"
   ./scripts/import-work-kb.sh ./work-kb-v3.tar.gz "$WORK_KB_SHA256" ./work-kb
   ```

2. 在 [`docker-compose.yml`](./docker-compose.yml) 中取消 `/work-kb:ro` 挂载与 `SONARA_WORK_KB_DIR` 的注释。
3. 若需将本地曲库与作品知识库建立匹配，请在 `.env` 中配置 `SONARA_REBIND_DIR=/data/rebind`，启动 Sonara 并待 `/readyz` 就绪后运行离线匹配工具（单次最多处理 256 首，可重复执行直至完成）：

   ```sh
   docker compose --profile rebind run --rm sonara-rebind
   ```

   Sonara 会在后台自动校验并热加载匹配结果。

</details>

<details>
<summary><strong>常用环境变量速查</strong></summary>

完整配置请参考 [`.env.example`](./.env.example)。使用 Docker Compose 时，新增变量均需在 `services.sonara.environment` 中显式声明。

| 变量名 | 默认值 | 用途 |
| --- | --- | --- |
| `SONARA_LISTEN_ADDR` | `127.0.0.1:4534` | 服务监听地址与端口 |
| `SONARA_POLL_SECONDS` | `300` | 增量同步轮询周期（秒） |
| `SONARA_STATE_DIR` | `./sonara-state` | 本地索引与状态存储目录 |
| `SONARA_LIBRARY_IDS` | *(全部可见曲库)* | 仅对指定的 Navidrome 曲库 ID 建索引 |
| `SONARA_CUSTOM_ALIASES_PATH` | *(未启用)* | 可选自定义别名词典 JSON 路径 |
| `SONARA_LOG_LEVEL` | `info` | 日志级别（`error` / `warn` / `info` / `debug`） |
| `SONARA_SEARCH_LOG_PATH` | *(未启用)* | 可选脱敏搜索查询 JSONL 路径；空白值不启动写入线程、不创建文件 |
| `SONARA_SEARCH_LOG_MAX_BYTES` | `5242880` | 滚动阈值（字节），最低 `65536`；仅保留一份 `.1` 备份 |

搜索日志覆盖 `search`、`search2`、`search3`（GET/POST 与 `.view`），跳过空查询及双引号包裹的空查询。仅记录时间、端点、脱敏用户名/客户端/查询、HTTP 状态、增强标记、结果数量和耗时；不记录凭据、请求头、URL 或客户端地址。用户名/客户端最多 64 字符，查询最多 256 字符，并移除控制字符。容量 512 的有界通道满载时丢弃记录，正在处理和排队的响应副本总量不超过 32 MiB；解析和磁盘写入由独立线程执行。压缩、格式错误、不完整或超过 4 MiB 的响应计数为零，响应内容不变。磁盘错误会关闭当前进程的日志写入，修复路径后需重启。文件权限遵循进程 umask，每行写后 flush，优雅停机时在停机超时内排空队列。滚动备份在完整文件名后追加 `.1`，总占用约为两倍阈值加每文件一行。Compose 部署须显式传入这两个变量并挂载可写日志目录。

</details>

<details>
<summary><strong>从 2.x 平滑升级</strong></summary>

1. 保留现有 2.x 配置文件与状态目录，确保随时可一键回退。
2. 将 `SONARA_STATE_DIR` 指向全新的空目录，沿用原有的上游地址、同步凭据与自定义别名文件。
3. 启动 Sonara 3.x，待 `http://127.0.0.1:4534/readyz` 返回 `200` 后再切换反向代理上游。

</details>
