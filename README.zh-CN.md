[English](./README.md) | 简体中文

# Sonara 3.4.0

Sonara 是放在音乐客户端和 Navidrome 之间的超轻量搜索增强代理。搜中文歌时，拼音、简体、繁体都能用，日文别名和动漫名也能帮你找歌，同一张专辑散落在好几张卡片里的曲目还能重新排到一起。已有 Navidrome 和反向代理的话，花大约 3 分钟就能配好，客户端地址和账号都不用改。

- **想得起什么就搜什么。** 输入 `zhoujielun` 就能找周杰倫。导入作品资料并匹配歌曲后，只记得动画名也能找主题曲。
- **整张专辑一起听。** 自动归并拆散的专辑和多碟套装，按碟号、曲序排好。
- **一个文件就能跑，内存占用小。** 服务端无需 Python。在一个有 45.8 万首歌的曲库里，启动后稳定占用约 241 MiB 内存，实际用量随曲库而变。
- **保留原来的曲库。** 登录、权限和播放仍由 Navidrome 负责。Sonara 不改音频、标签或数据库。

## Docker Compose 三步上手

先启动 Navidrome，装好 Docker Compose。以下命令都从仓库根目录开始执行。构建镜像和首次整理曲库需要额外时间。

### 1. 连上 Navidrome

```sh
cp .env.example .env
chmod 600 .env
```

打开 `.env`，参照[配置样例](./.env.example)填写以下几项。

| 配置项 | 填什么 |
| --- | --- |
| `NAVIDROME_URL` | 容器能直接访问的 Navidrome 地址。同一 Docker 网络可以用服务名。如果 Navidrome 在宿主机上，并且允许容器连接，可填 `http://host.docker.internal:4533`。 |
| `NAVIDROME_SYNC_USER`、`NAVIDROME_SYNC_PASS` | 用来读取曲库的普通账号和密码。只开放需要同步的曲库，无需管理员权限。 |
| `SONARA_SERVER_VERSION` | 使用标准版 Navidrome 时，查看 Subsonic 客户端登录后收到的 `ping` 响应。填 `serverVersion`（服务器版本），别填 `version`（协议版本）。 |

在 [docker-compose.yml](./docker-compose.yml) 的 `services.sonara.environment` 下加上这一行，与 `NAVIDROME_URL` 对齐。

```yaml
SONARA_SERVER_VERSION: "${SONARA_SERVER_VERSION:-}"
```

Compose 只把列出来的配置传给容器。如果版本没填或对不上，Subsonic 客户端可能仍然使用 Navidrome 原来的搜索。

### 2. 启动 Sonara

```sh
docker compose up -d --build
curl -fsS http://127.0.0.1:4534/readyz
```

首次同步可能需要几分钟。用 `docker compose logs -f sonara` 看进度，稍后再运行上面的 `curl` 命令。等它成功后再切换，期间可以照常听歌。

### 3. 让原来的网址走 Sonara

按下方的[反向代理配置](#反向代理配置)调整站点。打开平时听歌的客户端，搜一位熟悉的歌手就能体验。想切回去时，把反向代理重新指向 Navidrome 即可。

## Linux 单二进制安装

如果习惯用 systemd 管理服务，装好 Rust 1.90.0 后，在仓库根目录运行以下命令。升级时保留原配置，跳过安装 `sonara.env.example` 的那一行。

```sh
(cd rust && cargo +1.90.0 build --release --locked --bin sonara)
sudo install -m 0755 rust/target/release/sonara /usr/local/bin/sonara
sudo install -d -m 0755 /etc/sonara
sudo install -m 0600 deploy/systemd/sonara.env.example /etc/sonara/sonara.env
sudo install -m 0644 deploy/systemd/sonara.service /etc/systemd/system/sonara.service
sudoedit /etc/sonara/sonara.env
```

按第一步填写相同的配置。如果两个服务在同一台机器上，Navidrome 地址通常填 `http://127.0.0.1:4533`。保存后启动服务。

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now sonara
curl -fsS http://127.0.0.1:4534/readyz
```

首次同步还没完成时，可以用 `journalctl -u sonara -f` 看进度。等最后一条命令成功后再切换反向代理。

## 反向代理配置

保留原来的 HTTPS 网址。用 Caddy 的话，把 [Caddy 站点样例](./deploy/Caddyfile.example)里的域名换成自己的。用 Nginx 的话，把 [Nginx 样例](./deploy/nginx.conf.example)里的规则放进现有 HTTPS 站点。两份样例都转发到 `127.0.0.1:4534`。检查配置无误后，重新加载反向代理。

`NAVIDROME_URL` 要一直指向 Navidrome 的直连地址，填成对外网址会让请求绕回 Sonara。保留样例中让公网访问 `/statusz` 和 `/metrics` 返回 404 的规则。更新已有站点时，也请保留原有的访问限制和请求头过滤规则。4534 端口只对本机开放。

## 哪些专辑会合在一起

歌曲放在同一个专辑文件夹里，发行信息也能对上时，即使专辑名写法不同，Sonara 也能把它们归到一起。只有使用 Native API 同步时，Sonara 才会根据 Navidrome `/api/song` 返回的路径，按歌曲所在的最后一级文件夹归并专辑。本机 SQLite 同步只保留同名专辑和多碟套装归并。曲库根目录、名称过于宽泛的目录和混放单曲的目录都不会作为合并依据。标题末尾单独标了 `(Explicit)` 或 `[Explicit]` 的版本可以和原名匹配，Clean 与 Explicit 版本仍然分开。

用 `getAlbumList2` 按固定顺序浏览时，合并后的专辑只占一格。Sonara 会继续往后取专辑，把空位补上。翻页时也按实际看到的专辑数计算起点。用原先任一张卡片的 ID 仍能打开整张专辑。

## 进阶配置

使用 Compose 时，额外的变量也要写进服务的 `environment`。需要读取文件时，记得挂载目录，并填写容器内的路径。常用选项见[配置样例](./.env.example)。

### 直接读取本机数据库

两个服务在同一台机器上时，可以省去同步账号。把 `NAVIDROME_DB_DIR` 设为同时包含 `navidrome.db`、`navidrome.db-wal` 和 `navidrome.db-shm` 的目录。在 Compose 中取消只读目录挂载和 `SONARA_DB_PATH` 两行的注释，确保容器用户 10001 能读到这三个文件。单二进制部署时，让 `SONARA_DB_PATH` 指向数据库文件，并给服务账号相应的读取权限。登录和播放仍需保留 Navidrome 直连地址。

### 用动漫名、影视剧名找歌

从发布方获取作品知识库压缩包及其 SHA-256 校验值。在当前终端把 `WORK_KB_SHA256` 设为这个校验值，然后导入。

```sh
./scripts/import-work-kb.sh ./work-kb-v3.tar.gz "$WORK_KB_SHA256" ./work-kb
```

在 Compose 中取消 `sonara` 服务的 `/work-kb:ro` 挂载和 `SONARA_WORK_KB_DIR` 两行的注释。要把本地歌曲和作品对应起来，在 `.env` 加上 `SONARA_REBIND_DIR=/data/rebind`，运行 `docker compose up -d`，等索引就绪后再执行下面的命令。每次最多匹配 256 首，可以重复运行，Sonara 会自动读取结果。

```sh
docker compose --profile rebind run --rm sonara-rebind
```

### 从 2.x 升级

保留旧配置和索引以便回退。将 `SONARA_STATE_DIR` 指向空目录，沿用原来的上游配置和自定义别名，等 `/readyz` 返回成功后再切换反向代理。
