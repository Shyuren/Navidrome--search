# T-26 单源检索离线实测

工作会话 `58956dd7-fff4-48c2-8d97-cfadbaa3f716`，原生分支 `kettu/t26-43c309bc`，起点 `255b02f84f08bd99c72bdcbe41e5c2fd438b0ad5`。契约 `T-26-single-source-search.json` 的 SHA256 为 `4256408f0fb8b1135d4a1eb1533167d02457e37b66585069b36d652454848788`。

`4edbb9a` 的单源三代对照只记录发布响应。`8f6d2e4` 说明上游在特定条件下的 ID 能力，真实部署拓扑和跨时身份连续性仍未知。本次新增下列合成快照的实际检索证据。未重跑并发同 ID 反例，原四项红灯全部保留。

## 实测结果

每组有独立索引和日志，来源固定。每张快照按种类断言 ID 唯一。库 1 目标 `trackA / discA` 旧名 `Cobalt / Lantern`，新名 `Juniper / Saffron`。对照为库 1 `Harbor / Velvet` 和库 2 `Bamboo / Glacier`。P 为未获核准的私密形态，D 为未获核准的控制字符形态，V 为有效名称。使用基准 `test_t26_isolation.NAMES` 的第 5、0、6 号元素分别构造歌曲 P、歌曲 D、专辑 D，未添加任何核准记录。

| 组别（歌曲、专辑） | 隔离前 | 隔离中 | 新名返回及重启后 |
| --- | --- | --- | --- |
| PD | 两旧名均命中 | 两目标均无候选 | 两新名均命中 |
| DV | 同上 | 歌曲无候选，专辑仍按 Lantern 命中 | 两新名均命中 |
| VD | 同上 | 专辑无候选。Cobalt 有歌曲候选，两个代理入口都回退 | 两新名均命中 |

三组均依次激活第 1、2、3 代，重启后仍为第 3 代、rev 3。表中命中均经独立 UDS、Native 和 search3 核对。两次新名阶段共 24 次目标代理命中，歌曲的专辑字段为 Saffron，歌曲和专辑的 `playCount/userRating` 均由 33/4 变为 12/2。两旧名均无残留候选，库 2 无目标命中。隔离期未在响应中发现 CanaryTwo、Quartz 或 Echo，检索这些片段及 QuartzEcho 均无候选。VD 中歌曲仍携带异常专辑副本，两入口取回歌曲后都转到基线，复测一致。未进一步分离触发回退的具体校验条件。

主测正常对照在所属库独立检索 68/68 命中，两入口增强命中 135/136。PD 隔离期库 2 的 Bamboo 在 search3 的 `search` 调用发生一次 `TimeoutError`，随后回退。原配置复测 PD、VD 时该项命中，正常对照均命中。不能承诺每次代理请求都可见。

## 删除、移动与权限

- 删除组只用库 1。由两次一致的 `refresh_proof`、逐类剩余 ID 和相对前代的缺失项构造合成 `Delta`，经产品 `events_for` 校验清单并生成删除，`Coordinator.delta` 回执 `applied=2, visible=2`。未调用真实上游增量采集。删除后原名消失。同库同 ID 换新名的全量发布被 `CoordinatorConflict 409` 拒绝，重启前后活动代均为 1、rev 2、seq 2，新旧名均无候选。重开 `DeletionKeeper` 后两目标 `valid=false`，正常对照 `valid=true`，epoch 1。
- 移动组相邻全量快照从仅库 1 持有改为仅库 2 持有相同 ID，名称、艺人及用户字段同时变化，无删除事件。发布同样返回 409，重启前后保持第 1 代、rev 1、seq 0。旧名仍在库 1 的 UDS 命中，库 2 新名无候选。只授权库 1 时旧候选经当前上游回填后两入口均增强空，未带出库 2 数据。两库同时授权时按旧名查，限定库 1 的 Native 回退，search3 增强空。重开 Keeper 两目标 `valid=true`，epoch 0。
- 两种 409 后 `writer.ready=false`。此时查询仅诊断 Rust 仍活动的代和指定该代的 Edge，无法推出完整控制面仍对外服务。两种尝试均未获得新代，无法验证成功复用或移动后的权限继承。另测五组在返回及重启阶段由合成上游明确拒绝 Native 访问，共 20/20 返回 403，未返回目标。
- 实录的全量批次均为 `instance == key.id`。未提供独立生命周期标识或可信迁移事件。相同 ID 不能证明连续性，合成回填字段也不能证明真实上游是否继承历史。

## 复核方法

测试源为 `git archive` 只读展开的 `2826bdc33f9c686eaba53ef0a066d8475a5d2b90`，tests 树 `d20c1680b50d397fecc5b1f04ac63884f5f66691`，SPEC.md `0550076c4b14d9575304d2015e9a5302bae0263f`。复用 `/tmp/t26r2.lrAWO8GC/final/search-sidecar`，核对同目录 commit、end-commit、bins.sha256 和文件 SHA256 `024fed575a875c5833fd711afbb2b5f62400862cec832f38e4445a3a2c393c24`。

`Snapshot` 合成源经 `Coordinator.for_source/begin/load/publish` 写真实 Rust。每次独立查询新取租约，逐库分种类查 UDS。随后对同一输入分别走 Edge ASGI 的 `/api/song` 或 `/api/album`（显式 library_id）和 `/rest/search3.view`（可见目录限定），用 `edge_world` 的 MockTransport 模拟上游。按活动代和租约 rev 设置路由与 epoch，记录真实调用、回填及原响应。重启时重启 sidecar，重开协调器和日志，每阶段新建代理。未覆盖常驻代理缓存、完整控制面最终提交、SQLite 影子、真实基线搜索或真实账号权限。

主测 536 次独立 UDS 查询，96 次有候选。同一份 `direct` 随两条代理记录各存一次。按 `query` 的 `entry/result` 计，Native 为 91 命中、4 增强空、441 回退，search3 为 90 命中、444 增强空、2 回退。增强结果均有有效 `check` 且无基线读取。显式库过滤的 Native 在无候选时回退，固定 `baseline-*` 响应只标记路径，不能证明真实基线无残留。另有 28 条 `scope` 授权对照，独立于以上计数。

本机临时产物根目录 `/tmp/t26single.CrumUPuO`。仅通过 `run.sh` 调用 `/root/.pipeline/bin/verify-locked.sh`，串行 systemd 私网单元，AF_UNIX、仅 lo、零外部路由、CPU 0-3 配额 400%、内存 8 GiB、无交换，未见其他并行项目重负载。主测和复测分别耗时 41.8 秒和 20.7 秒，峰值 160858112 和 150589440 字节，均退出 0。退出码表示测量完成，包含上述冲突与回退。早期探针的就绪解析错误、专辑误用歌曲格式等试跑未纳入统计。

| 相对路径 | SHA256 |
| --- | --- |
| run.sh | `5c764ee8520a87912c88ab46e46debf099b23e2e207abc0b4793a95ea18dfee8` |
| probe.py | `9a4a6fcf5d4ddf51005fcff0989e6d26a77ceec160b3913d559e6a2a782a5be6` |
| matrix/results.jsonl | `49c0e010e49dd7533e199cb0666d46e6cf79f3804b2e65e079684d29b2394e85` |
| repeat/results.jsonl | `13de56af1a04778f4d66532e48c0d59fe3460f6f737fc1cfd9b36e7d741ff32b` |

保留同目录下各组 `data`、`journal` 和 `sidecar.err`。在临时文件仍在且项目资源空闲时，依次以新输出目录复测。

```bash
bash /tmp/t26single.CrumUPuO/run.sh replay1 tests/m4 move delete PD DV VD
bash /tmp/t26single.CrumUPuO/run.sh replay2 tests/m4 PD VD
```
