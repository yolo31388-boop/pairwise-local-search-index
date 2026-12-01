# pairwise-local-search-index

## 领域

应用开发

## 主题

本地搜索倒排索引增量更新

## 说明

索引按变更增量应用、重建按目录分片、输入按组合结束触发。

## 目录

- `desktop/__init__.py`
- `desktop/searchidx.py`：15 个入口的完整纯标准库实现（无第三方依赖）
- `tests/test_searchidx.py`：仓库自带 15 个参数化契约用例（`f(1)` 非 None）
- `tests/test_searchidx_behavior.py`：62 个行为用例（六项修复不变量 + 真实文件系统/线程）
- `verify_behaviors.py`：179 项端到端行为自检（`python3 -I verify_behaviors.py`）
- `smoke_searchidx.py`：15 入口 + 13 项关键证据冒烟
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
python3 -I verify_behaviors.py
python3 smoke_searchidx.py
python3 desktop/searchidx.py
```

初始状态：15 个用例全部失败；实现后 `pytest` 共 77 个用例全部通过，
`verify_behaviors.py` 输出 `checks run: 179, failures: 0 / ALL PASS`。

## 题目六个故障与修复落点

`desktop/searchidx.py` 以纯 Python（标准库）确定性仿真逐条落地，六个修复原语
与题目要求一一对应，每个 `srch_*` 入口的 `f(1)` 都运行规范场景并返回含
`ok`、`all_requirements_met`、`requirement_checks` 与量化证据的 `Report`
（dict 子类，支持属性访问）；引擎类也可直接对真实目录/文件/线程使用。

| 题目故障 | 修复原则 | 实现（引擎/入口） | `f(1)` 规范证据 |
| --- | --- | --- | --- |
| 外部改名后旧名仍能搜到 | 索引按变更增量应用 | `FilenameIndex.apply_event`（rename 按 inode/旧路径定位同一 doc_id，只重算受影响文档倒排项）、`diff_snapshots` 用 inode 把删除+新增配对成改名、`DeltaIndexer.sync` 扫描差分增量应用；入口 `srch_index_delta` | 5 个事件（2 改名/1 增/1 删/1 改）；旧索引搜 `searchable`/`报告` 各 1 命中（复现），增量后旧词 0、新词 `replaced`/`总结` 各 1；增量 `posting_paths` 与最终集全量重建完全等价；真实 `os.rename` 端到端旧名 0/新名 1 |
| 每秒一次全量重建、磁盘占满、结果半截 | 重建按目录分片 | `DirectoryShardManager`：顶层目录即分片，变更只标记脏分片，`rebuild_dirty` 合并重建；分片写 `.tmp` + `os.replace` 原子提交，信封含版本+SHA-256 校验和；`search_all` 跨片归并并返回 `complete`/分片报告，损坏分片抛 `IndexCorruptError` 并可重建恢复，提交失败保留上一个完整分片；入口 `srch_shard_rebuild` | 1024 文件/8 分片/192 突发变更只重建 3 个脏分片；8 个分片文件齐全、0 tmp 残留、校验和全过、归并 bulk=1024/burst=192 完整；固定路径峰值约 0.62MB < 配额 2.32MB；旧全量模型 4 次全量重建后磁盘满（tick 4）、截断返回 512/1024 半截；写放大下降 86.3%；真实临时目录下损坏检出/恢复与故障保留旧片均验证 |
| 固定 300ms 防抖在中文 IME 组合期间查询，拼音串当关键词 | 输入按组合结束触发 | `ImeSearchController(ime_aware=True)`：`compositionstart/update` 只记录组合串并抑制查询定时器，`compositionend` 提交文本后才武装 300ms 防抖；`compositioncancel/blur` 丢弃；`ime_aware=False` 保留旧行为作对照；入口 `srch_ime_commit` | 同一事件时间线：旧控制器在 t=420 把拼音 `nihao` 当关键词（另在 t=820 查 `你好`）；修复后仅 t=820 查询 `你好`，抑制 4 次组合更新；纯英文 `quarter` 输入仍在末次+300ms（t=450）触发一次；组合取消 0 查询 |
| 正文换行折叠后高亮偏移整体后移 | 高亮按规范化映射 | `NormalizationMap` 构建 raw↔normalized 双向偏移表（`collapse_ws` 折叠连续空白、`strip_linebreaks` 删除换行）；`highlight_document` 把原始匹配区间经 `map_range` 映射到折叠文本，再切分段/`<mark>`；旧做法把原始偏移直接套到规范化文本作为对照；入口 `srch_highlight_map` | 规范正文 122→119 字符（折叠移除 3），4 处 `季度` 映射后切片全部等于查询词；朴素偏移有 2 处错位（如第 3 处 shift=1，norm_start 18）；精确用例 `前缀\r\n目标词` 得 norm_start=3/shift=1；分段拼接恒等于规范化文本，双向映射自洽 |
| 索引与应用版本绑定，升级后旧索引失效、首搜卡 10 秒 | 索引按版本迁移 | 版本链 `migrate_v1_to_v2`（path 键+仅拉丁旧倒排 → doc_id+拉丁/CJK 二元组重建）、`migrate_v2_to_v3`（目录分片清单+校验和）；`migrate_index_payload` 链式迁移且幂等，高版本抛 `IndexVersionError`；`migrate_index_file` 先备份原文件再 tmp+`os.replace`；入口 `srch_index_migrate` | v1 夹具（含 `app_version=1.4.2`/`searchidx-v1.dat`）经 1→2→3 两步迁移，3 文档/2 分片；迁移后搜 `季度报告` 与 `quarterly` 均命中；二次迁移 0 步骤且内容不变；format=99 结构化拒绝；真实文件迁移生成 `.v1.bak` 且往返可搜；坏文件迁移抛错且原字节不变；旧路径对照常量首搜阻塞 10.0s |
| 首次搜索同步建索引卡 10 秒 | 首次搜索按预热后台 | `Prewarmer`：daemon 线程执行构建/迁移/预热，`threading.Event` 就绪驱动 `wait_ready/get_index`，构建计数可验证只一次，失败记录结构化错误并置位事件，调用方可同步降级重建；入口 `srch_prewarm` | 规范世界后台预热约 2ms 就绪、首搜约 0.05ms、命中 2 个报告；竞速用例（注入 150ms 构建）首搜路径在就绪事件上等待 0.152s 而非内联重建，`build_count=1`，线程启动后存活可观测；失败预热 status=failed 且同步重建命中 2；对照旧实现首搜阻塞事故常量 10.0s |

## 九个生命周期入口

- `load_searchidx(1)`：引导 55 文件/6 目录/6 分片的确定性世界，返回 `world` 与可 JSON 往返的 `searchidx_document`；传 JSON 文档路径可往返加载，传目录则真实扫描（支持中文文件名）。
- `build_searchidx`：装配 8 个组件注册表（全部 `ready`），可接 `load` 的报告链式调用。
- `render_searchidx`：跨分片归并 + 结果视图模型（文件名区间 + 正文规范化高亮片段）。
- `validate_searchidx`：全局索引与文件集一致、倒排 doc 引用完整、分片自洽、审计序号单调，并自证 6 类坏配置被拒绝。
- `metrics_searchidx`：汇总六项修复 43 项检查与量化指标，`all_requirements_met` 为真。
- `audit_searchidx`：八阶段事件全覆盖、seq 单调。
- `fallback_searchidx(1)`：6 个故障注入场景（分片提交失败保旧片、分片损坏恢复、未来版本拒绝、迁移失败回滚、IME 取消、预热失败同步降级）全部 safe/structured；支持场景名或 `scenario=` kwarg 单查，未知场景抛 `SearchIdxConfigError`。
- `determinism_searchidx(seed)`：同种子双跑世界文档哈希一致（种子 1/2/3/7/42 均验证）。
- `replay_searchidx`：`(1)` 重放 8 步规范脚本并与 `run_canonical_pipeline` 快照对账；传脚本列表重放自定义 op；未知 op 结构化失败不抛异常。

## 设计说明

- 仅依赖 Python 标准库（`os/re/json/hashlib/threading/tempfile/pathlib/re/time/dataclasses/typing`），Python 3.14 实测通过。
- 所有演示数据由确定性 LCG/固定夹具生成；时间仅用于真实耗时证据，不进入确定性快照。
- 引擎类（`FilenameIndex`、`DeltaIndexer`、`DirectoryShardManager`、`ImeSearchController`、
  `NormalizationMap`、`migrate_index_*`、`Prewarmer`）均可脱离 `f(1)` 演示直接对
  真实目录、真实 `os.rename`、真实分片文件与后台线程使用，行为测试与 `verify_behaviors.py`
  中包含对应端到端用例。
