"""pairwise-local-search-index 六项修复的端到端行为自检。

不依赖 pytest，可直接运行：

    python3 verify_behaviors.py
    python3 -I verify_behaviors.py   # 隔离模式也可（脚本自行把仓库根加入 sys.path）

覆盖：
  0. 15 个入口 f(1) 均返回 ok 的 dict，且支持属性访问；
  1. 索引按变更增量应用：改名后旧名 0 命中、新名命中、增量与全量重建等价、
     真实 os.rename + inode 差分端到端；
  2. 重建按目录分片：脏分片才重建、原子提交无 tmp 残留、校验和、跨分片完整归并、
     旧全量模型磁盘占满且结果半截、损坏分片检出与重建恢复、提交失败保留旧片；
  3. 输入按组合结束触发：规范时间线里旧控制器把拼音 nihao 当关键词，
     修复后只在 compositionend 后查询“你好”，普通输入 300ms 防抖保留、取消不查询；
  4. 高亮按规范化映射：raw<->norm 映射把折叠换行后的偏移修正，映射切片恒等于
     查询词，朴素偏移在折叠后错位；
  5. 索引按版本迁移：v1->v2->v3 链式迁移、迁移后中文/拉丁均可搜、幂等、
     新版本结构化拒绝、文件备份+原子往返、坏文件迁移失败原文件不变；
  6. 首次搜索按预热后台：守护线程就绪事件、构建只一次、竞速等待、失败结构化+
     同步降级；
  7. 九个生命周期入口、链式调用、多种子流水线、JSON 文档往返、目录加载、
     降级矩阵/单场景/未知场景、确定性、重放规范脚本/自定义脚本/未知 op。
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import desktop.searchidx as g  # noqa: E402

failures: list[str] = []
checks_run = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global checks_run
    checks_run += 1
    status = "PASS" if cond else "FAIL"
    if not cond:
        failures.append(f"{name} {detail}")
    print(f"[{status}] {name}" + (f" -- {detail}" if detail and not cond else ""))


def dig(obj, dotted):
    cur = obj
    for part in dotted.split("."):
        cur = cur.get(part) if isinstance(cur, dict) else None
    return cur


ENTRIES = g.ENTRY_NAMES
CORE = ["srch_index_delta", "srch_shard_rebuild", "srch_ime_commit",
        "srch_highlight_map", "srch_index_migrate", "srch_prewarm"]

# ---------------------------------------------------------------------------
# 0. 统一契约
# ---------------------------------------------------------------------------
reports = {}
for name in ENTRIES:
    try:
        r = getattr(g, name)(1)
    except Exception as exc:  # noqa: BLE001
        check(f"{name}(1) 不抛异常", False, f"{type(exc).__name__}: {exc}")
        continue
    reports[name] = r
    check(f"{name}(1) 返回 dict", isinstance(r, dict))
    check(f"{name}(1) ok 为真", bool(r.get("ok")), str(r.get("error", "")))
    check(f"{name}(1) 支持属性访问", getattr(r, "ok", None) is not None)

for name in CORE:
    r = reports.get(name)
    if r is None:
        continue
    failed = [k for k, v in r.get("requirement_checks", {}).items() if not v]
    check(f"{name} 六项不变量全部满足", r.get("all_requirements_met") is True and not failed, str(failed))

# ---------------------------------------------------------------------------
# 1. 索引按变更增量应用
# ---------------------------------------------------------------------------
d = reports["srch_index_delta"]
check("delta 应用 5 个事件", d["events_applied"] == 5, str(d["events_applied"]))
check("delta 识别 2 次改名", d["rename_count"] == 2)
check("delta 旧索引搜旧英文名仍命中（复现故障）",
      d["legacy"]["old_name_hits"] == {"searchable": 1, "报告": 1}, str(d["legacy"]["old_name_hits"]))
q = d["fixed"]["query_hits"]
check("delta 改名后旧英文名 0 命中", q["searchable"] == 0, str(q))
check("delta 改名后旧中文词 0 命中", q["报告"] == 0, str(q))
check("delta 新英文名可搜", q["replaced"] == 1)
check("delta 新中文名可搜", q["总结"] == 1)
check("delta 新建文件可搜", q["delta"] == 1)
check("delta 删除文件不可搜", q["obsolete"] == 0)
check("delta 未变更文件保留", q["keep"] == 1)
check("delta 旧倒排键被清除", d["fixed"]["stale_posting_keys_cleared"] == ["searchable", "报告"])
check("delta 增量结果与全量重建等价", d["equivalence"]["equal"] is True, str(d["equivalence"]))
check("delta inode 差分检出 2 次外部改名", d["snapshot_diff"]["rename_events_detected"] == 2)

# 引擎级事件原语
idx = g.FilenameIndex()
idx.upsert({"doc_id": "a", "path": "/d/alpha-report.txt", "name": "alpha-report.txt", "inode": 1})
idx.apply_event({"op": "rename", "old_path": "/d/alpha-report.txt", "new_path": "/d/beta-summary.txt", "inode": 1})
check("engine rename 后旧词消失", len(idx.search("report")) == 0)
check("engine rename 后新词命中", len(idx.search("summary")) == 1)
try:
    idx.apply_event({"op": "explode"})
    check("engine 未知 op 报错", False)
except g.SearchIdxConfigError:
    check("engine 未知 op 抛 SearchIdxConfigError", True)

# 真实文件系统：外部 os.rename + DeltaIndexer.sync
with tempfile.TemporaryDirectory(prefix="searchidx-delta-") as td:
    root = Path(td)
    (root / "zzt-oldkeyword-file.txt").write_text("data", encoding="utf-8")
    (root / "keep-me.log").write_text("x", encoding="utf-8")
    dz = g.DeltaIndexer(root)
    check("realfs 初始扫描 2 个文件", dz.initial_scan() == 2)
    os.rename(root / "zzt-oldkeyword-file.txt", root / "zzt-newkeyword-file.txt")
    synced = dz.sync()
    check("realfs sync 检出 rename 事件", any(item["event"]["op"] == "rename" for item in synced))
    check("realfs 外部改名后旧名 0 命中", len(dz.index.search("oldkeyword")) == 0)
    check("realfs 外部改名后新名命中", len(dz.index.search("newkeyword")) == 1)
    check("realfs 未改名文件仍可搜", len(dz.index.search("keep")) == 1)

# ---------------------------------------------------------------------------
# 2. 重建按目录分片
# ---------------------------------------------------------------------------
s = reports["srch_shard_rebuild"]
fx, lg = s["fixed"], s["legacy"]
check("shard 规范语料 1024 文件/8 分片", s["corpus"]["file_count"] == 1024 and s["corpus"]["shard_count"] == 8)
check("shard 突发 192 变更落在 3 个脏分片", s["corpus"]["burst_changes"] == 192 and fx["dirty_shards"] == ["shard-00", "shard-02", "shard-04"])
check("shard 只重建 3 个脏分片", fx["shards_rebuilt"] == 3 and fx["shards_rebuilt"] < fx["shard_total"] == 8)
check("shard 落盘 8 个分片文件", fx["shard_files_on_disk"] == 8)
check("shard 无 tmp 残留", fx["tmp_leftovers"] == 0)
check("shard 校验和全部有效", fx["checksums_valid"] is True)
check("shard 跨片归并完整（bulk 1024）", fx["merge_complete"] and fx["merged_bulk_hits"] == 1024,
      f"{fx['merged_bulk_hits']}/{fx['expected_bulk_hits']}")
check("shard 突发新文件归并 192", fx["merged_burst_hits"] == 192)
check("shard 修复后磁盘峰值未超配额", fx["disk_full"] is False, f"peak={fx['peak_disk_bytes']} quota={s['corpus']['disk_quota_bytes']}")
check("shard 写放大下降超过 50%", fx["write_reduction_ratio"] > 0.5, str(fx["write_reduction_ratio"]))
check("shard 旧全量模型磁盘占满", lg["disk_full"] is True)
check("shard 旧模型返回半截结果", lg["result_complete"] is False and lg["partial_result_count"] == 512 and lg["expected_result_count"] == 1024)
check("shard 旧模型每秒一次全量重建", lg["full_rebuilds"] == 4 and lg["atomic_commit"] is False)

# 真实分片文件：原子提交 + 损坏检出 + 恢复
with tempfile.TemporaryDirectory(prefix="searchidx-shard-") as td:
    store = Path(td) / "shards"
    sm = g.DirectoryShardManager(root="/r", store_dir=store)
    recs = [
        g.FileRecord(doc_id="a1", path="/r/reports/a-bulk.txt", name="a-bulk.txt", shard="reports", inode=1),
        g.FileRecord(doc_id="n1", path="/r/notes/n-bulk.md", name="n-bulk.md", shard="notes", inode=2),
    ]
    for rec in recs:
        sm.ingest(rec)
    committed = sm.rebuild_all()
    check("shard-engine 首次全部分片提交", len(committed) == 2 and all(c["committed"] for c in committed))
    check("shard-engine 无 tmp 文件", not list(store.glob(".shard-*.tmp")))
    merge = sm.search_all("bulk")
    check("shard-engine 归并完整 2 命中", merge["complete"] and merge["hit_count"] == 2)
    (store / "shard-reports.json").write_text("{truncated", encoding="utf-8")
    corrupt_detected = False
    try:
        sm.load_committed_shard("reports")
    except g.IndexCorruptError:
        corrupt_detected = True
    check("shard-engine 截断分片被校验和/JSON 检出", corrupt_detected)
    recovered = sm.rebuild_shard("reports")
    check("shard-engine 损坏分片可重建恢复", recovered["committed"] is True)
    merge2 = sm.search_all("bulk")
    check("shard-engine 恢复后归并完整", merge2["complete"] and merge2["hit_count"] == 2)

# 提交失败保留上一个完整分片 + 重试
with tempfile.TemporaryDirectory(prefix="searchidx-fault-") as td:
    store = Path(td) / "shards"
    sm = g.DirectoryShardManager(root="/r", store_dir=store)
    sm.ingest(g.FileRecord(doc_id="a1", path="/r/reports/a-target.txt", name="a-target.txt", shard="reports", inode=1))
    sm.rebuild_all()
    sm.ingest(g.FileRecord(doc_id="a2", path="/r/reports/b-target.txt", name="b-target.txt", shard="reports", inode=2))
    sm.fault = {"fail_once": {"reports": 1}}
    first = sm.rebuild_dirty()
    check("shard-fault 首次提交失败结构化返回", first[0]["committed"] is False and first[0]["kept_last_good"] is True)
    sm.fault = {}
    retry = sm.rebuild_dirty()
    check("shard-fault 故障消除后重试成功", retry[0]["committed"] is True)

# ---------------------------------------------------------------------------
# 3. 输入按组合结束触发
# ---------------------------------------------------------------------------
im = reports["srch_ime_commit"]
check("ime 旧控制器把拼音 nihao 当关键词", [q["text"] for q in im["legacy"]["queries"]] == ["nihao", "你好"])
check("ime 旧控制器拼音计数=1", im["legacy"]["pinyin_as_keyword_count"] == 1)
check("ime 修复后只查询提交词 你好", [q["text"] for q in im["fixed"]["queries"]] == ["你好"])
check("ime 修复后拼音查询数=0", im["fixed"]["pinyin_as_keyword_count"] == 0)
check("ime 组合期间抑制 4 次 update", im["fixed"]["suppressed_composition_events"] == 4)
check("ime 提交查询时刻在 compositionend(520)+300 后", im["fixed"]["queries"][0]["at"] == 820)
check("ime 普通英文输入保留 300ms 防抖",
      [q["text"] for q in im["plain_session"]["queries"]] == ["quarter"] and im["plain_session"]["queries"][0]["at"] == 450)
check("ime 组合取消不查询", im["cancel_session"]["queries"] == [])

ctrl = g.ImeSearchController(debounce_ms=300, ime_aware=True)
ctrl.handle({"type": "compositionstart", "t": 0})
ctrl.handle({"type": "compositionupdate", "t": 200, "text": "nihao"})
ctrl.handle({"type": "compositionend", "t": 260, "data": "你好"})
check("ime 引擎 compositionend 后未满防抖不查询", ctrl.queries == [])
fired = ctrl.advance(300)
check("ime 引擎推进 300ms 后触发一次提交查询", len(fired) == 1 and fired[0]["text"] == "你好")
try:
    g.ImeSearchController(debounce_ms=-1)
    check("ime 负防抖被拒绝", False)
except g.SearchIdxConfigError:
    check("ime 负防抖抛配置错误", True)

# ---------------------------------------------------------------------------
# 4. 高亮按规范化映射
# ---------------------------------------------------------------------------
hl = reports["srch_highlight_map"]
check("hl 规范正文 4 处季度全部映射对齐", hl["match_count"] == 4 and hl["fixed"]["all_aligned"] is True)
check("hl 换行折叠移除 3 个字符", hl["folded_chars_removed"] == 3, str(hl["folded_chars_removed"]))
check("hl 朴素偏移在折叠后出现错位", hl["legacy"]["misaligned_count"] >= 1, str(hl["legacy"]["misaligned_count"]))
check("hl 分段拼接等于规范化文本", "".join(s["text"] for s in hl["fixed"]["segments"]) == hl["fixed"]["normalized"])
check("hl 标记串包含 <mark>季度</mark>", "<mark>季度</mark>" in hl["fixed"]["marked"])

# 精确偏移用例
doc = "前缀\r\n目标词"
h = g.highlight_document(doc, "目标词")
mt = h["matches"][0]
check("hl 精确偏移修正 shift=1 / norm_start=3", mt["shift"] == 1 and mt["norm_start"] == 3 and mt["norm_text"] == "目标词", str(mt))
check("hl 朴素切片错位", mt["naive_aligned"] is False)
nmap = g.NormalizationMap("a\r\nb\nc", "collapse_ws")
check("hl 双向映射自洽", all(nmap.raw_to_norm[nmap.norm_to_raw[j]] == j for j in range(len(nmap.norm_to_raw))))
for raw_text, query in [("季度报告\r\n第二季度", "季度"), ("line1\nline2", "line2"), ("  x  ", "x")]:
    hh = g.highlight_document(raw_text, query)
    nm = g.NormalizationMap(raw_text)
    ok = all(hh["normalized"][nm.map_range(m["raw_start"], m["raw_end"])[0]:nm.map_range(m["raw_start"], m["raw_end"])[1]].lower() == query.lower()
             for m in hh["matches"])
    check(f"hl 属性不变量 {query!r}", ok and "".join(s["text"] for s in hh["segments"]) == hh["normalized"])
try:
    g.NormalizationMap("x", mode="bogus")
    check("hl 未知规范化模式被拒绝", False)
except g.SearchIdxConfigError:
    check("hl 未知规范化模式抛配置错误", True)

# ---------------------------------------------------------------------------
# 5. 索引按版本迁移
# ---------------------------------------------------------------------------
mg = reports["srch_index_migrate"]
fxm = mg["fixed"]
check("migrate v1->v3 两步链", fxm["from_version"] == 1 and fxm["to_version"] == 3 and [s["to"] for s in fxm["steps"]] == [2, 3])
check("migrate 迁移后中文可搜", len(fxm["cjk_hits"]) == 1 and fxm["cjk_hits"][0]["name"] == "季度报告.docx")
check("migrate 迁移后拉丁词可搜", len(fxm["latin_hits"]) == 1)
check("migrate 幂等", fxm["idempotent"] is True)
check("migrate 未来版本结构化拒绝", fxm["future_version_rejected"] is True)
check("migrate 文件备份+原子往返", fxm["file_roundtrip"]["ok"] is True)
check("migrate 旧索引未被作废（无 10s 重建）", mg["legacy"]["first_search_blocked_seconds"] == 10.0 and fxm["index_invalidated"] is False)

res = g.migrate_index_payload(g.V1_INDEX_FIXTURE)
again = g.migrate_index_payload(res["payload"])
check("migrate 引擎二次迁移无步骤", again["steps"] == [])
midx = g.index_from_migrated(res["payload"])
check("migrate 引擎迁移索引查询", len(midx.search("季度报告")) == 1 and len(midx.search("quarterly")) == 1)
try:
    g.migrate_index_payload({"format": 99})
    check("migrate 引擎未来版本抛 IndexVersionError", False)
except g.IndexVersionError:
    check("migrate 引擎未来版本抛 IndexVersionError", True)
with tempfile.TemporaryDirectory(prefix="searchidx-mig-") as td:
    p = Path(td) / "idx.json"
    p.write_text(g.stable_json(g.V1_INDEX_FIXTURE), encoding="utf-8")
    out = g.migrate_index_file(p)
    check("migrate 文件迁移生成备份", Path(out["backup"]).exists())
    check("migrate 文件迁移后 format=3", json.loads(p.read_text(encoding="utf-8"))["format"] == 3)
    bad = Path(td) / "bad.json"
    bad.write_text(json.dumps({"format": 1, "files": "broken"}), encoding="utf-8")
    before = bad.read_bytes()
    try:
        g.migrate_index_file(bad)
        check("migrate 坏文件迁移报错", False)
    except g.IndexCorruptError:
        check("migrate 坏文件抛 IndexCorruptError", True)
    check("migrate 失败原文件字节不变", bad.read_bytes() == before)

# ---------------------------------------------------------------------------
# 6. 首次搜索按预热后台
# ---------------------------------------------------------------------------
pw = reports["srch_prewarm"]
fxp = pw["fixed"]
check("prewarm 规范演示 ready", fxp["happy_status"] == "ready" and fxp["happy_hit_count"] >= 2)
check("prewarm 守护线程", fxp["daemon_thread"] is True)
check("prewarm 构建只一次", fxp["build_count"] == 1)
check("prewarm 竞速等待就绪事件", fxp["race_observed_alive"] is True and fxp["race_wait_seconds"] >= 0.1)
check("prewarm 竞速后搜索命中", fxp["race_hit_count"] >= 2)
check("prewarm 失败结构化", fxp["failure_status"] == "failed" and bool(fxp["failure_error"]))
check("prewarm 同步降级重建恢复", fxp["sync_fallback_hit_count"] >= 2)
check("prewarm 对照旧实现卡 10 秒", pw["legacy"]["first_search_blocked_seconds_incident"] == 10.0)

counter = {"n": 0}
def counting_build():
    counter["n"] += 1
    time.sleep(0.03)
    return g.build_canonical_index(1)

warmer = g.Prewarmer(counting_build)
warmer.start_background()
check("prewarm 引擎后台线程为 daemon", warmer._thread is not None and warmer._thread.daemon is True)
check("prewarm 引擎就绪事件等待成功", warmer.wait_ready(5.0) is True)
check("prewarm 引擎构建计数=1", counter["n"] == 1 and warmer.status() == "ready")
check("prewarm 引擎就绪索引可搜", len(warmer.get_index(5.0).search("报告")) >= 2)
fail_warmer = g.Prewarmer(lambda: (_ for _ in ()).throw(RuntimeError("boom")))
fail_warmer.start_background()
fail_warmer.wait_ready(5.0)
check("prewarm 引擎失败状态与错误", fail_warmer.status() == "failed" and bool(fail_warmer.error))

# ---------------------------------------------------------------------------
# 7. 生命周期 / 链式 / 多种子 / 落盘 / 降级 / 确定性 / 重放
# ---------------------------------------------------------------------------
ld = reports["load_searchidx"]
check("load 规范世界 55 文件/6 目录/6 分片", ld["file_count"] == 55 and ld["directory_count"] == 6 and ld["shard_count"] == 6)
bd = reports["build_searchidx"]
check("build 八个组件全部 ready", bd["all_components_ready"] and all(v == "ready" for v in bd["components"].values()))
rd = reports["render_searchidx"]
check("render 规范查询 2 条结果且完整", rd["result_count"] == 2 and rd["complete"] is True)
check("render 高亮全部对齐", rd["highlight_aligned"] is True)
rendered_names = {r["name"] for r in rd["results"]}
check("render 命中两个中文报告", {"季度报告-2025.docx", "年度报告-2024.docx"} <= rendered_names, str(rendered_names))
vd = reports["validate_searchidx"]
check("validate 规范世界有效", vd["valid"] is True and vd["ok"] is True)
check("validate 自证坏配置被拒绝", vd["valid_config"] is True and vd["bad_config_rejected"] is True
      and all(c["ok"] for c in vd["check_list"]))
chain = g.validate_searchidx(g.render_searchidx(g.build_searchidx(g.load_searchidx(1))))
check("链式 load->build->render->validate 全绿", chain["ok"] is True and chain["valid"] is True)

md = reports["metrics_searchidx"]
check("metrics 六项需求全部满足", md["all_requirements_met"] is True and all(md["checks"].values()),
      str([k for k, v in md["checks"].items() if not v]))
check("metrics 量化计数存在", md["metrics"]["delta_delta_events_applied"] == 5
      and md["metrics"]["shard_shards_rebuilt"] == 3
      and md["metrics"]["migrate_migration_steps"] == 2)
au = reports["audit_searchidx"]
check("audit 八阶段全覆盖", au["all_stages_ran"] is True and all(au["stage_coverage"].values()), str(au["stage_coverage"]))
check("audit 事件序号单调", au["seq_monotonic"] is True and au["event_count"] >= 8)

fb = reports["fallback_searchidx"]
check("fallback 矩阵 6 场景全部安全", fb["scenario_count"] == 6 and fb["all_safe"] is True and fb["all_errors_structured"] is True)
check("fallback 单场景按名调用", g.fallback_searchidx("IME_COMPOSITION_CANCEL")["recovered"] is True)
check("fallback 单场景按 kwarg 调用", g.fallback_searchidx(scenario="PREWARM_BUILD_FAILURE")["recovered"] is True)
check("fallback 别名解析", g.fallback_searchidx("CORRUPT_SHARD_RECOVERY")["scenario"] == "SHARD_CORRUPT_RECOVERY")
try:
    g.fallback_searchidx("NO_SUCH_SCENARIO")
    check("fallback 未知场景抛错", False)
except g.SearchIdxConfigError:
    check("fallback 未知场景抛 SearchIdxConfigError", True)

for seed in (1, 2, 3, 7, 42):
    ds = g.determinism_searchidx(seed)
    check(f"determinism seed={seed} 两次一致", ds["deterministic"] is True and ds["diff"] == [] and ds["hash_a"] == ds["hash_b"])
    _w, run = g.run_canonical_pipeline(seed)
    check(f"pipeline seed={seed} 步骤与校验全绿", run["ok"] is True and run["validation"]["valid"] is True)

rp = reports["replay_searchidx"]
check("replay 规范脚本 8 步", rp["replayed"] == 8)
check("replay 与规范流水线快照一致", rp["replay_matches"] is True and rp["validation_ok"] is True and rp["ok"] is True)
rp_custom = g.replay_searchidx([{"op": "search", "query": "报告"}])
check("replay 自定义脚本可运行", rp_custom["run_ok"] is True and rp_custom["steps"][0]["hit_count"] >= 2)
rp_bad = g.replay_searchidx([{"op": "explode"}])
check("replay 未知 op 结构化失败不抛异常", rp_bad["ok"] is False and "unknown op" in rp_bad["steps"][0].get("error", ""))
old = f"{g.CANONICAL_ROOT}/archive/old-searchable-name.log"
new = f"{g.CANONICAL_ROOT}/archive/verify-renamed.log"
rp_rename = g.replay_searchidx([
    {"op": "rename", "old_path": old, "new_path": new, "inode": 4007},
    {"op": "search", "query": "verify-renamed"},
])
check("replay 自定义 rename 状态进快照", rp_rename["ok"] is True and rp_rename["steps"][1]["hit_count"] == 1)
snap_paths = [f["path"] for f in rp_rename["final_snapshot"]["files"]]
check("replay 快照反映改名", new in snap_paths and old not in snap_paths)

# JSON 文档落盘往返 + 真实目录加载
with tempfile.TemporaryDirectory(prefix="searchidx-doc-") as td:
    p = Path(td) / "searchidx_doc.json"
    p.write_text(g.stable_json(ld["searchidx_document"]), encoding="utf-8")
    loaded = g.load_searchidx(str(p))
    check("load JSON 文档往返 55 文件", loaded["ok"] and loaded["file_count"] == 55 and loaded["source"] == str(p))
    root = Path(td) / "realroot"
    (root / "reports").mkdir(parents=True)
    (root / "reports" / "搜索报告.txt").write_text("内容", encoding="utf-8")
    dir_loaded = g.load_searchidx(str(root))
    check("load 真实目录并支持中文搜索", dir_loaded["file_count"] == 1
          and len(dir_loaded["world"]["index"].search("报告")) == 1)

# 稳定序列化
check("stable_json 键序确定性", g.stable_json({"b": 1, "a": [1, 2]}) == g.stable_json({"a": [1, 2], "b": 1}))

print()
print(f"checks run: {checks_run}, failures: {len(failures)}")
if failures:
    print("SOME FAILED:")
    for item in failures:
        print("  -", item)
    print("SOME FAILED")
    sys.exit(1)
print("ALL PASS")
sys.exit(0)
