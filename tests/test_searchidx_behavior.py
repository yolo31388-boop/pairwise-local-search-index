"""desktop.searchidx 六项修复的行为测试（仓库自带 15 个契约用例之外的深度用例）。

运行：python3 -m pytest -q
全部使用标准库与 tmp_path，确定性、无外部依赖、秒级完成。
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

import desktop.searchidx as m

CORE_ENTRIES = [
    "srch_index_delta",
    "srch_shard_rebuild",
    "srch_ime_commit",
    "srch_highlight_map",
    "srch_index_migrate",
    "srch_prewarm",
]
ALL_ENTRIES = m.ENTRY_NAMES


# ---------------------------------------------------------------------------
# 0. 统一契约：15 个入口 f(1) 均返回带 ok 的 dict，且支持属性访问
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("name", ALL_ENTRIES)
def test_entry_contract_f1(name):
    r = getattr(m, name)(1)
    assert isinstance(r, dict)
    assert r.get("ok") is not None
    assert getattr(r, "ok", None) is not None


@pytest.mark.parametrize("name", CORE_ENTRIES)
def test_core_reports_all_requirements_met(name):
    r = getattr(m, name)(1)
    failed = [k for k, v in r["requirement_checks"].items() if not v]
    assert r["all_requirements_met"] is True, f"{name} failed checks: {failed}"


# ---------------------------------------------------------------------------
# 1. 索引按变更增量应用
# ---------------------------------------------------------------------------

def test_delta_canonical_story():
    r = m.srch_index_delta(1)
    assert r["events_applied"] == 5
    assert r["rename_count"] == 2
    assert r["legacy"]["old_name_hits"] == {"searchable": 1, "报告": 1}
    q = r["fixed"]["query_hits"]
    # 改名后旧名/旧 CJK 词不再命中
    assert q["searchable"] == 0
    assert q["报告"] == 0
    assert q["obsolete"] == 0
    # 新名可搜，新增/保留文档正常
    assert q["replaced"] == 1
    assert q["总结"] == 1
    assert q["delta"] == 1
    assert q["keep"] == 1
    assert r["fixed"]["stale_posting_keys_cleared"] == ["searchable", "报告"]
    # 增量结果与对最终文件集全量重建等价
    assert r["equivalence"]["equal"] is True
    # inode 差分识别出两次外部改名
    assert r["snapshot_diff"]["rename_events_detected"] == 2


def test_delta_engine_event_lifecycle():
    idx = m.FilenameIndex()
    idx.upsert({"doc_id": "a", "path": "/d/alpha-report.txt", "name": "alpha-report.txt", "inode": 1})
    assert len(idx.search("report")) == 1
    res = idx.apply_event({"op": "rename", "old_path": "/d/alpha-report.txt",
                           "new_path": "/d/beta-summary.txt", "inode": 1})
    assert res["op"] == "rename"
    assert len(idx.search("report")) == 0
    assert len(idx.search("summary")) == 1
    idx.apply_event({"op": "create", "path": "/d/gamma-new.txt", "name": "gamma-new.txt", "inode": 2})
    idx.apply_event({"op": "delete", "path": "/d/gamma-new.txt", "inode": 2})
    assert len(idx.search("gamma")) == 0
    assert len(idx.docs) == 1


def test_delta_real_filesystem_external_rename(tmp_path):
    root = tmp_path / "indexed"
    root.mkdir()
    (root / "zzt-oldkeyword-file.txt").write_text("data", encoding="utf-8")
    (root / "keep-me.log").write_text("x", encoding="utf-8")
    indexer = m.DeltaIndexer(root)
    assert indexer.initial_scan() == 2
    os.rename(root / "zzt-oldkeyword-file.txt", root / "zzt-newkeyword-file.txt")
    results = indexer.sync()
    assert any(item["event"]["op"] == "rename" for item in results)
    assert len(indexer.index.search("oldkeyword")) == 0
    assert len(indexer.index.search("newkeyword")) == 1
    assert len(indexer.index.search("keep")) == 1


def test_diff_snapshots_pairs_rename_by_inode():
    old = {"/a/old.txt": {"inode": 7, "mtime": 1, "size": 1},
           "/a/gone.txt": {"inode": 8, "mtime": 1, "size": 1}}
    new = {"/a/new.txt": {"inode": 7, "mtime": 2, "size": 1},
           "/a/fresh.txt": {"inode": 9, "mtime": 1, "size": 1}}
    events = m.diff_snapshots(old, new)
    ops = {(e["op"], e.get("inode")) for e in events}
    assert ("rename", 7) in ops
    assert ("delete", 8) in ops
    assert ("create", 9) in ops


# ---------------------------------------------------------------------------
# 2. 重建按目录分片
# ---------------------------------------------------------------------------

def test_shard_canonical_evidence():
    r = m.srch_shard_rebuild(1)
    fx, lg = r["fixed"], r["legacy"]
    assert fx["shard_total"] == 8
    assert fx["shards_rebuilt"] == 3
    assert fx["shards_rebuilt"] < fx["shard_total"]
    assert fx["tmp_leftovers"] == 0
    assert fx["shard_files_on_disk"] == 8
    assert fx["checksums_valid"] is True
    assert fx["merge_complete"] is True
    assert fx["merged_bulk_hits"] == 1024
    assert fx["merged_burst_hits"] == 192
    assert fx["disk_full"] is False
    assert lg["disk_full"] is True
    assert lg["result_complete"] is False
    assert lg["partial_result_count"] == 512
    assert fx["write_reduction_ratio"] > 0.5


def test_shard_manager_atomic_commit_and_corrupt_recovery(tmp_path):
    store = tmp_path / "shards"
    sm = m.DirectoryShardManager(root="/r", store_dir=store)
    recs = [
        m.FileRecord(doc_id="a1", path="/r/reports/a-bulk.txt", name="a-bulk.txt", shard="reports", inode=1),
        m.FileRecord(doc_id="n1", path="/r/notes/n-bulk.md", name="n-bulk.md", shard="notes", inode=2),
    ]
    for rec in recs:
        sm.ingest(rec)
    committed = sm.rebuild_all()
    assert len(committed) == 2
    assert len(list(store.glob("shard-*.json"))) == 2
    assert not list(store.glob(".shard-*.tmp"))
    merge = sm.search_all("bulk")
    assert merge["complete"] is True and merge["hit_count"] == 2

    (store / "shard-reports.json").write_text("{truncated", encoding="utf-8")
    with pytest.raises(m.IndexCorruptError):
        sm.load_committed_shard("reports")
    rebuilt = sm.rebuild_shard("reports")
    assert rebuilt["committed"] is True
    assert sm.load_committed_shard("reports") is not None
    merge2 = sm.search_all("bulk")
    assert merge2["complete"] is True and merge2["hit_count"] == 2


def test_shard_commit_failure_keeps_last_good_then_retry(tmp_path):
    store = tmp_path / "shards"
    sm = m.DirectoryShardManager(root="/r", store_dir=store)
    sm.ingest(m.FileRecord(doc_id="a1", path="/r/reports/a-target.txt", name="a-target.txt", shard="reports", inode=1))
    sm.rebuild_all()
    sm.ingest(m.FileRecord(doc_id="a2", path="/r/reports/b-target.txt", name="b-target.txt", shard="reports", inode=2))
    sm.fault = {"fail_once": {"reports": 1}}
    first = sm.rebuild_dirty()
    assert first[0]["committed"] is False
    assert first[0]["kept_last_good"] is True
    sm.fault = {}
    retry = sm.rebuild_dirty()
    assert retry[0]["committed"] is True


def test_shard_custom_small_spec_green():
    r = m.srch_shard_rebuild({
        "shard_count": 3, "files_per_shard": 10, "burst_per_dirty": 4,
        "rebuild_ticks": 2, "dirty_shards": [0, 1], "disk_quota_factor": 8.0,
    })
    assert r["ok"] is True
    # 规模参数变化时，分片正确性不变量必须成立（磁盘占满对照是规范规模的叙事证据）
    checks = r["requirement_checks"]
    assert checks["only_dirty_shards_rebuilt"] is True
    assert checks["atomic_commit_no_tmp_leftover"] is True
    assert checks["shard_checksums_valid"] is True
    assert checks["merge_complete_all_shards"] is True
    assert checks["no_truncated_results"] is True
    assert r["fixed"]["shards_rebuilt"] == 2
    assert r["fixed"]["merge_complete"] is True


# ---------------------------------------------------------------------------
# 3. 输入按组合结束触发（IME）
# ---------------------------------------------------------------------------

def test_ime_canonical_timeline():
    r = m.srch_ime_commit(1)
    assert [q["text"] for q in r["legacy"]["queries"]] == ["nihao", "你好"]
    assert r["legacy"]["pinyin_as_keyword_count"] == 1
    assert [q["text"] for q in r["fixed"]["queries"]] == ["你好"]
    assert r["fixed"]["pinyin_as_keyword_count"] == 0
    assert r["fixed"]["suppressed_composition_events"] == 4
    assert r["plain_session"]["queries"][0]["text"] == "quarter"
    assert r["cancel_session"]["queries"] == []


def test_ime_aware_controller_arms_only_after_commit():
    ctrl = m.ImeSearchController(debounce_ms=300, ime_aware=True)
    ctrl.handle({"type": "compositionstart", "t": 0})
    ctrl.handle({"type": "compositionupdate", "t": 10, "text": "n"})
    ctrl.handle({"type": "compositionupdate", "t": 200, "text": "nihao"})
    assert ctrl.queries == []
    ctrl.handle({"type": "compositionend", "t": 260, "data": "你好"})
    assert ctrl.queries == []
    fired = ctrl.advance(300)
    assert len(fired) == 1
    assert fired[0]["text"] == "你好" and fired[0]["at"] == 560


def test_ime_legacy_controller_queries_pinyin():
    ctrl = m.ImeSearchController(debounce_ms=300, ime_aware=False)
    m.run_event_stream(ctrl, m.IME_CANONICAL_EVENTS)
    assert "nihao" in [q["text"] for q in ctrl.queries]


def test_ime_cancel_emits_nothing():
    ctrl = m.ImeSearchController(ime_aware=True)
    m.run_event_stream(ctrl, m.IME_CANCEL_EVENTS)
    assert ctrl.queries == []


def test_ime_invalid_debounce_rejected():
    with pytest.raises(m.SearchIdxConfigError):
        m.ImeSearchController(debounce_ms=-1)


# ---------------------------------------------------------------------------
# 4. 高亮按规范化映射
# ---------------------------------------------------------------------------

def test_highlight_canonical_mapping():
    r = m.srch_highlight_map(1)
    assert r["all_requirements_met"] is True
    assert r["query"] == "季度"
    assert r["match_count"] == 4
    assert r["folded_chars_removed"] == 3
    assert r["legacy"]["misaligned_count"] >= 1
    for match in r["fixed"]["matches"]:
        assert match["aligned"] is True
        assert match["norm_text"] == "季度"
    assert "".join(s["text"] for s in r["fixed"]["segments"]) == r["fixed"]["normalized"]
    assert "<mark>季度</mark>" in r["fixed"]["marked"]


@pytest.mark.parametrize("raw,query", [
    ("a\r\nb\r\nc", "b"),
    ("line1\nline2\nline3", "line2"),
    ("  spaced   text  ", "text"),
    ("季度报告\r\n第二季度", "季度"),
    ("\r\n\r\n目标", "目标"),
])
def test_highlight_mapping_properties(raw, query):
    hl = m.highlight_document(raw, query)
    nmap = m.NormalizationMap(raw)
    for mt in hl["matches"]:
        ns, ne = nmap.map_range(mt["raw_start"], mt["raw_end"])
        assert hl["normalized"][ns:ne].lower() == query.lower()
    assert "".join(s["text"] for s in hl["segments"]) == hl["normalized"]
    # 双向映射在每个规范化位置自洽
    for j, raw_i in enumerate(nmap.norm_to_raw):
        assert nmap.raw_to_norm[raw_i] == j


def test_highlight_shift_is_exact():
    raw = "前缀\r\n目标词"  # “前缀”2 字 + \r\n 2 字符折叠为 1 空格
    hl = m.highlight_document(raw, "目标词")
    mt = hl["matches"][0]
    assert mt["shift"] == 1
    assert mt["norm_start"] == 3
    assert mt["norm_text"] == "目标词"
    assert mt["naive_aligned"] is False


def test_highlight_unknown_mode_rejected():
    with pytest.raises(m.SearchIdxConfigError):
        m.NormalizationMap("abc", mode="bad-mode")


# ---------------------------------------------------------------------------
# 5. 索引按版本迁移
# ---------------------------------------------------------------------------

def test_migrate_canonical_report():
    r = m.srch_index_migrate(1)
    fx = r["fixed"]
    assert fx["from_version"] == 1 and fx["to_version"] == 3
    assert [s["to"] for s in fx["steps"]] == [2, 3]
    assert fx["idempotent"] is True
    assert fx["future_version_rejected"] is True
    assert fx["file_roundtrip"]["ok"] is True
    assert len(fx["cjk_hits"]) == 1
    assert r["legacy"]["first_search_blocked_seconds"] == 10.0


def test_migrate_chain_search_idempotent_future():
    res = m.migrate_index_payload(m.V1_INDEX_FIXTURE)
    assert res["to_version"] == 3 and len(res["steps"]) == 2
    again = m.migrate_index_payload(res["payload"])
    assert again["steps"] == []
    idx = m.index_from_migrated(res["payload"])
    assert len(idx.search("季度报告")) == 1
    assert len(idx.search("quarterly")) == 1
    with pytest.raises(m.IndexVersionError):
        m.migrate_index_payload({"format": 99})


def test_migrate_file_backup_and_corrupt_rollback(tmp_path):
    good = tmp_path / "idx.json"
    good.write_text(m.stable_json(m.V1_INDEX_FIXTURE), encoding="utf-8")
    out = m.migrate_index_file(good)
    assert Path(out["backup"]).exists()
    reloaded = json.loads(good.read_text(encoding="utf-8"))
    assert reloaded["format"] == 3

    bad = tmp_path / "bad.json"
    bad.write_text(json.dumps({"format": 1, "files": "broken"}), encoding="utf-8")
    before = bad.read_bytes()
    with pytest.raises(m.IndexCorruptError):
        m.migrate_index_file(bad)
    assert bad.read_bytes() == before
    assert not list(tmp_path.glob("*.migrate.tmp"))


# ---------------------------------------------------------------------------
# 6. 首次搜索按预热后台
# ---------------------------------------------------------------------------

def test_prewarm_canonical_report():
    r = m.srch_prewarm(1)
    assert r["all_requirements_met"] is True
    fx = r["fixed"]
    assert fx["happy_status"] == "ready"
    assert fx["happy_hit_count"] >= 2
    assert fx["daemon_thread"] is True
    assert fx["build_count"] == 1
    assert fx["race_wait_seconds"] >= 0.1
    assert fx["race_hit_count"] >= 2
    assert fx["failure_status"] == "failed"
    assert fx["sync_fallback_hit_count"] >= 2


def test_prewarmer_background_single_build():
    calls = 0

    def build():
        nonlocal calls
        calls += 1
        return m.build_canonical_index(1)

    pw = m.Prewarmer(build)
    pw.start_background()
    assert pw._thread is not None and pw._thread.daemon is True
    assert pw.wait_ready(5.0) is True
    assert pw.status() == "ready"
    assert calls == 1
    assert len(pw.get_index(5.0).search("报告")) >= 2


def test_prewarmer_failure_is_structured():
    pw = m.Prewarmer(lambda: (_ for _ in ()).throw(RuntimeError("boom")))
    pw.start_background()
    assert pw.wait_ready(5.0) is True
    assert pw.status() == "failed" and pw.error


# ---------------------------------------------------------------------------
# 生命周期装配
# ---------------------------------------------------------------------------

def test_load_build_render_validate_chain():
    ld = m.load_searchidx(1)
    assert ld["ok"] and ld["file_count"] == 55 and ld["shard_count"] == 6
    bd = m.build_searchidx(ld)
    assert bd["ok"] and bd["all_components_ready"] is True
    assert set(bd["components"]) == {
        "inverted_index", "delta_applier", "directory_shard_manager", "ime_trigger",
        "highlight_mapper", "version_migrator", "background_prewarmer", "audit_log",
    }
    rd = m.render_searchidx(bd)
    assert rd["result_count"] == 2
    assert rd["complete"] is True
    assert rd["highlight_aligned"] is True
    names = {r["name"] for r in rd["results"]}
    assert {"季度报告-2025.docx", "年度报告-2024.docx"} <= names
    assert all(r["highlight"] is None or r["highlight"]["all_aligned"] for r in rd["results"])

    vd = m.validate_searchidx(rd)
    assert vd["ok"] is True and vd["valid"] is True and vd["bad_config_rejected"] is True
    chain = m.validate_searchidx(m.render_searchidx(m.build_searchidx(m.load_searchidx(1))))
    assert chain["ok"] is True and chain["valid"] is True


def test_load_json_document_roundtrip(tmp_path):
    doc = m.load_searchidx(1)["searchidx_document"]
    p = tmp_path / "searchidx_doc.json"
    p.write_text(m.stable_json(doc), encoding="utf-8")
    loaded = m.load_searchidx(str(p))
    assert loaded["ok"] is True
    assert loaded["file_count"] == 55
    assert loaded["source"] == str(p)


def test_load_real_directory(tmp_path):
    (tmp_path / "reports").mkdir()
    (tmp_path / "reports" / "搜索报告.txt").write_text("content", encoding="utf-8")
    ld = m.load_searchidx(str(tmp_path))
    assert ld["file_count"] == 1
    assert ld["directory_count"] == 1
    assert len(ld["world"]["index"].search("报告")) == 1


def test_metrics_aggregate_all_six():
    md = m.metrics_searchidx(1)
    assert md["all_requirements_met"] is True
    assert all(bool(v) for v in md["checks"].values())
    assert md["metrics"]["delta_delta_events_applied"] == 5
    assert md["metrics"]["shard_shards_rebuilt"] == 3
    assert md["metrics"]["ime_ime_fixed_pinyin_queries"] == 0
    assert md["metrics"]["highlight_highlight_naive_misaligned"] >= 1
    assert md["metrics"]["migrate_migration_steps"] == 2
    assert md["metrics"]["prewarm_prewarm_ready"] is True


def test_audit_covers_all_stages_and_monotonic():
    au = m.audit_searchidx(1)
    assert au["all_stages_ran"] is True
    assert all(au["stage_coverage"].values())
    assert au["event_count"] >= 8
    assert au["seq_monotonic"] is True
    stages = {e["stage"] for e in au["events"]}
    assert {"INDEX_DELTA", "SHARD_REBUILD", "IME_COMMIT", "HIGHLIGHT_MAP",
            "INDEX_MIGRATE", "PREWARM", "SEARCH", "LIFECYCLE"} <= stages


def test_fallback_matrix_named_and_unknown():
    fb = m.fallback_searchidx(1)
    assert fb["scenario_count"] == 6
    assert fb["all_safe"] is True
    assert fb["all_errors_structured"] is True
    names = {s["name"] for s in fb["scenarios"]}
    assert names == set(m.FALLBACK_SCENARIOS)

    one = m.fallback_searchidx("IME_COMPOSITION_CANCEL")
    assert one["scenario"] == "IME_COMPOSITION_CANCEL" and one["recovered"] is True
    kw = m.fallback_searchidx(scenario="PREWARM_BUILD_FAILURE")
    assert kw["recovered"] is True
    alias = m.fallback_searchidx("CORRUPT_SHARD_RECOVERY")
    assert alias["scenario"] == "SHARD_CORRUPT_RECOVERY"
    with pytest.raises(m.SearchIdxConfigError):
        m.fallback_searchidx("NO_SUCH_SCENARIO")


@pytest.mark.parametrize("seed", [1, 2, 3, 7, 42])
def test_determinism_multi_seed(seed):
    d = m.determinism_searchidx(seed)
    assert d["deterministic"] is True
    assert d["diff"] == []
    assert d["hash_a"] == d["hash_b"]


def test_replay_canonical_custom_and_unknown_op():
    rp = m.replay_searchidx(1)
    assert rp["ok"] is True
    assert rp["replayed"] == 8
    assert rp["replay_matches"] is True
    assert rp["validation_ok"] is True

    custom = m.replay_searchidx([{"op": "search", "query": "报告"}])
    assert custom["run_ok"] is True
    assert custom["steps"][0]["hit_count"] >= 2
    assert custom["validation_ok"] is True

    bad = m.replay_searchidx([{"op": "explode"}])
    assert bad["ok"] is False
    assert "unknown op" in bad["steps"][0]["error"]


def test_replay_custom_rename_reflected_in_snapshot():
    old = f"{m.CANONICAL_ROOT}/archive/old-searchable-name.log"
    new = f"{m.CANONICAL_ROOT}/archive/replay-renamed.log"
    rp = m.replay_searchidx([
        {"op": "rename", "old_path": old, "new_path": new, "inode": 4007},
        {"op": "search", "query": "replay-renamed"},
    ])
    assert rp["ok"] is True
    assert rp["steps"][1]["hit_count"] == 1
    paths = [f["path"] for f in rp["final_snapshot"]["files"]]
    assert new in paths and old not in paths


def test_stable_json_deterministic():
    a = {"b": 1, "a": [1, 2, 3]}
    assert m.stable_json(a) == m.stable_json({"a": [1, 2, 3], "b": 1})
    assert m.sha256_text("x") == m.sha256_text("x")
