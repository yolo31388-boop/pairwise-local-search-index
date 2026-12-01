#!/usr/bin/env python3
"""searchidx 快速冒烟：15 个入口 f(1) + 六项修复关键不变量，逐条打印耗时与结论。

用法：
    python3 smoke_searchidx.py
    python3 -I smoke_searchidx.py
退出码 0 表示全部通过（平台验证脚本可直接调用）。
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import desktop.searchidx as m  # noqa: E402

CORE_NAMES = (
    "srch_index_delta", "srch_shard_rebuild", "srch_ime_commit",
    "srch_highlight_map", "srch_index_migrate", "srch_prewarm",
)


def main() -> int:
    failures = 0
    print("=" * 78)
    print("local-search-index 冒烟：15 个入口 f(1) 契约")
    print("=" * 78)
    for name in m.ENTRY_NAMES:
        t0 = time.perf_counter()
        try:
            r = getattr(m, name)(1)
            dt = (time.perf_counter() - t0) * 1000
            ok = isinstance(r, dict) and bool(r.get("ok"))
            extra = ""
            if name in CORE_NAMES:
                extra = f" all_met={r.get('all_requirements_met')}"
                if not r.get("all_requirements_met"):
                    ok = False
            print(f"[{'PASS' if ok else 'FAIL'}] {name:<26} {dt:8.1f}ms{extra}")
            if not ok:
                failures += 1
        except Exception as exc:  # noqa: BLE001
            failures += 1
            print(f"[FAIL] {name:<26} ERROR {type(exc).__name__}: {exc}")

    print("=" * 78)
    print("六项修复关键证据")
    print("=" * 78)
    spot_checks = [
        ("增量改名后旧名 0 命中", m.srch_index_delta(1)["fixed"]["query_hits"]["searchable"] == 0),
        ("增量与全量重建等价", m.srch_index_delta(1)["equivalence"]["equal"] is True),
        ("分片仅重建脏分片(3/8)", m.srch_shard_rebuild(1)["fixed"]["shards_rebuilt"] == 3),
        ("分片归并完整 1024", m.srch_shard_rebuild(1)["fixed"]["merge_complete"] is True
         and m.srch_shard_rebuild(1)["fixed"]["merged_bulk_hits"] == 1024),
        ("IME 拼音不触发查询", m.srch_ime_commit(1)["fixed"]["pinyin_as_keyword_count"] == 0),
        ("IME 组合结束提交你好", [q["text"] for q in m.srch_ime_commit(1)["fixed"]["queries"]] == ["你好"]),
        ("高亮映射全部对齐", m.srch_highlight_map(1)["fixed"]["all_aligned"] is True),
        ("版本迁移 v1->v3 幂等", m.srch_index_migrate(1)["fixed"]["idempotent"] is True),
        ("迁移后中文可搜", len(m.srch_index_migrate(1)["fixed"]["cjk_hits"]) == 1),
        ("后台预热就绪且命中", m.srch_prewarm(1)["fixed"]["happy_status"] == "ready"
         and m.srch_prewarm(1)["fixed"]["happy_hit_count"] >= 2),
        ("降级矩阵 6 场景全安全", m.fallback_searchidx(1)["all_safe"] is True),
        ("确定性双跑一致", m.determinism_searchidx(1)["deterministic"] is True),
        ("规范重放对账一致", m.replay_searchidx(1)["replay_matches"] is True),
    ]
    for label, ok in spot_checks:
        print(f"[{'PASS' if ok else 'FAIL'}] {label}")
        if not ok:
            failures += 1

    print("=" * 78)
    if failures:
        print(f"SMOKE FAILED: {failures} 项")
        return 1
    print("SMOKE ALL PASS —— 15 入口与六项修复不变量全部通过")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
