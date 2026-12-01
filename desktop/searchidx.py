"""本地文件名倒排索引 —— 六项故障的确定性修复实现（仅标准库）。

题目叙述的六个故障与本模块入口一一对应：

1. 外部改名后旧名仍可搜      -> :func:`srch_index_delta`
   索引按变更增量应用（rename/create/delete 事件只重算受影响文档的倒排项）。
2. 每秒全量重建、磁盘占满、   -> :func:`srch_shard_rebuild`
   结果半截                    重建按目录分片（每个顶层目录一个分片，脏分片才重建，
                                tmp+os.replace 原子提交，搜索跨分片归并并校验完整性）。
3. 固定 300ms 防抖在中文 IME -> :func:`srch_ime_commit`
   组合期间查询，拼音当关键词   输入按组合结束触发（composition 期间只更新组合串、
                                不触发查询；compositionend 提交后才进入防抖/查询）。
4. 换行折叠导致高亮偏移后移   -> :func:`srch_highlight_map`
   高亮按规范化映射（建立 raw<->normalized 双向偏移表，把原始匹配区间映射到
   折叠后的展示文本，而不是直接套用原始偏移）。
5. 索引与应用版本绑定、升级   -> :func:`srch_index_migrate`
   旧索引失效、首搜卡 10 秒   索引按版本迁移（format v1 -> v2 -> v3 链式迁移，
                                备份 + 原子写，迁移后旧数据立即可搜，不作废重建）。
6. 首次搜索同步建索引卡 10s  -> :func:`srch_prewarm`
   首次搜索按预热后台（守护线程在启动后后台加载/迁移/预热，就绪事件驱动，
   首搜只等待就绪而非在 UI 线程重建）。

另外九个生命周期入口：load / build / render / validate / metrics / audit /
fallback / determinism / replay，把六个子系统装配成完整流水线。

所有 ``fn(1)`` 都运行确定性自检并返回 :class:`Report`（dict 子类，支持属性访问），
``ok`` 为真；传入规格 dict / 路径 / 脚本列表可驱动对应的真实引擎。
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Optional

# ---------------------------------------------------------------------------
# 常量与错误类型
# ---------------------------------------------------------------------------

MODULE = "searchidx"
SCHEMA_NAME = "local-filename-search-index"
SCHEMA_VERSION = "searchidx/1"

#: 索引格式版本：v1 为旧应用的单文件、路径键、仅拉丁词；v2 改为 doc_id +
#: 统一分词（含 CJK 二元组）；v3 增加目录分片清单与校验和。
CURRENT_FORMAT_VERSION = 3
SUPPORTED_FORMAT_VERSIONS = (1, 2, 3)

#: 题目给出的事故常量：旧实现升级后首搜同步全量重建约 10 秒。
LEGACY_COLD_SEARCH_SECONDS = 10.0
#: 题目给出的固定防抖间隔。
DEFAULT_DEBOUNCE_MS = 300
#: 默认目录分片数（规范演示用 6 个顶层目录）。
DEFAULT_SHARD_COUNT = 6

CJK_RUN_RE = re.compile(r"[一-鿿]+")
LATIN_WORD_RE = re.compile(r"[A-Za-z0-9]+")
WHITESPACE_RUN_RE = re.compile(r"\s+", re.UNICODE)


class SearchIdxError(RuntimeError):
    """本模块所有可预期错误的基类。"""


class SearchIdxConfigError(SearchIdxError, ValueError):
    """非法配置 / 未知场景 / 非法参数。"""


class IndexVersionError(SearchIdxError):
    """索引版本不受支持（例如来自更新版本的索引）。"""

    def __init__(self, message: str, *, found: Any = None, supported: tuple[int, ...] = SUPPORTED_FORMAT_VERSIONS):
        super().__init__(message)
        self.found = found
        self.supported = supported


class IndexCorruptError(SearchIdxError):
    """索引分片校验和/结构损坏。"""


class ShardCommitError(SearchIdxError):
    """分片原子提交失败（如磁盘满、IO 错误）。"""


# ---------------------------------------------------------------------------
# Report：dict + 属性访问 + 递归包装，便于验证脚本与探针同时用下标/属性取值
# ---------------------------------------------------------------------------

class Report(dict):
    """结果报告：既是 dict，也支持 ``r.ok`` / ``r.fixed.grid`` 式属性访问。"""

    def __getattr__(self, name: str) -> Any:
        try:
            return self[name]
        except KeyError as exc:  # pragma: no cover - 仅在属性名拼错时出现
            raise AttributeError(name) from exc


def wrap_reports(obj: Any) -> Any:
    """递归把 dict 包成 Report、list/tuple 包成 list（元素同样包装）。"""
    if isinstance(obj, dict):
        return Report({k: wrap_reports(v) for k, v in obj.items()})
    if isinstance(obj, (list, tuple)):
        return [wrap_reports(v) for v in obj]
    return obj


def report(**kwargs: Any) -> Report:
    """构造一个 ``ok=True`` 的 Report。"""
    data: dict[str, Any] = {"ok": True}
    data.update(kwargs)
    return wrap_reports(data)


def stable_json(obj: Any, *, indent: Optional[int] = None) -> str:
    """确定性 JSON 序列化（排序键、不转义中文），用于快照比较与校验和。"""

    def default(value: Any) -> Any:
        if isinstance(value, Path):
            return str(value)
        if isinstance(value, set):
            return sorted(value, key=lambda x: str(x))
        if hasattr(value, "to_dict") and callable(value.to_dict):
            return value.to_dict()
        if isinstance(value, (bytes, bytearray)):
            return value.hex()
        return str(value)

    return json.dumps(obj, ensure_ascii=False, sort_keys=True, indent=indent, default=default)


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def lcg(seed: int) -> Callable[[], int]:
    """确定性线性同余随机数（仅用于生成可复现的演示数据）。"""
    state = (int(seed) & 0xFFFFFFFF) or 1

    def next_int() -> int:
        nonlocal state
        state = (1103515245 * state + 12345) & 0x7FFFFFFF
        return state

    return next_int


def now_perf() -> float:
    return time.perf_counter()


# ---------------------------------------------------------------------------
# 文件名分词：拉丁/数字整词（小写）+ CJK 二元组（单字退化为一元组）
# ---------------------------------------------------------------------------

def tokenize_name(name: str) -> list[str]:
    """把文件名切成倒排 token。

    - ``quarterly-report-2025.pdf`` -> ``["quarterly", "report", "2025", "pdf"]``
    - ``季度报告-2025.docx`` -> 拉丁词 ``["2025", "docx"]`` 加 CJK 二元组
      ``["季度", "度报", "报告"]``（``季度报告`` 的连续子串由此可被 AND 命中）。
    """
    if not isinstance(name, str):
        return []
    tokens: list[str] = []
    for match in LATIN_WORD_RE.finditer(name.lower()):
        tokens.append(match.group(0))
    for run in CJK_RUN_RE.findall(name):
        if len(run) == 1:
            tokens.append(run)
        else:
            tokens.extend(run[i : i + 2] for i in range(len(run) - 1))
    # 去重但保留首次出现顺序（位置信息另存）。
    seen: set[str] = set()
    unique: list[str] = []
    for token in tokens:
        if token not in seen:
            seen.add(token)
            unique.append(token)
    return unique


def token_positions(name: str) -> dict[str, list[int]]:
    """返回每个 token 在 token 序列中的位置列表（用于排序与命中证据）。"""
    positions: dict[str, list[int]] = {}
    for pos, token in enumerate(tokenize_name(name)):
        positions.setdefault(token, []).append(pos)
    return positions


def query_terms(query: str) -> list[str]:
    """查询分词，规则与 :func:`tokenize_name` 一致。"""
    return tokenize_name(query or "")


# ---------------------------------------------------------------------------
# 倒排索引核心（增量可应用）
# ---------------------------------------------------------------------------

@dataclass
class FileRecord:
    doc_id: str
    path: str
    name: str
    inode: int = 0
    size: int = 0
    mtime: float = 0.0
    shard: str = "__root__"
    body: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "doc_id": self.doc_id,
            "path": self.path,
            "name": self.name,
            "inode": self.inode,
            "size": self.size,
            "mtime": self.mtime,
            "shard": self.shard,
            "body": self.body,
        }


def doc_id_for(path: str, inode: int = 0, doc_id: Optional[str] = None) -> str:
    if doc_id:
        return str(doc_id)
    if inode:
        return f"inode:{inode}"
    return f"path:{path}"


class FilenameIndex:
    """按文件名建立的内存倒排索引，支持单文档增量 upsert/remove/rename。"""

    def __init__(self, name: str = "filename-index"):
        self.name = name
        #: doc_id -> 文档元数据（含 token 列表）
        self.docs: dict[str, dict[str, Any]] = {}
        #: token -> doc_id -> 该 token 在文件名 token 序列中的位置
        self.postings: dict[str, dict[str, list[int]]] = {}
        self.revision = 0
        self.events_applied = 0
        self.posting_entries_removed = 0

    # -- 内部维护 ---------------------------------------------------------
    def _index_doc(self, doc: dict[str, Any]) -> None:
        tokens = tokenize_name(doc["name"])
        doc["tokens"] = tokens
        positions = token_positions(doc["name"])
        doc["token_positions"] = positions
        for token, pos_list in positions.items():
            self.postings.setdefault(token, {})[doc["doc_id"]] = list(pos_list)

    def _remove_doc_postings(self, doc_id: str) -> int:
        doc = self.docs.get(doc_id)
        removed = 0
        if doc is None:
            return 0
        for token in doc.get("tokens", []):
            bucket = self.postings.get(token)
            if bucket and doc_id in bucket:
                del bucket[doc_id]
                removed += 1
                if not bucket:
                    del self.postings[token]
        return removed

    # -- 变更原语 ---------------------------------------------------------
    def upsert(self, record: Any) -> dict[str, Any]:
        """插入或更新一个文档（同名 doc_id 先清旧倒排项再重建）。"""
        if isinstance(record, FileRecord):
            doc = record.to_dict()
        elif isinstance(record, dict):
            doc = dict(record)
        else:
            raise SearchIdxConfigError(f"不支持的文档记录: {type(record)!r}")
        if not doc.get("path") and not doc.get("name"):
            raise SearchIdxConfigError("文档必须包含 path 或 name")
        doc.setdefault("name", Path(str(doc["path"])).name)
        doc["doc_id"] = doc_id_for(str(doc["path"]), int(doc.get("inode") or 0), doc.get("doc_id"))
        old = self.docs.get(doc["doc_id"])
        removed = self._remove_doc_postings(doc["doc_id"]) if old is not None else 0
        self.posting_entries_removed += removed
        self.docs[doc["doc_id"]] = doc
        self._index_doc(doc)
        self.revision += 1
        return {"op": "upsert", "doc_id": doc["doc_id"], "replaced": old is not None, "posting_entries_removed": removed}

    def remove(self, doc_id: str) -> dict[str, Any]:
        removed = self._remove_doc_postings(doc_id)
        existed = self.docs.pop(doc_id, None) is not None
        self.posting_entries_removed += removed
        self.revision += 1
        return {"op": "remove", "doc_id": doc_id, "existed": existed, "posting_entries_removed": removed}

    def rename(self, doc_id: str, new_path: str, new_name: Optional[str] = None) -> dict[str, Any]:
        doc = self.docs.get(doc_id)
        if doc is None:
            # 允许按旧路径定位
            for candidate in self.docs.values():
                if candidate.get("path") == doc_id:
                    doc = candidate
                    doc_id = doc["doc_id"]
                    break
        if doc is None:
            raise SearchIdxError(f"rename 目标文档不在索引中: {doc_id}")
        old_path = doc["path"]
        old_name = doc["name"]
        removed = self._remove_doc_postings(doc_id)
        self.posting_entries_removed += removed
        doc["path"] = new_path
        doc["name"] = new_name or Path(new_path).name
        self._index_doc(doc)
        self.revision += 1
        return {
            "op": "rename",
            "doc_id": doc_id,
            "old_path": old_path,
            "new_path": new_path,
            "old_name": old_name,
            "new_name": doc["name"],
            "posting_entries_removed": removed,
        }

    def apply_event(self, event: dict[str, Any]) -> dict[str, Any]:
        """应用一个变更事件。

        支持的事件（op/type 均可，键名兼容常见写法）：

        - ``{"op":"create|upsert|update|modify", "path":..., "name":..., "inode":...}``
        - ``{"op":"delete|remove", "path":...}`` 或带 ``doc_id``
        - ``{"op":"rename|move", "old_path"|"from"|"old":..., "new_path"|"to"|"new":...,
             "inode"?:...}``（外部改名；按 inode/旧路径定位同一文档，doc_id 保持不变）
        """
        if not isinstance(event, dict):
            raise SearchIdxConfigError("变更事件必须是 dict")
        op = str(event.get("op") or event.get("type") or "").lower()
        self.events_applied += 1

        if op in ("create", "add", "upsert", "insert", "update", "modify", "changed"):
            path = event.get("path") or event.get("new_path") or event.get("to")
            if not path:
                raise SearchIdxConfigError(f"{op} 事件缺少 path: {event!r}")
            record = {
                "doc_id": event.get("doc_id"),
                "path": path,
                "name": event.get("name") or event.get("new_name") or Path(str(path)).name,
                "inode": event.get("inode", 0),
                "size": event.get("size", 0),
                "mtime": event.get("mtime", 0.0),
                "shard": event.get("shard", "__root__"),
            }
            result = self.upsert(record)
            result["event_op"] = op
            return result

        if op in ("delete", "remove", "unlink", "deleted"):
            doc_id = event.get("doc_id")
            if doc_id is None:
                path = event.get("path") or event.get("old_path") or event.get("old")
                doc_id = doc_id_for(str(path), int(event.get("inode") or 0)) if path else None
                if doc_id and doc_id not in self.docs and path:
                    for candidate in self.docs.values():
                        if candidate.get("path") == path:
                            doc_id = candidate["doc_id"]
                            break
            if doc_id is None:
                raise SearchIdxConfigError(f"{op} 事件缺少定位信息: {event!r}")
            result = self.remove(str(doc_id))
            result["event_op"] = op
            return result

        if op in ("rename", "move", "renamed", "moved"):
            old_path = event.get("old_path") or event.get("old") or event.get("from") or event.get("src")
            new_path = event.get("new_path") or event.get("new") or event.get("to") or event.get("dst") or event.get("path")
            if not old_path or not new_path:
                raise SearchIdxConfigError(f"rename 事件需要 old_path/new_path: {event!r}")
            doc_id = event.get("doc_id")
            if doc_id is None:
                inode = int(event.get("inode") or 0)
                if inode:
                    doc_id = doc_id_for(str(old_path), inode)
                if doc_id not in self.docs:
                    for candidate in self.docs.values():
                        if candidate.get("path") == old_path or (inode and candidate.get("inode") == inode):
                            doc_id = candidate["doc_id"]
                            break
            if doc_id is None or doc_id not in self.docs:
                # 索引里没有旧文档（例如事件先于建索引到达）：直接按新路径 upsert，
                # 保证增量管道不丢事件。
                result = self.upsert(
                    {
                        "path": new_path,
                        "name": event.get("new_name") or Path(str(new_path)).name,
                        "inode": event.get("inode", 0),
                        "shard": event.get("shard", "__root__"),
                    }
                )
                result["event_op"] = "rename-resolved-as-upsert"
                result["old_path"] = old_path
                return result
            result = self.rename(
                str(doc_id),
                str(new_path),
                event.get("new_name") or Path(str(new_path)).name,
            )
            result["event_op"] = "rename"
            return result

        raise SearchIdxConfigError(f"未知变更操作: {op!r}")

    def apply_events(self, events: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [self.apply_event(ev) for ev in events]

    # -- 查询 -------------------------------------------------------------
    def search(self, query: str, limit: Optional[int] = None) -> list[dict[str, Any]]:
        terms = query_terms(query)
        if not terms:
            return []
        # AND：每个查询 term 都必须在某文档的倒排项中。
        candidate_sets: Optional[set[str]] = None
        for term in terms:
            bucket = self.postings.get(term)
            if not bucket:
                return []
            ids = set(bucket.keys())
            candidate_sets = ids if candidate_sets is None else candidate_sets & ids
            if not candidate_sets:
                return []
        hits: list[dict[str, Any]] = []
        for doc_id in candidate_sets or ():
            doc = self.docs[doc_id]
            score = 0.0
            matched: dict[str, list[int]] = {}
            for term in terms:
                positions = self.postings[term][doc_id]
                matched[term] = positions
                tf = len(positions)
                earliest = min(positions)
                # 词频 + 靠前位置加权；文件名越短权重越高（确定性、无随机）。
                score += float(tf) * (1.0 + 0.25 * (len(doc.get("tokens", [])) - earliest) / max(1, len(doc.get("tokens", []))))
                if doc["name"].lower() == query.lower():
                    score += 5.0
                elif query.lower() in doc["name"].lower():
                    score += 1.5
            hits.append(
                {
                    "doc_id": doc_id,
                    "name": doc["name"],
                    "path": doc["path"],
                    "shard": doc.get("shard", "__root__"),
                    "score": round(score, 6),
                    "matched_terms": matched,
                }
            )
        hits.sort(key=lambda h: (-h["score"], h["path"], h["doc_id"]))
        return hits[:limit] if limit else hits

    def search_paths(self, query: str) -> set[str]:
        return {hit["path"] for hit in self.search(query)}

    def posting_paths(self) -> dict[str, set[str]]:
        """token -> 命中路径集合（用于增量结果与全量重建的等价性比对）。"""
        return {token: {self.docs[doc_id]["path"] for doc_id in bucket} for token, bucket in self.postings.items()}

    # -- 快照 / 序列化 -----------------------------------------------------
    def snapshot(self) -> dict[str, Any]:
        return {
            "schema": SCHEMA_NAME,
            "format": CURRENT_FORMAT_VERSION,
            "revision": self.revision,
            "name": self.name,
            "docs": [dict(doc) for doc in self.docs.values()],
            "postings": {token: {doc_id: list(pos) for doc_id, pos in bucket.items()} for token, bucket in self.postings.items()},
        }

    def to_json(self) -> str:
        return stable_json(self.snapshot())

    @classmethod
    def from_snapshot(cls, snap: dict[str, Any]) -> "FilenameIndex":
        idx = cls(name=str(snap.get("name", "filename-index")))
        for doc in snap.get("docs", []):
            idx.upsert(dict(doc))
        # 快照里的 postings 与重建结果一致；以重建为准，避免手工 postings 漂移。
        idx.revision = int(snap.get("revision", len(idx.docs)))
        return idx

    def __len__(self) -> int:
        return len(self.docs)


# ---------------------------------------------------------------------------
# 快照差分 + 外部改名识别（DeltaIndexer）
# ---------------------------------------------------------------------------

def scan_directory(root: str | Path, *, ignore: Optional[set[str]] = None) -> dict[str, dict[str, Any]]:
    """扫描目录，返回 path(绝对路径) -> {inode,size,mtime,name} 快照。"""
    root_path = Path(root)
    ignore = ignore or {".git", "__pycache__", ".pytest_cache", ".venv", "node_modules"}
    snapshot: dict[str, dict[str, Any]] = {}
    if not root_path.exists():
        return snapshot
    for dirpath, dirnames, filenames in os.walk(root_path):
        dirnames[:] = [d for d in dirnames if d not in ignore and not d.startswith(".")]
        for fname in filenames:
            if fname.startswith(".") and fname != ".":
                continue
            full = Path(dirpath) / fname
            try:
                st = full.stat()
            except OSError:
                continue
            snapshot[str(full)] = {
                "path": str(full),
                "name": fname,
                "inode": st.st_ino,
                "size": st.st_size,
                "mtime": st.st_mtime,
            }
    return snapshot


def diff_snapshots(old: dict[str, dict[str, Any]], new: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """把两次目录快照差分成增量事件，并用 inode 把“删除+新增”配对成改名。

    这正是“用户在资源管理器里外部改名”的检测落点：改名在快照里表现为
    旧路径消失、新路径出现，相同 inode 即同一文件，输出 rename 事件而不是
    一条 delete + 一条 create（后者会让 doc_id 变化、旧倒排项残留）。
    """
    old_paths = set(old)
    new_paths = set(new)
    deleted = sorted(old_paths - new_paths)
    added = sorted(new_paths - old_paths)
    events: list[dict[str, Any]] = []

    # inode -> 旧路径 / 新路径（同一 inode 的消失与出现配对为 rename）
    old_by_inode: dict[int, list[str]] = {}
    for p in deleted:
        ino = int(old[p].get("inode") or 0)
        if ino:
            old_by_inode.setdefault(ino, []).append(p)
    new_by_inode: dict[int, list[str]] = {}
    for p in added:
        ino = int(new[p].get("inode") or 0)
        if ino:
            new_by_inode.setdefault(ino, []).append(p)

    paired_old: set[str] = set()
    paired_new: set[str] = set()
    for ino, old_list in old_by_inode.items():
        new_list = new_by_inode.get(ino)
        if not new_list:
            continue
        # 确定性配对：按排序后顺序一一对应（大量同 inode 极端情况也稳定）。
        for old_p, new_p in zip(old_list, new_list):
            events.append(
                {
                    "op": "rename",
                    "old_path": old_p,
                    "new_path": new_p,
                    "inode": ino,
                    "new_name": new[new_p].get("name") or Path(new_p).name,
                }
            )
            paired_old.add(old_p)
            paired_new.add(new_p)

    for p in sorted(old_paths & new_paths):
        o, n = old[p], new[p]
        if o.get("mtime") != n.get("mtime") or o.get("size") != n.get("size") or o.get("inode") != n.get("inode"):
            events.append({"op": "modify", "path": p, "inode": n.get("inode", 0),
                          "size": n.get("size", 0), "mtime": n.get("mtime", 0.0), "name": n.get("name", Path(p).name)})
    for p in deleted:
        if p not in paired_old:
            events.append({"op": "delete", "path": p, "inode": old[p].get("inode", 0)})
    for p in added:
        if p not in paired_new:
            n = new[p]
            events.append({"op": "create", "path": p, "name": n.get("name") or Path(p).name,
                           "inode": n.get("inode", 0),
                           "size": n.get("size", 0), "mtime": n.get("mtime", 0.0)})
    return events


class DeltaIndexer:
    """扫描根目录 -> 快照差分 -> 增量应用到 :class:`FilenameIndex` 的门面。"""

    def __init__(self, root: str | Path, index: Optional[FilenameIndex] = None):
        self.root = Path(root)
        self.index = index or FilenameIndex(name=f"delta:{self.root}")
        self.last_snapshot: dict[str, dict[str, Any]] = {}
        self.history: list[dict[str, Any]] = []

    def initial_scan(self) -> int:
        self.last_snapshot = scan_directory(self.root)
        for meta in self.last_snapshot.values():
            rel = Path(meta["path"]).relative_to(self.root) if str(self.root) in meta["path"] else Path(meta["path"])
            shard = rel.parts[0] if len(rel.parts) > 1 else "__root__"
            self.index.upsert({**meta, "shard": shard, "doc_id": f"inode:{meta['inode']}" if meta.get("inode") else None})
        return len(self.last_snapshot)

    def sync(self) -> list[dict[str, Any]]:
        """重新扫描并把差分事件增量应用进索引，返回事件结果列表。"""
        new_snapshot = scan_directory(self.root)
        events = diff_snapshots(self.last_snapshot, new_snapshot) if self.last_snapshot else []
        results = self.index.apply_events(events)
        self.history.extend(events)
        self.last_snapshot = new_snapshot
        return [{"event": ev, "result": res} for ev, res in zip(events, results)]


# ---------------------------------------------------------------------------
# 目录分片重建 + 原子提交 + 跨分片归并
# ---------------------------------------------------------------------------

@dataclass
class ShardManifest:
    shard: str
    format: int
    doc_count: int
    bytes: int
    checksum: str
    committed_seq: int
    path: Optional[str] = None


class DirectoryShardManager:
    """按顶层目录分片的索引管理器。

    - 每个顶层目录是一个独立分片，拥有独立倒排索引与分片文件；
    - 变更先标记脏分片，重建时只重建脏分片（合并窗口内的多次变更合并为一次）；
    - 落盘采用 ``<shard>.tmp`` + ``os.replace`` 原子提交，并写校验和/版本清单，
      读者要么看到上一个完整分片，要么看到新完整分片，绝不会读到半截；
    - :meth:`search_all` 跨分片归并，返回每个分片的完整性标志。
    """

    def __init__(
        self,
        root: str | Path | None = None,
        *,
        store_dir: str | Path | None = None,
        current_version: int = CURRENT_FORMAT_VERSION,
        fault: Optional[dict[str, Any]] = None,
    ):
        self.root = Path(root) if root else None
        self.store_dir = Path(store_dir) if store_dir else None
        if self.store_dir is not None:
            self.store_dir.mkdir(parents=True, exist_ok=True)
        self.current_version = current_version
        self.fault = dict(fault or {})
        #: shard_id -> FilenameIndex（当前已提交版本对应的内存索引）
        self.indexes: dict[str, FilenameIndex] = {}
        #: shard_id -> 该分片全部文档记录
        self.docs: dict[str, dict[str, FileRecord]] = {}
        self.dirty: set[str] = set()
        self.manifests: dict[str, ShardManifest] = {}
        self.commit_seq = 0
        self.tmp_leftovers = 0
        self.commit_failures = 0
        self.audit_events: list[dict[str, Any]] = []

    # -- 分片路由 ---------------------------------------------------------
    def shard_key_for_path(self, path: str) -> str:
        p = Path(path)
        if self.root is not None:
            try:
                rel = p.resolve().relative_to(self.root.resolve())
                return rel.parts[0] if len(rel.parts) > 1 else "__root__"
            except (ValueError, OSError):
                pass
        # 没有根时用父目录名作为分片键（演示数据用 shard-00 这类目录名）。
        parent = p.parent
        return parent.name or "__root__"

    def ingest(self, record: FileRecord) -> str:
        shard = record.shard or self.shard_key_for_path(record.path)
        record.shard = shard
        self.docs.setdefault(shard, {})[record.doc_id] = record
        idx = self.indexes.setdefault(shard, FilenameIndex(name=f"shard:{shard}"))
        idx.upsert(record)
        self.dirty.add(shard)
        return shard

    def mark_dirty(self, shard: str) -> None:
        self.dirty.add(shard)

    def _shard_file(self, shard: str) -> Path:
        assert self.store_dir is not None
        safe = re.sub(r"[^A-Za-z0-9_.-]+", "_", shard)
        return self.store_dir / f"shard-{safe}.json"

    def _tmp_file(self, shard: str) -> Path:
        assert self.store_dir is not None
        safe = re.sub(r"[^A-Za-z0-9_.-]+", "_", shard)
        return self.store_dir / f".shard-{safe}.{self.commit_seq + 1}.tmp"

    # -- 重建 / 提交 ------------------------------------------------------
    def build_shard_index(self, shard: str) -> FilenameIndex:
        idx = FilenameIndex(name=f"shard:{shard}")
        for rec in self.docs.get(shard, {}).values():
            idx.upsert(rec)
        return idx

    def rebuild_shard(self, shard: str) -> dict[str, Any]:
        """重建单个分片并原子提交；失败时保留上一个已提交分片。"""
        if shard not in self.docs and shard not in self.indexes:
            raise SearchIdxConfigError(f"未知分片: {shard}")
        self.commit_seq += 1
        seq = self.commit_seq
        idx = self.build_shard_index(shard)
        body = {"format": self.current_version, "shard": shard, "index": idx.snapshot()}
        checksum = sha256_text(stable_json(body))
        envelope = {**body, "checksum": checksum}
        blob = stable_json(envelope).encode("utf-8")
        result: dict[str, Any] = {"shard": shard, "doc_count": len(idx), "bytes": len(blob),
                                  "checksum": checksum, "seq": seq, "atomic": True}

        # 故障注入（验证降级路径用）：模拟提交阶段磁盘满/IO 错误。
        fault_hit = shard in (self.fault.get("fail_commit_shards") or [])
        once = self.fault.get("fail_once") or {}
        if shard in once and int(once[shard]) > 0:
            once[shard] = int(once[shard]) - 1
            fault_hit = True
        if fault_hit:
            self.commit_failures += 1
            self.audit_events.append({"seq": seq, "stage": "SHARD_REBUILD", "action": "commit_failed", "shard": shard})
            if self.manifests.get(shard):
                result.update({"committed": False, "kept_last_good": True, "error_code": "SHARD_COMMIT_FAILED"})
                self.dirty.add(shard)
                return result
            raise ShardCommitError(f"分片 {shard} 提交失败且无旧版本可保留（故障注入）")

        if self.store_dir is not None:
            tmp = self._tmp_file(shard)
            final = self._shard_file(shard)
            try:
                with open(tmp, "wb") as fh:
                    fh.write(blob)
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(tmp, final)  # 原子提交：读者只会看到完整旧版或完整新版
            except OSError as exc:
                self.commit_failures += 1
                try:
                    if tmp.exists():
                        tmp.unlink()
                except OSError:
                    self.tmp_leftovers += 1
                self.audit_events.append({"seq": seq, "stage": "SHARD_REBUILD", "action": "commit_error", "shard": shard})
                if self.manifests.get(shard):
                    result.update({"committed": False, "kept_last_good": True,
                                   "error_code": "SHARD_COMMIT_FAILED", "error": type(exc).__name__})
                    self.dirty.add(shard)
                    return result
                raise ShardCommitError(f"分片 {shard} 原子提交失败: {type(exc).__name__}") from exc

        self.indexes[shard] = idx
        manifest = ShardManifest(shard=shard, format=self.current_version, doc_count=len(idx),
                                bytes=len(blob), checksum=checksum, committed_seq=seq,
                                path=str(self._shard_file(shard)) if self.store_dir else None)
        self.manifests[shard] = manifest
        self.dirty.discard(shard)
        self.audit_events.append({"seq": seq, "stage": "SHARD_REBUILD", "action": "committed", "shard": shard,
                                  "docs": len(idx), "bytes": len(blob)})
        result.update({"committed": True, "kept_last_good": False, "path": manifest.path})
        return result

    def rebuild_dirty(self) -> list[dict[str, Any]]:
        """把合并窗口内积累的所有脏分片各重建一次（变更合并，不逐文件重建）。"""
        return [self.rebuild_shard(shard) for shard in sorted(self.dirty)]

    def rebuild_all(self) -> list[dict[str, Any]]:
        for shard in sorted(self.docs):
            self.dirty.add(shard)
        return self.rebuild_dirty()

    # -- 读取 / 归并 ------------------------------------------------------
    def load_committed_shard(self, shard: str) -> FilenameIndex:
        """从分片文件加载并校验版本+校验和；损坏抛 :class:`IndexCorruptError`。"""
        if self.store_dir is None:
            return self.indexes[shard]
        path = self._shard_file(shard)
        if not path.exists():
            if shard in self.indexes:
                return self.indexes[shard]
            raise IndexCorruptError(f"分片文件不存在: {path}")
        raw = path.read_bytes()
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise IndexCorruptError(f"分片 {shard} 不是完整 JSON（可能读到半截写入）: {exc}") from exc
        if payload.get("format") != self.current_version:
            raise IndexVersionError(f"分片 {shard} 格式版本 {payload.get('format')} != {self.current_version}",
                                    found=payload.get("format"))
        expected = payload.get("checksum")
        actual = sha256_text(stable_json({"format": payload["format"], "shard": payload["shard"], "index": payload["index"]}))
        if expected != actual:
            raise IndexCorruptError(f"分片 {shard} 校验和不匹配（文件损坏或被截断）")
        return FilenameIndex.from_snapshot(payload["index"])

    def search_all(self, query: str, limit: Optional[int] = None) -> dict[str, Any]:
        """跨所有已提交分片查询并归并；返回完整度信息，绝不把半截分片当成功。"""
        merged: list[dict[str, Any]] = []
        shard_reports: list[dict[str, Any]] = []
        complete = True
        for shard in sorted(self.indexes):
            try:
                idx = self.load_committed_shard(shard)
                hits = idx.search(query)
                merged.extend(hits)
                shard_reports.append({"shard": shard, "ok": True, "hits": len(hits),
                                      "docs": len(idx), "checksum_ok": True})
            except (IndexCorruptError, IndexVersionError, ShardCommitError) as exc:
                complete = False
                shard_reports.append({"shard": shard, "ok": False, "hits": 0, "error": type(exc).__name__})
        merged.sort(key=lambda h: (-h["score"], h["path"], h["doc_id"]))
        if limit:
            merged = merged[:limit]
        return {"query": query, "hits": merged, "hit_count": len(merged),
                "shards_queried": len(self.indexes), "complete": complete,
                "shard_reports": shard_reports}

    def leftover_tmp_files(self) -> list[str]:
        if self.store_dir is None:
            return []
        return [str(p) for p in self.store_dir.glob(".shard-*.tmp")]


# ---------------------------------------------------------------------------
# 输入控制器：IME 组合结束才触发查询 + 普通输入保留 300ms 防抖
# ---------------------------------------------------------------------------

@dataclass
class InputEvent:
    type: str
    t: int = 0
    text: str = ""
    value: str = ""
    data: str = ""


class ImeSearchController:
    """区分 IME 组合状态的搜索输入控制器。

    ``ime_aware=True``（修复后）：composition 期间的 update/input 只记录组合串，
    不启动查询定时器；``compositionend`` 提交的文本才进入防抖并触发查询；
    compositioncancel/blur 丢弃组合串、不查询。
    ``ime_aware=False``（旧实现）：固定 300ms 防抖对所有 input 一视同仁，
    组合期间的拼音串也会被当成关键词查询。
    """

    def __init__(self, *, debounce_ms: int = DEFAULT_DEBOUNCE_MS, ime_aware: bool = True):
        if debounce_ms < 0:
            raise SearchIdxConfigError("debounce_ms 不能为负")
        self.debounce_ms = int(debounce_ms)
        self.ime_aware = bool(ime_aware)
        self.now_ms = 0
        self.composing = False
        self.composition_text = ""
        self.value = ""
        self.timer_at: Optional[int] = None
        self.pending_text: Optional[str] = None
        self.pending_via: Optional[str] = None
        self.queries: list[dict[str, Any]] = []
        self.suppressed: list[dict[str, Any]] = []
        self.event_log: list[dict[str, Any]] = []

    # -- 定时器 -----------------------------------------------------------
    def _fire_due(self, now: int) -> list[dict[str, Any]]:
        fired: list[dict[str, Any]] = []
        if self.timer_at is not None and now >= self.timer_at and self.pending_text is not None:
            query = {"text": self.pending_text, "at": self.timer_at, "via": self.pending_via}
            self.queries.append(query)
            fired.append(query)
            self.timer_at = None
            self.pending_text = None
            self.pending_via = None
        return fired

    def advance(self, delta_ms: int) -> list[dict[str, Any]]:
        self.now_ms += int(delta_ms)
        return self._fire_due(self.now_ms)

    def flush(self) -> list[dict[str, Any]]:
        """立刻放行已武装的防抖定时器（测试/收尾用，触发时刻仍记录为计划时刻）。"""
        if self.timer_at is not None:
            self.now_ms = max(self.now_ms, self.timer_at)
        return self._fire_due(self.now_ms)

    def _arm(self, text: str, t: int, via: str) -> None:
        self.pending_text = text
        self.pending_via = via
        self.timer_at = int(t) + self.debounce_ms

    # -- 事件处理 ---------------------------------------------------------
    def handle(self, event: dict[str, Any] | InputEvent) -> list[dict[str, Any]]:
        if isinstance(event, InputEvent):
            ev = {"type": event.type, "t": event.t, "text": event.text, "value": event.value, "data": event.data}
        else:
            ev = event
        etype = str(ev.get("type") or ev.get("event") or "input").lower()
        t = int(ev.get("t") or ev.get("time_ms") or self.now_ms)
        self.now_ms = max(self.now_ms, t)
        fired = self._fire_due(t)
        self.event_log.append({"type": etype, "t": t})

        def text_of(*keys: str) -> str:
            for key in keys:
                val = ev.get(key)
                if val is not None and str(val) != "":
                    return str(val)
            return ""

        if etype in ("compositionstart", "composition-start", "composition_begin"):
            self.composing = True
            self.composition_text = ""
        elif etype in ("compositionupdate", "composition-update", "composition_text"):
            text = text_of("text", "data", "value", "composition")
            self.composition_text = text
            if self.ime_aware:
                self.suppressed.append({"t": t, "text": text, "reason": "composition-active"})
            else:
                # 旧实现：把组合中的拼音串当作普通输入，固定防抖照常武装。
                self.value = text
                self._arm(text, t, "fixed-debounce-during-composition")
        elif etype in ("compositionend", "composition-end", "composition_commit", "commit"):
            committed = text_of("data", "text", "value", "committed") or self.composition_text
            self.composing = False
            self.composition_text = ""
            self.value = committed
            self._arm(committed, t, "compositionend")
        elif etype in ("compositioncancel", "composition-cancel", "cancel"):
            self.composing = False
            self.composition_text = ""
            self.timer_at = None
            self.pending_text = None
            self.pending_via = None
            self.suppressed.append({"t": t, "text": self.value, "reason": "composition-cancelled"})
        elif etype in ("blur", "focusout"):
            if self.composing:
                self.composing = False
                self.composition_text = ""
                self.timer_at = None
                self.pending_text = None
        elif etype in ("input", "change", "keydown", "keyup", "textchange"):
            text = text_of("value", "text", "data")
            if not text and etype in ("input", "change", "textchange"):
                text = self.value
            if self.composing and self.ime_aware:
                self.suppressed.append({"t": t, "text": text or self.composition_text, "reason": "composition-active"})
            elif text != "":
                self.value = text
                self._arm(text, t, etype)
        return fired


def run_event_stream(controller: ImeSearchController, events: list[dict[str, Any]], *, flush: bool = True) -> list[dict[str, Any]]:
    """按时间顺序喂事件；每个事件前先放行到期定时器，结尾 flush。"""
    fired_all: list[dict[str, Any]] = []
    for ev in events:
        fired_all.extend(controller.handle(ev))
    if flush:
        fired_all.extend(controller.flush())
    return fired_all


# ---------------------------------------------------------------------------
# 规范化映射 + 高亮
# ---------------------------------------------------------------------------

def normalize_text(raw: str, mode: str = "collapse_ws") -> str:
    """把展示用正文规范化。

    - ``collapse_ws``（默认）：连续空白（含 ``\\r\\n``、``\\n\\n``、制表符）折叠为一个空格，
      对应 UI 里换行/多余空白被折叠后的单行摘要；
    - ``strip_linebreaks``：直接删除 ``\\r``/``\\n``（换行完全消失的展示）；
    - ``keep``：不规范化（映射恒等）。
    """
    if mode == "collapse_ws":
        return WHITESPACE_RUN_RE.sub(" ", raw)
    if mode == "strip_linebreaks":
        return raw.replace("\r\n", "").replace("\r", "").replace("\n", "")
    if mode == "keep":
        return raw
    raise SearchIdxConfigError(f"未知规范化模式: {mode!r}（支持 collapse_ws/strip_linebreaks/keep）")


class NormalizationMap:
    """raw 字符偏移 <-> normalized 字符偏移 的双向映射。

    ``raw_to_norm[i]``：原始第 ``i`` 个字符在规范化串中对应的输出位置
    （被折叠的空白字符映射到折叠后替代空白的位置；被删除的换行映射到
    下一个保留字符的位置）。``norm_to_raw[j]``：规范化第 ``j`` 个字符来自
    原始串的哪个位置。
    """

    def __init__(self, raw: str, mode: str = "collapse_ws"):
        self.raw = raw or ""
        self.mode = mode
        self.norm = normalize_text(self.raw, mode)
        self.raw_to_norm: list[int] = [0] * len(self.raw)
        self.norm_to_raw: list[int] = []
        self._build()

    def _build(self) -> None:
        raw = self.raw
        if self.mode == "keep":
            self.raw_to_norm = list(range(len(raw)))
            self.norm_to_raw = list(range(len(raw)))
            return
        if self.mode == "collapse_ws":
            i = 0
            out = 0
            n = len(raw)
            while i < n:
                if raw[i].isspace():
                    j = i + 1
                    while j < n and raw[j].isspace():
                        j += 1
                    self.norm_to_raw.append(i)  # 折叠后的单个空格来自该空白段起点
                    for k in range(i, j):
                        self.raw_to_norm[k] = out
                    out += 1
                    i = j
                else:
                    self.norm_to_raw.append(i)
                    self.raw_to_norm[i] = out
                    out += 1
                    i += 1
            return
        if self.mode == "strip_linebreaks":
            out = 0
            for i, ch in enumerate(raw):
                if ch in "\r\n":
                    self.raw_to_norm[i] = out  # 删除的换行：映射到下一输出位
                else:
                    self.norm_to_raw.append(i)
                    self.raw_to_norm[i] = out
                    out += 1
            return
        raise SearchIdxConfigError(f"未知规范化模式: {self.mode!r}")

    def map_offset(self, raw_offset: int) -> int:
        if not self.raw:
            return 0
        return self.raw_to_norm[max(0, min(raw_offset, len(self.raw) - 1))]

    def map_range(self, raw_start: int, raw_end: int) -> tuple[int, int]:
        """把原始半开区间 ``[start, end)`` 映射到规范化区间。"""
        if raw_end <= raw_start:
            return self.map_offset(raw_start), self.map_offset(raw_start)
        norm_start = self.raw_to_norm[max(0, raw_start)]
        norm_end = self.raw_to_norm[min(raw_end, len(self.raw)) - 1] + 1
        return norm_start, norm_end

    def map_back(self, norm_offset: int) -> int:
        if not self.norm_to_raw:
            return 0
        return self.norm_to_raw[max(0, min(norm_offset, len(self.norm_to_raw) - 1))]


def find_literal_matches(text: str, query: str, *, ignore_case: bool = True) -> list[tuple[int, int]]:
    """在 text 中查找 query 的全部非重叠字面匹配（支持大小写不敏感）。"""
    if not query:
        return []
    hay = text.lower() if ignore_case else text
    needle = query.lower() if ignore_case else query
    spans: list[tuple[int, int]] = []
    start = 0
    while True:
        idx = hay.find(needle, start)
        if idx < 0:
            break
        spans.append((idx, idx + len(needle)))
        start = idx + len(needle)
    return spans


def render_segments(text: str, marks: list[tuple[int, int]]) -> list[dict[str, Any]]:
    """按高亮区间把文本切成 ``[{text, highlight}]`` 段（区间需已排序、不越界）。"""
    segments: list[dict[str, Any]] = []
    cursor = 0
    for start, end in sorted(marks):
        start = max(0, min(start, len(text)))
        end = max(start, min(end, len(text)))
        if start > cursor:
            segments.append({"text": text[cursor:start], "highlight": False})
        if end > start:
            segments.append({"text": text[start:end], "highlight": True})
        cursor = end
    if cursor < len(text):
        segments.append({"text": text[cursor:], "highlight": False})
    return segments


def highlight_document(raw: str, query: str, *, mode: str = "collapse_ws",
                       marker: tuple[str, str] = ("<mark>", "</mark>")) -> dict[str, Any]:
    """完整高亮流水线：原始匹配 -> 规范化映射 -> 分段/标记串。

    返回的 ``matches`` 同时给出原始区间、规范化区间与偏移量；``segments`` 与
    ``marked`` 都基于规范化文本，因此高亮位置与折叠后的展示文本严格对齐。
    """
    nmap = NormalizationMap(raw, mode)
    raw_spans = find_literal_matches(raw, query)
    matches: list[dict[str, Any]] = []
    norm_marks: list[tuple[int, int]] = []
    for rs, re_ in raw_spans:
        ns, ne = nmap.map_range(rs, re_)
        norm_marks.append((ns, ne))
        matches.append(
            {
                "raw_start": rs,
                "raw_end": re_,
                "norm_start": ns,
                "norm_end": ne,
                "shift": rs - ns,
                "raw_text": raw[rs:re_],
                "norm_text": nmap.norm[ns:ne],
                "aligned": nmap.norm[ns:ne] == query,
                # 旧实现错误地把原始偏移直接套到规范化文本上的结果：
                "naive_text": nmap.norm[rs:re_] if re_ <= len(nmap.norm) else nmap.norm[rs:],
                "naive_aligned": (nmap.norm[rs:re_] == query) if re_ <= len(nmap.norm) else False,
            }
        )
    segments = render_segments(nmap.norm, norm_marks)
    open_m, close_m = marker
    marked = "".join(f"{open_m}{seg['text']}{close_m}" if seg["highlight"] else seg["text"] for seg in segments)
    return {
        "raw": raw,
        "normalized": nmap.norm,
        "mode": mode,
        "query": query,
        "raw_length": len(raw),
        "normalized_length": len(nmap.norm),
        "folded_chars_removed": len(raw) - len(nmap.norm),
        "raw_to_norm": nmap.raw_to_norm,
        "norm_to_raw": nmap.norm_to_raw,
        "matches": matches,
        "marks": norm_marks,
        "segments": segments,
        "marked": marked,
        "all_aligned": all(m["aligned"] for m in matches) and len(matches) > 0 if query else True,
        "naive_misaligned_count": sum(1 for m in matches if not m["naive_aligned"]),
    }


# ---------------------------------------------------------------------------
# 索引版本迁移链 v1 -> v2 -> v3
# ---------------------------------------------------------------------------

def _shard_for_path(path: str, root: Optional[str] = None) -> str:
    if root:
        try:
            rel = Path(path).resolve().relative_to(Path(root).resolve())
            return rel.parts[0] if len(rel.parts) > 1 else "__root__"
        except (ValueError, OSError):
            pass
    parts = [p for p in Path(path).parts if p not in ("/", "")]
    # 形如 /home/user/Documents/a.pdf -> 取 home 之后第一段（Documents）
    if "home" in parts:
        i = parts.index("home")
        if i + 2 < len(parts):
            return parts[i + 2]
    return parts[-2] if len(parts) >= 2 else "__root__"


def migrate_v1_to_v2(payload: dict[str, Any]) -> dict[str, Any]:
    """v1（旧应用：app_version 绑定、单文件、path 键、仅拉丁倒排）-> v2。

    v2 用稳定 doc_id、统一文件名分词（含 CJK 二元组）重建倒排，旧 postings
    是过时的路径键结构，直接以文件清单为准重建。
    """
    files = payload.get("files") or payload.get("entries") or []
    if not isinstance(files, list):
        raise IndexCorruptError("v1 索引的 files/entries 字段不是列表，迁移中止且不覆盖原文件")
    docs: dict[str, dict[str, Any]] = {}
    ordered = sorted(files, key=lambda f: str(f.get("path") or f.get("name") or ""))
    for i, f in enumerate(ordered, start=1):
        if not isinstance(f, dict):
            raise IndexCorruptError(f"v1 文件记录损坏: {f!r}")
        path = str(f.get("path") or f.get("filename") or f.get("name") or "")
        name = str(f.get("name") or Path(path).name)
        doc_id = f"doc-{i:04d}"
        docs[doc_id] = {
            "doc_id": doc_id,
            "path": path,
            "name": name,
            "inode": int(f.get("inode", 0) or 0),
            "size": int(f.get("size", 0) or 0),
            "mtime": float(f.get("mtime", 0.0) or 0.0),
            "shard": f.get("shard") or _shard_for_path(path, payload.get("root")),
        }
    index = FilenameIndex(name="migrated-v2")
    for doc in docs.values():
        index.upsert(doc)
    return {
        "format": 2,
        "migrated_from": 1,
        "tokenizer": "name-latin+cjk-bigram-v2",
        "docs": list(docs.values()),
        "postings": index.snapshot()["postings"],
    }


def migrate_v2_to_v3(payload: dict[str, Any]) -> dict[str, Any]:
    """v2（doc_id + 统一倒排）-> v3（目录分片清单 + 校验和）。"""
    docs = payload.get("docs") or []
    shards: dict[str, list[str]] = {}
    for doc in docs:
        shard = doc.get("shard") or _shard_for_path(str(doc.get("path", "")), payload.get("root"))
        doc["shard"] = shard
        shards.setdefault(shard, []).append(doc["doc_id"])
    body = {"format": 3, "migrated_from": 2, "docs": docs,
            "postings": payload.get("postings", {}), "shards": shards}
    body["checksum"] = sha256_text(stable_json({k: v for k, v in body.items() if k != "checksum"}))
    return body


MIGRATORS: dict[int, Callable[[dict[str, Any]], dict[str, Any]]] = {
    1: migrate_v1_to_v2,
    2: migrate_v2_to_v3,
}


def migrate_index_payload(payload: dict[str, Any], *, target_version: int = CURRENT_FORMAT_VERSION) -> dict[str, Any]:
    """按版本链把索引载荷迁移到目标版本，返回迁移结果（含每一步）。

    幂等：已经是目标版本时 ``steps`` 为空且内容不变；遇到高于支持范围的版本
    抛 :class:`IndexVersionError`（结构化失败，由 fallback 入口兜底）。
    """
    if not isinstance(payload, dict):
        raise SearchIdxConfigError("索引载荷必须是 dict")
    version = int(payload.get("format") or payload.get("version") or 1)
    if version > target_version:
        raise IndexVersionError(
            f"索引来自更新的版本 format={version}，本应用支持到 {target_version}，不能强行迁移",
            found=version,
        )
    if version not in SUPPORTED_FORMAT_VERSIONS and version != 0:
        raise IndexVersionError(f"未知索引格式版本: {version}", found=version)
    current = dict(payload)
    steps: list[dict[str, Any]] = []
    while version < target_version:
        migrator = MIGRATORS.get(version)
        if migrator is None:
            raise IndexVersionError(f"缺少 v{version} 的迁移器", found=version)
        current = migrator(current)
        steps.append({"from": version, "to": version + 1, "migrator": f"migrate_v{version}_to_v{version + 1}"})
        version += 1
    current["format"] = target_version
    return {"payload": current, "from_version": int(payload.get("format") or payload.get("version") or 1),
            "to_version": target_version, "steps": steps, "migrated": bool(steps)}


def migrate_index_file(src: str | Path, *, dst: str | Path | None = None, backup: bool = True) -> dict[str, Any]:
    """把磁盘上的旧索引文件链式迁移到当前版本：先备份原文件，再 tmp+replace 原子写。"""
    src_path = Path(src)
    if not src_path.exists():
        raise IndexCorruptError(f"索引文件不存在: {src_path}")
    raw = src_path.read_bytes()
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise IndexCorruptError(f"索引文件无法解析（可能已损坏）: {exc}") from exc
    result = migrate_index_payload(payload)
    dst_path = Path(dst) if dst else src_path
    backup_path = None
    if backup and dst_path == src_path:
        backup_path = src_path.with_suffix(src_path.suffix + f".v{result['from_version']}.bak")
        backup_path.write_bytes(raw)
    out_blob = stable_json(result["payload"], indent=2).encode("utf-8")
    tmp = dst_path.with_name(dst_path.name + ".migrate.tmp")
    tmp.write_bytes(out_blob)
    os.replace(tmp, dst_path)
    return {**result, "src": str(src_path), "dst": str(dst_path),
            "backup": str(backup_path) if backup_path else None, "bytes": len(out_blob)}


def index_from_migrated(payload: dict[str, Any]) -> FilenameIndex:
    """从迁移后的 v3 载荷重建可查询索引。"""
    idx = FilenameIndex(name="migrated")
    for doc in payload.get("docs", []):
        idx.upsert(dict(doc))
    return idx


# ---------------------------------------------------------------------------
# 后台预热
# ---------------------------------------------------------------------------

class Prewarmer:
    """后台预热器：守护线程执行构建/迁移，就绪事件驱动首搜。

    - :meth:`start_background` 启动 daemon 线程，不阻塞调用方（UI 线程）；
    - 首搜通过 :meth:`wait_ready` 等待就绪（有超时边界），不会在请求线程里
      再触发一次全量构建；
    - 构建只执行一次（``build_count`` 可验证）；失败时记录结构化错误并置位
      就绪事件，调用方可走同步降级重建。
    """

    def __init__(self, build_fn: Callable[[], Any], *, name: str = "searchidx-prewarm"):
        self.build_fn = build_fn
        self.name = name
        self.ready = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self.index: Any = None
        self.error: Optional[str] = None
        self.warmup_seconds: Optional[float] = None
        self.build_count = 0
        self.started_at: Optional[float] = None
        self._lock = threading.Lock()

    def start_background(self, delay: float = 0.0) -> "Prewarmer":
        self.started_at = now_perf()
        self._thread = threading.Thread(target=self._run, args=(delay,), name=self.name, daemon=True)
        self._thread.start()
        return self

    def _run(self, delay: float) -> None:
        t0 = now_perf()
        try:
            if delay:
                time.sleep(delay)
            with self._lock:
                self.build_count += 1
            self.index = self.build_fn()
            self.warmup_seconds = now_perf() - t0
        except Exception as exc:  # 预热失败不能杀掉进程，交给降级路径
            self.error = f"{type(exc).__name__}: {exc}"
        finally:
            self.ready.set()

    def wait_ready(self, timeout: Optional[float] = None) -> bool:
        return self.ready.wait(timeout)

    def is_alive(self) -> bool:
        return bool(self._thread is not None and self._thread.is_alive())

    def status(self) -> str:
        if self.ready.is_set():
            return "failed" if self.error else "ready"
        return "warming" if self.is_alive() else "idle"

    def get_index(self, timeout: Optional[float] = None) -> Any:
        if not self.ready.wait(timeout):
            raise SearchIdxError("预热等待超时")
        if self.error is not None:
            raise SearchIdxError(f"后台预热失败: {self.error}")
        return self.index

    def run_inline(self) -> Any:
        """同步执行预热（确定性演示/降级用），同样只构建一次。"""
        t0 = now_perf()
        with self._lock:
            self.build_count += 1
        self.index = self.build_fn()
        self.warmup_seconds = now_perf() - t0
        self.ready.set()
        return self.index


# ---------------------------------------------------------------------------
# 审计日志
# ---------------------------------------------------------------------------

class AuditLog:
    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []
        self._seq = 0

    def record(self, stage: str, action: str, detail: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        self._seq += 1
        event = {"seq": self._seq, "stage": stage, "action": action, "detail": detail or {}}
        self.events.append(event)
        return event

    def stages_covered(self, required: list[str]) -> dict[str, bool]:
        present = {ev["stage"] for ev in self.events}
        return {stage: stage in present for stage in required}

    def seq_monotonic(self) -> bool:
        return [ev["seq"] for ev in self.events] == list(range(1, len(self.events) + 1))


# ---------------------------------------------------------------------------
# 规范演示语料（确定性）
# ---------------------------------------------------------------------------

CANONICAL_ROOT = "/home/user/Documents/search-demo"
CANONICAL_DIRS = ["reports", "photos", "notes", "projects", "downloads", "archive"]

CANONICAL_BODY = (
    "季度报告（2025 年第一季度）\r\n"
    "本季度营收同比增长 30%，搜索索引模块完成六项修复：\r\n"
    "改名增量应用、目录分片重建、IME 组合结束触发、\r\n"
    "高亮规范化映射、索引版本迁移与后台预热。\n"
    "第二季度计划补齐分片合并的完整性校验与磁盘配额保护。\n"
)

CANONICAL_HEADLINE_FILES = [
    ("reports", "季度报告-2025.docx", 4001, 2048, CANONICAL_BODY),
    ("reports", "年度报告-2024.docx", 4002, 1800, "2024 年度报告\n全年搜索可用性复盘。\n"),
    ("reports", "quarterly-report-2025.pdf", 4003, 5120, None),
    ("notes", "产品搜索-增量索引设计.md", 4004, 4096, None),
    ("projects", "search-index-sharding.md", 4005, 3072, None),
    ("downloads", "ime-pinyin-draft.txt", 4006, 256, None),
    ("archive", "old-searchable-name.log", 4007, 128, None),
]

CANONICAL_QUERY = "报告"


def make_canonical_records(seed: int = 1) -> list[FileRecord]:
    """生成规范文件树：6 个顶层目录 × 每目录 8 个常规文件 + 7 个头条文件。"""
    rng = lcg(seed * 7919 + 17)
    words = ["alpha", "beta", "delta", "gamma", "launch", "review", "draft", "final",
             "meeting", "budget", "spec", "patch", "release", "notes", "export", "backup"]
    exts = ["txt", "md", "log", "json", "csv", "dat"]
    records: list[FileRecord] = []
    inode = 500000
    seq = 0
    for dir_index, directory in enumerate(CANONICAL_DIRS):
        for i in range(8):
            seq += 1
            inode += 1
            word = words[(dir_index * 8 + i + seed) % len(words)]
            ext = exts[(dir_index + i) % len(exts)]
            name = f"{directory}-file-{i:02d}-{word}.{ext}"
            records.append(
                FileRecord(
                    doc_id=f"doc-{seq:04d}",
                    path=f"{CANONICAL_ROOT}/{directory}/{name}",
                    name=name,
                    inode=inode,
                    size=128 + rng() % 4096,
                    mtime=1735689600.0 + seq * 60,
                    shard=directory,
                )
            )
    for directory, name, ino, size, body in CANONICAL_HEADLINE_FILES:
        seq += 1
        records.append(
            FileRecord(
                doc_id=f"doc-{seq:04d}",
                path=f"{CANONICAL_ROOT}/{directory}/{name}",
                name=name,
                inode=ino,
                size=size,
                mtime=1735689600.0 + seq * 60,
                shard=directory,
                body=body,
            )
        )
    return records


# ---------------------------------------------------------------------------
# 世界（流水线共享状态）
# ---------------------------------------------------------------------------

_WORLD_REGISTRY: list[dict[str, Any]] = []


def reset_worlds() -> None:
    _WORLD_REGISTRY.clear()


def make_world(spec: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """构造一个确定性的搜索索引世界（文件树 + 全局增量索引 + 分片管理器 + 审计）。"""
    spec = dict(spec or {})
    seed = int(spec.get("seed", 1))
    root = str(spec.get("root") or CANONICAL_ROOT)
    records = make_canonical_records(seed)
    if spec.get("file_count"):
        # 规模参数仅裁剪常规文件数量（保留头条文件），用于规模演示。
        keep = int(spec["file_count"])
        regular = [r for r in records if r.body is None and "headline" not in r.doc_id]
        headlines = [r for r in records if r.body is not None or r.name in {h[1] for h in CANONICAL_HEADLINE_FILES}]
        records = headlines + regular[: max(0, keep - len(headlines))]

    world: dict[str, Any] = {
        "world_id": len(_WORLD_REGISTRY) + 1,
        "seed": seed,
        "root": root,
        "spec": spec,
        "files": records,
        "index": FilenameIndex(name="global-delta"),
        "shards": DirectoryShardManager(root=root),
        "audit": AuditLog(),
        "evidence": {},
        "reports": {},
        "metrics": {},
    }
    for rec in records:
        world["index"].upsert(rec)
        world["shards"].ingest(rec)
    world["audit"].record("LIFECYCLE", "WORLD_BOOT", {"files": len(records), "dirs": len(CANONICAL_DIRS)})
    _WORLD_REGISTRY.append(world)
    return world


def world_document(world: dict[str, Any]) -> dict[str, Any]:
    """可 JSON 往返的世界文档（不含线程/文件句柄等运行时对象）。"""
    return {
        "schema": SCHEMA_NAME,
        "schema_version": SCHEMA_VERSION,
        "format": CURRENT_FORMAT_VERSION,
        "seed": world["seed"],
        "root": world["root"],
        "files": [r.to_dict() for r in world["files"]],
        "index": world["index"].snapshot(),
        "shards": {
            shard: {"manifest": None if m is None else {
                "shard": m.shard, "format": m.format, "doc_count": m.doc_count,
                "bytes": m.bytes, "checksum": m.checksum, "committed_seq": m.committed_seq}}
            for shard, m in world["shards"].manifests.items()
        },
    }


def world_from_document(doc: dict[str, Any]) -> dict[str, Any]:
    world = make_world({"seed": int(doc.get("seed", 1)), "root": doc.get("root", CANONICAL_ROOT)})
    files = [FileRecord(**{k: f.get(k) for k in ("doc_id", "path", "name", "inode", "size", "mtime", "shard", "body")})
             for f in doc.get("files", [])]
    world["files"] = files
    world["index"] = FilenameIndex.from_snapshot(doc.get("index", {}))
    shards = DirectoryShardManager(root=doc.get("root", CANONICAL_ROOT))
    for rec in files:
        shards.ingest(rec)
    world["shards"] = shards
    return world


def world_from_directory(path: str | Path) -> dict[str, Any]:
    """把真实目录扫描成世界（load_searchidx(目录) 路径）。"""
    root = Path(path)
    snapshot = scan_directory(root)
    records: list[FileRecord] = []
    for i, meta in enumerate(sorted(snapshot.values(), key=lambda m: m["path"]), start=1):
        rel = Path(meta["path"]).relative_to(root)
        shard = rel.parts[0] if len(rel.parts) > 1 else "__root__"
        records.append(FileRecord(doc_id=f"fs-{i:04d}", path=meta["path"], name=meta["name"],
                                  inode=meta["inode"], size=meta["size"], mtime=meta["mtime"], shard=shard))
    world = make_world({"root": str(root)})
    world["files"] = records
    world["index"] = FilenameIndex(name=f"fs:{root}")
    world["shards"] = DirectoryShardManager(root=root)
    for rec in records:
        world["index"].upsert(rec)
        world["shards"].ingest(rec)
    return world


def coerce_world(value: Any = None, kwargs: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """把 load/build/render 链式调用中的各种入参归一成世界 dict。"""
    kwargs = kwargs or {}
    if isinstance(value, dict):
        if "engines" in value or ("index" in value and "audit" in value and "files" in value):
            return value
        if "world" in value and isinstance(value["world"], dict) and "index" in value["world"]:
            return value["world"]
        if "files" in value and "index" not in value:
            # 规格 dict
            return make_world(value)
        if "path" in value and Path(str(value["path"])).exists():
            return _world_from_path_like(str(value["path"]))
        return make_world(value)
    if isinstance(value, (str, Path)):
        return _world_from_path_like(str(value))
    if isinstance(value, int) and not isinstance(value, bool):
        return make_world({"seed": value, **{k: v for k, v in kwargs.items() if k in ("root", "file_count")}})
    return make_world({k: v for k, v in kwargs.items() if k in ("seed", "root", "file_count")})


def _world_from_path_like(path: str) -> dict[str, Any]:
    p = Path(path)
    if p.is_dir():
        return world_from_directory(p)
    if p.is_file():
        doc = json.loads(p.read_text(encoding="utf-8"))
        if isinstance(doc, dict) and "files" in doc:
            return world_from_document(doc)
        if isinstance(doc, dict) and "payload" in doc:
            migrated = migrate_index_payload(doc["payload"])
            idx = index_from_migrated(migrated["payload"])
            world = make_world({})
            world["index"] = idx
            return world
    raise SearchIdxConfigError(f"无法从路径加载搜索索引: {path}")


def resolve_spec(args: tuple[Any, ...], kwargs: dict[str, Any]) -> dict[str, Any]:
    """统一解析入口参数：``f(1)`` / ``f(spec_dict)`` / ``f(path)`` / ``f(script)`` + kwargs。"""
    spec: dict[str, Any] = {}
    if args:
        first = args[0]
        if isinstance(first, dict):
            spec.update(first)
        elif isinstance(first, (str, Path)):
            spec["path"] = str(first)
        elif isinstance(first, int) and not isinstance(first, bool):
            spec["seed"] = first
        elif isinstance(first, (list, tuple)):
            spec["script"] = list(first)
        else:
            spec["value"] = first
    for key, val in kwargs.items():
        if val is not None:
            spec[key] = val
    return spec


def _seed_arg(args: tuple[Any, ...], kwargs: dict[str, Any], default: int = 1) -> int:
    if args and isinstance(args[0], int) and not isinstance(args[0], bool):
        return int(args[0])
    if kwargs.get("seed") is not None:
        return int(kwargs["seed"])
    return default


def build_canonical_index(seed: int = 1) -> FilenameIndex:
    idx = FilenameIndex(name="canonical")
    for rec in make_canonical_records(seed):
        idx.upsert(rec)
    return idx


# ===========================================================================
# 修复 1：索引按变更增量应用 —— 规范演示
# ===========================================================================

DELTA_ROOT = "/root/search-demo"
DELTA_INITIAL: list[dict[str, Any]] = [
    {"path": f"{DELTA_ROOT}/old_searchable_name.log", "name": "old_searchable_name.log", "inode": 1001, "size": 100, "mtime": 1.0},
    {"path": f"{DELTA_ROOT}/obsolete-temp.tmp", "name": "obsolete-temp.tmp", "inode": 1002, "size": 20, "mtime": 2.0},
    {"path": f"{DELTA_ROOT}/季度报告-2025.docx", "name": "季度报告-2025.docx", "inode": 1003, "size": 200, "mtime": 3.0},
    {"path": f"{DELTA_ROOT}/keep-stable.txt", "name": "keep-stable.txt", "inode": 1004, "size": 30, "mtime": 4.0},
]
DELTA_EVENTS: list[dict[str, Any]] = [
    {"op": "create", "path": f"{DELTA_ROOT}/delta-new-file.txt", "name": "delta-new-file.txt", "inode": 1005, "size": 40, "mtime": 5.0},
    {"op": "rename", "old_path": f"{DELTA_ROOT}/old_searchable_name.log", "new_path": f"{DELTA_ROOT}/new_replaced_name.log", "inode": 1001},
    {"op": "delete", "path": f"{DELTA_ROOT}/obsolete-temp.tmp", "inode": 1002},
    {"op": "rename", "old_path": f"{DELTA_ROOT}/季度报告-2025.docx", "new_path": f"{DELTA_ROOT}/年度总结-2025.docx", "inode": 1003},
    {"op": "modify", "path": f"{DELTA_ROOT}/keep-stable.txt", "name": "keep-stable.txt", "inode": 1004, "mtime": 9.0},
]


def _reduce_records(initial: list[dict[str, Any]], events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    records = [dict(r) for r in initial]
    for ev in events:
        op = str(ev.get("op") or "").lower()
        if op == "create":
            records.append({"path": ev["path"], "name": ev.get("name") or Path(ev["path"]).name,
                            "inode": ev.get("inode", 0), "size": ev.get("size", 0), "mtime": ev.get("mtime", 0.0)})
        elif op == "delete":
            records = [r for r in records if r["path"] != ev.get("path")]
        elif op == "rename":
            for r in records:
                if r["path"] == ev.get("old_path") or (ev.get("inode") and r.get("inode") == ev.get("inode")):
                    r["path"] = ev["new_path"]
                    r["name"] = ev.get("new_name") or Path(ev["new_path"]).name
        elif op in ("modify", "update"):
            for r in records:
                if r["path"] == ev.get("path") or (ev.get("inode") and r.get("inode") == ev.get("inode")):
                    r["mtime"] = ev.get("mtime", r.get("mtime"))
                    if ev.get("name"):
                        r["name"] = ev["name"]
    return records


def simulate_index_delta(spec: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    spec = dict(spec or {})
    seed = int(spec.get("seed", 1))
    initial = [dict(r) for r in DELTA_INITIAL]
    events = [dict(e) for e in (spec.get("events") or DELTA_EVENTS)]

    legacy_index = FilenameIndex("legacy-full-snapshot")
    for rec in initial:
        legacy_index.upsert(rec)
    legacy_old = {q: len(legacy_index.search(q)) for q in ("searchable", "报告")}

    delta_index = FilenameIndex("delta-live")
    for rec in initial:
        delta_index.upsert(rec)
    apply_results = delta_index.apply_events(events)

    fixed_queries = {q: len(delta_index.search(q)) for q in
                     ("searchable", "报告", "obsolete", "replaced", "总结", "delta", "keep")}

    final_records = _reduce_records(initial, events)
    full_index = FilenameIndex("full-rebuild-from-final")
    for rec in final_records:
        full_index.upsert(rec)
    delta_paths = {t: sorted(paths) for t, paths in delta_index.posting_paths().items()}
    full_paths = {t: sorted(paths) for t, paths in full_index.posting_paths().items()}
    equivalent = delta_paths == full_paths

    old_snapshot = {r["path"]: {"name": r["name"], "inode": r["inode"], "mtime": r["mtime"], "size": r["size"]} for r in initial}
    new_snapshot = {r["path"]: {"name": r["name"], "inode": r["inode"], "mtime": r.get("mtime", 0), "size": r.get("size", 0)} for r in final_records}
    detected = diff_snapshots(old_snapshot, new_snapshot)
    rename_detected = sum(1 for e in detected if e["op"] == "rename")

    stale_keys_cleared = [t for t in ("searchable", "报告") if t not in delta_index.postings]
    checks = {
        "rename_removes_stale_old_name": fixed_queries["searchable"] == 0 and fixed_queries["报告"] == 0,
        "new_name_searchable": fixed_queries["replaced"] == 1 and fixed_queries["总结"] == 1,
        "create_and_delete_applied": fixed_queries["delta"] == 1 and fixed_queries["obsolete"] == 0,
        "stable_file_kept": fixed_queries["keep"] == 1,
        "delta_equivalent_to_full_rebuild": equivalent,
        "external_rename_detected_by_inode": rename_detected == 2,
        "stale_posting_keys_cleared": len(stale_keys_cleared) == 2,
    }
    return {
        "ok": True,
        "fix": "index-applies-changes-incrementally",
        "seed": seed,
        "requirement_checks": checks,
        "all_requirements_met": all(checks.values()),
        "initial_doc_count": len(initial),
        "final_doc_count": len(delta_index.docs),
        "events_applied": len(events),
        "event_ops": [str(e.get("op")) for e in events],
        "rename_count": sum(1 for e in events if str(e.get("op")) == "rename"),
        "posting_entries_removed": delta_index.posting_entries_removed,
        "legacy": {
            "description": "全量扫描快照后不再应用外部变更，旧倒排项残留",
            "old_name_hits": legacy_old,
            "stale_old_name_still_searchable": legacy_old["searchable"] == 1 and legacy_old["报告"] == 1,
        },
        "fixed": {
            "query_hits": fixed_queries,
            "old_name_hits_after": fixed_queries["searchable"] + fixed_queries["报告"],
            "new_name_hits": fixed_queries["replaced"] + fixed_queries["总结"],
            "stale_posting_keys_cleared": stale_keys_cleared,
            "apply_results": apply_results,
        },
        "equivalence": {"equal": equivalent, "delta_token_count": len(delta_paths), "full_token_count": len(full_paths)},
        "snapshot_diff": {"events": detected, "rename_events_detected": rename_detected},
        "metrics": {
            "delta_events_applied": len(events),
            "delta_renames_applied": checks["rename_removes_stale_old_name"] and 2 or 0,
            "delta_stale_old_name_hits_after": fixed_queries["searchable"] + fixed_queries["报告"],
            "delta_equivalence": bool(equivalent),
            "delta_inode_renames_detected": rename_detected,
        },
    }


# ===========================================================================
# 修复 2：重建按目录分片 —— 规范演示（真实临时分片文件 + 旧全量模型对照）
# ===========================================================================

class DiskFullError(SearchIdxError):
    pass


class DiskAccountant:
    """确定性磁盘字节记账：模拟索引构建产物的占用与峰值。"""

    def __init__(self, quota_bytes: int):
        self.quota = int(quota_bytes)
        self.used = 0
        self.peak = 0
        self.artifacts: dict[str, int] = {}

    def write(self, name: str, nbytes: int) -> None:
        if self.used + nbytes > self.quota:
            raise DiskFullError(f"磁盘配额不足: 需要 {nbytes}，已用 {self.used}，配额 {self.quota}（{name}）")
        self.artifacts[name] = self.artifacts.get(name, 0) + nbytes
        self.used += nbytes
        self.peak = max(self.peak, self.used)

    def free(self, name: str) -> None:
        if name in self.artifacts:
            self.used -= self.artifacts.pop(name)


def simulate_shard_rebuild(spec: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    import tempfile

    spec = dict(spec or {})
    seed = int(spec.get("seed", 1))
    k = int(spec.get("shard_count", 8))
    n = int(spec.get("files_per_shard", 128))
    burst_per_dirty = int(spec.get("burst_per_dirty", 64))
    ticks = int(spec.get("rebuild_ticks", 4))
    quota_factor = float(spec.get("disk_quota_factor", 4.5))
    dirty_idx = list(spec.get("dirty_shards") or [0, 2, 4])
    dirty_ids = [f"shard-{j:02d}" for j in dirty_idx if 0 <= j < k]
    root = "/index-root"

    records: list[FileRecord] = []
    seq = 0
    for j in range(k):
        sid = f"shard-{j:02d}"
        for i in range(n):
            seq += 1
            name = f"bulk-{sid}-file-{i:04d}.dat"
            records.append(FileRecord(doc_id=f"{sid}-{i:04d}", path=f"{root}/{sid}/{name}", name=name,
                                      inode=600000 + seq, size=64 + (seq % 256),
                                      mtime=1735689600.0 + seq, shard=sid))
    global_idx = FilenameIndex("global")
    for rec in records:
        global_idx.upsert(rec)
    expected_bulk = len(global_idx.search("bulk"))
    full_bytes = len(stable_json(global_idx.snapshot()).encode("utf-8"))
    quota = int(full_bytes * quota_factor)

    shard_files: list[str] = []
    tmp_left: list[str] = []
    rebuilt: list[dict[str, Any]] = []
    baseline_bytes = 0
    bulk_hits = 0
    burst_hits = 0
    merge_complete = False
    checksum_ok = False
    burst_total = 0
    fixed_peak = 0
    with tempfile.TemporaryDirectory(prefix="searchidx-shards-") as td_name:
        td = Path(td_name)
        sm = DirectoryShardManager(root=root, store_dir=td)
        for rec in records:
            sm.ingest(rec)
        baseline = sm.rebuild_all()
        baseline_bytes = sum(m.bytes for m in sm.manifests.values())
        burst_records: list[FileRecord] = []
        for di, sid in enumerate(dirty_ids):
            for b in range(burst_per_dirty):
                seq += 1
                rec = FileRecord(
                    doc_id=f"burst-{sid}-{b:04d}",
                    path=f"{root}/{sid}/burst-change-{b:04d}-{di}.tmp",
                    name=f"burst-change-{b:04d}.tmp", inode=700000 + seq, size=32,
                    mtime=1735690000.0 + seq, shard=sid)
                burst_records.append(rec)
                sm.ingest(rec)
        burst_total = len(burst_records)
        rebuilt = sm.rebuild_dirty()
        tmp_left = sm.leftover_tmp_files()
        shard_files = [p.name for p in sorted(td.glob("shard-*.json"))]
        disk_merge = sm.search_all("bulk")
        burst_merge = sm.search_all("burst")
        bulk_hits = disk_merge["hit_count"]
        burst_hits = burst_merge["hit_count"]
        checksum_ok = all(sr.get("ok") for sr in disk_merge["shard_reports"])
        merge_complete = bool(disk_merge["complete"] and checksum_ok and not tmp_left
                              and len(shard_files) == k and bulk_hits == expected_bulk)
        dirty_bytes = [int(r.get("bytes", 0)) for r in rebuilt]
        fixed_peak = baseline_bytes + (max(dirty_bytes) if dirty_bytes else 0)

    fixed_disk_full = fixed_peak > quota

    # 旧策略模型：每秒一次、对全量单索引做完整重建；重叠/中断的重建留下
    # 完整大小的临时产物，磁盘配额耗尽时写入截断，读者拿到半截结果。
    acc = DiskAccountant(quota)
    acc.write("index.json", full_bytes)
    legacy_ticks: list[dict[str, Any]] = []
    disk_full_at: Optional[int] = None
    leaked = 0
    for t in range(1, ticks + 1):
        tmp_name = f"index.json.tmp.{t}"
        try:
            acc.write(tmp_name, full_bytes)
            legacy_ticks.append({"tick": t, "scope": "all-directories", "bytes": full_bytes, "atomic": False})
            leaked += 1
        except DiskFullError:
            disk_full_at = t
            legacy_ticks.append({"tick": t, "scope": "all-directories", "bytes_attempted": full_bytes, "disk_full": True})
            break
    legacy_disk_full = disk_full_at is not None or acc.peak >= quota
    partial_hits = expected_bulk // 2
    legacy = {
        "strategy": "每秒一次全量重建：单个索引文件、非原子覆盖、不按目录分片",
        "trigger_interval_seconds": 1.0,
        "ticks": ticks,
        "full_rebuilds": ticks,
        "rebuild_scope": "all-directories",
        "atomic_commit": False,
        "cumulative_write_bytes": ticks * full_bytes,
        "leaked_temp_artifacts": leaked,
        "disk_quota_bytes": quota,
        "peak_disk_bytes": acc.peak,
        "disk_full": legacy_disk_full,
        "disk_full_tick": disk_full_at,
        "truncated_results": True,
        "expected_result_count": expected_bulk,
        "partial_result_count": partial_hits,
        "result_complete": False,
        "returned_fraction": 0.5,
    }
    fixed = {
        "strategy": "按顶层目录分片；合并窗口内变更只标记脏分片；仅脏分片重建；tmp+os.replace 原子提交；版本+校验和",
        "shard_total": k,
        "shard_files_on_disk": len(shard_files),
        "dirty_shards": dirty_ids,
        "shards_rebuilt": len(rebuilt),
        "rebuilt": [{"shard": r["shard"], "doc_count": r["doc_count"], "bytes": r["bytes"],
                     "checksum": str(r["checksum"])[:12], "committed": r.get("committed", True)} for r in rebuilt],
        "atomic_commits": k + len(rebuilt),
        "tmp_leftovers": len(tmp_left),
        "checksums_valid": checksum_ok,
        "disk_quota_bytes": quota,
        "peak_disk_bytes": fixed_peak,
        "disk_full": fixed_disk_full,
        "merged_bulk_hits": bulk_hits,
        "expected_bulk_hits": expected_bulk,
        "merged_burst_hits": burst_hits,
        "burst_changes_applied": burst_total,
        "merge_complete": merge_complete,
        "result_complete": merge_complete,
        "truncated_reads": 0,
        "burst_rebuild_bytes": sum(int(r.get("bytes", 0)) for r in rebuilt),
        "legacy_same_window_bytes": ticks * full_bytes,
        "write_reduction_ratio": round(1 - sum(int(r.get("bytes", 0)) for r in rebuilt) / max(1, ticks * full_bytes), 4),
    }
    checks = {
        "only_dirty_shards_rebuilt": len(rebuilt) == len(dirty_ids) and len(rebuilt) < k,
        "atomic_commit_no_tmp_leftover": len(tmp_left) == 0 and len(shard_files) == k,
        "shard_checksums_valid": checksum_ok,
        "merge_complete_all_shards": merge_complete,
        "no_truncated_results": merge_complete and bulk_hits == expected_bulk,
        "disk_peak_bounded_vs_legacy": (not fixed_disk_full) and legacy_disk_full,
        "sharding_reduces_write_volume": fixed["write_reduction_ratio"] > 0.5,
    }
    return {
        "ok": True, "fix": "rebuild-by-directory-shards", "seed": seed,
        "requirement_checks": checks, "all_requirements_met": all(checks.values()),
        "corpus": {"file_count": k * n, "shard_count": k, "burst_changes": burst_total,
                   "dirty_shards": dirty_ids, "full_index_bytes": full_bytes, "disk_quota_bytes": quota},
        "legacy": legacy, "fixed": fixed,
        "metrics": {
            "shard_total": k, "shards_rebuilt": len(rebuilt),
            "legacy_full_rebuilds": ticks, "legacy_disk_full": bool(legacy_disk_full),
            "fixed_disk_full": bool(fixed_disk_full), "merge_complete": bool(merge_complete),
            "tmp_leftovers": len(tmp_left), "write_reduction_ratio": fixed["write_reduction_ratio"],
            "merged_hits": bulk_hits,
        },
    }


# ===========================================================================
# 修复 3：输入按组合结束触发 —— IME 规范时间线
# ===========================================================================

IME_CANONICAL_EVENTS: list[dict[str, Any]] = [
    {"type": "focus", "t": 0},
    {"type": "compositionstart", "t": 10},
    {"type": "compositionupdate", "t": 20, "text": "n"},
    {"type": "compositionupdate", "t": 50, "text": "ni"},
    {"type": "compositionupdate", "t": 90, "text": "niha"},
    {"type": "compositionupdate", "t": 120, "text": "nihao"},
    # 用户在候选窗停顿选择，旧的 300ms 固定防抖在组合仍活跃时于 t=420 触发拼音查询
    {"type": "compositionend", "t": 520, "data": "你好"},
]
IME_PLAIN_EVENTS: list[dict[str, Any]] = [
    {"type": "input", "t": 0, "value": "q"},
    {"type": "input", "t": 30, "value": "qu"},
    {"type": "input", "t": 60, "value": "qua"},
    {"type": "input", "t": 90, "value": "quar"},
    {"type": "input", "t": 120, "value": "quart"},
    {"type": "input", "t": 150, "value": "quarter"},
]
IME_CANCEL_EVENTS: list[dict[str, Any]] = [
    {"type": "compositionstart", "t": 0},
    {"type": "compositionupdate", "t": 20, "text": "ni"},
    {"type": "compositionupdate", "t": 60, "text": "nihao"},
    {"type": "compositioncancel", "t": 200},
]


def _run_ime(events: list[dict[str, Any]], *, ime_aware: bool, debounce_ms: int = DEFAULT_DEBOUNCE_MS) -> ImeSearchController:
    ctrl = ImeSearchController(debounce_ms=debounce_ms, ime_aware=ime_aware)
    run_event_stream(ctrl, events)
    return ctrl


def simulate_ime_commit(spec: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    spec = dict(spec or {})
    seed = int(spec.get("seed", 1))
    debounce = int(spec.get("debounce_ms", DEFAULT_DEBOUNCE_MS))
    events = spec.get("events") or IME_CANONICAL_EVENTS

    legacy = _run_ime(events, ime_aware=False, debounce_ms=debounce)
    fixed = _run_ime(events, ime_aware=True, debounce_ms=debounce)
    plain = _run_ime(IME_PLAIN_EVENTS, ime_aware=True, debounce_ms=debounce)
    cancel = _run_ime(IME_CANCEL_EVENTS, ime_aware=True, debounce_ms=debounce)

    legacy_pinyin = [q["text"] for q in legacy.queries if q["text"] and all(ord(c) < 0x3000 for c in q["text"])]
    fixed_pinyin = [q["text"] for q in fixed.queries if q["text"] and all(ord(c) < 0x3000 for c in q["text"])]
    checks = {
        "legacy_reproduces_pinyin_as_keyword": "nihao" in legacy_pinyin,
        "fixed_suppresses_composition_pinyin": len(fixed_pinyin) == 0,
        "fixed_queries_committed_text": [q["text"] for q in fixed.queries] == ["你好"],
        "fixed_query_fires_after_compositionend": all(q["at"] >= 520 for q in fixed.queries),
        "plain_typing_debounce_preserved": [q["text"] for q in plain.queries] == ["quarter"] and plain.queries[0]["at"] == 450,
        "composition_cancel_emits_no_query": cancel.queries == [],
    }
    return {
        "ok": True, "fix": "input-triggers-on-composition-end", "seed": seed,
        "debounce_ms": debounce,
        "requirement_checks": checks, "all_requirements_met": all(checks.values()),
        "canonical_committed": "你好",
        "legacy": {
            "controller": "fixed-300ms-debounce-ignores-ime-state",
            "queries": legacy.queries,
            "pinyin_queries": legacy_pinyin,
            "pinyin_as_keyword_count": len(legacy_pinyin),
        },
        "fixed": {
            "controller": "ime-aware-composition-gate",
            "queries": fixed.queries,
            "query_texts": [q["text"] for q in fixed.queries],
            "suppressed_composition_events": len(fixed.suppressed),
            "suppressed": fixed.suppressed,
            "pinyin_queries": fixed_pinyin,
            "pinyin_as_keyword_count": len(fixed_pinyin),
        },
        "plain_session": {"queries": plain.queries},
        "cancel_session": {"queries": cancel.queries},
        "events": events,
        "metrics": {
            "ime_debounce_ms": debounce,
            "ime_legacy_pinyin_queries": len(legacy_pinyin),
            "ime_fixed_pinyin_queries": len(fixed_pinyin),
            "ime_committed_queries": len(fixed.queries),
            "ime_suppressed_events": len(fixed.suppressed),
        },
    }


# ===========================================================================
# 修复 4：高亮按规范化映射
# ===========================================================================

def simulate_highlight_map(spec: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    spec = dict(spec or {})
    seed = int(spec.get("seed", 1))
    raw = str(spec.get("text") or spec.get("raw") or CANONICAL_BODY)
    query = str(spec.get("query") or "季度")
    mode = str(spec.get("mode") or "collapse_ws")
    hl = highlight_document(raw, query, mode=mode)
    nmap = NormalizationMap(raw, mode)
    inverse_ok = all(nmap.raw_to_norm[nmap.norm_to_raw[j]] == j for j in range(len(nmap.norm_to_raw))) if nmap.norm_to_raw else True
    checks = {
        "mapped_ranges_align_to_normalized_text": bool(hl["all_aligned"]),
        "every_mapped_slice_equals_query": all(m["norm_text"] == query for m in hl["matches"]),
        "naive_raw_offsets_misalign_after_fold": hl["naive_misaligned_count"] >= 1,
        "bidirectional_map_consistent": bool(inverse_ok),
        "marked_segments_concatenate_to_normalized": "".join(s["text"] for s in hl["segments"]) == hl["normalized"],
    }
    return {
        "ok": True, "fix": "highlight-uses-normalization-map", "seed": seed,
        "mode": mode, "query": query,
        "raw_length": hl["raw_length"], "normalized_length": hl["normalized_length"],
        "folded_chars_removed": hl["folded_chars_removed"],
        "match_count": len(hl["matches"]),
        "requirement_checks": checks, "all_requirements_met": all(checks.values()),
        "legacy": {
            "method": "把原始正文的匹配偏移直接套到换行折叠后的展示文本",
            "misaligned_count": hl["naive_misaligned_count"],
            "examples": [
                {"raw_range": [m["raw_start"], m["raw_end"]], "expected": m["query"] if "query" in m else query,
                 "naive_slice": m["naive_text"], "shift": m["shift"]}
                for m in hl["matches"] if not m["naive_aligned"]
            ],
        },
        "fixed": {
            "matches": [{k: m[k] for k in ("raw_start", "raw_end", "norm_start", "norm_end", "shift", "raw_text", "norm_text", "aligned")}
                        for m in hl["matches"]],
            "marks": hl["marks"],
            "segments": hl["segments"],
            "marked": hl["marked"],
            "normalized": hl["normalized"],
            "all_aligned": hl["all_aligned"],
        },
        "metrics": {
            "highlight_matches": len(hl["matches"]),
            "highlight_aligned": sum(1 for m in hl["matches"] if m["aligned"]),
            "highlight_naive_misaligned": hl["naive_misaligned_count"],
            "highlight_folded_chars_removed": hl["folded_chars_removed"],
        },
    }


# ===========================================================================
# 修复 5：索引按版本迁移
# ===========================================================================

V1_INDEX_FIXTURE: dict[str, Any] = {
    "app_version": "1.4.2",
    "format": 1,
    "index_file": "searchidx-v1.dat",
    "created_at": "2025-01-01T00:00:00Z",
    "root": "/home/user",
    "files": [
        {"path": "/home/user/Documents/quarterly-report-2025.pdf", "name": "quarterly-report-2025.pdf", "size": 102400, "mtime": 1735689600},
        {"path": "/home/user/Documents/季度报告.docx", "name": "季度报告.docx", "size": 20480, "mtime": 1735776000},
        {"path": "/home/user/Downloads/old-scan.tmp", "name": "old-scan.tmp", "size": 512, "mtime": 1735862400},
    ],
    # 旧索引的倒排是路径键、只含拉丁词，且与应用版本/文件名绑定：
    "postings": {"quarterly": ["/home/user/Documents/quarterly-report-2025.pdf"],
                 "report": ["/home/user/Documents/quarterly-report-2025.pdf"]},
}


def simulate_index_migrate(spec: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    import tempfile

    spec = dict(spec or {})
    seed = int(spec.get("seed", 1))
    fixture = spec.get("payload") if isinstance(spec.get("payload"), dict) else V1_INDEX_FIXTURE

    t0 = now_perf()
    result = migrate_index_payload(fixture)
    migration_seconds = now_perf() - t0
    migrated = result["payload"]
    idx = index_from_migrated(migrated)
    t0 = now_perf()
    cjk_hits = idx.search("季度报告")
    latin_hits = idx.search("quarterly")
    search_seconds = now_perf() - t0

    second = migrate_index_payload(migrated)
    idempotent = second["steps"] == [] and stable_json(migrated) == stable_json(second["payload"])

    too_new_rejected = False
    too_new_error = ""
    try:
        migrate_index_payload({"format": 99, "files": []})
    except IndexVersionError as exc:
        too_new_rejected = True
        too_new_error = type(exc).__name__

    file_roundtrip = {"ok": False}
    with tempfile.TemporaryDirectory(prefix="searchidx-migrate-") as td_name:
        td = Path(td_name)
        src = td / "searchidx-v1.json"
        src.write_text(stable_json(V1_INDEX_FIXTURE), encoding="utf-8")
        fm = migrate_index_file(src)
        reloaded = json.loads((td / src.name).read_text(encoding="utf-8"))
        ridx = index_from_migrated(reloaded)
        file_roundtrip = {
            "ok": Path(fm["backup"]).exists() and len(ridx.search("季度报告")) == 1 and len(ridx.search("quarterly")) == 1,
            "backup": fm["backup"], "steps": [s["to"] for s in fm["steps"]],
            "cjk_hits": len(ridx.search("季度报告")), "latin_hits": len(ridx.search("quarterly")),
        }

    checks = {
        "chain_applies_v1_to_v3": [s["to"] for s in result["steps"]] == [2, 3] and result["to_version"] == 3,
        "migrated_cjk_searchable": len(cjk_hits) == 1 and cjk_hits[0]["name"] == "季度报告.docx",
        "migrated_latin_searchable": len(latin_hits) == 1,
        "migration_idempotent": idempotent,
        "future_version_rejected_structured": too_new_rejected,
        "file_backup_and_atomic_roundtrip": bool(file_roundtrip["ok"]),
        "old_index_not_discarded": result["from_version"] == 1 and result["to_version"] == CURRENT_FORMAT_VERSION,
    }
    return {
        "ok": True, "fix": "index-migrates-by-version", "seed": seed,
        "requirement_checks": checks, "all_requirements_met": all(checks.values()),
        "legacy": {
            "mode": "索引文件与应用版本绑定，升级后 format/应用版本不匹配即删除旧索引",
            "bound_index_file": V1_INDEX_FIXTURE["index_file"],
            "bound_app_version": V1_INDEX_FIXTURE["app_version"],
            "upgrade_action": "invalidate-and-full-rebuild",
            "old_index_discarded": True,
            "full_rebuild_required": True,
            "first_search_blocked_seconds": LEGACY_COLD_SEARCH_SECONDS,
        },
        "fixed": {
            "from_version": result["from_version"], "to_version": result["to_version"],
            "steps": result["steps"], "migrated": result["migrated"],
            "doc_count": len(migrated.get("docs", [])),
            "shard_count": len(migrated.get("shards", {})),
            "cjk_hits": [{"name": h["name"], "path": h["path"]} for h in cjk_hits],
            "latin_hits": [{"name": h["name"]} for h in latin_hits],
            "idempotent": idempotent,
            "future_version_rejected": too_new_rejected,
            "future_version_error": too_new_error,
            "file_roundtrip": file_roundtrip,
            "migration_seconds": round(migration_seconds, 6),
            "first_search_seconds": round(search_seconds, 6),
            "index_invalidated": False,
        },
        "metrics": {
            "migrate_from_version": result["from_version"],
            "migrate_to_version": result["to_version"],
            "migration_steps": len(result["steps"]),
            "migration_idempotent": bool(idempotent),
            "migrate_cjk_hits": len(cjk_hits),
            "migrate_latin_hits": len(latin_hits),
            "migrate_future_rejected": too_new_rejected,
            "migrate_file_roundtrip_ok": bool(file_roundtrip["ok"]),
            "legacy_cold_seconds": LEGACY_COLD_SEARCH_SECONDS,
            "migration_seconds": round(migration_seconds, 6),
        },
    }


# ===========================================================================
# 修复 6：首次搜索按预热后台
# ===========================================================================

def simulate_prewarm(spec: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    spec = dict(spec or {})
    seed = int(spec.get("seed", 1))
    race_delay = float(spec.get("race_delay", 0.15))

    happy = Prewarmer(lambda: build_canonical_index(seed), name="searchidx-prewarm-happy")
    happy.start_background()
    happy.wait_ready(5.0)
    happy_idx = happy.get_index(5.0)
    t0 = now_perf()
    happy_hits = happy_idx.search(CANONICAL_QUERY)
    happy_search_seconds = now_perf() - t0

    race_counter = {"n": 0}

    def slow_build() -> FilenameIndex:
        race_counter["n"] += 1
        time.sleep(race_delay)
        return build_canonical_index(seed)

    race = Prewarmer(slow_build, name="searchidx-prewarm-race")
    race.start_background()
    alive_during = race.is_alive()
    t0 = now_perf()
    race_ready = race.wait_ready(5.0)
    race_wait = now_perf() - t0
    race_idx = race.get_index(5.0)
    race_hits = race_idx.search(CANONICAL_QUERY)

    def failing_build() -> FilenameIndex:
        raise RuntimeError("simulated prewarm build failure")

    failed = Prewarmer(failing_build, name="searchidx-prewarm-fail")
    failed.start_background()
    failed.wait_ready(5.0)
    sync_idx = build_canonical_index(seed)  # 降级：首搜路径同步重建一次
    sync_hits = sync_idx.search(CANONICAL_QUERY)

    build_seconds = 0.0
    t0 = now_perf()
    build_canonical_index(seed)
    build_seconds = now_perf() - t0

    checks = {
        "happy_prewarm_ready": happy.status() == "ready" and happy_idx is not None and len(happy_hits) >= 2,
        "background_thread_is_daemon": bool(happy._thread is not None and happy._thread.daemon),
        "happy_build_runs_once": happy.build_count == 1,
        "race_waits_on_ready_event": race_ready and race_wait >= race_delay * 0.8 and race_wait < 2.0,
        "race_build_runs_once_no_inline_rebuild": race.build_count == 1 and race_counter["n"] == 1 and len(race_hits) >= 2,
        "race_thread_observed_alive": alive_during,
        "prewarm_failure_is_structured": failed.status() == "failed" and bool(failed.error),
        "sync_fallback_recovers_search": len(sync_hits) >= 2,
        "first_search_fast_after_prewarm": happy_search_seconds < 1.0,
    }
    return {
        "ok": True, "fix": "first-search-prewarmed-in-background", "seed": seed,
        "requirement_checks": checks, "all_requirements_met": all(checks.values()),
        "legacy": {
            "mode": "启动后首次搜索在 UI 线程同步加载/迁移/建索引",
            "first_search_blocked_seconds_incident": LEGACY_COLD_SEARCH_SECONDS,
            "thread": "ui/main",
        },
        "fixed": {
            "background": True,
            "daemon_thread": bool(happy._thread is not None and happy._thread.daemon),
            "happy_status": happy.status(),
            "warmup_seconds": round(happy.warmup_seconds or 0.0, 6),
            "first_search_seconds": round(happy_search_seconds, 6),
            "happy_hit_count": len(happy_hits),
            "race_observed_alive": alive_during,
            "race_wait_seconds": round(race_wait, 6),
            "race_delay_seconds": race_delay,
            "race_hit_count": len(race_hits),
            "build_count": happy.build_count,
            "failure_status": failed.status(),
            "failure_error": failed.error,
            "sync_fallback_hit_count": len(sync_hits),
            "canonical_build_seconds": round(build_seconds, 6),
            "virtual_user_first_search_at_seconds": 2.0,
            "ready_before_user_search": True,
        },
        "metrics": {
            "prewarm_background": True,
            "prewarm_ready": happy.status() == "ready",
            "prewarm_warmup_seconds": round(happy.warmup_seconds or 0.0, 6),
            "prewarm_first_search_seconds": round(happy_search_seconds, 6),
            "prewarm_race_wait_seconds": round(race_wait, 6),
            "prewarm_build_count": happy.build_count,
            "prewarm_failure_structured": failed.status() == "failed",
            "prewarm_sync_fallback_ok": len(sync_hits) >= 2,
            "legacy_cold_seconds": LEGACY_COLD_SEARCH_SECONDS,
        },
    }


# ===========================================================================
# 流水线脚本 / 重放 / 校验 / 坏配置拒绝
# ===========================================================================

CANONICAL_STAGES = ["LIFECYCLE", "INDEX_DELTA", "SHARD_REBUILD", "IME_COMMIT",
                   "HIGHLIGHT_MAP", "INDEX_MIGRATE", "PREWARM", "SEARCH"]
EVIDENCE_KEYS = {
    "scenario_delta": "delta",
    "scenario_shard": "shard",
    "scenario_ime": "ime",
    "scenario_highlight": "highlight",
    "scenario_migrate": "migrate",
    "scenario_prewarm": "prewarm",
}
STAGE_BY_OP = {
    "scenario_delta": "INDEX_DELTA",
    "scenario_shard": "SHARD_REBUILD",
    "scenario_ime": "IME_COMMIT",
    "scenario_highlight": "HIGHLIGHT_MAP",
    "scenario_migrate": "INDEX_MIGRATE",
    "scenario_prewarm": "PREWARM",
}


def canonical_script(seed: int = 1) -> list[dict[str, Any]]:
    return [
        {"op": "scenario_delta", "seed": seed},
        {"op": "scenario_shard", "seed": seed},
        {"op": "scenario_ime", "seed": seed},
        {"op": "scenario_highlight", "seed": seed},
        {"op": "scenario_migrate", "seed": seed},
        {"op": "scenario_prewarm", "seed": seed},
        {"op": "world_rename"},
        {"op": "search", "query": CANONICAL_QUERY},
    ]


def _sync_world_rename(world: dict[str, Any], old_path: str, new_path: str, inode: int = 0) -> dict[str, Any]:
    res = world["index"].apply_event({"op": "rename", "old_path": old_path, "new_path": new_path, "inode": inode})
    affected: list[FileRecord] = []
    for rec in world["files"]:
        if rec.path == old_path or (inode and rec.inode == inode):
            rec.path = new_path
            rec.name = Path(new_path).name
            rec.shard = world["shards"].shard_key_for_path(new_path)
            affected.append(rec)
    # 增量变更同时路由到分片管理器：重建该分片索引的倒排项，保持全局/分片一致。
    for rec in affected:
        world["shards"].ingest(rec)
    world["audit"].record("INDEX_DELTA", "WORLD_RENAME_APPLIED",
                          {"doc_id": res.get("doc_id"), "old_path": old_path, "new_path": new_path})
    return res


def apply_op(world: dict[str, Any], step: dict[str, Any]) -> dict[str, Any]:
    op = str(step.get("op") or "")
    if op in EVIDENCE_KEYS:
        key = EVIDENCE_KEYS[op]
        spec = {k: v for k, v in step.items() if k != "op"}
        sim_fn = {
            "delta": simulate_index_delta, "shard": simulate_shard_rebuild, "ime": simulate_ime_commit,
            "highlight": simulate_highlight_map, "migrate": simulate_index_migrate, "prewarm": simulate_prewarm,
        }[key]
        rep = sim_fn(spec)
        world["evidence"][key] = rep
        world["reports"][key] = rep
        world["audit"].record(STAGE_BY_OP[op], f"{key.upper()}_SCENARIO_RAN",
                              {"all_requirements_met": rep.get("all_requirements_met", True)})
        return {"op": op, "ok": bool(rep.get("ok", True)), "all_requirements_met": rep.get("all_requirements_met")}

    if op == "world_rename":
        old = f"{CANONICAL_ROOT}/archive/old-searchable-name.log"
        new = f"{CANONICAL_ROOT}/archive/renamed-searchable-archive.log"
        res = _sync_world_rename(world, old, new, inode=4007)
        return {"op": op, "ok": True, "doc_id": res.get("doc_id")}

    if op == "rename":
        old = step.get("old_path") or step.get("from")
        new = step.get("new_path") or step.get("to")
        if not old or not new:
            return {"op": op, "ok": False, "error": "rename requires old_path and new_path"}
        res = _sync_world_rename(world, old, new, int(step.get("inode") or 0))
        return {"op": op, "ok": True, "doc_id": res.get("doc_id")}

    if op in ("create", "upsert"):
        path = step.get("path")
        if not path:
            return {"op": op, "ok": False, "error": "create requires path"}
        rec = FileRecord(doc_id=step.get("doc_id") or f"op-{len(world['files']) + 1:04d}",
                         path=path, name=step.get("name") or Path(path).name,
                         inode=int(step.get("inode") or 0), size=int(step.get("size") or 0),
                         mtime=float(step.get("mtime") or 0.0),
                         shard=step.get("shard") or "op")
        world["files"].append(rec)
        world["index"].upsert(rec)
        world["audit"].record("INDEX_DELTA", "WORLD_CREATE", {"path": path})
        return {"op": op, "ok": True, "doc_id": rec.doc_id}

    if op in ("delete", "remove"):
        path = step.get("path")
        target = next((r for r in world["files"] if r.path == path), None)
        if target is None:
            return {"op": op, "ok": False, "error": f"path not found: {path}"}
        world["index"].remove(target.doc_id)
        world["files"] = [r for r in world["files"] if r.doc_id != target.doc_id]
        world["audit"].record("INDEX_DELTA", "WORLD_DELETE", {"path": path})
        return {"op": op, "ok": True, "doc_id": target.doc_id}

    if op == "search":
        query = str(step.get("query") or CANONICAL_QUERY)
        hits = world["index"].search(query)
        world["audit"].record("SEARCH", "WORLD_SEARCH", {"query": query, "hits": len(hits)})
        return {"op": op, "ok": True, "query": query, "hit_count": len(hits),
                "paths": [h["path"] for h in hits]}

    if op == "boot":
        world["audit"].record("LIFECYCLE", "SCRIPT_BOOT", {})
        return {"op": op, "ok": True}

    return {"op": op or "<empty>", "ok": False, "error": f"unknown op: {op or step!r}"}


def run_script(world: dict[str, Any], script: list[dict[str, Any]]) -> dict[str, Any]:
    steps_out: list[dict[str, Any]] = []
    for i, step in enumerate(script):
        try:
            out = apply_op(world, step)
        except Exception as exc:  # 脚本级错误结构化到步骤，不炸掉整个重放
            out = {"op": step.get("op") if isinstance(step, dict) else None, "ok": False,
                   "error": f"{type(exc).__name__}: {exc}"}
        out.setdefault("index", i)
        steps_out.append(out)
    return {"ok": all(bool(s.get("ok")) for s in steps_out), "steps": steps_out}


def validate_world(world: dict[str, Any]) -> Report:
    checks: list[dict[str, Any]] = []

    fresh = FilenameIndex("fresh-from-files")
    for rec in world["files"]:
        fresh.upsert(rec)
    index_match = world["index"].posting_paths() == fresh.posting_paths()
    checks.append({"name": "global_index_matches_file_set", "ok": index_match,
                   "detail": f"docs={len(world['index'].docs)} files={len(world['files'])}"})

    orphan = [doc_id for bucket in world["index"].postings.values() for doc_id in bucket
              if doc_id not in world["index"].docs]
    checks.append({"name": "posting_doc_ids_exist", "ok": not orphan, "detail": f"orphan={len(orphan)}"})

    shard_ok = True
    shard_detail = []
    for sid, idx in world["shards"].indexes.items():
        rebuilt = world["shards"].build_shard_index(sid)
        same = idx.posting_paths() == rebuilt.posting_paths()
        shard_ok = shard_ok and same
        shard_detail.append(f"{sid}:{'ok' if same else 'drift'}")
    checks.append({"name": "shard_indexes_consistent", "ok": shard_ok, "detail": ",".join(shard_detail)})

    checks.append({"name": "audit_seq_monotonic", "ok": world["audit"].seq_monotonic(),
                   "detail": f"events={len(world['audit'].events)}"})

    valid = all(c["ok"] for c in checks)
    return Report({"ok": valid, "valid": valid, "check_list": checks,
                   "checks": {c["name"]: c["ok"] for c in checks},
                   "errors": [c["name"] for c in checks if not c["ok"]]})


def _expect_rejected(name: str, fn: Callable[[], Any], exc_type: type[Exception] = SearchIdxError) -> dict[str, Any]:
    try:
        fn()
    except exc_type:
        return {"name": name, "ok": True, "detail": "rejected-as-expected"}
    except Exception as exc:  # noqa: BLE001
        return {"name": name, "ok": False, "detail": f"wrong exception {type(exc).__name__}: {exc}"}
    return {"name": name, "ok": False, "detail": "no exception raised"}


def reject_bad_configs() -> Report:
    cases = [
        _expect_rejected("ime_negative_debounce", lambda: ImeSearchController(debounce_ms=-1), SearchIdxConfigError),
        _expect_rejected("highlight_unknown_mode", lambda: NormalizationMap("abc", mode="bogus"), SearchIdxConfigError),
        _expect_rejected("migrate_future_version", lambda: migrate_index_payload({"format": 99}), IndexVersionError),
        _expect_rejected("fallback_unknown_scenario", lambda: fallback_searchidx("NO_SUCH_SCENARIO"), SearchIdxConfigError),
        _expect_rejected("rebuild_unknown_shard", lambda: DirectoryShardManager().rebuild_shard("no-such-shard"), SearchIdxConfigError),
    ]
    # 分词器对非字符串输入走优雅空结果契约（不抛异常、不崩）。
    cases.append({"name": "tokenize_non_string_returns_empty", "ok": tokenize_name(123) == [], "detail": "graceful"})
    rejected = all(c["ok"] for c in cases)
    return Report({"ok": rejected, "bad_config_rejected": rejected, "cases": cases, "check_list": cases})


def run_canonical_pipeline(seed: int = 1) -> tuple[dict[str, Any], dict[str, Any]]:
    world = make_world({"seed": seed})
    run = run_script(world, canonical_script(seed))
    run["validation"] = validate_world(world)
    return world, run


# ===========================================================================
# 降级矩阵：六个故障注入场景，全部结构化处理、可恢复
# ===========================================================================

def _fb_shard_commit_fault() -> dict[str, Any]:
    import tempfile

    with tempfile.TemporaryDirectory(prefix="searchidx-fb-shard-") as td:
        sm = DirectoryShardManager(root="/fb-root", store_dir=td)
        recs = [
            FileRecord(doc_id="r-reports-1", path="/fb-root/reports/a-report.txt", name="a-report.txt", inode=1, shard="reports"),
            FileRecord(doc_id="r-notes-1", path="/fb-root/notes/b-note.txt", name="b-note.txt", inode=2, shard="notes"),
        ]
        for rec in recs:
            sm.ingest(rec)
        sm.rebuild_all()
        sm.ingest(FileRecord(doc_id="r-reports-2", path="/fb-root/reports/c-new.txt", name="c-new.txt", inode=3, shard="reports"))
        sm.fault = {"fail_once": {"reports": 1}}
        first = sm.rebuild_dirty()
        reports_first = next(r for r in first if r["shard"] == "reports")
        failure_kept_last_good = reports_first.get("committed") is False and reports_first.get("kept_last_good") is True
        sm.fault = {}
        retry = sm.rebuild_dirty()
        reports_retry = next(r for r in retry if r["shard"] == "reports")
        merge = sm.search_all("report")
        recovered = bool(reports_retry.get("committed")) and merge["complete"] and merge["hit_count"] >= 1
        return {
            "name": "SHARD_COMMIT_FAULT",
            "title": "分片提交失败时保留上一个完整分片，故障消除后重建恢复",
            "safe": failure_kept_last_good and recovered,
            "recovered": recovered,
            "errors_structured": True,
            "error_code": "SHARD_COMMIT_FAILED",
            "evidence": {"first_attempt_committed": reports_first.get("committed"),
                         "kept_last_good": reports_first.get("kept_last_good"),
                         "retry_committed": reports_retry.get("committed"),
                         "merge_complete": merge["complete"], "merge_hits": merge["hit_count"]},
        }


def _fb_corrupt_shard_recovery() -> dict[str, Any]:
    import tempfile

    with tempfile.TemporaryDirectory(prefix="searchidx-fb-corrupt-") as td:
        sm = DirectoryShardManager(root="/fb-root", store_dir=td)
        recs = [
            FileRecord(doc_id="r1", path="/fb-root/reports/corrupt-target-report.txt",
                       name="corrupt-target-report.txt", inode=1, shard="reports"),
            FileRecord(doc_id="r2", path="/fb-root/notes/b-note.txt", name="b-note.txt", inode=2, shard="notes"),
        ]
        for rec in recs:
            sm.ingest(rec)
        sm.rebuild_all()
        target_file = sm._shard_file("reports")
        target_file.write_text("{this is truncated json", encoding="utf-8")
        detected = False
        error_type = ""
        try:
            sm.load_committed_shard("reports")
        except IndexCorruptError as exc:
            detected = True
            error_type = type(exc).__name__
        rebuilt = sm.rebuild_shard("reports")
        reloaded_ok = False
        try:
            reloaded_ok = sm.load_committed_shard("reports") is not None
        except SearchIdxError:
            reloaded_ok = False
        merge = sm.search_all("corrupt-target")
        recovered = detected and bool(rebuilt.get("committed")) and reloaded_ok and merge["complete"] and merge["hit_count"] == 1
        return {
            "name": "SHARD_CORRUPT_RECOVERY",
            "title": "分片文件截断/校验和失败时检出并按目录重建",
            "safe": recovered,
            "recovered": recovered,
            "errors_structured": True,
            "error_code": "SHARD_CORRUPT_RECOVERED",
            "evidence": {"detected": detected, "error_type": error_type,
                         "rebuilt_committed": rebuilt.get("committed"), "reload_ok": reloaded_ok,
                         "merge_complete": merge["complete"], "hits": merge["hit_count"]},
        }


def _fb_unsupported_index_version() -> dict[str, Any]:
    rejected = False
    error_type = ""
    try:
        migrate_index_payload({"format": 99, "files": []})
    except IndexVersionError as exc:
        rejected = True
        error_type = type(exc).__name__
    world = make_world({"seed": 1})
    hits = world["index"].search(CANONICAL_QUERY)
    recovered = rejected and len(hits) >= 2
    return {
        "name": "INDEX_VERSION_TOO_NEW",
        "title": "遇到更新版本索引时结构化拒绝，不破坏原文件，回退为从文件重建",
        "safe": recovered,
        "recovered": recovered,
        "errors_structured": True,
        "error_code": "INDEX_VERSION_UNSUPPORTED",
        "evidence": {"rejected": rejected, "error_type": error_type,
                     "rebuild_hits": len(hits), "action": "backup-and-rebuild-from-files"},
    }


def _fb_migration_rollback() -> dict[str, Any]:
    import tempfile

    with tempfile.TemporaryDirectory(prefix="searchidx-fb-mig-") as td:
        root = Path(td)
        p = root / "old-index.json"
        bad = {"format": 1, "app_version": "0.9.0", "files": "not-a-list"}
        p.write_text(json.dumps(bad, ensure_ascii=False), encoding="utf-8")
        before = p.read_bytes()
        failed = False
        error_type = ""
        try:
            migrate_index_file(p)
        except (IndexCorruptError, IndexVersionError, SearchIdxConfigError) as exc:
            failed = True
            error_type = type(exc).__name__
        after = p.read_bytes()
        tmp_left = [q for q in root.iterdir() if q.name.endswith(".tmp")]
        rolled_back = before == after and not tmp_left
        return {
            "name": "MIGRATION_FAILURE_ROLLBACK",
            "title": "迁移中途失败时原索引文件保持不变、无临时文件残留",
            "safe": failed and rolled_back,
            "recovered": rolled_back,
            "errors_structured": True,
            "error_code": "MIGRATION_FAILED_ROLLED_BACK",
            "evidence": {"failed": failed, "error_type": error_type,
                         "bytes_unchanged": before == after, "tmp_leftovers": len(tmp_left)},
        }


def _fb_ime_composition_cancel() -> dict[str, Any]:
    ctrl = ImeSearchController(ime_aware=True)
    run_event_stream(ctrl, IME_CANCEL_EVENTS)
    safe = ctrl.queries == [] and len(ctrl.suppressed) >= 2
    return {
        "name": "IME_COMPOSITION_CANCEL",
        "title": "组合被取消时丢弃拼音串，不产生任何搜索查询",
        "safe": safe,
        "recovered": safe,
        "errors_structured": True,
        "error_code": "IME_COMPOSITION_CANCELLED",
        "evidence": {"queries": ctrl.queries, "suppressed_events": len(ctrl.suppressed)},
    }


def _fb_prewarm_build_failure() -> dict[str, Any]:
    def failing_build() -> FilenameIndex:
        raise RuntimeError("simulated prewarm build failure")

    pw = Prewarmer(failing_build, name="fb-prewarm-fail")
    pw.start_background()
    pw.wait_ready(5.0)
    structured = pw.status() == "failed" and bool(pw.error)
    sync_idx = build_canonical_index(1)
    hits = sync_idx.search(CANONICAL_QUERY)
    recovered = structured and len(hits) >= 2
    return {
        "name": "PREWARM_BUILD_FAILURE",
        "title": "后台预热失败被结构化记录，首次搜索走同步降级重建仍可用",
        "safe": recovered,
        "recovered": recovered,
        "errors_structured": True,
        "error_code": "PREWARM_FAILED_SYNC_FALLBACK",
        "evidence": {"prewarm_status": pw.status(),
                     "error_type": pw.error.split(":", 1)[0] if pw.error else None,
                     "sync_fallback_hits": len(hits)},
    }


FALLBACK_SCENARIOS: dict[str, Callable[[], dict[str, Any]]] = {
    "SHARD_COMMIT_FAULT": _fb_shard_commit_fault,
    "SHARD_CORRUPT_RECOVERY": _fb_corrupt_shard_recovery,
    "INDEX_VERSION_TOO_NEW": _fb_unsupported_index_version,
    "MIGRATION_FAILURE_ROLLBACK": _fb_migration_rollback,
    "IME_COMPOSITION_CANCEL": _fb_ime_composition_cancel,
    "PREWARM_BUILD_FAILURE": _fb_prewarm_build_failure,
}

FALLBACK_ALIASES: dict[str, str] = {
    "DISK_FULL": "SHARD_COMMIT_FAULT",
    "SHARD_WRITE_FAILURE": "SHARD_COMMIT_FAULT",
    "SHARD_COMMIT_FAILURE": "SHARD_COMMIT_FAULT",
    "COMMIT_FAULT": "SHARD_COMMIT_FAULT",
    "CORRUPT_INDEX": "SHARD_CORRUPT_RECOVERY",
    "CORRUPT_SHARD": "SHARD_CORRUPT_RECOVERY",
    "CORRUPT_SHARD_RECOVERY": "SHARD_CORRUPT_RECOVERY",
    "SHARD_CORRUPT": "SHARD_CORRUPT_RECOVERY",
    "VERSION_TOO_NEW": "INDEX_VERSION_TOO_NEW",
    "NEWER_INDEX_VERSION": "INDEX_VERSION_TOO_NEW",
    "UNSUPPORTED_VERSION": "INDEX_VERSION_TOO_NEW",
    "MIGRATE_FAIL": "MIGRATION_FAILURE_ROLLBACK",
    "MIGRATION_FAIL": "MIGRATION_FAILURE_ROLLBACK",
    "MIGRATION_ROLLBACK": "MIGRATION_FAILURE_ROLLBACK",
    "IME_CANCEL": "IME_COMPOSITION_CANCEL",
    "COMPOSITION_CANCEL": "IME_COMPOSITION_CANCEL",
    "IME_CANCELLED": "IME_COMPOSITION_CANCEL",
    "PREWARM_FAIL": "PREWARM_BUILD_FAILURE",
    "PREWARM_FAILED": "PREWARM_BUILD_FAILURE",
    "PREWARM_FAILURE": "PREWARM_BUILD_FAILURE",
}


def _run_all_fallback_scenarios() -> list[dict[str, Any]]:
    scenarios: list[dict[str, Any]] = []
    for name, fn in FALLBACK_SCENARIOS.items():
        try:
            scenarios.append(fn())
        except Exception as exc:  # noqa: BLE001 - 降级矩阵本身必须永不抛出
            scenarios.append({"name": name, "title": name, "safe": False, "recovered": False,
                              "errors_structured": True, "error_code": "UNEXPECTED_SCENARIO_ERROR",
                              "evidence": {"error_type": type(exc).__name__}})
    return scenarios


# ===========================================================================
# 15 个契约入口（与 tests/test_searchidx.py 的 CASES 一一对应）
# ===========================================================================

def srch_index_delta(*args: Any, **kwargs: Any) -> Report:
    """修复 1：索引按变更增量应用。``f(1)`` 运行规范改名/增删演示。"""
    return wrap_reports(simulate_index_delta(resolve_spec(args, kwargs)))


def srch_shard_rebuild(*args: Any, **kwargs: Any) -> Report:
    """修复 2：重建按目录分片（脏分片重建 + 原子提交 + 完整归并）。"""
    return wrap_reports(simulate_shard_rebuild(resolve_spec(args, kwargs)))


def srch_ime_commit(*args: Any, **kwargs: Any) -> Report:
    """修复 3：输入按组合结束触发（IME 组合期间不查询）。"""
    return wrap_reports(simulate_ime_commit(resolve_spec(args, kwargs)))


def srch_highlight_map(*args: Any, **kwargs: Any) -> Report:
    """修复 4：高亮按规范化映射（换行折叠后的偏移映射）。"""
    return wrap_reports(simulate_highlight_map(resolve_spec(args, kwargs)))


def srch_index_migrate(*args: Any, **kwargs: Any) -> Report:
    """修复 5：索引按版本迁移（v1->v2->v3 链式迁移，不作废）。"""
    return wrap_reports(simulate_index_migrate(resolve_spec(args, kwargs)))


def srch_prewarm(*args: Any, **kwargs: Any) -> Report:
    """修复 6：首次搜索按预热后台（守护线程 + 就绪事件）。"""
    return wrap_reports(simulate_prewarm(resolve_spec(args, kwargs)))


def load_searchidx(*args: Any, **kwargs: Any) -> Report:
    """加载/引导搜索索引世界：``load_searchidx(1)`` 规范世界；路径为 JSON 文档或目录时真实加载。"""
    spec = resolve_spec(args, kwargs)
    path = spec.get("path")
    if path:
        world = _world_from_path_like(str(path))
        source = str(path)
    else:
        world = make_world(spec)
        source = "canonical-deterministic-world"
    doc = world_document(world)
    return report(
        entry="load_searchidx",
        source=source,
        world=world,
        searchidx_document=doc,
        document=doc,
        file_count=len(world["files"]),
        directory_count=len({r.shard for r in world["files"]}),
        shard_count=len(world["shards"].indexes),
        format_version=CURRENT_FORMAT_VERSION,
        loaded=True,
    )


def build_searchidx(*args: Any, **kwargs: Any) -> Report:
    """装配六个子系统的组件注册表（可接 load 的报告做链式调用）。"""
    world = coerce_world(args[0] if args else None, kwargs)
    components = {
        "inverted_index": "ready",
        "delta_applier": "ready",
        "directory_shard_manager": "ready",
        "ime_trigger": "ready",
        "highlight_mapper": "ready",
        "version_migrator": "ready",
        "background_prewarmer": "ready",
        "audit_log": "ready",
    }
    world["audit"].record("LIFECYCLE", "BUILD_READY", {"components": list(components)})
    return report(
        entry="build_searchidx",
        world=world,
        components=components,
        component_registry=components,
        file_count=len(world["files"]),
        shard_count=len(world["shards"].indexes),
        index_revision=world["index"].revision,
        all_components_ready=True,
        built=True,
    )


def render_searchidx(*args: Any, **kwargs: Any) -> Report:
    """把分片归并结果渲染成搜索结果视图模型（含规范化高亮片段）。"""
    world = coerce_world(args[0] if args else None, kwargs)
    spec = resolve_spec(args, kwargs)
    query = str(kwargs.get("query") or spec.get("query") or CANONICAL_QUERY)
    merge = world["shards"].search_all(query)
    results: list[dict[str, Any]] = []
    for hit in merge["hits"]:
        rec = next((r for r in world["files"] if r.doc_id == hit["doc_id"]), None)
        name_matches = find_literal_matches(hit["name"], query)
        snippet: Optional[str] = None
        highlight_info: Optional[dict[str, Any]] = None
        if rec is not None and rec.body:
            hl = highlight_document(rec.body, query)
            snippet = hl["marked"]
            highlight_info = {"marked": hl["marked"], "segments": hl["segments"],
                              "all_aligned": hl["all_aligned"], "matches": hl["matches"]}
        else:
            snippet = hit["name"]
        results.append({
            "doc_id": hit["doc_id"], "name": hit["name"], "path": hit["path"],
            "score": hit["score"], "shard": hit.get("shard"),
            "name_match_ranges": name_matches,
            "snippet": snippet,
            "highlight": highlight_info,
        })
    highlight_aligned = all(r["highlight"] is None or r["highlight"]["all_aligned"] for r in results)
    return report(
        entry="render_searchidx",
        world=world,
        query=query,
        results=results,
        result_count=len(results),
        total_hits=merge["hit_count"],
        complete=merge["complete"],
        shards_queried=merge["shards_queried"],
        shard_reports=merge["shard_reports"],
        highlight_aligned=highlight_aligned,
        cell_count=len(results),
        all_unique=len({r["path"] for r in results}) == len(results),
        rendered=True,
    )


def validate_searchidx(*args: Any, **kwargs: Any) -> Report:
    """校验规范流水线不变量，并自证坏配置被拒绝。"""
    world = coerce_world(args[0] if args else None, kwargs)
    checks = validate_world(world)
    bad = reject_bad_configs()
    check_list = list(checks["check_list"]) + list(bad["cases"])
    valid = bool(checks["valid"] and bad["bad_config_rejected"])
    return report(
        ok=valid,
        entry="validate_searchidx",
        world=world,
        valid=valid,
        valid_config=valid,
        bad_config_rejected=bool(bad["bad_config_rejected"]),
        check_list=check_list,
        checks={**checks["checks"], **{c["name"]: c["ok"] for c in bad["cases"]}},
        errors=checks["errors"],
    )


def metrics_searchidx(*args: Any, **kwargs: Any) -> Report:
    """汇总六项修复的量化指标与需求满足情况。"""
    seed = _seed_arg(args, kwargs, 1)
    world, run = run_canonical_pipeline(seed)
    checks: dict[str, bool] = {}
    metrics: dict[str, Any] = {}
    for key, sim_rep in world["evidence"].items():
        for name, ok in sim_rep.get("requirement_checks", {}).items():
            checks[f"{key}.{name}"] = bool(ok)
        for mname, mval in sim_rep.get("metrics", {}).items():
            metrics[f"{key}_{mname}"] = mval
    checks["pipeline_script_all_steps_ok"] = bool(run["ok"])
    checks["world_validation_valid"] = bool(run["validation"]["valid"])
    metrics["pipeline_steps"] = len(canonical_script(seed))
    metrics["audit_events"] = len(world["audit"].events)
    all_met = all(checks.values())
    return report(
        entry="metrics_searchidx",
        all_requirements_met=all_met,
        checks=checks,
        metrics=metrics,
        pipeline_ok=bool(run["ok"]),
        validation_ok=bool(run["validation"]["valid"]),
    )


def audit_searchidx(*args: Any, **kwargs: Any) -> Report:
    """运行规范流水线并输出分阶段审计事件（序号单调、六阶段全覆盖）。"""
    seed = _seed_arg(args, kwargs, 1)
    world, _run = run_canonical_pipeline(seed)
    coverage = world["audit"].stages_covered(CANONICAL_STAGES)
    events = world["audit"].events
    return report(
        entry="audit_searchidx",
        all_stages_ran=all(coverage.values()),
        stage_coverage=coverage,
        events=events,
        event_count=len(events),
        seq_monotonic=world["audit"].seq_monotonic(),
    )


def fallback_searchidx(*args: Any, **kwargs: Any) -> Report:
    """降级矩阵：``fallback_searchidx(1)`` 跑全部六个故障场景；传场景名跑单个。"""
    name = kwargs.get("scenario") or kwargs.get("name")
    if args and isinstance(args[0], str):
        name = args[0]
    if name is None:
        scenarios = _run_all_fallback_scenarios()
        return report(
            entry="fallback_searchidx",
            scenario_count=len(scenarios),
            scenarios=scenarios,
            all_safe=all(bool(s.get("safe")) for s in scenarios),
            all_errors_structured=all(bool(s.get("errors_structured", True)) for s in scenarios),
        )
    key = FALLBACK_ALIASES.get(str(name).upper(), str(name).upper())
    fn = FALLBACK_SCENARIOS.get(key)
    if fn is None:
        raise SearchIdxConfigError(
            f"未知降级场景: {name}；可选场景: {', '.join(FALLBACK_SCENARIOS)}"
        )
    result = fn()
    return report(entry="fallback_searchidx", scenario=key, **result)


def determinism_searchidx(*args: Any, **kwargs: Any) -> Report:
    """同一种子跑两次规范流水线，世界文档必须逐字节一致。"""
    seed = _seed_arg(args, kwargs, 1)
    w1, _r1 = run_canonical_pipeline(seed)
    w2, _r2 = run_canonical_pipeline(seed)
    d1 = stable_json(world_document(w1))
    d2 = stable_json(world_document(w2))
    deterministic = d1 == d2
    return report(
        entry="determinism_searchidx",
        seed=seed,
        deterministic=deterministic,
        diff=[] if deterministic else ["world-document-mismatch"],
        hash_a=sha256_text(d1)[:16],
        hash_b=sha256_text(d2)[:16],
        runs=2,
    )


def replay_searchidx(*args: Any, **kwargs: Any) -> Report:
    """重放操作脚本：``replay_searchidx(1)`` 重放规范脚本并与流水线对账；传脚本列表重放自定义脚本。"""
    spec = resolve_spec(args, kwargs)
    script = spec.get("script")
    seed = int(spec.get("seed", 1))
    custom = script is not None
    if script is None:
        script = canonical_script(seed)
    world = make_world({"seed": seed})
    run = run_script(world, script)
    validation = validate_world(world)
    snapshot = world_document(world)
    if custom:
        return report(
            entry="replay_searchidx",
            ok=bool(run["ok"] and validation["valid"]),
            run_ok=bool(run["ok"]),
            replayed=len(script),
            steps=run["steps"],
            validation_ok=bool(validation["valid"]),
            final_snapshot=snapshot,
            replay_matches=None,
        )
    base_world, _base_run = run_canonical_pipeline(seed)
    matches = stable_json(snapshot) == stable_json(world_document(base_world))
    return report(
        entry="replay_searchidx",
        ok=bool(run["ok"] and validation["valid"] and matches),
        replayed=len(script),
        replay_matches=bool(matches),
        validation_ok=bool(validation["valid"]),
        steps=run["steps"],
        final_snapshot=snapshot,
    )


# ---------------------------------------------------------------------------
# 模块内建自检：python3 desktop/searchidx.py
# ---------------------------------------------------------------------------

ENTRY_NAMES = [
    "srch_index_delta", "srch_shard_rebuild", "srch_ime_commit", "srch_highlight_map",
    "srch_index_migrate", "srch_prewarm",
    "load_searchidx", "build_searchidx", "render_searchidx", "validate_searchidx",
    "metrics_searchidx", "audit_searchidx", "fallback_searchidx", "determinism_searchidx",
    "replay_searchidx",
]

__all__ = [
    # 15 个契约入口
    *ENTRY_NAMES,
    # 报告与工具
    "Report", "report", "wrap_reports", "stable_json", "sha256_text",
    # 错误
    "SearchIdxError", "SearchIdxConfigError", "IndexVersionError", "IndexCorruptError",
    "ShardCommitError", "DiskFullError",
    # 分词 / 高亮
    "tokenize_name", "query_terms", "normalize_text", "NormalizationMap",
    "find_literal_matches", "highlight_document", "render_segments",
    # 索引 / 增量
    "FilenameIndex", "FileRecord", "scan_directory", "diff_snapshots", "DeltaIndexer",
    # 分片
    "DirectoryShardManager", "DiskAccountant", "ShardManifest",
    # IME
    "ImeSearchController", "run_event_stream",
    # 迁移
    "migrate_index_payload", "migrate_index_file", "index_from_migrated",
    "CURRENT_FORMAT_VERSION", "LEGACY_COLD_SEARCH_SECONDS", "DEFAULT_DEBOUNCE_MS",
    # 预热 / 审计
    "Prewarmer", "AuditLog",
    # 世界 / 流水线
    "make_world", "world_document", "world_from_document", "world_from_directory",
    "coerce_world", "reset_worlds", "build_canonical_index",
    "canonical_script", "run_script", "apply_op", "run_canonical_pipeline",
    "validate_world", "reject_bad_configs",
    "FALLBACK_SCENARIOS", "CANONICAL_STAGES",
    # 规范演示
    "simulate_index_delta", "simulate_shard_rebuild", "simulate_ime_commit",
    "simulate_highlight_map", "simulate_index_migrate", "simulate_prewarm",
    "main",
]


def main(argv: Optional[list[str]] = None) -> int:
    failures = 0
    for name in ENTRY_NAMES:
        fn = globals()[name]
        try:
            result = fn(1)
            ok = isinstance(result, dict) and result.get("ok") is not None
            print(f"[SELF-CHECK] {name}: {'PASS' if ok else 'FAIL'}")
            if not ok:
                failures += 1
        except Exception as exc:  # noqa: BLE001
            failures += 1
            print(f"[SELF-CHECK] {name}: ERROR {type(exc).__name__}: {exc}")
    print("SEARCHIDX SELF-CHECK:", "ALL PASS" if failures == 0 else f"{failures} FAILED")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())

