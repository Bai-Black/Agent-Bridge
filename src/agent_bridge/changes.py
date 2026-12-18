"""Versioned, per-task evidence independent of the legacy 200-path preview."""
from __future__ import annotations

import json
from collections import Counter
from pathlib import Path
from typing import Any

from agent_bridge.models import Task
from agent_bridge.paths import result_path
from agent_bridge.persist import atomic_write_json


def category(name: str, generated: set[str]) -> str:
    path = Path(name)
    if generated.intersection(path.parts[:-1]):
        return "generated"
    if path.suffix.lower() in {".md", ".rst", ".txt", ".adoc"}:
        return "docs"
    if path.suffix.lower() in {".py", ".js", ".cjs", ".ts", ".tsx", ".jsx", ".cpp", ".cs", ".c",
                               ".h", ".go", ".java", ".gd", ".rs", ".html", ".css", ".vue", ".kt"}:
        return "source"
    return "other"


def store(home: Path, tid: str, inside: list[str], outside: list[str], evidence: dict,
          generated: list[str]) -> dict[str, Any]:
    rows = []
    counts: Counter[str] = Counter()
    dirs = set(generated)
    for name in inside:
        kind = category(name, dirs)
        counts[kind] += 1
        sources = [k for k in ("worker_reported", "workspace_observed") if name in evidence.get(k, ())]
        rows.append(dict(path=name, category=kind, sources=sources))
    rows.extend(dict(path=name, category="outside", sources=["worker_reported"]) for name in outside)
    skips = Counter(evidence.get("before", {})) + Counter(evidence.get("after", {}))
    summary = dict(counts=counts, skipped=dict(skips), attribution="unconfirmed",
                   coverage="partial" if not evidence or set(skips) - {"excluded"} else "scanned")
    atomic_write_json(result_path(tid, home).with_suffix(".changes.json"), dict(v=1, rows=rows, summary=summary))
    return summary


def read(home: Path, task: Task, cursor: int, limit: int, category: str | None, source: str | None,
         path: str | None) -> dict[str, Any]:
    if cursor < 0 or not 1 <= limit <= 200:
        raise ValueError("invalid cursor or limit")
    if source not in {None, "worker_reported", "workspace_observed", "both"}:
        raise ValueError("invalid source")
    try:
        data = json.loads(result_path(task.task_id, home).with_suffix(".changes.json").read_text(encoding="utf8"))
        if data["v"] != 1:
            raise ValueError("unsupported version")
        rows, summary = data["rows"], data["summary"]
    except (OSError, ValueError, KeyError, TypeError):
        rows = [dict(path=n, category="unknown", sources=[]) for n in task.files_changed]
        rows.extend(dict(path=n, category="outside", sources=[]) for n in task.files_outside_cwd)
        summary = dict(coverage="missing_or_legacy", state=task.files_changed_state.value)
    matches = [r for r in rows if (not category or r["category"] == category)
               and (not path or path in r["path"])
               and (not source or source in r["sources"] or (source == "both" and len(r["sources"]) == 2))]
    if cursor > len(matches):
        raise ValueError("cursor exceeds match count")
    end = cursor + limit
    return dict(task_id=task.task_id, summary=summary, rows=matches[cursor:end], total=len(matches),
                next_cursor=end if end < len(matches) else None, has_more=end < len(matches))
