"""Task projections. Compact reads never open a session transcript."""
from __future__ import annotations

import hashlib
import os
import threading
from collections import OrderedDict
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

from agent_bridge.models import TERMINAL_STATUSES, Task, TaskStatus, iso
from agent_bridge.paths import result_path
from agent_bridge.secrets import redact, redaction_generation
from agent_bridge.transcript import worker_silence_sec

View = Literal["compact", "standard", "full"]


def validate_view(view: str) -> None:
    if view not in {"compact", "standard", "full"}:
        raise ValueError("view must be compact, standard or full")


def digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def usage_summary(tasks: list[Task]) -> dict[str, Any]:
    """Summarize retained turns without counting a conversation snapshot twice."""
    epochs: dict[int, dict[str, int | float]] = {}
    unknown = 0
    for task in sorted(tasks, key=lambda t: t.created_at):
        if task.status not in TERMINAL_STATUSES:
            continue
        scope = task.usage.get("scope")
        values = {k: v for k, v in task.usage.items() if type(v) in {int, float} and v >= 0}
        if not values or scope not in {"turn", "conversation"}:
            unknown += 1
            continue
        counters = epochs.setdefault(task.context_epoch, {})
        for key, value in values.items():
            counters[key] = value if scope == "conversation" else counters.get(key, 0) + value
    totals: dict[str, int | float] = {}
    for counters in epochs.values():
        for key, value in counters.items():
            totals[key] = totals.get(key, 0) + value
    return dict(measured=totals or None, unknown_turns=unknown, retained_only=True)


class TaskReader:
    def __init__(self, home: Path):
        self.home = home
        self._lock = threading.Lock()
        self._indexes: OrderedDict[tuple, tuple[list[int], int, str]] = OrderedDict()

    def _slice(self, path: Path, cursor: int, limit: int) -> tuple[str, int, str]:
        # Only index canonical, already-scrubbed files. A newly registered
        # secret or replacement file requires a whole-body scan before slicing.
        stride = 4096
        with path.open("rb") as stream:
            st = os.fstat(stream.fileno())
            key = (path, st.st_ino, st.st_size, st.st_mtime_ns, redaction_generation())
            with self._lock:
                cached = self._indexes.get(key)
            if cached:
                offsets, length, revision = cached
                if cursor >= length:
                    return "", length, revision
                block, skip = divmod(cursor, stride)
                stream.seek(offsets[block])
                raw = stream.read((limit + skip) * 4)
                return raw.decode("utf8", errors="ignore")[skip:skip+limit], length, revision
            raw = stream.read()
        source = raw.decode("utf8")
        text = redact(source.replace("\r\n", "\n").replace("\r", "\n"))
        revision = digest(text)
        if source == text and len(text) > stride:
            offsets = [0]
            for index in range(0, len(text), stride):
                offsets.append(offsets[-1] + len(text[index:index+stride].encode()))
            with self._lock:
                self._indexes[key] = (offsets, len(text), revision)
                if len(self._indexes) > 32:
                    self._indexes.popitem(last=False)
        return text[cursor:cursor+limit], len(text), revision

    def snapshot(self, task: Task, *, local: bool, finalizing: bool) -> dict[str, Any]:
        elapsed = 0
        if task.started_at:
            end = datetime.fromisoformat(task.finished_at or iso())
            elapsed = max(0, int((end - datetime.fromisoformat(task.started_at)).total_seconds()))
        data: dict[str, Any] = dict(task_id=task.task_id, status=task.status.value, elapsed_sec=elapsed,
                                    seq=task.seq)
        if not local:
            data["from_state"] = True
        if finalizing:
            data["finalizing"] = True
        if task.status not in TERMINAL_STATUSES:
            silent = worker_silence_sec(task.session_id, self.home) if local and task.status == TaskStatus.running else None
            data["silent_for_sec"] = int(silent) if silent is not None else None
        else:
            chars = task.result_chars or len(task.result_text)
            summary = (task.result_head or task.result_text[:100]).encode()[:300].decode(errors="ignore")
            data.update(result_chars=chars, summary=summary, summary_truncated=len(summary) < chars,
                        result_complete=bool(task.revision and result_path(task.task_id, self.home).is_file()),
                        result_ref=task.task_id, changes=dict(state=task.files_changed_state.value,
                        total=task.files_changed_total, outside=task.files_outside_cwd_total, **task.change_summary))
            for name in ("callback_delivery", "caller_delivery"):
                delivery = getattr(task, name)
                if delivery:
                    data[name] = delivery.get("status", "unknown")
        if task.error or task.status in {TaskStatus.failed, TaskStatus.cancelled}:
            data.update(error=(task.error or "")[-300:], stop_reason=task.stop_reason,
                        error_type=task.failure.kind if task.failure else None,
                        prompt_may_have_been_sent=task.failure.prompt_may_have_been_sent if task.failure else None,
                        hint="Inspect get_result before retrying.", diagnostic_ref=task.task_id)
        if task.review:
            report = result_path(task.task_id, self.home).with_suffix(".review.json")
            available = data.get("result_complete") and (report.is_file() or task.review.get("decision") == "schema_invalid")
            data["review"] = task.review if available else dict(
                decision="unavailable", complete=False, p0=None, p1=None, verification="pending")
        if task.resume_status != "unknown":
            data.update(resume_status=task.resume_status, context_epoch=task.context_epoch)
        if task.warnings:
            data["warnings"] = task.warnings
        if task.remote:
            data["remote"] = {k: task.remote[k] for k in ("status", "status_detail") if k in task.remote}
        return data

    def page(self, task: Task, cursor: int, max_chars: int, max_bytes: int | None) -> dict[str, Any]:
        path = result_path(task.task_id, self.home)
        try:
            chunk, length, revision = self._slice(path, cursor, max_chars)
            artifact = True
        except (OSError, UnicodeError):
            text = redact(task.result_text)
            artifact = False
            length, revision, chunk = len(text), digest(text), text[cursor:cursor+max_chars]
        if cursor > length:
            raise ValueError(f"cursor exceeds result length ({length})")
        if max_bytes is not None:
            if not 4 <= max_bytes <= 240000:
                raise ValueError("max_bytes must be between 4 and 240000")
            chunk = chunk.encode()[:max_bytes].decode(errors="ignore")
        end = cursor + len(chunk)
        more = end < length
        complete = artifact and (not task.revision or revision == task.revision)
        page = dict(result_text=chunk, result_offset=cursor, revision=revision,
                    result_total_chars=length if artifact else (task.result_chars or length),
                    next_cursor=end if more else None, has_more=more, result_truncated=more or not complete,
                    result_complete=complete, result_source="artifact" if artifact else "legacy_state")
        if artifact and not complete:
            page["result_error"] = "revision_changed"
        return page
