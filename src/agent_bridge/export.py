"""Validate a single immutable result before publishing it to a pipe or file."""
from __future__ import annotations

import hashlib
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any

TERMINAL = {"completed", "failed", "cancelled"}


async def collect_result(client: Any, task_id: str, first: dict[str, Any]) -> dict[str, Any]:
    result = {**first, "task_id": task_id}
    if not first.get("ok") or first.get("status") not in TERMINAL:
        return result
    parts: list[str] = []
    page = first
    offset = 0
    revision = first.get("revision")
    total = first.get("result_total_chars")
    while True:
        chunk = page.get("result_text", "")
        if (not page.get("ok") or page.get("task_id", task_id) != task_id
                or page.get("result_offset", offset) != offset or page.get("revision") != revision
                or page.get("result_total_chars") != total or not isinstance(chunk, str)):
            result["export_error"] = page.get("error") or "inconsistent result page"
            break
        parts.append(chunk)
        offset += len(chunk)
        if page.get("result_complete") is not True:
            result["export_error"] = "incomplete result (possibly only the saved tail)"
            break
        if not page.get("has_more"):
            body = "".join(parts)
            if (page.get("next_cursor") is not None or page.get("result_truncated")
                    or (total is not None and offset != total)
                    or (revision and hashlib.sha256(body.encode()).hexdigest() != revision)):
                result["export_error"] = "result length or revision mismatch"
            else:
                result.update(next_cursor=None, has_more=False, result_truncated=False)
            break
        if not chunk or page.get("next_cursor") != offset or not revision or total is None or offset >= total:
            result["export_error"] = "invalid cursor or unversioned result pages"
            break
        page = await client.get_result(task_id=task_id, cursor=offset, include_metadata=False, include_files=False)
    result["result_text"] = "".join(parts)
    if "export_error" in result:
        result.update(result_complete=False, result_truncated=True)
    return result


def _publish(path: Path, text: str) -> None:
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temp = Path(stream.name)
        try:
            stream.write(text.encode())
            stream.flush()
            os.fsync(stream.fileno())
        except BaseException:
            stream.close()
            temp.unlink(missing_ok=True)
            raise
    try:
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


def emit_result(data: dict[str, Any], asynchronous: bool, as_json: bool, output: Path | None) -> int:
    status = data.get("status")
    code = 0
    if not data.get("ok"):
        code = 1
    elif not asynchronous:
        if status == "completed":
            code = 0 if data.get("result_complete") is True else 5
        else:
            code = {"failed": 2, "cancelled": 3}.get(str(status), 4)
    if not code and output:
        try:
            _publish(output, data["result_text"])
        except OSError as exc:
            data["export_error"] = str(exc)
            code = 1
    if code:
        print(status or "request failed", data.get("error") or data.get("stop_reason") or "",
              data.get("export_error", ""), file=sys.stderr)
        if data.get("task_id"):
            print(f"agent-bridge call get_result --task-id {data['task_id']}", file=sys.stderr)
    if data.get("persisted") is False:
        print("Warning: state not persisted. Do not automatically redispatch.", file=sys.stderr)
    if status == "completed" and not asynchronous:
        print("Verdict:", data.get("verdict") or data.get("review", {}).get("decision") or "unknown", file=sys.stderr)
    if as_json or asynchronous or code == 4:
        print(json.dumps(data, ensure_ascii=False))
    elif not output and data.get("result_text"):
        print(data["result_text"])
    return code
