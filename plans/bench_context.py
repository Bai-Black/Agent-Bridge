"""Reproduce the Agent Bridge 50f154f context baseline with synthetic inputs.

Run from the checkout after syncing dependencies. No live agents or account data.
"""

from __future__ import annotations

import asyncio
import io
import json
import platform
import statistics
import time
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from agent_bridge import registry
from agent_bridge.api import BridgeService, wait_for_result
from agent_bridge.cli import hub_command
from agent_bridge.config import AgentConfig, AppConfig
from agent_bridge.models import Session, Task, TaskStatus, iso
from agent_bridge.paths import result_path
from agent_bridge.persist import atomic_write_text
from agent_bridge.quota import QuotaCache, QuotaProvider, QuotaWindow, fetch_quota, summarize_quota
from agent_bridge.server import INSTRUCTIONS, mcp
from agent_bridge.transcript import append_event, flush_session
from agent_bridge.workspace import merge_files_changed, snapshot_workspace


def size(obj):
    return len(json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


async def payloads(root: Path):
    cfg = AgentConfig(name="fake", protocol="fake", command=["fake"])
    reg = registry.Registry.create(root / "bridge", config=AppConfig(agents={"fake": cfg}))
    api = BridgeService(reg)
    cwd = root / "project"
    cwd.mkdir()
    tid, sid = "task_1234567890", "sess_1234567890"
    task = Task(
        task_id=tid,
        session_id=sid,
        message="test",
        cwd=str(cwd),
        agent="fake",
        status=TaskStatus.running,
        started_at=iso(),
    )
    reg.tasks[tid] = task
    reg._done[tid] = asyncio.Event()
    append_event(sid, "message_chunk", {"text": "PREVIOUS_TURN"}, reg.home)
    append_event(sid, "prompt_sent", {"text": "CURRENT_TURN"}, reg.home)
    seen = (await api.check_task(tid))["recent_activity"]
    for _ in range(5):
        append_event(sid, "raw", {}, reg.home)
    flush_session(sid, reg.home)
    with patch.object(registry, "read_events_tail", wraps=registry.read_events_tail) as tail:
        runs = [await api.wait_task(tid, timeout_sec=0) for _ in range(50)]
        running = {
            "one_B": size(runs[0]),
            "fields": len(runs[0]),
            "fifty_B": sum(map(size, runs)),
            "tail_reads": tail.call_count,
            "activity": runs[0]["recent_activity"],
            "previous_visible": any("PREVIOUS_TURN" in line for line in seen),
        }
    with (
        patch.object(api, "wait_task", wraps=api.wait_task) as wait,
        patch.object(api, "get_result", wraps=api.get_result) as read,
    ):
        timed = await wait_for_result(api, tid, timeout_sec=0.01)
        polling = {"waits": wait.await_count, "get_result": read.await_count, "status": timed["status"]}
    before = snapshot_workspace(cwd)
    folder = cwd / "run" / "saves" / "world" / "region"
    folder.mkdir(parents=True)
    for i in range(153):
        (folder / f"r.{i:03}.0.mca").write_bytes(b"x")
    paths, outside = merge_files_changed(cwd, [], before)
    report = "裁决拒绝" + "文" * 25996
    path = result_path(tid, reg.home)
    atomic_write_text(path, report)
    task.result_text = registry._tail(report)
    task.result_chars = len(report)
    task.status, task.finished_at, task.stop_reason = TaskStatus.completed, iso(), "end_turn"
    reg._done[tid].set()
    reg._set_files_changed(task, [])
    reg.save()
    plain = await api.wait_task(tid)
    reg._set_files_changed(task, paths, outside)
    reg.save()
    terminal = await api.wait_task(tid)
    full = await api.get_result(tid)
    context = SimpleNamespace(request_context=SimpleNamespace(lifespan_context=reg))
    mcp_result = await mcp.call_tool("get_result", {"task_id": tid}, context)
    wire = mcp_result.model_dump(mode="json", by_alias=True, exclude_none=True)
    tools = await mcp.list_tools()
    sdk = {
        "instructions_B": len(INSTRUCTIONS.encode()),
        "tools_B": size([tool.model_dump(mode="json", by_alias=True, exclude_none=True) for tool in tools]),
        "response_B": size(wire),
        "same_payload": json.loads(wire["content"][0]["text"]) == wire.get("structuredContent") == full,
    }
    pages = []
    offset = 0
    while True:
        page = await api.get_result(tid, cursor=offset, max_chars=2000)
        pages.append(page)
        if not page["has_more"]:
            break
        offset = page["next_cursor"]
    result = {
        "no_files_wait_B": size(plain),
        "files": len(paths),
        "wait_B": size(terminal),
        "preview_chars": len(terminal["result_text"]),
        "head_kept": "裁决" in terminal["result_text"],
        "default_result_B": size(full),
        "text_B": len(report.encode()),
        "pages": len(pages),
        "pages_B": sum(map(size, pages)),
        "reconstructed": "".join(p["result_text"] for p in pages) == report,
    }
    path.unlink()
    fallback = await api.get_result(tid)
    result["fallback"] = {key: fallback[key] for key in ("has_more", "result_truncated", "result_complete")}
    return {"running": running, "deadline": polling, "result": result, "mcp": sdk}


async def switch_account():
    cache = QuotaCache(300)
    agent = AgentConfig(name="fake", protocol="fake", command=["fake"])
    calls = []

    async def provider(cfg, env):
        calls.append(env["profile"])
        pct = 80 if env["profile"] == "A" else 0
        return summarize_quota([QuotaWindow(name="5h", remaining_percent=pct)])

    async def query(profile):
        return await fetch_quota(
            agent, {"profile": profile}, cache=cache, timeout_sec=1, providers={"fake": QuotaProvider("fake", provider)}
        )

    a = await query("A")
    b = await query("B")
    cache.forget("fake")
    fresh = await query("B")
    return {
        "A": a["status"],
        "B": b["status"],
        "B_cached": b["cached"],
        "B_after_forget": fresh["status"],
        "provider_calls": calls,
    }


def ask(status):
    stub, out, err = AsyncMock(), io.StringIO(), io.StringIO()
    stub.call.return_value = {"ok": True, "task_id": "t1"}
    stub.wait_task.return_value = {"ok": True, "status": status}
    first = {
        "ok": True,
        "status": status,
        "task_id": "t1",
        "error": "synthetic_error" if status == "failed" else None,
        "has_more": status == "completed",
        "next_cursor": 60000,
        "result_text": "x" * 60000 if status == "completed" else "",
        "result_complete": status == "completed",
    }
    stub.get_result.side_effect = [first, {**first, "has_more": False, "next_cursor": None, "result_text": "y"}]
    code = 0
    with (
        patch("agent_bridge.hub_client.discover", AsyncMock(return_value=stub)),
        redirect_stdout(out),
        redirect_stderr(err),
    ):
        try:
            hub_command(["ask", "fake", "test"])
        except SystemExit as exc:
            code = exc.code
    return {
        "exit": code,
        "stdout_chars": len(out.getvalue().strip()),
        "reads": stub.get_result.await_count,
        "error_visible": "synthetic_error" in out.getvalue() + err.getvalue(),
    }


def median_ms(n, fn):
    fn()
    times = []
    for _ in range(n):
        start = time.perf_counter()
        fn()
        times.append((time.perf_counter() - start) * 1000)
    return round(statistics.median(times), 3)


def scaling(root):
    writes, merges = {}, {}
    changes = [f"run/saves/world/region/r.{i:03}.0.mca" for i in range(153)]
    for n in (1, 70, 200):
        home = root / str(n)
        reg = registry.Registry.create(home, config=AppConfig())
        for i in range(n):
            task = Task(
                task_id=f"task_{i:010}",
                session_id=f"sess_{i // 10:010}",
                agent="fake",
                cwd="project",
                message="t" * 150,
                status=TaskStatus.completed,
                files_changed=changes,
                files_changed_total=len(changes),
                result_text="文" * 2000,
                result_chars=26000,
            )
            session = Session(session_id=task.session_id, agent="fake", cwd="project")
            reg._stamp_owner(task)
            reg._stamp_owner(session)
            reg.sessions[session.session_id] = session
            reg.tasks[task.task_id] = task
        data = reg._own_rows()
        writes[n] = {
            "snapshot_ms": median_ms(9, reg._own_rows),
            "write_ms": median_ms(9, lambda reg=reg, data=data: reg._write_state(data)),
            "state_B": (home / "state.json").stat().st_size,
        }
    for n in (153, 1000, 5000):
        inside = [f"path/{i}.txt" for i in range(n)]
        disk = [f"path/{i}.txt" for i in range(n // 2, n + n // 2)]

        # Compare just the merge expression, excluding path resolution and disk scanning.
        def current(inside=inside, disk=disk):
            return inside + [rel for rel in disk if rel not in set(inside)]

        def proposed(inside=inside, disk=disk):
            seen = set(inside)
            return inside + [rel for rel in disk if rel not in seen]

        merges[n] = {
            "current_ms": median_ms(5, current),
            "proposed_ms": median_ms(5, proposed),
            "identical": current() == proposed(),
        }
    return {"write": writes, "merge_only": merges}


if __name__ == "__main__":
    with TemporaryDirectory() as temp:
        metrics = asyncio.run(payloads(Path(temp)))
        metrics["scaling"] = scaling(Path(temp))
    metrics["quota"] = asyncio.run(switch_account())
    metrics["ask"] = {s: ask(s) for s in ("failed", "cancelled", "completed")}
    metrics["environment"] = {"system": platform.system(), "python": platform.python_version()}
    print(json.dumps(metrics, ensure_ascii=False, indent=2))
