"""Bounded, event-driven coordinator waits. Never dispatch or cancel workers."""
from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import re
import shlex
import sys
import time
from pathlib import Path
from typing import Any

from agent_bridge.hub_client import HubClient, diagnose
from agent_bridge.paths import bridge_home
from agent_bridge.persist import read_json
from agent_bridge.worker_env import is_worker_context


def cli_prefix() -> list[str]:
    # Anchor to the running installation even if the host shell has a different PATH.
    exe = Path(sys.executable)
    launcher = exe.with_name("agent-bridge.exe" if os.name == "nt" else "agent-bridge")
    if launcher.is_file():
        return [str(launcher)]
    return [str(exe), "-I", "-m", "agent_bridge"]


def valid(ids: list[str], timeout: float) -> bool:
    return (1 <= len(ids) <= 100 and all(re.fullmatch(r"task_[a-f0-9]{10}", t) for t in ids)
            and 0 < timeout <= 86400 and math.isfinite(timeout))


def background_plan(service: Any, ids: list[str], timeout: float, wait_all: bool,
                    harness: str = "generic") -> dict[str, Any]:
    if not valid(ids, timeout):
        return dict(ok=False, state="invalid_request")
    info = read_json(bridge_home() / "hub.json", {})
    if (not isinstance(service, HubClient) or not isinstance(info, dict)
            or is_worker_context() or service.token.startswith("abw_")
            or service.url != info.get("url") or not isinstance(info.get("pid"), int)
            or os.getenv("AGENT_BRIDGE_HUB_URL") or os.getenv("AGENT_BRIDGE_HUB_TOKEN")):
        return dict(ok=False, state="foreground_required", fallback="await_tasks on this connection")
    if harness == "antigravity" and timeout > 540:
        return dict(ok=False, state="shorter_budget_required", max_timeout_sec=540)
    deadline = time.time() + timeout
    argv = [*cli_prefix(), "wake", *dict.fromkeys(ids), "--timeout", str(timeout),
            "--until", str(deadline), "--hub-pid", str(info["pid"])]
    if wait_all:
        argv.append("--all")
    # No raw worker content or credentials enter the shell command.
    if os.name == "nt":
        shell = "powershell"
        line = "& " + " ".join("'" + item.replace("'", "''") + "'" for item in argv)
    else:
        shell = "sh"
        line = shlex.join(argv)
    options: dict[str, Any] = {}
    if harness == "antigravity":
        options = {"NotificationTimeoutSeconds": math.ceil(timeout) + 30}
    elif harness in {"dsh", "claude"}:
        options = {"run_in_background": True}
    return dict(ok=True, state="launch_required", argv=argv, deadline_unix=deadline,
                shell=shell, command=line, suggested_job_options=options,
                fallback="If no same-session job notification, use foreground await_tasks within remaining budget")


async def wait_terminal(service: Any, ids: list[str], timeout: float, wait_all: bool = False,
                        progress: Any = None) -> dict[str, Any]:
    if not valid(ids, timeout):
        return dict(ok=False, state="invalid_request", error="Use 1-100 task IDs and 0 < timeout_sec <= 86400")
    loop = asyncio.get_running_loop()
    started = loop.time()
    pending = list(dict.fromkeys(ids))
    done: list[dict[str, Any]] = []

    def result(state: str) -> dict[str, Any]:
        return dict(ok=state in {"terminal", "observation_timeout"}, state=state,
                    events=done, remaining=pending, timed_out=state == "observation_timeout")

    async def heartbeat() -> None:
        while True:
            await asyncio.sleep(10)
            await progress(progress=loop.time() - started, total=timeout, message="Waiting for task events")

    pulse = asyncio.create_task(heartbeat()) if progress else None
    try:
        async with asyncio.timeout_at(started + timeout):
            while pending:
                # Resubscribe on terminal events or a cursor overflow.
                # A fresh subscription includes tasks that finished between batches.
                reply = await service.wait_any(task_ids=pending.copy(), events=["terminal"], view="compact",
                                               timeout_sec=max(0, started + timeout - loop.time()))
                if not reply.get("ok"):
                    return {**result("owner_unavailable"), "error_type": reply.get("error_type", "ConnectionError")}
                rows = reply["events"]
                if reply.get("resync_required"):
                    rows = [row for row in rows if row["task_id"] not in reply["remaining"]]
                    if not rows:
                        continue
                if not rows:
                    return result("observation_timeout")
                for row in rows:
                    pending.remove(row["task_id"])
                    done.append({k: row[k] for k in ("task_id", "status", "persisted", "result_complete") if k in row})
                if not wait_all or any(row["status"] != "completed" for row in rows):
                    break
            return result("terminal")
    except TimeoutError:
        return result("observation_timeout")
    except (OSError, KeyError, TypeError, ValueError):
        return result("owner_unavailable")
    finally:
        if pulse:
            pulse.cancel()
            await asyncio.gather(pulse, return_exceptions=True)


async def observe(ids: list[str], timeout: float, wait_all: bool, pid: int | None) -> dict[str, Any]:
    deadline = asyncio.get_running_loop().time() + timeout
    unavailable = dict(ok=False, state="owner_unavailable", remaining=ids, events=[])
    try:
        async with asyncio.timeout_at(deadline):
            if pid is not None:
                info = read_json(bridge_home() / "hub.json", {})
                if (not isinstance(info, dict) or info.get("pid") != pid
                        or os.getenv("AGENT_BRIDGE_HUB_URL") or os.getenv("AGENT_BRIDGE_HUB_TOKEN")):
                    return unavailable
            client, reason = await diagnose()
            if not client:
                return {**unavailable, "discovery": reason}
    except TimeoutError:
        return dict(ok=True, state="observation_timeout", timed_out=True, events=[], remaining=ids)
    budget = deadline - asyncio.get_running_loop().time()
    if budget > 0:
        return await wait_terminal(client, ids, budget, wait_all)
    return dict(ok=True, state="observation_timeout", timed_out=True, events=[], remaining=ids)


def command(args: list[str]) -> None:
    parser = argparse.ArgumentParser(prog="agent-bridge wake")
    parser.add_argument("ids", nargs="+")
    parser.add_argument("--timeout", type=float, default=300)
    parser.add_argument("--until", type=float)
    parser.add_argument("--hub-pid", type=int)
    parser.add_argument("--all", action="store_true")
    opts = parser.parse_args(args)
    if not valid(opts.ids, opts.timeout) or (opts.until is not None and not math.isfinite(opts.until)):
        parser.error("use real task IDs and a finite timeout up to 86400 seconds")
    budget = opts.timeout if opts.until is None else min(opts.timeout, opts.until - time.time())
    if budget <= 0:
        reply = dict(ok=True, state="observation_timeout", timed_out=True, events=[], remaining=opts.ids)
    else:
        reply = asyncio.run(observe(opts.ids, budget, opts.all, opts.hub_pid))
    print(json.dumps(reply, separators=(",", ":")), flush=True)
    if reply["state"] != "terminal":
        raise SystemExit(4 if reply["state"] == "observation_timeout" else 1)
