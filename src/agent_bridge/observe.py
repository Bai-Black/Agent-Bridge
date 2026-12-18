"""Read-only CLI observer. A deadline applies even if the Hub stops responding."""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import tempfile
from typing import Any

from agent_bridge.hub_client import HubClient, discover
from agent_bridge.paths import bridge_home
from agent_bridge.secrets import redact


async def observe(ids: list[str], timeout: float, after_seq: str | None = None) -> dict[str, Any]:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    client: HubClient | None = None
    failures = 0
    try:
        while True:
            try:
                async with asyncio.timeout(max(0.01, min(100, deadline - loop.time()))):
                    if client is None:
                        client = await discover()
                        if client is None:
                            raise ConnectionError
                        await client.open_pool()
                    result = await client.wait_any(task_ids=ids, after_seq=after_seq, events=["terminal"],
                                                   timeout_sec=max(0, min(90, deadline - loop.time() - 0.1)))
                    if not result.get("ok"):
                        if result.get("error_type") in {"PermissionError", "KeyError", "ValueError"}:
                            return dict(state="owner_unavailable", remaining=ids)
                        raise ConnectionError
                    if result["changed"]:
                        # Bound the optional coalescing window separately so a
                        # second read can never discard the first batch.
                        if (len(ids) > 1 and result["remaining"] and not result["resync_required"]
                                and deadline - loop.time() > 0.5):
                            try:
                                async with asyncio.timeout(0.3):
                                    await asyncio.sleep(0.1)
                                    extra = await client.wait_any(task_ids=ids, after_seq=result["after_seq"],
                                                                  events=["terminal"], timeout_sec=0)
                            except TimeoutError:
                                return result
                            if extra.get("ok") and not extra["resync_required"]:
                                result["events"].extend(extra["events"])
                                result.update(remaining=extra["remaining"], after_seq=extra["after_seq"])
                        return result
                    after_seq = result["after_seq"]
                    failures = 0
            except (TimeoutError, ConnectionError):
                if client:
                    await client.aclose()
                    client = None
                failures += 1
                if failures >= 3:
                    return dict(state="owner_unavailable", remaining=ids)
                await asyncio.sleep(min(0.25 * 2**failures, max(0, deadline - loop.time())))
            if deadline - loop.time() <= 0.1:
                return dict(state="observation_timeout", remaining=ids, after_seq=after_seq)
    finally:
        if client:
            await client.aclose()


def event(row: dict[str, Any]) -> dict[str, Any]:
    flags = []
    if row.get("error") == "bridge_restarted":
        flags.append("bridge_restarted")
    if not row.get("result_complete"):
        flags.append("incomplete")
    if row.get("changes", {}).get("coverage") in {"partial", "write_failed"}:
        flags.append("partial_changes")
    if row.get("resume_status") == "recreated":
        flags.append("context_lost")
    if row.get("review", {}).get("complete") is False:
        flags.append("review_incomplete")
    if row.get("warnings") or row.get("changes", {}).get("outside"):
        flags.append("warning")
    if row.get("status") in {"failed", "cancelled"}:
        flags.append(row.get("stop_reason") or row["status"])
    if row.get("persisted") is not True:
        flags.append("not_persisted")
    return dict(v=1, id=row["task_id"], state=row["status"], persisted=row.get("persisted"),
                result=row["task_id"], flags=flags)


def command(args: list[str]) -> None:
    logging.getLogger("httpx2").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(prog="agent-bridge " + args[0])
    parser.add_argument("ids", nargs="+")
    parser.add_argument("--timeout", type=float, default=3600)
    parser.add_argument("--after-seq")
    parser.add_argument("--compact", action="store_true")
    options = parser.parse_args(args[1:])
    if (not math.isfinite(options.timeout) or options.timeout <= 0 or len(options.ids) > 100
            or (args[0] == "wait" and len(options.ids) != 1)):
        parser.error("use a positive timeout and one ID for wait or up to 100 IDs for wait-any")
    try:
        result = asyncio.run(observe(options.ids, options.timeout, options.after_seq))
    except KeyboardInterrupt:
        raise SystemExit(130) from None
    rows = result.get("events", [])
    if options.compact and len(options.ids) == 1 and len(rows) == 1 and not result.get("resync_required"):
        result = event(rows[0])
    elif options.compact and len(options.ids) > 1:
        folder = bridge_home() / "observations"
        folder.mkdir(mode=0o700, parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode="w", dir=folder, suffix=".json", delete=False, encoding="utf8") as out:
            json.dump(redact(result), out, ensure_ascii=False)
        result = dict(v=1, state=result.get("state", "resync_required" if result.get("resync_required") else "changed"),
                      count=len(rows), remaining=len(result["remaining"]), manifest=out.name)
    print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))
    if result.get("state") in {"observation_timeout", "owner_unavailable"}:
        raise SystemExit(4 if result["state"] == "observation_timeout" else 1)
