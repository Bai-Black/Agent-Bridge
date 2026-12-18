"""Coordinator-only, on-demand startup of the shared loopback Hub."""
from __future__ import annotations

import asyncio
import os
import subprocess
import sys
from pathlib import Path

from agent_bridge.config import load_config
from agent_bridge.hub_client import HubClient, backend_mode, diagnose
from agent_bridge.persist import FileLockTimeout, file_lock
from agent_bridge.worker_env import is_worker_context

_MISSING = {"not_started", "stale_record"}


async def ensure_hub(home: Path) -> tuple[HubClient | None, str]:
    if is_worker_context() or backend_mode() == "local" or os.getenv("AGENT_BRIDGE_HUB_TOKEN", "").startswith("abw_"):
        return None, "disabled"
    client, reason = await diagnose(home)
    if client or reason not in _MISSING | {"unreachable"} or os.getenv("AGENT_BRIDGE_HUB_URL") or os.getenv("AGENT_BRIDGE_HUB_TOKEN"):
        return client, reason
    if load_config(home).hub.remote.enabled:
        return None, "manual_remote_start_required"

    async def wait_ready() -> tuple[HubClient | None, str]:
        deadline = asyncio.get_running_loop().time() + 10
        while asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.2)
            ready, status = await diagnose(home)
            if ready or status not in _MISSING | {"unreachable", "timeout"}:
                return ready, status
        return None, "startup_timeout"

    try:
        with file_lock(home / "hub-start.lock", timeout_sec=0):
            client, reason = await diagnose(home)
            if reason == "unreachable":
                return await wait_ready()
            if client or reason not in _MISSING:
                return client, reason
            await asyncio.to_thread(
                subprocess.Popen,
                [sys.executable, "-I", "-m", "agent_bridge", "serve"],
                env={**os.environ, "AGENT_BRIDGE_HOME": str(home.resolve())},
                cwd=home, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
                start_new_session=os.name != "nt", close_fds=True,
            )
            return await wait_ready()
    except FileLockTimeout:
        return await wait_ready()
    except OSError:
        return None, "startup_failed"
