"""Wall-clock test of the CLI on a temporary loopback Hub. Uses only fake workers."""
import asyncio
import json
import os
import socket
import sys
import tempfile
import time
from pathlib import Path
from unittest.mock import patch

import uvicorn

from agent_bridge.adapters.fake import FakeAdapter
from agent_bridge.config import AgentConfig, AppConfig
from agent_bridge.hub import create_app
from agent_bridge.registry import Registry


async def main(root):
    home = root / "home"
    home.mkdir()
    cwd = root / "cwd"
    cwd.mkdir()
    config = AppConfig(agents={"fake": AgentConfig(name="fake", protocol="fake", command=["fake"])})
    reg = Registry.create(home, config=config)
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    url = f"http://127.0.0.1:{sock.getsockname()[1]}"
    app = create_app(reg, url=url)
    env = dict(os.environ, AGENT_BRIDGE_HOME=str(home), AGENT_BRIDGE_HUB_URL=url,
               AGENT_BRIDGE_HUB_TOKEN=app.state.token, AGENT_BRIDGE_HUB="on")
    service = uvicorn.Server(uvicorn.Config(app, log_level="error"))
    server = asyncio.create_task(service.serve(sockets=[sock]))
    while not service.started:
        if server.done():
            await server
            raise RuntimeError("Hub not started")
        await asyncio.sleep(0.05)
    original = FakeAdapter.run_turn

    async def delayed(adapter, session, task):
        await asyncio.sleep(float(task.message))
        return await original(adapter, session, task)

    async def observe(delay):
        started = time.monotonic()
        receipt = await reg.dispatch_task("fake", str(delay), cwd=str(cwd))
        tid = receipt["task_id"]
        for budget in ([180, 120] if delay == 190 else [700]):
            process = await asyncio.create_subprocess_exec(
                sys.executable, "-m", "agent_bridge", "wait", tid, "--compact", "--timeout", str(budget),
                env=env, stdout=asyncio.subprocess.PIPE)
            stdout, _ = await process.communicate()
            print(json.dumps(dict(delay=delay, budget=budget, shell_elapsed=time.monotonic()-started,
                                  exit=process.returncode, bytes=len(stdout), result=json.loads(stdout),
                                  host_notification=None, model_wakeup=None)), flush=True)
            assert process.returncode == (4 if budget == 180 else 0)
            if budget != 180:
                assert json.loads(stdout)["state"] == "completed" and len(stdout) <= 300

    try:
        with patch.object(FakeAdapter, "run_turn", delayed):
            await asyncio.gather(*(observe(delay) for delay in [190, 590, 620]))
    finally:
        service.should_exit = True
        await server


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp, patch("agent_bridge.hub.set_secret"), patch("agent_bridge.hub.delete"):
        os.environ["AGENT_BRIDGE_HOME"] = str(Path(tmp) / "home")
        asyncio.run(main(Path(tmp)))
