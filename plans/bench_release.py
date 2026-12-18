"""Offline measurements. No credentials, real worker prompts or external APIs."""
from __future__ import annotations

import asyncio
import json
import math
import multiprocessing as mp
import tempfile
import time
from pathlib import Path

import httpx2

from agent_bridge.api import BridgeService
from agent_bridge.config import AgentConfig, AppConfig, load_config
from agent_bridge.hub import create_app
from agent_bridge.models import Task, TaskStatus
from agent_bridge.observe import event
from agent_bridge.registry import Registry
from agent_bridge.sqlite_pilot import PilotStore


def stats(samples):
    samples = sorted(samples)
    return {f"p{p}": round(samples[math.ceil(len(samples)*p/100)-1], 3) for p in (50, 95)} | {"n": len(samples)}


def size(data):
    return len(json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode())


async def discovery(root):
    times = {"cold": [], "hot": []}
    for _ in range(30):
        start = time.perf_counter()
        service = BridgeService(Registry.create(root, config=load_config(root)))
        for mode in times:
            response = await service.list_agents(probe="fast")
            assert response["ok"]
            times[mode].append((time.perf_counter() - start) * 1000)
            start = time.perf_counter()
    return {"agents": len(response["agents"]), **{k: stats(v) for k, v in times.items()}}


def fake():
    return AppConfig(agents={"fake": AgentConfig(name="fake", protocol="fake", command=["fake"])})


async def measure(root):
    reg = Registry.create(root, config=fake())
    service = BridgeService(reg)
    tid = "task_1234567890"
    task = Task(task_id=tid, session_id="sess_ab", agent="fake", cwd=str(root), message="test",
                status=TaskStatus.running)
    reg.tasks[tid] = task
    reg._done[tid] = asyncio.Event()
    app = create_app(reg, token="test-token")
    async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app), base_url="http://hub",
                                  headers={"Authorization": "Bearer test-token"}) as client:
        local = [await service.wait_task(tid, 0, view="compact") for _ in range(50)]
        hub = [(await client.get(f"/v1/tasks/{tid}/wait?timeout_sec=0&view=compact")).json() for _ in range(50)]
        assert local == hub and all(r["ok"] for r in local)
        assert reg.metrics["transcript_tail_reads"] == 0
        from agent_bridge.paths import result_path
        from agent_bridge.persist import atomic_write_text
        from agent_bridge.reader import digest
        body = "裁决拒绝" + "文"*25996
        atomic_write_text(result_path(tid, root), body)
        task.result_text, task.result_head, task.result_chars = body[-2000:], body[:300], len(body)
        task.status, task.revision = TaskStatus.completed, digest(body)
        reg._done[tid].set()
        reg._set_files_changed(task, [f"run/{i}.dat" for i in range(153)])
        task.change_summary = dict(coverage="scanned", counts={"generated": 153}, attribution="unconfirmed")
        reg.save()
        terminal = await service.wait_task(tid, view="compact")
        pages = [await service.get_result(tid, n, 2000, include_metadata=False, include_files=False)
                 for n in range(0, len(body), 2000)]
        assert "".join(p["result_text"] for p in pages) == body
        return dict(max_local_B=max(map(size, local)), max_hub_B=max(map(size, hub)),
                    terminal_B=size(terminal), event_B=size(event(terminal)),
                    pages_overhead_B=sum(map(size, pages))-len(body.encode()), counters=dict(reg.metrics))


class PilotRegistry(Registry):
    """Exercise the separate pilot with the same dispatch and persistence gates."""

    def _write_state(self, own):
        started = time.perf_counter()
        PilotStore(self.home).save(own, (self._owner_pid, self._owner_create_time))
        self.timings["transaction_ms"].append((time.perf_counter()-started)*1000)

    def _load_state(self):
        return PilotStore(self.home).snapshot()


async def stress(root, index, count, barrier):
    home = root / "state"
    cwd = root / "work"
    cwd.mkdir(exist_ok=True)
    cls = PilotRegistry if root.name.startswith("sqlite") else Registry
    reg = cls.create(home, config=fake())
    for n in range(200 // count):
        task = Task(task_id=f"task_{index}_{n}", session_id=f"sess_{index}_{n // 10}", agent="fake", cwd=str(cwd),
                    message="t"*150, status=TaskStatus.completed, result_text="文"*2000,
                    files_changed=[f"run/saves/world/region/r.{i}.mca" for i in range(153)])
        reg._stamp_owner(task)
        reg.tasks[task.task_id] = task
    reg.save()
    assert await reg.flush_state()
    barrier.wait(timeout=60)
    app = create_app(reg, token="test-token")
    async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app), base_url="http://hub",
                                  headers={"Authorization": "Bearer test-token"}) as client:
        for _ in range(4):
            async def submit():
                body = dict(agent="fake", message="benchmark", cwd=str(cwd))
                return (await client.post("/v1/tasks", json=body)).json()
            rows = await asyncio.gather(*(submit() for _ in range(8 // count)))
            assert all(row["ok"] and row["persisted"] for row in rows)
            await asyncio.gather(*(reg.wait_task(row["task_id"], 30, view="compact") for row in rows))
    assert len(reg.tasks) >= 200 // count
    barrier.wait(timeout=60)
    data = {k: stats(v) for k, v in reg.timings.items() if v}
    await reg.stop()
    return data


def process(root, i, count, barrier):
    data = asyncio.run(stress(root, i, count, barrier))
    (root / f"p{i}.json").write_text(json.dumps(data))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        result = dict(discovery_ms=asyncio.run(discovery(base)), payloads=asyncio.run(measure(base)))
        for backend, count in [("json", 1), ("json", 2), ("sqlite", 1), ("sqlite", 2)]:
            root = base / f"{backend}{count}"
            root.mkdir()
            if backend == "sqlite":
                PilotStore(root / "state")
            sync = mp.Barrier(count)
            workers = [mp.Process(target=process, args=(root, i, count, sync)) for i in range(count)]
            for worker in workers:
                worker.start()
            for worker in workers:
                worker.join(120)
                assert worker.exitcode == 0
            if backend == "sqlite":
                snapshot = PilotStore(root / "state").snapshot()
            else:
                snapshot = json.loads((root / "state" / "state.json").read_text(encoding="utf8"))
            assert len(snapshot["tasks"]) >= 200
            assert len({r["task_id"] for r in snapshot["tasks"]}) == len(snapshot["tasks"])
            result[f"{backend}_instances_{count}"] = [json.loads((root / f"p{i}.json").read_text()) for i in range(count)]
        print(json.dumps(result, indent=2))
