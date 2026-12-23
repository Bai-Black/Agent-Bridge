import asyncio
import json
import os
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from agent_bridge import hub_client, wake
from agent_bridge.api import BridgeService
from agent_bridge.hub import create_app
from agent_bridge.models import Task, TaskStatus
from agent_bridge.registry import Registry

A, B = "task_0123456789", "task_012345678a"


@pytest.mark.parametrize("legacy", [True, False])
async def test_recycled_pid(bridge_home, legacy):
    bridge_home.mkdir()
    record = dict(pid=os.getpid(), url="http://127.0.0.1:1")
    if legacy:
        record["started_at"] = "2000-01-01T00:00:00+00:00"
    else:
        record["process_created"] = time.time() - 100000
    path = bridge_home / "hub.json"
    path.write_text(json.dumps(record))
    assert await hub_client.diagnose(bridge_home) == (None, "stale_record")
    app = create_app(Registry.create(bridge_home))
    async with app.router.lifespan_context(app):
        assert hub_client.live_record(json.loads(path.read_text()))


@pytest.mark.parametrize("status", ["completed", "cancelled", "failed"])
async def test_event_wakes_without_polling(bridge_home, status):
    registry = Registry.create(bridge_home)
    api = BridgeService(registry)
    for tid in (A, B):
        registry.tasks[tid] = Task(task_id=tid, session_id=tid, agent="fake", cwd=".", message="test",
                                   status=TaskStatus.running)
    service = SimpleNamespace(wait_any=AsyncMock(wraps=api.wait_any))
    waiting = asyncio.create_task(wake.wait_terminal(service, [A, B], 5, status != "completed"))
    await asyncio.sleep(0.02)
    registry.tasks[A].status = TaskStatus(status)
    registry.events.publish(A, "terminal")
    result = await asyncio.wait_for(waiting, 1)
    assert result["remaining"] == [B] and result["events"][0]["status"] == status
    assert result["state"] == "terminal"
    service.wait_any.assert_awaited_once()


async def test_deadline_includes_hung_transport_and_retains_partial():
    async def receive(**kw):
        if len(kw["task_ids"]) == 2:
            return dict(ok=True, events=[dict(task_id=A, status="completed", summary="private")])
        await asyncio.Event().wait()

    service = SimpleNamespace(wait_any=AsyncMock(side_effect=receive))
    result = await asyncio.wait_for(wake.wait_terminal(service, [A, B], 0.05, True), 1)
    assert result["timed_out"] and result["remaining"] == [B]
    assert result["events"] == [dict(task_id=A, status="completed")]
    assert service.wait_any.await_count == 2


async def test_all_success_and_deduplication():
    service = SimpleNamespace(wait_any=AsyncMock(side_effect=[
        dict(ok=True, events=[dict(task_id=t, status="completed")]) for t in [B, A]]))
    result = await wake.wait_terminal(service, [A, A, B], 2, True)
    assert result["remaining"] == [] and len(result["events"]) == 2
    assert service.wait_any.await_args.kwargs["task_ids"] == [A]


async def test_denied_or_unavailable():
    service = SimpleNamespace(wait_any=AsyncMock(return_value=dict(ok=False, error_type="PermissionError")))
    result = await wake.wait_terminal(service, [A], 1)
    assert result["state"] == "owner_unavailable" and result["remaining"] == [A]


@pytest.mark.parametrize("budget", [0, -1, float("inf"), float("nan"), 86401])
async def test_invalid_budget(budget):
    assert not (await wake.wait_terminal(None, [A], budget))["ok"]


def test_background_command_without_path(bridge_home, monkeypatch):
    monkeypatch.setenv("PATH", "")
    bridge_home.mkdir()
    client = hub_client.HubClient("http://127.0.0.1:8765")
    (bridge_home / "hub.json").write_text(json.dumps(dict(url=client.url, pid=123)))
    plan = wake.background_plan(client, [A], 10, True)
    assert os.path.isabs(plan["argv"][0]) and os.path.isfile(plan["argv"][0])
    ag = wake.background_plan(client, [A], 300, False, "antigravity")
    assert ag["suggested_job_options"]["NotificationTimeoutSeconds"] == 330
    assert not wake.background_plan(client, [A], 600, False, "antigravity")["ok"]
    for host in ["dsh", "claude"]:
        assert wake.background_plan(client, [A], 5, False, host)["suggested_job_options"]["run_in_background"]
    assert "--all" in plan["argv"] and "--until" in plan["argv"]
    assert not wake.background_plan(client, ["--help"], 10, False)["ok"]
    assert not wake.background_plan(None, [A], 10, False)["ok"]
    monkeypatch.setenv("AGENT_BRIDGE_PARENT_CONTEXT", "worker")
    assert not wake.background_plan(client, [A], 10, False)["ok"]


def test_expired_launch(capsys):
    with pytest.raises(SystemExit) as exc:
        wake.command([A, "--until", "1"])
    assert exc.value.code == 4
    assert json.loads(capsys.readouterr().out)["remaining"] == [A]


async def test_overflow_does_not_wake_on_running_snapshot():
    service = SimpleNamespace(wait_any=AsyncMock(side_effect=[
        dict(ok=True, resync_required=True, events=[dict(task_id=A, status="running")], remaining=[A]),
        dict(ok=True, events=[dict(task_id=A, status="completed")])]))
    result = await wake.wait_terminal(service, [A], 5)
    assert result["events"] == [dict(task_id=A, status="completed")]


async def test_child_exited_diagnostic(bridge_home, monkeypatch):
    from unittest.mock import Mock

    from agent_bridge import hub_start

    bridge_home.mkdir()
    spawn = Mock()
    spawn.return_value.poll.return_value = 1
    monkeypatch.setattr(hub_start.subprocess, "Popen", spawn)
    assert await hub_start.ensure_hub(bridge_home) == (None, "startup_exited")
