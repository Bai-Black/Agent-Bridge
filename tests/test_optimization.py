import hashlib
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from agent_bridge import cli
from agent_bridge.server import mcp


def mock_hub(monkeypatch, status, *pages):
    client = SimpleNamespace(call=AsyncMock(return_value=dict(ok=True, task_id="task_123")),
                             wait_task=AsyncMock(return_value=dict(ok=True, status=status)),
                             get_result=AsyncMock(side_effect=list(pages)))
    monkeypatch.setattr("agent_bridge.hub_client.discover", AsyncMock(return_value=client))
    return client


@pytest.mark.parametrize(("status", "code"), [("failed", 2), ("cancelled", 3), ("running", 4), ("completed", 5)])
def test_strict_exit(monkeypatch, status, code, capsys, tmp_path):
    dest = tmp_path / "existing"
    dest.write_text("original")
    client = mock_hub(monkeypatch, status, dict(ok=True, status=status, result_complete=False))
    with pytest.raises(SystemExit) as exc:
        cli.main(["ask", "fake", "hi", "--timeout", "0", "--strict-exit", "--output", str(dest)])
    assert exc.value.code == code
    assert dest.read_text() == "original"
    assert "task_123" in capsys.readouterr().err
    if code == 4:
        client.get_result.assert_not_called()
        assert client.wait_task.await_count == 1


@pytest.mark.parametrize("defect", ["none", "cursor", "revision", "missing"])
def test_long_export(monkeypatch, tmp_path, defect, capsys):
    dest = tmp_path / "output"
    body = "文" * 60000 + "😀"
    base = dict(ok=True, status="completed", result_complete=True, result_total_chars=len(body),
                revision=hashlib.sha256(body.encode()).hexdigest())
    first = dict(base, result_text=body[:-1], next_cursor=0 if defect == "cursor" else 60000, has_more=True)
    second = dict(base, result_text=body[-1], has_more=False, result_offset=60000)
    if defect == "revision":
        second["revision"] = "updated"
    if defect == "missing":
        second["result_complete"] = False
    mock_hub(monkeypatch, "completed", first, second)
    args = ["ask", "fake", "hi", "--json", "--strict-exit", "--output", str(dest)]
    if defect == "none":
        cli.main(args)
        assert dest.read_bytes() == body.encode()
        assert json.loads(capsys.readouterr().out)["result_text"] == body
    else:
        with pytest.raises(SystemExit) as exc:
            cli.main(args)
        assert exc.value.code == 5
        assert not dest.exists()


def test_callback_schema():
    params = mcp._tool_manager._tools["dispatch_task"].parameters["properties"]
    assert "callback_secret_name" in params and "callback_secret" not in params


def test_doctor(monkeypatch, capsys):
    monkeypatch.setenv("AGENT_BRIDGE_HUB", "off")
    monkeypatch.setenv("AGENT_BRIDGE_HUB_TOKEN", "do-not-display")
    with pytest.raises(SystemExit):
        cli.main(["doctor", "--backend", "require-hub"])
    text = capsys.readouterr().out
    assert "do-not-display" not in text
    assert json.loads(text)["discovery"] == "disabled"


async def test_context_budget_and_resync(bridge_home, tmp_path, monkeypatch):
    import asyncio

    from agent_bridge.adapters.fake import FakeAdapter
    from agent_bridge.api import BridgeService
    from agent_bridge.models import TurnResult
    from agent_bridge.observe import event
    from agent_bridge.registry import Registry

    reg = Registry.create(bridge_home)
    service = BridgeService(reg)
    await reg.start()
    release = asyncio.Event()
    entered = asyncio.Event()
    body = "裁决" + "文" * 25997 + "😀"
    work = tmp_path / "project"
    work.mkdir()

    async def synthetic(adapter, session, task):
        entered.set()
        await release.wait()
        return TurnResult(text=body, files_changed=[f"run/{n}" for n in range(250)] + ["../external"])

    def no_tail(*args):
        raise AssertionError("unexpected tail read")

    def size(data):
        return len(json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode())

    monkeypatch.setattr(FakeAdapter, "run_turn", synthetic)
    monkeypatch.setattr("agent_bridge.registry.read_events_tail", no_tail)
    try:
        tid = (await reg.dispatch_task("fake", "work", str(work)))["task_id"]
        await asyncio.wait_for(entered.wait(), 5)
        for _ in range(50):
            row = await service.wait_task(tid, 0, view="compact")
            assert row["ok"] and row["timed_out"] and size(row) <= 200
        start = await service.wait_any([tid], timeout_sec=0)
        assert not start["changed"]
        pending = asyncio.create_task(service.wait_any([tid], start["after_seq"], timeout_sec=5))
        await asyncio.sleep(0)
        release.set()
        result = await pending
        row = result["events"][0]
        assert row["summary"].startswith("裁决") and row["result_complete"] and row["persisted"]
        assert size(row) <= 1024 and size(event(row)) <= 300
        assert row["changes"]["counts"]["generated"] == 250 and row["changes"]["outside"] == 1
        changes = await service.get_changes(tid, cursor=200, category="generated", source="worker_reported")
        assert changes["total"] == 250 and len(changes["rows"]) == 50
        assert not (await service.wait_any([tid], result["after_seq"], timeout_sec=0))["changed"]
        for _ in range(1025):
            reg.events.publish(tid, "checkpoint")
        assert (await service.wait_any([tid], result["after_seq"], timeout_sec=0))["resync_required"]
        assert (await service.wait_any([tid], "old", timeout_sec=0))["resync_required"]
        pages = [await service.get_result(tid, n, 2000, include_metadata=False, include_files=False)
                 for n in range(0, 26000, 2000)]
        assert "".join(page["result_text"] for page in pages) == body
        assert sum(map(size, pages)) - len(body.encode()) <= 6500
    finally:
        release.set()
        await reg.stop()



def sample_report():
    issue = dict(path="src/app.py", location="L9", evidence="missing branch", impact="hang", suggestion="fix")
    return dict(scope="base..head", decision="changes_requested", checked=["build"], unchecked=[],
                findings=[dict(issue, id="a", severity="P0"), dict(issue, id="b", severity="P1")])


@pytest.mark.parametrize("defect", ["duplicate", "scope", "decision", "missing", "unknown", "warning"])
def test_invalid_review_is_never_passed(tmp_path, defect):
    from agent_bridge.review import store

    report = sample_report()
    if defect == "duplicate":
        report["findings"][1]["id"] = "a"
    elif defect == "scope":
        report["scope"] = "other"
    elif defect == "decision":
        report["decision"] = "pass"
    elif defect == "missing":
        del report["checked"]
    elif defect == "unknown":
        report["findings"][1]["severity"] = "critical"
    else:
        report.update(decision="pass", findings=[])
    result = store(tmp_path, "task_f", json.dumps(report), "base..head", ["warning"] if defect == "warning" else [])
    assert result["decision"] == "schema_invalid" and result["complete"] is False
    assert result["p0"] is None and result["p1"] is None


async def test_review_reference_integrity(bridge_home, tmp_path, monkeypatch):
    from agent_bridge.adapters.fake import FakeAdapter
    from agent_bridge.api import BridgeService
    from agent_bridge.models import TurnResult
    from agent_bridge.paths import result_path
    from agent_bridge.registry import Registry

    reg = Registry.create(bridge_home)
    service = BridgeService(reg)
    await reg.start()
    try:
        first = await service.invoke("fake", "original", str(tmp_path))
        tid = first["task_id"]
        ref = dict(uri=f"artifact://{tid}/result", version=1, chars=first["result_total_chars"],
                   sha256=first["revision"])

        async def worker(adapter, session, task):
            assert "original" in task.message and "review/v1" in task.message
            return TurnResult(text=json.dumps(sample_report()))

        monkeypatch.setattr(FakeAdapter, "run_turn", worker)
        args = dict(agent="fake", message="inspect", cwd=str(tmp_path), result_schema="review/v1",
                    review_scope="base..head", context_refs=[ref], response_view="compact")
        row = await service.invoke(**args)
        assert row["review"]["p0"] == row["review"]["p1"] == 1
        assert row["review"]["verification"] == "pending" and "result_text" not in row
        report = await service.get_review(row["task_id"], severity="P1", markdown=True)
        assert report["total"] == 1 and "P1 b" in report["markdown"]
        reg.tasks[tid].caller_session_id = "other"
        with pytest.raises(PermissionError):
            from agent_bridge.review import context
            context(reg.home, reg.tasks, [ref], "caller")
        result_path(tid, reg.home).write_text("changed")
        assert not (await service.dispatch_task(**args))["ok"]
        result_path(row["task_id"], reg.home).unlink()
        assert not (await service.get_review(row["task_id"]))["ok"]
    finally:
        await reg.stop()


async def test_fast_listing_and_account_switch(bridge_home, monkeypatch):
    from agent_bridge.api import BridgeService
    from agent_bridge.quota import QuotaCache, QuotaProvider, QuotaStatus, fetch_quota
    from agent_bridge.registry import Registry

    reg = Registry.create(bridge_home)
    probe = AsyncMock(side_effect=AssertionError("deep probe"))
    monkeypatch.setattr("agent_bridge.registry.probe_agent", probe)
    service = BridgeService(reg)
    row = (await service.list_agents(probe="fast", agent="fake"))["agents"][0]
    assert not row["verified"] and row["quota"]["status"] == "unknown"
    probe.assert_not_called()
    cache = QuotaCache(300)

    async def provider(cfg, env):
        return QuotaStatus(status="ok" if env["profile"] == "A" else "exhausted")

    async def query(profile, mode):
        return await fetch_quota(reg.config.get("fake"), {"profile": profile}, cache=cache,
                                 timeout_sec=1, providers={"fake": QuotaProvider("fake", provider)}, mode=mode)
    assert (await query("A", "auto"))["status"] == "ok"
    assert (await query("A", "cached"))["cached"]
    assert (await query("B", "cached"))["status"] == "unknown"
    assert (await query("B", "refresh"))["status"] == "exhausted"
    assert (await service.invalidate_quota("fake"))["ok"]



def test_sqlite_copy_and_rollback(tmp_path):
    from agent_bridge.models import Task
    from agent_bridge.persist import atomic_write_json
    from agent_bridge.sqlite_pilot import PilotStore

    store = PilotStore(tmp_path / "isolation")
    task = Task(task_id="task_one", session_id="s", agent="fake", cwd=".", message="msg",
                callback_url="http://localhost", callback_delivery={"status": "pending"})
    state = dict(tasks=[task.model_dump(mode="json")], requests=[dict(request_id="abc", task_id="task_one")],
                 sessions=[])
    source = tmp_path / "copy.json"
    atomic_write_json(source, state)
    assert store.import_copy(source) == {"tasks": 1, "requests": 1, "sessions": 0}
    with pytest.raises(ValueError):
        store.import_copy(source)
    assert store.snapshot() == state
    destination = tmp_path / "offline.json"
    store.export_copy(destination)
    assert json.loads(destination.read_text()) == state
    with pytest.raises(ValueError):
        store.export_copy(tmp_path / "state.json")
    task.owner_pid, task.owner_create_time = 123, 123.0
    store.save({"tasks": [task.model_dump(mode="json")]}, (123, 123.0))
    store.save({}, (124, 100.0))
    assert len(store.snapshot()["tasks"]) == 1
    store.save({}, (123, 123.0))
    assert not store.snapshot()["tasks"]



async def test_cancel_during_first_flush_does_not_start(bridge_home, tmp_path, monkeypatch):
    import asyncio

    from agent_bridge.adapters.fake import FakeAdapter
    from agent_bridge.registry import Registry

    reg = Registry.create(bridge_home)
    await reg.start()
    gate = asyncio.Event()
    original = reg.flush_state
    waiting = asyncio.Event()

    async def hold():
        waiting.set()
        await gate.wait()
        return await original()

    turn = AsyncMock()
    monkeypatch.setattr(FakeAdapter, "run_turn", turn)
    monkeypatch.setattr(reg, "flush_state", hold)
    try:
        submit = asyncio.create_task(reg.dispatch_task("fake", "work", str(tmp_path)))
        await asyncio.wait_for(waiting.wait(), 2)
        task = next(iter(reg.tasks.values()))
        cancel = asyncio.create_task(reg.cancel_task(task.task_id))
        await asyncio.wait_for(reg._done[task.task_id].wait(), 2)
        gate.set()
        await asyncio.gather(cancel, submit)
        assert task.status == "cancelled"
        turn.assert_not_called()
    finally:
        gate.set()
        await reg.stop()


async def test_observer_read_retry_and_no_dispatch(monkeypatch):
    from agent_bridge.observe import observe

    client = SimpleNamespace(open_pool=AsyncMock(), aclose=AsyncMock(),
                             wait_any=AsyncMock(side_effect=[dict(ok=False, error_type="ConnectError"),
                                                            dict(ok=True, changed=True, events=[])]))
    discover = AsyncMock(return_value=client)
    monkeypatch.setattr("agent_bridge.observe.discover", discover)
    assert (await observe(["task_one"], 5))["changed"]
    assert discover.await_count == 2 and client.aclose.await_count == 2


async def test_three_simultaneous_completions_and_cancel_observer(bridge_home):
    import asyncio

    from agent_bridge.api import BridgeService
    from agent_bridge.models import Task, TaskStatus
    from agent_bridge.registry import Registry

    reg = Registry.create(bridge_home)
    api = BridgeService(reg)
    ids = ["task_1", "task_2", "task_3"]
    for tid in ids:
        reg.tasks[tid] = Task(task_id=tid, session_id=tid, agent="fake", cwd=".", message="x",
                              status=TaskStatus.running)
        reg._done[tid] = asyncio.Event()
    first = asyncio.create_task(api.wait_any(ids))
    await asyncio.sleep(0)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    assert all(t.status == "running" for t in reg.tasks.values())
    waiting = asyncio.create_task(api.wait_any(ids))
    await asyncio.sleep(0)
    for tid in ids:
        reg.tasks[tid].status = TaskStatus.completed
        reg._done[tid].set()
        reg.events.publish(tid, "terminal")
    result = await asyncio.wait_for(waiting, 1)
    assert not result["remaining"] and [r["task_id"] for r in result["events"]] == ids
    assert (await api.wait_any(ids[:1], result["after_seq"], timeout_sec=0))["resync_required"]


async def test_account_generation_rejects_late_old_read():
    import asyncio

    from agent_bridge.config import AgentConfig
    from agent_bridge.quota import QuotaCache, QuotaProvider, QuotaStatus, fetch_quota

    cache = QuotaCache(60)
    cfg = AgentConfig(name="fake", protocol="fake", command=["fake"])
    started, release = asyncio.Event(), asyncio.Event()

    async def slow(cfg, env):
        if env["profile"] == "A":
            started.set()
            await release.wait()
            return QuotaStatus(status="ok")
        return QuotaStatus(status="exhausted")

    async def query(profile):
        return await fetch_quota(cfg, {"profile": profile}, cache=cache,
                                 providers={"fake": QuotaProvider(None, slow)}, timeout_sec=2)

    old = asyncio.create_task(query("A"))
    await asyncio.wait_for(started.wait(), 1)
    assert (await query("B"))["status"] == "exhausted"
    release.set()
    assert (await old)["status"] == "unknown"
    assert (await query("B"))["status"] == "exhausted"
    assert (await query("A"))["status"] == "ok"
    await cache.close()


def test_index_invalidated_before_redaction(tmp_path):
    from agent_bridge import secrets
    from agent_bridge.models import Task
    from agent_bridge.paths import result_path
    from agent_bridge.persist import atomic_write_text
    from agent_bridge.reader import TaskReader

    task = Task(task_id="task_one", session_id="s", cwd=".", agent="fake", message="x")
    body = "😄" * 4094 + "synthetic_private_value" + "余" * 20000
    atomic_write_text(result_path(task.task_id, tmp_path), body)
    reader = TaskReader(tmp_path)
    reader.page(task, 0, 100, None)
    assert reader.page(task, 8192, 200, 32)["result_text"] == "余" * 10
    secrets.remember("synthetic_private_value")
    page = reader.page(task, 4094, 10, None)
    assert page["result_text"] == "[REDACTED]"



def test_usage_scopes_do_not_double_count():
    from agent_bridge.models import Task, TaskStatus
    from agent_bridge.reader import usage_summary
    base = Task(task_id="task_a", session_id="sess", cwd=".", agent="fake", message="x",
                status=TaskStatus.completed)

    def sample(epoch, **fields):
        return base.model_copy(update={"context_epoch": epoch, "usage": fields})

    result = usage_summary([sample(0, scope="turn", tokens=10), sample(0, scope="conversation", tokens=25),
                            sample(0, scope="conversation", tokens=31), sample(1, scope="turn", tokens=4), sample(1)])
    assert result["measured"] == {"tokens": 35}
    assert result["unknown_turns"] == 1 and usage_summary([sample(1)])["measured"] is None
