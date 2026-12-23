from unittest.mock import AsyncMock, Mock

import pytest

from agent_bridge import hub_start


@pytest.mark.parametrize("key,value", [
    ("AGENT_BRIDGE_BACKEND", "local"),
    ("AGENT_BRIDGE_HUB", "off"),
    ("AGENT_BRIDGE_PARENT_CONTEXT", "worker"),
    ("AGENT_BRIDGE_HUB_TOKEN", "abw_example"),
])
async def test_no_autostart(bridge_home, monkeypatch, key, value):
    monkeypatch.setenv(key, value)
    assert await hub_start.ensure_hub(bridge_home) == (None, "disabled")


async def test_start_once(bridge_home, monkeypatch):
    bridge_home.mkdir()
    missing = None, "not_started"
    ready = Mock(), "connected"
    monkeypatch.setattr(hub_start, "diagnose", AsyncMock(side_effect=[missing, missing, ready, ready]))
    spawn = Mock()
    spawn.return_value.poll.return_value = None
    monkeypatch.setattr(hub_start.subprocess, "Popen", spawn)
    for _ in range(2):
        assert await hub_start.ensure_hub(bridge_home) == ready
    spawn.assert_called_once()


async def test_remote_requires_manual_start(bridge_home):
    bridge_home.mkdir()
    (bridge_home / "agents.toml").write_text("[hub.remote]\nenabled=true\n")
    assert await hub_start.ensure_hub(bridge_home) == (None, "manual_remote_start_required")


async def test_concurrent_lock_initialization(bridge_home, monkeypatch):
    bridge_home.mkdir()
    ready = Mock(), "connected"
    monkeypatch.setattr(hub_start, "diagnose", AsyncMock(side_effect=[(None, "not_started"), ready]))
    monkeypatch.setattr(hub_start, "file_lock", Mock(side_effect=PermissionError()))
    spawn = Mock()
    monkeypatch.setattr(hub_start.subprocess, "Popen", spawn)
    assert await hub_start.ensure_hub(bridge_home) == ready
    spawn.assert_not_called()
