from __future__ import annotations

import ipaddress
import json
import os
from contextlib import suppress
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx2
import psutil

from agent_bridge.api import _error, wait_for_result
from agent_bridge.paths import bridge_home
from agent_bridge.processes import process_create_time
from agent_bridge.secrets import get, hub_key, remember

# tool: (HTTP method, path, path argument)
ROUTES = {
    'create_ui_login': ('POST', '/v1/ui/login-code', None),
    'list_approvals': ('GET', '/v1/approvals', None),
    'approve_approval': ('POST', '/v1/approvals/{approval_id}/approve', 'approval_id'),
    'deny_approval': ('POST', '/v1/approvals/{approval_id}/deny', 'approval_id'),
    'set_remote_public_url': ('PUT', '/v1/remote/public-url', None),
    'get_remote_status': ('GET', '/v1/remote', None),
    'invalidate_quota': ('POST', '/v1/quota/invalidate', None),
    'list_agents': ('GET', '/v1/agents', None),
    'set_preferences': ('PUT', '/v1/preferences', None),
    'dispatch_task': ('POST', '/v1/tasks', None),
    'lookup_request': ('GET', '/v1/requests/{request_id}', 'request_id'),
    'check_task': ('GET', '/v1/tasks/{task_id}', 'task_id'),
    'wait_any': ('POST', '/v1/wait-any', None),
    'wait_task': ('GET', '/v1/tasks/{task_id}/wait', 'task_id'),
    'get_changes': ('GET', '/v1/tasks/{task_id}/changes', 'task_id'),
    'get_review': ('GET', '/v1/tasks/{task_id}/review', 'task_id'),
    'get_result': ('GET', '/v1/tasks/{task_id}/result', 'task_id'),
    'cancel_task': ('POST', '/v1/tasks/{task_id}/cancel', 'task_id'),
    'list_sessions': ('GET', '/v1/sessions', None),
    'get_transcript': ('GET', '/v1/sessions/{session_id}/transcript', 'session_id'),
    'end_session': ('DELETE', '/v1/sessions/{session_id}', 'session_id'),
    'invoke': ('POST', '/v1/agents/{agent}/invoke', 'agent'),
}


class HubClient:
    def __init__(self, url: str, token: str = '') -> None:
        self.url = url.rstrip('/')
        self.token = remember(token)
        self.host_manual_mode = False
        self.protocol = 2
        self._pool: httpx2.AsyncClient | None = None

    async def open_pool(self) -> None:
        if self._pool is None:
            self._pool = httpx2.AsyncClient(trust_env=False, timeout=None)

    async def aclose(self) -> None:
        if self._pool is not None:
            await self._pool.aclose()
            self._pool = None

    async def call(self, tool: str, **kwargs: Any) -> dict[str, Any]:
        try:
            if self.host_manual_mode and tool in {'dispatch_task', 'invoke'} and not kwargs.get('user_requested'):
                raise RuntimeError('coordinator mode is manual: retry with user_requested=true only when the user explicitly requested a worker')
            return await self._call(tool, **kwargs)
        except Exception as exc:
            return _error(exc)

    async def _call(self, tool: str, **kwargs: Any) -> dict[str, Any]:
        if 'callback_secret' in kwargs:
            raise ValueError('raw callback_secret is not accepted; use callback_secret_name from the keyring')
        if tool == 'invoke':
            timeout = kwargs.pop('timeout_sec', None)
            if timeout is not None and timeout < 0:
                raise ValueError('timeout_sec must be non-negative')
            dispatched = await self.call('dispatch_task', **kwargs)
            if not dispatched['ok']:
                return dispatched
            return await wait_for_result(self, dispatched['task_id'], timeout, view=kwargs.get('response_view', 'standard'))
        if self.protocol < 2:
            if tool == "dispatch_task":
                for field, default in (("callback_view", None), ("require_resume", False), ("result_schema", None),
                                       ("context_refs", None), ("review_scope", "")):
                    if kwargs.pop(field, default) != default:
                        raise ValueError(f"Hub upgrade required for {field}")
                kwargs.pop("response_view", None)
            if tool == "list_agents" and (kwargs.pop("probe", "full") != "full"
                                          or kwargs.get("quota") or kwargs.get("agent")):
                raise ValueError("Hub upgrade required for scoped probes")
            if tool in {"check_task", "wait_task", "get_result", "list_sessions"}:
                kwargs.pop("view", None)
                for field, default in (("include_metadata", True), ("include_files", None), ("max_bytes", None)):
                    if kwargs.pop(field, default) != default:
                        raise ValueError(f"Hub upgrade required for {field}")
        method, path, key = ROUTES[tool]
        if method == 'GET':
            kwargs = {k: v for k, v in kwargs.items() if v is not None}
        if key:
            path = path.format(**{key: kwargs.pop(key)})
        headers = {'Authorization': f'Bearer {self.token}'}
        pool = self._pool
        client = pool or httpx2.AsyncClient(trust_env=False, timeout=None)
        try:
            options: dict[str, Any] = {'params': kwargs} if method == 'GET' else {'json': kwargs}
            try:
                response = await client.request(method, self.url + path, headers=headers, **options)
            except (httpx2.ConnectError, httpx2.RemoteProtocolError):
                if method != "GET" or tool not in {"get_result", "check_task", "get_changes", "lookup_request"}:
                    raise
                response = await client.request(method, self.url + path, headers=headers, **options)
            result: dict[str, Any] = response.json()
        finally:
            if pool is None:
                await client.aclose()
        if tool == 'list_agents':
            result.update(backend='hub', hub_url=self.url)
        if self.host_manual_mode and 'coordinator' in result:
            result['coordinator']['hub_mode'] = result['coordinator']['mode']
            result['coordinator']['mode'] = 'manual'
        return result

    def __getattr__(self, name: str) -> Any:
        async def forward(**kwargs: Any) -> dict[str, Any]:
            return await self.call(name, **kwargs)
        if name not in ROUTES:
            raise AttributeError(name)
        return forward


def live_record(info: dict[str, Any]) -> bool:
    """Check identity before sending credentials, including pre-upgrade records."""
    pid = int(info['pid'])
    if pid <= 0 or not psutil.pid_exists(pid):
        return False
    created = process_create_time(pid)
    if info.get("started_at"):
        started = datetime.fromisoformat(info["started_at"]).timestamp()
        if started + 1 < psutil.boot_time() or (created is not None and created > started + 1):
            return False
    expected = info.get("process_created")
    # If access is denied, retain a possible live owner. The Hub lock is authoritative.
    return expected is None or created is None or abs(float(expected) - created) < 0.01


def backend_mode() -> str:
    mode = os.environ.get("AGENT_BRIDGE_BACKEND", "auto").lower()
    if mode not in {"auto", "local", "require-hub"}:
        raise ValueError("AGENT_BRIDGE_BACKEND must be auto, local or require-hub")
    return mode


async def discover(home: Path | None = None) -> HubClient | None:
    client, _ = await diagnose(home)
    return client


async def diagnose(home: Path | None = None) -> tuple[HubClient | None, str]:
    if os.environ.get('AGENT_BRIDGE_HUB', '').lower() == 'off':
        return None, "disabled"
    url = os.environ.get('AGENT_BRIDGE_HUB_URL')
    token = os.environ.get('AGENT_BRIDGE_HUB_TOKEN', '')
    try:
        if not url:
            info = json.loads(((home or bridge_home()) / 'hub.json').read_text())
            if not live_record(info):
                return None, "stale_record"
            url = info['url']
        parsed = urlsplit(str(url))
        loopback = parsed.hostname == 'localhost'
        with suppress(ValueError):
            loopback = loopback or ipaddress.ip_address(parsed.hostname or '').is_loopback
        if (not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment
                or parsed.scheme not in {'http', 'https'} or (parsed.scheme == 'http' and not loopback)):
            return None, "invalid_url"
        _ = parsed.port
        token = token or get(hub_key(home or bridge_home())) or ''
        async with httpx2.AsyncClient(trust_env=False, timeout=2) as client:
            response = await client.get(str(url).rstrip('/') + '/v1/health', headers={'Authorization': f'Bearer {token}'})
            if response.status_code in {401, 403}:
                return None, "auth_failed"
            if response.status_code != 200 or not response.json().get('ok'):
                return None, "unhealthy"
        hub = HubClient(str(url), token)
        hub.protocol = int(response.headers.get("X-Agent-Bridge-Protocol", "1"))
        return hub, "connected"
    except FileNotFoundError:
        return None, "not_started"
    except httpx2.TimeoutException:
        return None, "timeout"
    except (httpx2.HTTPError, OSError):
        return None, "unreachable"
    except (TypeError, ValueError, KeyError, AttributeError, OverflowError):
        return None, "invalid_record"
