"""Instance-local, filter-bound task event cursors."""
from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import math
import uuid
from collections import deque
from typing import TYPE_CHECKING, Any

from agent_bridge.models import TERMINAL_STATUSES
from agent_bridge.reader import View, validate_view

if TYPE_CHECKING:
    from agent_bridge.registry import Registry

KINDS = {"terminal", "warning", "checkpoint"}


class TaskEvents:
    def __init__(self) -> None:
        self.instance = uuid.uuid4().hex
        self.seq = 0
        self.history: deque[tuple[int, str, str]] = deque(maxlen=1024)
        self.signal = asyncio.Event()

    def publish(self, task_id: str, kind: str) -> None:
        if kind not in KINDS:
            raise ValueError("unsupported event")
        self.seq += 1
        self.history.append((self.seq, task_id, kind))
        self.signal.set()
        self.signal = asyncio.Event()

    async def wait(self, registry: Registry, task_ids: list[str], after_seq: str | None,
                   events: list[str] | None, timeout_sec: float, view: View) -> dict[str, Any]:
        validate_view(view)
        if (not isinstance(task_ids, list) or not 1 <= len(task_ids) <= 100
                or not all(isinstance(t, str) and t in registry.tasks for t in task_ids)):
            raise PermissionError("missing or unowned tasks")
        if not math.isfinite(timeout_sec) or timeout_sec < 0:
            raise ValueError("invalid timeout")
        ids = sorted(set(task_ids))
        kinds = sorted(KINDS if events is None else set(events))
        if not kinds or not set(kinds) <= KINDS:
            raise ValueError("unsupported event filter")
        scope = hashlib.sha256(json.dumps([ids, kinds]).encode()).hexdigest()[:24]
        prefix = f"{self.instance}.{scope}."
        first = after_seq is None
        try:
            offset = self.seq if first else int(str(after_seq).removeprefix(prefix))
        except ValueError:
            offset = -1
        resync = not first and after_seq != prefix + str(offset)
        deadline = asyncio.get_running_loop().time() + timeout_sec
        while True:
            if any(t not in registry.tasks for t in ids):
                raise PermissionError("missing or unowned tasks")
            resync |= offset < self.seq - len(self.history) or offset > self.seq
            finished = {t for t in ids if registry.tasks[t].status in TERMINAL_STATUSES and t not in registry._bg}
            changes = [(n, t, k) for n, t, k in self.history if n > offset and t in ids and k in kinds]
            if first and "terminal" in kinds:
                changes = [(self.seq, t, "terminal") for t in ids if t in finished]
            if resync:
                changes = [(self.seq, t, "snapshot") for t in ids]
            remaining = deadline - asyncio.get_running_loop().time()
            if changes or remaining <= 0:
                break
            first = False
            # No await between inspection and capturing the current signal.
            signal = self.signal
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(signal.wait(), timeout=remaining)
        cursor = prefix + str(self.seq)
        rows = []
        for n, t, kind in changes:
            snapshot = await registry.check_task(t, view=view)
            rows.append(dict(event_id=n, event=kind, **snapshot))
        return dict(changed=bool(rows), resync_required=resync, after_seq=cursor, events=rows,
                    remaining=[t for t in ids if t not in finished])
