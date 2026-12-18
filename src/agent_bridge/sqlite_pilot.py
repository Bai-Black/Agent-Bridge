"""Isolated SQLite pilot. It never opens a production bridge home for writing."""
from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any

from agent_bridge.models import Session, Task
from agent_bridge.persist import atomic_write_json, read_json_strict
from agent_bridge.processes import owner_alive
from agent_bridge.secrets import redact

KEYS = {"sessions": "session_id", "tasks": "task_id", "requests": "request_id"}


class PilotStore:
    def __init__(self, root: Path):
        if (root / "state.json").exists():
            raise ValueError("use a separate empty pilot directory")
        root.mkdir(parents=True, exist_ok=True)
        self.path = root / "pilot.sqlite3"
        with closing(self.connect()) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("""CREATE TABLE IF NOT EXISTS records (
                kind TEXT NOT NULL, id TEXT NOT NULL, pid INTEGER, born REAL,
                revision BLOB NOT NULL, body TEXT NOT NULL, PRIMARY KEY(kind,id))""")
            db.execute("CREATE INDEX IF NOT EXISTS by_owner ON records(pid,born)")

    def connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self.path, timeout=5)

    def save(self, own: dict[str, list[dict]], owner: tuple[int, float] | None) -> None:
        # Encode outside the transaction. An unchanged row does not enter the WAL.
        rows = {}
        for kind, key in KEYS.items():
            for raw in redact(own.get(kind, [])):
                identity = (kind, raw[key])
                if identity in rows:
                    raise ValueError("duplicate row")
                stamp = (raw.get("owner_pid"), raw.get("owner_create_time"))
                if owner and owner != stamp:
                    raise ValueError("wrong owner stamp")
                body = json.dumps(raw, ensure_ascii=False, separators=(",", ":"))
                rows[identity] = (*stamp, hashlib.sha256(body.encode()).digest(), body)
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            existing = {(kind, key): (pid, born, revision) for kind, key, pid, born, revision in
                        db.execute("SELECT kind,id,pid,born,revision FROM records")}
            if owner is None and existing:
                raise ValueError("import requires an empty database")
            for identity, (pid, born, revision) in existing.items():
                if (pid, born) == owner and identity not in rows:
                    db.execute("DELETE FROM records WHERE kind=? AND id=?", identity)
                if identity in rows:
                    if owner != (pid, born) and owner_alive(pid, born):
                        raise ValueError("live ownership conflict")
                    if revision == rows[identity][2]:
                        del rows[identity]
            db.executemany("INSERT OR REPLACE INTO records VALUES (?,?,?,?,?,?)",
                           [(*key, *value) for key, value in rows.items()])

    def snapshot(self) -> dict[str, list[dict]]:
        data: dict[str, list[dict]] = {k: [] for k in KEYS}
        with closing(self.connect()) as db:
            for kind, revision, raw in db.execute("SELECT kind,revision,body FROM records ORDER BY rowid"):
                if hashlib.sha256(raw.encode()).digest() != revision:
                    raise ValueError("corrupt record")
                data[kind].append(json.loads(raw))
        return data

    def import_copy(self, source: Path) -> dict[str, int]:
        data: dict[str, Any] = read_json_strict(source, None)
        if not data or not isinstance(data, dict) or not isinstance(data.get("tasks"), list):
            raise ValueError("invalid state copy")
        for row in data.get("sessions", []):
            Session.model_validate(row)
        for row in data["tasks"]:
            Task.model_validate(row)
        ids = {row["task_id"] for row in data["tasks"]}
        if any(r["task_id"] not in ids for r in data.get("requests", [])):
            raise ValueError("dangling request")
        self.save(data, None)
        restored = self.snapshot()
        if restored != {k: redact(data.get(k, [])) for k in KEYS}:
            raise ValueError("import verification failed")
        return {k: len(v) for k, v in restored.items()}

    def export_copy(self, path: Path) -> None:
        if path.exists() or path.name == "state.json":
            raise ValueError("export to a fresh offline file")
        atomic_write_json(path, self.snapshot())
