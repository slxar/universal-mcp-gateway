"""Small SQLite-backed shared-work store."""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
import sqlite3
import threading
import time
import uuid
from typing import Iterator


class StoreError(RuntimeError):
    """Base class for shared-work store errors."""


class ValidationError(StoreError, ValueError):
    """Raised when a store input is invalid."""


class NotFoundError(StoreError):
    """Raised when a task or lock does not exist."""


class ConflictError(StoreError):
    """Raised when a lease, lock, or optimistic version conflicts."""


class TaskStore:
    """Persist tasks, leases, locks, and bounded memory records in SQLite."""

    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        if self.path != ":memory:":
            Path(self.path).expanduser().parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._connection = sqlite3.connect(self.path, check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA journal_mode=WAL")
        self._connection.execute("PRAGMA synchronous=NORMAL")
        self._connection.execute("PRAGMA foreign_keys=ON")
        self._connection.execute("PRAGMA busy_timeout=5000")
        self._create_schema()

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    def create_task(
        self,
        title: str,
        *,
        project: str = "default",
        description: str = "",
        created_by: str | None = None,
    ) -> dict[str, object]:
        _text(title, "title", 200)
        _text(project, "project", 100)
        _text(description, "description", 4000, allow_empty=True)
        if created_by is not None:
            _text(created_by, "created_by", 100)
        now = time.time()
        task_id = uuid.uuid4().hex
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO tasks
                    (id, project, title, description, status, assignee, lease_until,
                     version, created_by, created_at, updated_at)
                VALUES (?, ?, ?, ?, 'pending', NULL, NULL, 1, ?, ?, ?)
                """,
                (task_id, project, title.strip(), description, created_by, now, now),
            )
            return self._get_task(task_id)

    def list_tasks(
        self,
        *,
        project: str | None = None,
        status: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[dict[str, object]]:
        if limit < 1 or limit > 1000 or offset < 0:
            raise ValidationError("limit must be 1..1000 and offset must be non-negative")
        query = "SELECT * FROM tasks WHERE 1=1"
        params: list[object] = []
        if project is not None:
            _text(project, "project", 100)
            query += " AND project = ?"
            params.append(project)
        if status is not None:
            _text(status, "status", 30)
            query += " AND status = ?"
            params.append(status)
        query += " ORDER BY created_at ASC LIMIT ? OFFSET ?"
        params.extend((limit, offset))
        with self._lock:
            rows = self._connection.execute(query, params).fetchall()
        return [dict(row) for row in rows]

    def claim_task(self, task_id: str, agent_id: str, *, lease_seconds: float = 300) -> dict[str, object]:
        _text(task_id, "task_id", 100)
        _text(agent_id, "agent_id", 100)
        _lease(lease_seconds)
        now = time.time()
        with self._transaction():
            row = self._connection.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
            if row is None:
                raise NotFoundError(f"task not found: {task_id}")
            if row["status"] == "completed":
                raise ConflictError("completed tasks cannot be claimed")
            if row["lease_until"] is not None and row["lease_until"] > now and row["assignee"] != agent_id:
                raise ConflictError("task is leased by another agent")
            self._connection.execute(
                """
                UPDATE tasks
                SET status = 'in_progress', assignee = ?, lease_until = ?,
                    version = version + 1, updated_at = ?
                WHERE id = ?
                """,
                (agent_id, now + lease_seconds, now, task_id),
            )
            return self._get_task(task_id)

    def update_task(
        self,
        task_id: str,
        agent_id: str,
        changes: dict[str, object],
        *,
        expected_version: int,
    ) -> dict[str, object]:
        _text(task_id, "task_id", 100)
        _text(agent_id, "agent_id", 100)
        if not isinstance(expected_version, int) or expected_version < 1:
            raise ValidationError("expected_version must be a positive integer")
        allowed = {"title", "description", "status"}
        if not changes or any(key not in allowed for key in changes):
            raise ValidationError("changes must contain title, description, or status")
        if "title" in changes:
            _text(changes["title"], "title", 200)
            changes = {**changes, "title": str(changes["title"]).strip()}
        if "description" in changes:
            _text(changes["description"], "description", 4000, allow_empty=True)
        if "status" in changes:
            if changes["status"] not in {"pending", "in_progress", "blocked", "completed"}:
                raise ValidationError("invalid task status")

        now = time.time()
        assignments = [f"{key} = ?" for key in changes]
        values = list(changes.values())
        assignments.extend(("version = version + 1", "updated_at = ?"))
        values.extend((now, task_id, agent_id, expected_version))
        with self._lock, self._connection:
            row = self._connection.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
            if row is None:
                raise NotFoundError(f"task not found: {task_id}")
            if row["version"] != expected_version:
                raise ConflictError("task version has changed")
            if row["assignee"] not in (None, agent_id):
                raise ConflictError("task is assigned to another agent")
            query = f"UPDATE tasks SET {', '.join(assignments)} WHERE id = ? AND assignee = ? AND version = ?"
            cursor = self._connection.execute(query, values)
            if cursor.rowcount != 1:
                raise ConflictError("task update lost a race")
            if changes.get("status") == "completed":
                self._connection.execute("UPDATE tasks SET lease_until = NULL WHERE id = ?", (task_id,))
            return self._get_task(task_id)

    def acquire_lock(self, resource: str, owner: str, *, lease_seconds: float = 300) -> dict[str, object]:
        _text(resource, "resource", 500)
        _text(owner, "owner", 100)
        _lease(lease_seconds)
        now = time.time()
        with self._transaction():
            row = self._connection.execute("SELECT * FROM locks WHERE resource = ?", (resource,)).fetchone()
            if row is not None and row["lease_until"] > now and row["owner"] != owner:
                raise ConflictError("resource is locked by another agent")
            if row is None:
                self._connection.execute(
                    "INSERT INTO locks (resource, owner, lease_until, acquired_at) VALUES (?, ?, ?, ?)",
                    (resource, owner, now + lease_seconds, now),
                )
            else:
                self._connection.execute(
                    "UPDATE locks SET owner = ?, lease_until = ?, acquired_at = ? WHERE resource = ?",
                    (owner, now + lease_seconds, now, resource),
                )
            return dict(self._connection.execute("SELECT * FROM locks WHERE resource = ?", (resource,)).fetchone())

    def release_lock(self, resource: str, owner: str) -> bool:
        _text(resource, "resource", 500)
        _text(owner, "owner", 100)
        with self._lock, self._connection:
            cursor = self._connection.execute("DELETE FROM locks WHERE resource = ? AND owner = ?", (resource, owner))
        return cursor.rowcount == 1

    def put_memory(self, project: str, namespace: str, content: str, created_by: str) -> dict[str, object]:
        _text(project, "project", 100)
        _text(namespace, "namespace", 100)
        _text(content, "content", 12000)
        _text(created_by, "created_by", 100)
        now = time.time()
        record_id = uuid.uuid4().hex
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO memory (id, project, namespace, content, created_by, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (record_id, project, namespace, content, created_by, now),
            )
            row = self._connection.execute("SELECT * FROM memory WHERE id = ?", (record_id,)).fetchone()
        return dict(row)

    def search_memory(
        self,
        query: str,
        *,
        project: str | None = None,
        namespace: str | None = None,
        limit: int = 20,
    ) -> list[dict[str, object]]:
        _text(query, "query", 500)
        if limit < 1 or limit > 100:
            raise ValidationError("limit must be 1..100")
        sql = "SELECT * FROM memory WHERE content LIKE ?"
        params: list[object] = [f"%{query}%"]
        if project is not None:
            _text(project, "project", 100)
            sql += " AND project = ?"
            params.append(project)
        if namespace is not None:
            _text(namespace, "namespace", 100)
            sql += " AND namespace = ?"
            params.append(namespace)
        sql += " ORDER BY created_at DESC LIMIT ?"
        params.append(limit)
        with self._lock:
            rows = self._connection.execute(sql, params).fetchall()
        return [dict(row) for row in rows]

    def _create_schema(self) -> None:
        with self._lock, self._connection:
            self._connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS tasks (
                    id TEXT PRIMARY KEY,
                    project TEXT NOT NULL,
                    title TEXT NOT NULL,
                    description TEXT NOT NULL DEFAULT '',
                    status TEXT NOT NULL CHECK (status IN ('pending', 'in_progress', 'blocked', 'completed')),
                    assignee TEXT,
                    lease_until REAL,
                    version INTEGER NOT NULL,
                    created_by TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_tasks_project_status ON tasks(project, status, created_at);
                CREATE TABLE IF NOT EXISTS locks (
                    resource TEXT PRIMARY KEY,
                    owner TEXT NOT NULL,
                    lease_until REAL NOT NULL,
                    acquired_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS memory (
                    id TEXT PRIMARY KEY,
                    project TEXT NOT NULL,
                    namespace TEXT NOT NULL,
                    content TEXT NOT NULL,
                    created_by TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_memory_scope ON memory(project, namespace, created_at);
                """
            )

    def _get_task(self, task_id: str) -> dict[str, object]:
        row = self._connection.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        if row is None:
            raise NotFoundError(f"task not found: {task_id}")
        return dict(row)

    @contextmanager
    def _transaction(self) -> Iterator[None]:
        with self._lock:
            try:
                self._connection.execute("BEGIN IMMEDIATE")
                yield
            except Exception:
                self._connection.rollback()
                raise
            else:
                self._connection.commit()


def _text(value: object, label: str, maximum: int, *, allow_empty: bool = False) -> None:
    if not isinstance(value, str) or len(value) > maximum or (not allow_empty and not value.strip()):
        qualifier = "non-empty " if not allow_empty else ""
        raise ValidationError(f"{label} must be a {qualifier}string up to {maximum} characters")


def _lease(seconds: float) -> None:
    if not isinstance(seconds, (int, float)) or seconds <= 0 or seconds > 86400:
        raise ValidationError("lease_seconds must be between 0 and 86400")


__all__ = [
    "ConflictError",
    "NotFoundError",
    "StoreError",
    "TaskStore",
    "ValidationError",
]
