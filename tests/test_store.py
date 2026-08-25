import time

import pytest

from universal_mcp_gateway.store import ConflictError, NotFoundError, TaskStore, ValidationError


@pytest.fixture()
def store(tmp_path):
    instance = TaskStore(tmp_path / "state.db")
    yield instance
    instance.close()


def test_task_claim_and_optimistic_update(store):
    task = store.create_task("Proxy the MCP tool", project="gateway", created_by="agent-a")

    claimed = store.claim_task(task["id"], "agent-a", lease_seconds=60)
    assert claimed["status"] == "in_progress"
    assert claimed["assignee"] == "agent-a"

    updated = store.update_task(task["id"], "agent-a", {"status": "completed"}, expected_version=claimed["version"])
    assert updated["status"] == "completed"
    assert updated["version"] == claimed["version"] + 1

    with pytest.raises(ConflictError):
        store.update_task(task["id"], "agent-a", {"status": "blocked"}, expected_version=claimed["version"])


def test_expired_task_lease_can_be_reclaimed(store):
    task = store.create_task("Recover a lease")
    store.claim_task(task["id"], "agent-a", lease_seconds=0.01)
    time.sleep(0.03)

    reclaimed = store.claim_task(task["id"], "agent-b", lease_seconds=60)
    assert reclaimed["assignee"] == "agent-b"


def test_lock_is_exclusive_until_expiry(store):
    assert store.acquire_lock("src/gateway.py", "agent-a", lease_seconds=60)["owner"] == "agent-a"
    with pytest.raises(ConflictError):
        store.acquire_lock("src/gateway.py", "agent-b", lease_seconds=60)
    assert store.release_lock("src/gateway.py", "agent-b") is False
    assert store.release_lock("src/gateway.py", "agent-a") is True
    assert store.acquire_lock("src/gateway.py", "agent-b", lease_seconds=60)["owner"] == "agent-b"


def test_memory_search_is_project_scoped(store):
    store.put_memory("gateway", "decisions", "Exclusive servers use FIFO queues", "agent-a")
    store.put_memory("other", "notes", "Exclusive servers use another project", "agent-a")

    matches = store.search_memory("FIFO", project="gateway")
    assert len(matches) == 1
    assert matches[0]["namespace"] == "decisions"


def test_store_validates_input_and_missing_records(store):
    with pytest.raises(ValidationError):
        store.create_task(" ")
    with pytest.raises(NotFoundError):
        store.claim_task("missing", "agent-a")
