import hashlib

import pytest
from fastapi.testclient import TestClient

import coordinator.main as coordinator
import storage_node.main as storage_node


coordinator_client = TestClient(coordinator.app)
storage_node_client = TestClient(storage_node.app)


@pytest.fixture(autouse=True)
def isolate_metadata_file(tmp_path, monkeypatch):
    monkeypatch.setattr(coordinator, "METADATA_FILE", tmp_path / "metadata.json")
    coordinator.metadata.clear()
    yield
    coordinator.metadata.clear()


def test_coordinator_health() -> None:
    response = coordinator_client.get("/health")

    assert response.status_code == 200
    assert response.json()["status"] == "ok"


def test_coordinator_has_three_nodes() -> None:
    response = coordinator_client.get("/nodes")

    assert response.status_code == 200
    assert len(response.json()) == 3


def test_storage_node_health() -> None:
    response = storage_node_client.get("/health")

    assert response.status_code == 200
    assert response.json()["status"] == "ok"


def test_storage_node_stores_file(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(storage_node, "STORAGE_DIR", tmp_path)

    response = storage_node_client.post(
        "/store/test-file-id",
        files={"file": ("sample.txt", b"hello storage node")},
    )

    assert response.status_code == 200
    assert response.json()["status"] == "stored"
    assert (tmp_path / "test-file-id").read_bytes() == b"hello storage node"


def test_coordinator_metadata_returns_dictionary() -> None:
    response = coordinator_client.get("/metadata")

    assert response.status_code == 200
    assert isinstance(response.json(), dict)


def test_coordinator_upload_replicates_and_records_metadata(monkeypatch) -> None:
    file_content = b"distributed systems test"
    nodes = [
        {"node_id": "node1", "url": "http://localhost:8001"},
        {"node_id": "node2", "url": "http://localhost:8002"},
    ]
    stored_on = []

    monkeypatch.setattr(coordinator, "load_nodes", lambda: nodes)
    monkeypatch.setattr(coordinator, "healthy_nodes", lambda configured: configured)

    def fake_store(node, file_id, original_filename, content):
        stored_on.append(node["node_id"])
        return True

    monkeypatch.setattr(coordinator, "store_file_on_node", fake_store)
    coordinator.metadata.clear()

    response = coordinator_client.post(
        "/upload",
        files={"file": ("sample.txt", file_content)},
    )

    assert response.status_code == 200
    assert response.json()["replication_factor"] == 2
    assert stored_on == ["node1", "node2"]
    assert coordinator.metadata["sample.txt"]["size_bytes"] == len(file_content)
    assert coordinator.metadata["sample.txt"]["checksum_sha256"] == hashlib.sha256(
        file_content
    ).hexdigest()


def test_upload_tries_next_node_after_store_failure(monkeypatch) -> None:
    nodes = [
        {"node_id": "node1", "url": "http://localhost:8001"},
        {"node_id": "node2", "url": "http://localhost:8002"},
        {"node_id": "node3", "url": "http://localhost:8003"},
    ]

    monkeypatch.setattr(coordinator, "load_nodes", lambda: nodes)
    monkeypatch.setattr(coordinator, "healthy_nodes", lambda configured: configured)
    monkeypatch.setattr(
        coordinator,
        "store_file_on_node",
        lambda node, file_id, filename, content: node["node_id"] != "node1",
    )

    response = coordinator_client.post(
        "/upload",
        files={"file": ("fallback.txt", b"try another node")},
    )

    assert response.status_code == 200
    assert [replica["node_id"] for replica in response.json()["replicas"]] == [
        "node2",
        "node3",
    ]


def test_upload_returns_503_without_two_healthy_nodes(monkeypatch) -> None:
    only_one_node = [{"node_id": "node1", "url": "http://localhost:8001"}]

    monkeypatch.setattr(coordinator, "load_nodes", lambda: only_one_node)
    monkeypatch.setattr(coordinator, "healthy_nodes", lambda configured: configured)

    response = coordinator_client.post(
        "/upload",
        files={"file": ("unavailable.txt", b"not enough nodes")},
    )

    assert response.status_code == 503
    assert "2 healthy storage nodes" in response.json()["detail"]


def test_storage_node_retrieves_stored_file(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(storage_node, "STORAGE_DIR", tmp_path)
    (tmp_path / "stored-file-id").write_bytes(b"stored content")

    response = storage_node_client.get("/retrieve/stored-file-id")

    assert response.status_code == 200
    assert response.content == b"stored content"


def test_storage_node_retrieve_returns_404_for_missing_file(
    tmp_path,
    monkeypatch,
) -> None:
    monkeypatch.setattr(storage_node, "STORAGE_DIR", tmp_path)

    response = storage_node_client.get("/retrieve/missing-file-id")

    assert response.status_code == 404
    assert "was not found" in response.json()["detail"]


def test_coordinator_download_returns_404_without_metadata() -> None:
    coordinator.metadata.clear()

    response = coordinator_client.get("/download/unknown.txt")

    assert response.status_code == 404
    assert "No metadata was found" in response.json()["detail"]


def test_download_skips_invalid_replica_and_returns_valid_copy(monkeypatch) -> None:
    valid_content = b"verified file content"
    coordinator.metadata["sample.txt"] = {
        "original_filename": "sample.txt",
        "file_id": "file-id",
        "size_bytes": len(valid_content),
        "checksum_sha256": hashlib.sha256(valid_content).hexdigest(),
        "replicas": [
            {"node_id": "node1", "url": "http://localhost:8001"},
            {"node_id": "node2", "url": "http://localhost:8002"},
        ],
    }

    def fake_retrieve(replica, file_id):
        if replica["node_id"] == "node1":
            return b"corrupted content"
        return valid_content

    monkeypatch.setattr(coordinator, "retrieve_from_replica", fake_retrieve)

    response = coordinator_client.get("/download/sample.txt")

    assert response.status_code == 200
    assert response.content == valid_content
    assert response.headers["X-Replica-Node"] == "node2"
    assert response.headers["X-Checksum-SHA256"] == hashlib.sha256(
        valid_content
    ).hexdigest()


def test_storage_node_deletes_existing_file(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(storage_node, "STORAGE_DIR", tmp_path)
    stored_file = tmp_path / "delete-file-id"
    stored_file.write_bytes(b"delete me")

    response = storage_node_client.delete("/delete/delete-file-id")

    assert response.status_code == 200
    assert response.json()["status"] == "deleted"
    assert not stored_file.exists()


def test_storage_node_delete_returns_404_for_missing_file(
    tmp_path,
    monkeypatch,
) -> None:
    monkeypatch.setattr(storage_node, "STORAGE_DIR", tmp_path)

    response = storage_node_client.delete("/delete/missing-file-id")

    assert response.status_code == 404
    assert "was not found" in response.json()["detail"]


def test_metadata_can_be_saved_and_loaded() -> None:
    coordinator.metadata["persistent.txt"] = {
        "file_id": "persistent-file-id",
        "replicas": [],
    }

    coordinator.save_metadata()
    coordinator.metadata.clear()
    coordinator.metadata.update(coordinator.load_metadata())

    assert coordinator.metadata["persistent.txt"]["file_id"] == "persistent-file-id"


def test_coordinator_delete_removes_metadata(monkeypatch) -> None:
    coordinator.metadata["sample.txt"] = {
        "original_filename": "sample.txt",
        "file_id": "delete-file-id",
        "size_bytes": 7,
        "checksum_sha256": "checksum",
        "replicas": [
            {"node_id": "node1", "url": "http://localhost:8001"},
            {"node_id": "node2", "url": "http://localhost:8002"},
        ],
    }
    monkeypatch.setattr(
        coordinator,
        "delete_file_from_replica",
        lambda replica, file_id: replica["node_id"] == "node2",
    )

    response = coordinator_client.delete("/delete/sample.txt")

    assert response.status_code == 200
    assert response.json()["status"] == "partially_deleted"
    assert response.json()["deleted_from"] == ["node2"]
    assert response.json()["failed_nodes"] == ["node1"]
    assert "sample.txt" not in coordinator.metadata
    assert coordinator.load_metadata() == {}
