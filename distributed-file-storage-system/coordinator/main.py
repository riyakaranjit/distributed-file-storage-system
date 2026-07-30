import hashlib
import json
from pathlib import Path
from typing import Optional
from urllib.parse import quote
from uuid import uuid4

import requests
from fastapi import FastAPI, HTTPException, Response, UploadFile


app = FastAPI(title="Distributed File Storage Coordinator")

PROJECT_ROOT = Path(__file__).resolve().parent.parent
NODES_CONFIG = PROJECT_ROOT / "config" / "nodes.json"
METADATA_FILE = PROJECT_ROOT / "data" / "metadata.json"
REPLICATION_FACTOR = 2


def load_metadata() -> dict[str, dict]:
    if not METADATA_FILE.exists():
        return {}

    try:
        with METADATA_FILE.open(encoding="utf-8") as metadata_file:
            saved_metadata = json.load(metadata_file)
    except json.JSONDecodeError as error:
        raise RuntimeError(
            f"Metadata file is not valid JSON: {METADATA_FILE}"
        ) from error

    if not isinstance(saved_metadata, dict):
        raise RuntimeError(f"Metadata file must contain a JSON object: {METADATA_FILE}")

    return saved_metadata


def save_metadata() -> None:
    METADATA_FILE.parent.mkdir(parents=True, exist_ok=True)
    with METADATA_FILE.open("w", encoding="utf-8") as metadata_file:
        json.dump(metadata, metadata_file, indent=2)


def update_metadata_record(filename: str, record: dict) -> None:
    metadata[filename] = record
    save_metadata()


def delete_metadata_record(filename: str) -> None:
    metadata.pop(filename, None)
    save_metadata()


metadata: dict[str, dict] = load_metadata()


def load_nodes() -> list[dict[str, str]]:
    try:
        with NODES_CONFIG.open(encoding="utf-8") as config_file:
            return json.load(config_file)
    except FileNotFoundError as error:
        raise HTTPException(
            status_code=500,
            detail=f"Storage node configuration was not found at {NODES_CONFIG}",
        ) from error
    except json.JSONDecodeError as error:
        raise HTTPException(
            status_code=500,
            detail=f"Storage node configuration is not valid JSON: {error.msg}",
        ) from error


def calculate_checksum_bytes(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def healthy_nodes(nodes: list[dict[str, str]]) -> list[dict[str, str]]:
    available_nodes = []

    for node in nodes:
        try:
            response = requests.get(f"{node['url']}/health", timeout=3)
            if response.ok and response.json().get("status") == "ok":
                available_nodes.append(node)
        except (requests.RequestException, ValueError):
            continue

    return available_nodes


def store_file_on_node(
    node: dict[str, str],
    file_id: str,
    original_filename: str,
    content: bytes,
) -> bool:
    try:
        response = requests.post(
            f"{node['url']}/store/{file_id}",
            files={"file": (original_filename, content)},
            timeout=10,
        )
        return response.ok
    except requests.RequestException:
        return False


def get_metadata_for_file(filename: str) -> dict:
    file_metadata = metadata.get(filename)
    if file_metadata is None:
        raise HTTPException(
            status_code=404,
            detail=f"No metadata was found for file '{filename}'.",
        )
    return file_metadata


def retrieve_from_replica(
    replica: dict[str, str],
    file_id: str,
) -> Optional[bytes]:
    try:
        health_response = requests.get(f"{replica['url']}/health", timeout=3)
        if (
            not health_response.ok
            or health_response.json().get("status") != "ok"
        ):
            return None

        file_response = requests.get(
            f"{replica['url']}/retrieve/{file_id}",
            timeout=10,
        )
        if file_response.ok:
            return file_response.content
    except (requests.RequestException, ValueError):
        pass

    return None


def delete_file_from_replica(replica: dict[str, str], file_id: str) -> bool:
    try:
        health_response = requests.get(f"{replica['url']}/health", timeout=3)
        if (
            not health_response.ok
            or health_response.json().get("status") != "ok"
        ):
            return False

        delete_response = requests.delete(
            f"{replica['url']}/delete/{file_id}",
            timeout=10,
        )
        return delete_response.ok
    except (requests.RequestException, ValueError):
        return False


def build_file_response(
    data: bytes,
    filename: str,
    file_id: str,
    checksum: str,
    replica_node: str,
) -> Response:
    encoded_filename = quote(filename)
    return Response(
        content=data,
        media_type="application/octet-stream",
        headers={
            "Content-Disposition": (
                f"attachment; filename*=UTF-8''{encoded_filename}"
            ),
            "X-File-Id": file_id,
            "X-Checksum-SHA256": checksum,
            "X-Replica-Node": replica_node,
        },
    )


@app.get("/health")
def health() -> dict[str, str]:
    return {"service": "coordinator", "status": "ok"}


@app.get("/nodes")
def get_nodes() -> list[dict[str, str]]:
    return load_nodes()


@app.get("/metadata")
def get_metadata() -> dict:
    return metadata


@app.post("/upload")
async def upload_file(file: UploadFile) -> dict:
    content = await file.read()
    original_filename = file.filename or "unnamed-file"
    file_id = str(uuid4())
    available_nodes = healthy_nodes(load_nodes())

    if len(available_nodes) < REPLICATION_FACTOR:
        raise HTTPException(
            status_code=503,
            detail=(
                f"Upload requires {REPLICATION_FACTOR} healthy storage nodes, "
                f"but only {len(available_nodes)} are available."
            ),
        )

    replicas = []
    for node in available_nodes:
        if store_file_on_node(node, file_id, original_filename, content):
            replicas.append({"node_id": node["node_id"], "url": node["url"]})
        if len(replicas) == REPLICATION_FACTOR:
            break

    if len(replicas) < REPLICATION_FACTOR:
        raise HTTPException(
            status_code=503,
            detail=(
                f"Upload could only be stored on {len(replicas)} node(s); "
                f"{REPLICATION_FACTOR} replicas are required."
            ),
        )

    checksum = calculate_checksum_bytes(content)
    metadata_record = {
        "original_filename": original_filename,
        "file_id": file_id,
        "size_bytes": len(content),
        "checksum_sha256": checksum,
        "replicas": replicas,
    }
    update_metadata_record(original_filename, metadata_record)

    return {
        "status": "uploaded",
        "original_filename": original_filename,
        "file_id": file_id,
        "replication_factor": REPLICATION_FACTOR,
        "replicas": replicas,
        "checksum_sha256": checksum,
    }


@app.get("/download/{filename}")
def download_file(filename: str) -> Response:
    file_metadata = get_metadata_for_file(filename)
    file_id = file_metadata["file_id"]
    expected_checksum = file_metadata["checksum_sha256"]

    for replica in file_metadata["replicas"]:
        content = retrieve_from_replica(replica, file_id)
        if content is None:
            continue

        actual_checksum = calculate_checksum_bytes(content)
        if actual_checksum != expected_checksum:
            continue

        return build_file_response(
            data=content,
            filename=filename,
            file_id=file_id,
            checksum=actual_checksum,
            replica_node=replica["node_id"],
        )

    raise HTTPException(
        status_code=503,
        detail=(
            f"No healthy replica with a valid checksum is available for "
            f"'{filename}'."
        ),
    )


@app.delete("/delete/{filename}")
def delete_file(filename: str) -> dict:
    file_metadata = get_metadata_for_file(filename)
    file_id = file_metadata["file_id"]
    deleted_from = []
    failed_nodes = []

    for replica in file_metadata["replicas"]:
        if delete_file_from_replica(replica, file_id):
            deleted_from.append(replica["node_id"])
        else:
            failed_nodes.append(replica["node_id"])

    delete_metadata_record(filename)

    return {
        "status": "partially_deleted" if failed_nodes else "deleted",
        "filename": filename,
        "file_id": file_id,
        "deleted_from": deleted_from,
        "failed_nodes": failed_nodes,
    }
