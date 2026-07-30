import os
from pathlib import Path

from fastapi import FastAPI, HTTPException, UploadFile
from fastapi.responses import FileResponse


app = FastAPI(title="Distributed File Storage Node")

NODE_ID = os.getenv("NODE_ID", "node1")
STORAGE_DIR = Path(os.getenv("STORAGE_DIR", "data/node1"))
STORAGE_DIR.mkdir(parents=True, exist_ok=True)


@app.get("/health")
def health() -> dict[str, str]:
    return {
        "service": "storage_node",
        "node_id": NODE_ID,
        "status": "ok",
        "storage_dir": str(STORAGE_DIR),
    }


@app.get("/files")
def list_files() -> list[str]:
    return sorted(
        path.relative_to(STORAGE_DIR).as_posix()
        for path in STORAGE_DIR.rglob("*")
        if path.is_file() and path.name != ".gitkeep"
    )


@app.post("/store/{file_id}")
async def store_file(file_id: str, file: UploadFile) -> dict[str, str]:
    stored_path = STORAGE_DIR / file_id
    content = await file.read()
    stored_path.write_bytes(content)

    return {
        "status": "stored",
        "node_id": NODE_ID,
        "file_id": file_id,
        "stored_path": str(stored_path),
    }


@app.get("/retrieve/{file_id}")
def retrieve_file(file_id: str) -> FileResponse:
    stored_path = STORAGE_DIR / file_id

    if not stored_path.is_file():
        raise HTTPException(
            status_code=404,
            detail=f"File {file_id} was not found on storage node {NODE_ID}.",
        )

    return FileResponse(stored_path, media_type="application/octet-stream")


@app.delete("/delete/{file_id}")
def delete_file(file_id: str) -> dict[str, str]:
    stored_path = STORAGE_DIR / file_id

    if not stored_path.is_file():
        raise HTTPException(
            status_code=404,
            detail=f"File {file_id} was not found on storage node {NODE_ID}.",
        )

    stored_path.unlink()
    return {
        "status": "deleted",
        "node_id": NODE_ID,
        "file_id": file_id,
    }
