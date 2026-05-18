from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import Response
from pathlib import Path
import os

app = FastAPI(title="Distributed Storage Node")

NODE_ID = os.getenv("NODE_ID", "node-dev")
STORAGE_DIR = Path(os.getenv("STORAGE_DIR", "data/storage"))

STORAGE_DIR.mkdir(parents=True, exist_ok=True)


def safe_chunk_path(chunk_id: str) -> Path:
    if "/" in chunk_id or "\\" in chunk_id or ".." in chunk_id:
        raise HTTPException(status_code=400, detail="Invalid chunk_id")

    return STORAGE_DIR / chunk_id


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "node_id": NODE_ID
    }


@app.post("/chunks/{chunk_id}")
async def save_chunk(chunk_id: str, request: Request):
    data = await request.body()

    if not data:
        raise HTTPException(status_code=400, detail="Empty chunk")

    path = safe_chunk_path(chunk_id)
    path.write_bytes(data)

    return {
        "status": "stored",
        "node_id": NODE_ID,
        "chunk_id": chunk_id,
        "size": len(data)
    }


@app.get("/chunks/{chunk_id}")
async def get_chunk(chunk_id: str):
    path = safe_chunk_path(chunk_id)

    if not path.exists():
        raise HTTPException(status_code=404, detail="Chunk not found")

    data = path.read_bytes()

    return Response(
        content=data,
        media_type="application/octet-stream",
        headers={
            "X-Node-Id": NODE_ID,
            "X-Chunk-Id": chunk_id
        }
    )


@app.delete("/chunks/{chunk_id}")
async def delete_chunk(chunk_id: str):
    path = safe_chunk_path(chunk_id)

    if not path.exists():
        raise HTTPException(status_code=404, detail="Chunk not found")

    path.unlink()

    return {
        "status": "deleted",
        "node_id": NODE_ID,
        "chunk_id": chunk_id
    }