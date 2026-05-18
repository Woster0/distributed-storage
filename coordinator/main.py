from fastapi import FastAPI, UploadFile, File, HTTPException
from fastapi.responses import Response
import httpx
import hashlib
import uuid

app = FastAPI(title="Distributed Storage Coordinator")

CHUNK_SIZE = 1024 * 1024  # 1 MB

STORAGE_NODES = {
    "node1": "http://127.0.0.1:8001"
}

# Şimdilik memory metadata.
# Server kapanınca gider. Sonra SQLite'a taşıyacağız.
FILES = {}


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def split_into_chunks(data: bytes, chunk_size: int = CHUNK_SIZE) -> list[bytes]:
    chunks = []

    for i in range(0, len(data), chunk_size):
        chunks.append(data[i:i + chunk_size])

    return chunks


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "service": "coordinator"
    }


@app.get("/nodes/health")
async def nodes_health():
    results = {}

    async with httpx.AsyncClient(timeout=5.0) as client:
        for node_id, base_url in STORAGE_NODES.items():
            try:
                response = await client.get(f"{base_url}/health")
                results[node_id] = {
                    "online": True,
                    "data": response.json()
                }
            except Exception as error:
                results[node_id] = {
                    "online": False,
                    "error": str(error)
                }

    return results


@app.post("/files/upload")
async def upload_file(file: UploadFile = File(...)):
    file_bytes = await file.read()

    if not file_bytes:
        raise HTTPException(status_code=400, detail="Empty file")

    file_id = str(uuid.uuid4())
    original_hash = sha256_bytes(file_bytes)

    chunks = split_into_chunks(file_bytes)

    chunk_metadata = []

    async with httpx.AsyncClient(timeout=20.0) as client:
        for index, chunk in enumerate(chunks):
            chunk_id = f"{file_id}_{index}"
            chunk_hash = sha256_bytes(chunk)

            # Şimdilik sadece node1'e gönderiyoruz.
            node_id = "node1"
            node_url = STORAGE_NODES[node_id]

            try:
                response = await client.post(
                    f"{node_url}/chunks/{chunk_id}",
                    content=chunk,
                    headers={
                        "Content-Type": "application/octet-stream"
                    }
                )

                response.raise_for_status()

            except Exception as error:
                raise HTTPException(
                    status_code=502,
                    detail=f"Failed to store chunk {chunk_id} on {node_id}: {error}"
                )

            chunk_metadata.append({
                "index": index,
                "chunk_id": chunk_id,
                "hash": chunk_hash,
                "size": len(chunk),
                "nodes": [node_id]
            })

    FILES[file_id] = {
        "file_id": file_id,
        "filename": file.filename,
        "content_type": file.content_type,
        "size": len(file_bytes),
        "hash": original_hash,
        "chunks": chunk_metadata
    }

    return {
        "status": "uploaded",
        "file_id": file_id,
        "filename": file.filename,
        "size": len(file_bytes),
        "hash": original_hash,
        "chunks_count": len(chunks)
    }


@app.get("/files")
async def list_files():
    return {
        "count": len(FILES),
        "files": list(FILES.values())
    }


@app.get("/files/{file_id}/metadata")
async def get_file_metadata(file_id: str):
    metadata = FILES.get(file_id)

    if not metadata:
        raise HTTPException(status_code=404, detail="File not found")

    return metadata


@app.get("/files/{file_id}/download")
async def download_file(file_id: str):
    metadata = FILES.get(file_id)

    if not metadata:
        raise HTTPException(status_code=404, detail="File not found")

    downloaded_chunks = []

    async with httpx.AsyncClient(timeout=20.0) as client:
        for chunk_info in sorted(metadata["chunks"], key=lambda item: item["index"]):
            chunk_id = chunk_info["chunk_id"]

            downloaded = False
            last_error = None

            for node_id in chunk_info["nodes"]:
                node_url = STORAGE_NODES[node_id]

                try:
                    response = await client.get(f"{node_url}/chunks/{chunk_id}")
                    response.raise_for_status()

                    chunk_data = response.content
                    chunk_hash = sha256_bytes(chunk_data)

                    if chunk_hash != chunk_info["hash"]:
                        raise ValueError(
                            f"Hash mismatch for chunk {chunk_id}. "
                            f"Expected {chunk_info['hash']}, got {chunk_hash}"
                        )

                    downloaded_chunks.append(chunk_data)
                    downloaded = True
                    break

                except Exception as error:
                    last_error = error

            if not downloaded:
                raise HTTPException(
                    status_code=502,
                    detail=f"Failed to download chunk {chunk_id}: {last_error}"
                )

    file_bytes = b"".join(downloaded_chunks)
    final_hash = sha256_bytes(file_bytes)

    if final_hash != metadata["hash"]:
        raise HTTPException(
            status_code=500,
            detail="Final file hash mismatch"
        )

    return Response(
        content=file_bytes,
        media_type=metadata["content_type"] or "application/octet-stream",
        headers={
            "Content-Disposition": f'attachment; filename="{metadata["filename"]}"',
            "X-File-Id": file_id,
            "X-File-Hash": final_hash
        }
    )