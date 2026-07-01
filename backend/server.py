import os
import time
import logging
from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

NODE_NAME = os.getenv("NODE_NAME", "node-unknown")   # e.g. "node-a"
NODE_PORT = int(os.getenv("NODE_PORT", "8001"))

logging.basicConfig(
    level=logging.INFO,
    format=f"[{NODE_NAME}] %(asctime)s %(levelname)s — %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# In-memory store
# ---------------------------------------------------------------------------

store: dict[str, str] = {}

# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------

app = FastAPI(title=f"ShardKV — {NODE_NAME}", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],        # tighten this in production
    allow_methods=["*"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------------------
# Schemas
# ---------------------------------------------------------------------------

class SetRequest(BaseModel):
    value: str


class SetResponse(BaseModel):
    key: str
    value: str
    node: str


class GetResponse(BaseModel):
    key: str
    value: str
    node: str


class DeleteResponse(BaseModel):
    key: str
    deleted: bool
    node: str


class HealthResponse(BaseModel):
    status: str
    node: str
    port: int
    uptime_seconds: float


class StatsResponse(BaseModel):
    node: str
    key_count: int
    keys: list[str]


# ---------------------------------------------------------------------------
# Startup timestamp (for uptime reporting)
# ---------------------------------------------------------------------------

_start_time = time.time()


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.get("/health", response_model=HealthResponse, tags=["ops"])
def health():
    """
    Health check endpoint — polled by the router every 2 s.
    Returns 200 as long as the node is alive.
    """
    return HealthResponse(
        status="ok",
        node=NODE_NAME,
        port=NODE_PORT,
        uptime_seconds=round(time.time() - _start_time, 2),
    )


@app.get("/stats", response_model=StatsResponse, tags=["ops"])
def stats():
    """
    Returns the number of keys stored on this node and their names.
    The router polls this to build the key-distribution chart.
    """
    return StatsResponse(
        node=NODE_NAME,
        key_count=len(store),
        keys=list(store.keys()),
    )


@app.post("/keys/{key}", response_model=SetResponse, tags=["data"])
def set_key(key: str, body: SetRequest):
    """
    Store a key-value pair on this node.
    The router has already decided this node owns the key.
    """
    store[key] = body.value
    log.info("SET  %r = %r  (total keys: %d)", key, body.value, len(store))
    return SetResponse(key=key, value=body.value, node=NODE_NAME)


@app.get("/keys/{key}", response_model=GetResponse, tags=["data"])
def get_key(key: str):
    """
    Retrieve a value by key.
    Returns 404 if the key does not exist on this node.
    """
    if key not in store:
        log.warning("GET  %r — not found", key)
        raise HTTPException(status_code=404, detail=f"Key '{key}' not found on {NODE_NAME}")

    log.info("GET  %r = %r", key, store[key])
    return GetResponse(key=key, value=store[key], node=NODE_NAME)


@app.delete("/keys/{key}", response_model=DeleteResponse, tags=["data"])
def delete_key(key: str):
    """
    Delete a key from this node.
    Returns deleted=false (not an error) if the key didn't exist.
    """
    existed = key in store
    store.pop(key, None)
    log.info("DEL  %r — existed: %s", key, existed)
    return DeleteResponse(key=key, deleted=existed, node=NODE_NAME)


@app.get("/keys", tags=["data"])
def list_keys(prefix: Optional[str] = None):
    """
    List all keys on this node, optionally filtered by prefix.
    Useful for debugging and the dashboard key browser.
    """
    keys = list(store.keys())
    if prefix:
        keys = [k for k in keys if k.startswith(prefix)]
    return {"node": NODE_NAME, "keys": keys, "count": len(keys)}


# ---------------------------------------------------------------------------
# Dev entrypoint  (docker runs uvicorn directly, but this helps local testing)
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("server:app", host="0.0.0.0", port=NODE_PORT, reload=True)