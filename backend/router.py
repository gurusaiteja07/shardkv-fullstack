import os
import asyncio
import hashlib
import logging
import time
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="[router] %(asctime)s %(levelname)s — %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Node registry
# Read from env so docker-compose can override without code changes.
# Format: "node-a=http://node-a:8001,node-b=http://node-b:8002,..."
# ---------------------------------------------------------------------------

def _parse_nodes(raw: str) -> dict[str, str]:
    """Parse 'name=url,name=url' into {name: url}."""
    nodes = {}
    for entry in raw.split(","):
        entry = entry.strip()
        if "=" in entry:
            name, url = entry.split("=", 1)
            nodes[name.strip()] = url.strip()
    return nodes


_RAW = os.getenv(
    "NODES",
    "node-a=http://node-a:8001,node-b=http://node-b:8002,node-c=http://node-c:8003",
)
NODES: dict[str, str] = _parse_nodes(_RAW)          # {name: base_url}
HEALTH_INTERVAL = float(os.getenv("HEALTH_INTERVAL", "2.0"))   # seconds
VIRTUAL_NODES   = int(os.getenv("VIRTUAL_NODES", "150"))        # ring resolution
REQUEST_TIMEOUT = float(os.getenv("REQUEST_TIMEOUT", "3.0"))    # per-node timeout

log.info("Registered nodes: %s", list(NODES.keys()))

# ---------------------------------------------------------------------------
# Consistent hash ring
# ---------------------------------------------------------------------------

class ConsistentHashRing:
    """
    A consistent hash ring with virtual nodes.

    Each physical node is mapped to `virtual_nodes` points on the ring
    (keyed by SHA-256).  A lookup hashes the key and walks clockwise to
    find the first live virtual node.
    """

    def __init__(self, nodes: dict[str, str], virtual_nodes: int = 150):
        self.virtual_nodes = virtual_nodes
        self._nodes: dict[str, str] = {}          # name → url
        self._ring: dict[int, str] = {}           # hash_point → node_name
        self._sorted_keys: list[int] = []

        for name, url in nodes.items():
            self.add_node(name, url)

    # ------------------------------------------------------------------
    # Ring mutations
    # ------------------------------------------------------------------

    def add_node(self, name: str, url: str) -> None:
        self._nodes[name] = url
        for i in range(self.virtual_nodes):
            point = self._hash(f"{name}#{i}")
            self._ring[point] = name
        self._sorted_keys = sorted(self._ring)
        log.info("Ring: added node %r (%d virtual nodes)", name, self.virtual_nodes)

    def remove_node(self, name: str) -> None:
        if name not in self._nodes:
            return
        del self._nodes[name]
        for i in range(self.virtual_nodes):
            point = self._hash(f"{name}#{i}")
            self._ring.pop(point, None)
        self._sorted_keys = sorted(self._ring)
        log.info("Ring: removed node %r", name)

    # ------------------------------------------------------------------
    # Lookup
    # ------------------------------------------------------------------

    def get_node(self, key: str, dead: set[str] | None = None) -> tuple[str, str] | None:
        """
        Return (node_name, node_url) for `key`, skipping any node in `dead`.
        Returns None if no live node exists.
        """
        if not self._sorted_keys:
            return None

        dead = dead or set()
        h = self._hash(key)

        # Binary-search for the first ring point >= h
        lo, hi = 0, len(self._sorted_keys)
        while lo < hi:
            mid = (lo + hi) // 2
            if self._sorted_keys[mid] < h:
                lo = mid + 1
            else:
                hi = mid

        # Walk clockwise until we find a live node
        for offset in range(len(self._sorted_keys)):
            idx = (lo + offset) % len(self._sorted_keys)
            candidate = self._ring[self._sorted_keys[idx]]
            if candidate not in dead:
                return candidate, self._nodes[candidate]

        return None   # all nodes are dead

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    @staticmethod
    def _hash(key: str) -> int:
        digest = hashlib.sha256(key.encode()).hexdigest()
        return int(digest, 16)

    def node_count(self) -> int:
        return len(self._nodes)

    def all_nodes(self) -> list[str]:
        return list(self._nodes.keys())


ring = ConsistentHashRing(NODES, virtual_nodes=VIRTUAL_NODES)

# ---------------------------------------------------------------------------
# Node health tracker
# ---------------------------------------------------------------------------

# Mutable state — updated by the background health-check loop.
# "simulated_dead" lets the frontend kill a node without stopping the container.
node_status: dict[str, str] = {name: "unknown" for name in NODES}   # "up"|"down"|"unknown"
simulated_dead: set[str] = set()
last_checked: dict[str, float] = {name: 0.0 for name in NODES}


def dead_nodes() -> set[str]:
    """Union of actually-down nodes and manually-killed nodes."""
    return {n for n, s in node_status.items() if s == "down"} | simulated_dead


async def _check_node(client: httpx.AsyncClient, name: str, url: str) -> None:
    try:
        r = await client.get(f"{url}/health", timeout=REQUEST_TIMEOUT)
        node_status[name] = "up" if r.status_code == 200 else "down"
    except Exception:
        node_status[name] = "down"
    last_checked[name] = time.time()


async def health_check_loop() -> None:
    """Background task: probe every node on HEALTH_INTERVAL."""
    async with httpx.AsyncClient() as client:
        while True:
            await asyncio.gather(*[
                _check_node(client, name, url)
                for name, url in NODES.items()
            ])
            await asyncio.sleep(HEALTH_INTERVAL)

# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------

app = FastAPI(title="ShardKV Router", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.on_event("startup")
async def startup() -> None:
    asyncio.create_task(health_check_loop())
    log.info("Health-check loop started (interval=%.1fs)", HEALTH_INTERVAL)


# ---------------------------------------------------------------------------
# Schemas
# ---------------------------------------------------------------------------

class SetRequest(BaseModel):
    value: str


class RouteInfo(BaseModel):
    key: str
    node: str
    node_url: str


# ---------------------------------------------------------------------------
# Helper: resolve a live node or raise 503
# ---------------------------------------------------------------------------

def _resolve(key: str) -> tuple[str, str]:
    result = ring.get_node(key, dead=dead_nodes())
    if result is None:
        raise HTTPException(status_code=503, detail="No live nodes available")
    return result   # (name, url)


# ---------------------------------------------------------------------------
# Ops routes
# ---------------------------------------------------------------------------

@app.get("/status", tags=["ops"])
async def cluster_status():
    """
    Full cluster view: node health, key counts, simulated-dead set.
    Polled by the frontend dashboard every 2 s.
    """
    async with httpx.AsyncClient() as client:
        stats = {}
        for name, url in NODES.items():
            if name in simulated_dead or node_status.get(name) == "down":
                stats[name] = {"key_count": 0, "keys": []}
                continue
            try:
                r = await client.get(f"{url}/stats", timeout=REQUEST_TIMEOUT)
                stats[name] = r.json() if r.status_code == 200 else {"key_count": 0, "keys": []}
            except Exception:
                stats[name] = {"key_count": 0, "keys": []}

    return {
        "nodes": {
            name: {
                "url": url,
                "status": "simulated_dead" if name in simulated_dead else node_status.get(name, "unknown"),
                "last_checked": last_checked.get(name, 0),
                "key_count": stats[name]["key_count"],
                "keys": stats[name]["keys"],
            }
            for name, url in NODES.items()
        },
        "dead_nodes": list(dead_nodes()),
        "virtual_nodes_per_node": VIRTUAL_NODES,
    }


@app.get("/route/{key}", response_model=RouteInfo, tags=["ops"])
def which_node(key: str):
    """
    Dry-run: show which node would handle this key without touching storage.
    Useful for the frontend ring visualiser.
    """
    name, url = _resolve(key)
    return RouteInfo(key=key, node=name, node_url=url)


# ---------------------------------------------------------------------------
# Simulation routes  (Kill / Revive from the dashboard)
# ---------------------------------------------------------------------------

@app.post("/simulate/kill/{node_name}", tags=["simulate"])
def kill_node(node_name: str):
    if node_name not in NODES:
        raise HTTPException(status_code=404, detail=f"Unknown node '{node_name}'")
    simulated_dead.add(node_name)
    log.warning("SIMULATE kill → %r  (dead set: %s)", node_name, simulated_dead)
    return {"node": node_name, "status": "simulated_dead", "dead_nodes": list(dead_nodes())}


@app.post("/simulate/revive/{node_name}", tags=["simulate"])
def revive_node(node_name: str):
    if node_name not in NODES:
        raise HTTPException(status_code=404, detail=f"Unknown node '{node_name}'")
    simulated_dead.discard(node_name)
    log.info("SIMULATE revive → %r  (dead set: %s)", node_name, simulated_dead)
    return {"node": node_name, "status": node_status.get(node_name, "unknown"), "dead_nodes": list(dead_nodes())}


# ---------------------------------------------------------------------------
# Data routes  (proxy to the correct node)
# ---------------------------------------------------------------------------

@app.post("/keys/{key}", tags=["data"])
async def set_key(key: str, body: SetRequest):
    name, url = _resolve(key)
    log.info("SET  %r → %s", key, name)
    async with httpx.AsyncClient() as client:
        try:
            r = await client.post(
                f"{url}/keys/{key}",
                json={"value": body.value},
                timeout=REQUEST_TIMEOUT,
            )
            r.raise_for_status()
        except httpx.HTTPStatusError as exc:
            raise HTTPException(status_code=exc.response.status_code, detail=exc.response.text)
        except httpx.RequestError as exc:
            raise HTTPException(status_code=502, detail=f"Node {name} unreachable: {exc}")
    return r.json()


@app.get("/keys/{key}", tags=["data"])
async def get_key(key: str):
    name, url = _resolve(key)
    log.info("GET  %r → %s", key, name)
    async with httpx.AsyncClient() as client:
        try:
            r = await client.get(f"{url}/keys/{key}", timeout=REQUEST_TIMEOUT)
            r.raise_for_status()
        except httpx.HTTPStatusError as exc:
            raise HTTPException(status_code=exc.response.status_code, detail=exc.response.text)
        except httpx.RequestError as exc:
            raise HTTPException(status_code=502, detail=f"Node {name} unreachable: {exc}")
    return r.json()


@app.delete("/keys/{key}", tags=["data"])
async def delete_key(key: str):
    name, url = _resolve(key)
    log.info("DEL  %r → %s", key, name)
    async with httpx.AsyncClient() as client:
        try:
            r = await client.delete(f"{url}/keys/{key}", timeout=REQUEST_TIMEOUT)
            r.raise_for_status()
        except httpx.HTTPStatusError as exc:
            raise HTTPException(status_code=exc.response.status_code, detail=exc.response.text)
        except httpx.RequestError as exc:
            raise HTTPException(status_code=502, detail=f"Node {name} unreachable: {exc}")
    return r.json()


@app.get("/keys", tags=["data"])
async def list_keys(prefix: Optional[str] = None):
    """Scatter a list-keys request to all live nodes and aggregate results."""
    live = {n: u for n, u in NODES.items() if n not in dead_nodes()}
    all_keys = []

    async with httpx.AsyncClient() as client:
        async def fetch(name: str, url: str):
            params = {"prefix": prefix} if prefix else {}
            try:
                r = await client.get(f"{url}/keys", params=params, timeout=REQUEST_TIMEOUT)
                if r.status_code == 200:
                    return r.json().get("keys", [])
            except Exception:
                pass
            return []

        results = await asyncio.gather(*[fetch(n, u) for n, u in live.items()])
        for chunk in results:
            all_keys.extend(chunk)

    return {"keys": sorted(all_keys), "count": len(all_keys)}


# ---------------------------------------------------------------------------
# Dev entrypoint
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("router:app", host="0.0.0.0", port=8000, reload=True)