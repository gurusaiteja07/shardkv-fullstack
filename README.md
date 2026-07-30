# ShardKV — Distributed Key-Value Store

A full-stack distributed key-value store built with consistent hashing, containerized with Docker, and visualized through a live dashboard. Keys are automatically routed to one of three backend nodes based on a consistent hash ring — meaning the same key always lands on the same node, and removing a node only redistributes that node's keys rather than reshuffling everything.

---

## What it does

- Stores and retrieves key-value pairs across three independent backend nodes
- Routes every request through a central router using a consistent hash ring (150 virtual nodes per physical node)
- Detects node failures automatically via a background health-check loop (every 2 seconds)
- Lets you simulate killing and reviving nodes from the dashboard
- Shows a live animated hash ring, key distribution bars, and a colour-coded activity log

---

## Project structure

```
shardkv-fullstack/
├── docker-compose.yml          # Spins up all 5 containers
├── README.md
├── frontend/
│   └── index.html              # Single-file dashboard (HTML + CSS + JS)
└── backend/
    ├── Dockerfile              # Python 3.12-slim image
    ├── requirements.txt        # fastapi, uvicorn, httpx, pydantic
    ├── server.py               # FastAPI node — stores keys, exposes /health and /stats
    └── router.py               # Consistent hash router — forwards requests, health checks, simulation
```

---

## Architecture

```
Browser (port 3000)
      │
      ▼
  nginx (frontend)
      │  HTTP fetch
      ▼
  Router  :8000          ← consistent hash ring + health checker
  ┌───────┴───────┐
  ▼       ▼       ▼
Node A  Node B  Node C
:8001   :8002   :8003
```

All five services run on a private Docker bridge network (`shardkv`). Only the router (`:8000`) and the nginx frontend (`:3000`) are exposed to your host machine. Nodes communicate with each other internally using Docker's DNS — `http://node-a:8001` resolves automatically inside the network.

---

## Consistent hashing

Each physical node is assigned 150 virtual nodes distributed around a hash ring. When a key arrives:

1. SHA-256 hash of the key is computed
2. The ring is walked clockwise from that hash position
3. The first live virtual node encountered determines the physical node
4. If a node is dead or simulated-dead, it is skipped and the next live node handles the request

This means adding or removing a node only affects the keys that were assigned to that node's ring segment — not the entire keyspace.

---

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) (v20+)
- [Docker Compose](https://docs.docker.com/compose/install/) (v1 or v2)

No Python, Node, or anything else needs to be installed locally.

---

## Running the project

**Clone and start:**

```bash
git clone https://github.com/yourname/shardkv-fullstack.git
cd shardkv-fullstack
docker-compose up --build
```

On first run this builds the Python image and pulls nginx. Subsequent starts are faster — drop `--build` if you haven't changed backend files.

**Open the dashboard:**

```
http://localhost:3000
```

> **Docker networking note:** The dashboard makes API calls from your browser to the router. If the dashboard shows "offline", update the Router URL in the yellow banner at the top of the page to your machine's local IP (e.g. `http://192.168.1.42:8000`) instead of `localhost`. Find your IP with:
> ```bash
> hostname -I | awk '{print $1}'   # Linux / WSL
> ipconfig getifaddr en0            # Mac
> ```

---

## API reference

All requests go to the router at `http://localhost:8000`.

### Data endpoints

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/keys/{key}` | Store a value. Body: `{"value": "..."}` |
| `GET` | `/keys/{key}` | Retrieve a value by key |
| `DELETE` | `/keys/{key}` | Delete a key |
| `GET` | `/keys?prefix=` | List all keys across live nodes, optional prefix filter |

### Ops endpoints

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/status` | Full cluster state — node health, key counts, dead set |
| `GET` | `/route/{key}` | Dry run — show which node would handle a key without storing |

### Simulation endpoints

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/simulate/kill/{node}` | Mark a node as simulated-dead; router skips it |
| `POST` | `/simulate/revive/{node}` | Bring a simulated-dead node back |

FastAPI generates interactive API docs automatically at `http://localhost:8000/docs`.

---

## Verifying individual nodes

```bash
curl http://localhost:8001/health   # Node A
curl http://localhost:8002/health   # Node B
curl http://localhost:8003/health   # Node C
curl http://localhost:8000/status   # Full cluster JSON
```

---

## Useful commands

```bash
# Run in background
docker-compose up --build -d

# Stream logs from all containers
docker-compose logs -f

# Stream logs from the router only
docker-compose logs -f router

# Stop everything
docker-compose down

# Stop and wipe all container state (clears the in-memory store)
docker-compose down -v

# Open a shell inside a running node
docker exec -it node-a /bin/sh
```

---

## Configuration

All configuration is injected via environment variables in `docker-compose.yml`. No code changes needed.

| Variable | Default | Description |
|----------|---------|-------------|
| `NODE_NAME` | `node-unknown` | Name reported in responses and logs |
| `NODE_PORT` | `8001` | Port the node listens on inside the container |
| `NODES` | (all three nodes) | Comma-separated `name=url` pairs the router manages |
| `HEALTH_INTERVAL` | `2.0` | Seconds between health check probes |
| `VIRTUAL_NODES` | `150` | Virtual nodes per physical node on the hash ring |
| `REQUEST_TIMEOUT` | `3.0` | Per-node HTTP timeout in seconds |

---

## Limitations

- **In-memory storage only** — restarting a node clears its keys. Persistence can be added by replacing the `store` dict in `server.py` with SQLite or Redis.
- **No replication** — if a node dies, the keys it held are unreachable until it comes back. A production system would replicate each key to N successor nodes.
- **No re-balancing** — when a node is revived, keys that were rerouted to other nodes during the outage are not moved back automatically.

---

## Possible extensions

- **SQLite persistence per node** — survive container restarts
- **Key replication** — write each key to the next N nodes on the ring for fault tolerance
- **Re-balancing on revive** — scan and migrate misplaced keys when a node rejoins
- **Metrics endpoint** — expose Prometheus-compatible counters for request rates and latency
- **Deploy to cloud** — push the image to Docker Hub and run on a VPS or Railway for a live demo link

---

## Tech stack

| Layer | Technology |
|-------|-----------|
| Frontend | Vanilla HTML / CSS / JS, served by nginx |
| Backend nodes | Python 3.12, FastAPI, Uvicorn |
| Router | Python 3.12, FastAPI, httpx (async HTTP client) |
| Containerisation | Docker, Docker Compose |
| Hashing | SHA-256 via Python `hashlib` |
