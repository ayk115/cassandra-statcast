# System Setup

## 1. Prerequisites
* **Docker & Docker Compose** installed and running
* **Python 3** with `cassandra-driver` installed:
  ```bash
  pip install cassandra-driver
  ```
* Dataset file `statcast_multiseason.csv` (2.2 GB, 3,846,145 rows) placed in the same directory as `init.py`

---

## 2. Start the Cassandra Container
`docker-compose.yml` defines a single-node Cassandra service (`container_name: cassandra`, `CASSANDRA_CLUSTER_NAME=cassandra cluster`) exposing CQL port `9042`:

```bash
docker compose up -d
```

Wait ~30–45 seconds for Cassandra to initialize, then verify the node is Up and Normal (`UN`):
```bash
docker exec cassandra nodetool status
```

---

## 3. Initialize Schema & Load Data (`init.py`)
Run `init.py` to create the schema and ingest the dataset:
```bash
/Users/ayush/Documents/jhu/.venv/bin/python init.py
```

---

## 4. Connect & Inspect
* **Open `cqlsh`:**
  ```bash
  docker exec -it cassandra cqlsh
  ```
* **Inspect storage & partition stats:**
  ```bash
  docker exec cassandra nodetool tablestats statcast.pitches_by_player
  ```
