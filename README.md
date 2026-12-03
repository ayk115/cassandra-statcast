# Phase 3 Experiments: Questions 6–10

How to reproduce the evidence for **Q6 Join strategy, Q7 Skew, Q8 Caching, Q9 PACELC and Q10 New features**.
All five run from one script, `phase3.py` (the same script also contains Q1–Q5).

Tested with Cassandra 5.0.9 (single node, Docker), Python 3.12, `cassandra-driver` 3.30.1.

---

## 1. Prerequisites

* **Cassandra running with the data loaded** — follow `SETUP.md` first.
* **Python 3.10–3.14 with `cassandra-driver`.** Python 3.15 does not work yet: the driver has no prebuilt package for it, and pip fails with `'ev.h' file not found`.
  ```bash
  python3.12 -m venv .venv
  source .venv/bin/activate
  pip install cassandra-driver
  ```
* **Wait until the node accepts queries** (prints `ready`):
  ```bash
  docker compose up -d
  until docker exec cassandra cqlsh -e "SELECT now() FROM system.local" >/dev/null 2>&1; do sleep 5; done; echo ready
  ```

---

## 2. Run

Run from the repository folder, with the virtual environment active:

```bash
mkdir -p evidence
python phase3.py check 2>&1 | tee evidence/00_check.txt     # sanity check: expects 3,846,145 rows
python phase3.py q6    2>&1 | tee evidence/q6_join.txt
python phase3.py q7    2>&1 | tee evidence/q7_skew.txt      # loads 400,000 test rows the first time (~1 min)
python phase3.py q8    2>&1 | tee evidence/q8_caching.txt
python phase3.py q9    2>&1 | tee evidence/q9_pacelc.txt
python phase3.py q10   2>&1 | tee evidence/q10_new.txt
```

* Each command prints its output and saves a copy under `evidence/`. Those files are the evidence appendix.
* The script connects to Cassandra on `127.0.0.1:9042` and runs `nodetool` / `cqlsh` inside the container itself (`docker exec cassandra ...`).
* Cassandra has no `EXPLAIN`. The "plan" in the output is the query trace, the same data as `TRACING ON` in `cqlsh`.
* Total run time is about five minutes. Timings below are from our run and will differ by machine.

---

## 3. What each experiment does and what to look for

### Q6 — Join strategy (`evidence/q6_join.txt`)
* Sends a `JOIN` statement. The parser rejects it: `mismatched input 'JOIN' expecting EOF`.
* Creates a 16-row lookup table (`statcast.pitch_types`) and joins it to one pitcher's 16,357 pitches in the client, two ways:
  * hash join (read the small table once, probe locally): **98 ms**
  * lookup join (one key read per row): **0.58 ms per row**, about 9.5 s extrapolated from 2,000 lookups
* Shows the third option, denormalising: `pitch_name` is already stored next to `pitch_type` on every row.

### Q7 — Skew (`evidence/q7_skew.txt`)
* Times `count(*)` on partitions of 1, 190, 4,509 and 16,357 rows: **0.6, 2.3, 27.5, 76.9 ms**.
* Creates `statcast.skew_demo`: one key `HOT` with 200,000 rows next to 200 keys with 1,000 rows each.
* Scans it as 16 equal token ranges. The range containing `HOT` holds **52% of the rows and takes 50% of the time** (95.0 ms against a median of 6.1 ms).
* `nodetool tablehistograms` shows the largest partition at 7.0 MB against a median of 35 KB.

### Q8 — Caching (`evidence/q8_caching.txt`)
* Clears the key cache and row cache, then runs the same single-partition query three times with tracing.
* Run 1 shows `Partition index found for sstable ...`; runs 2 and 3 show `Key cache hit for sstable ...`.
* `nodetool info`: Key Cache hits go from **765 to 767**. Row Cache capacity is `0 bytes` (off by default).

### Q9 — PACELC (`evidence/q9_pacelc.txt`)
* Prints the default consistency levels: `ONE` in `cqlsh`, `LOCAL_ONE` in the Python driver.
* Creates keyspace `pacelc_demo` with `replication_factor: 3` on the 1-node cluster, which simulates 2 of 3 replicas being unreachable.
* Write and read at `ONE` succeed. At `QUORUM` and `ALL` they fail with `Cannot achieve consistency level ...` (`required_replicas` 2 or 3, `alive_replicas` 1). The driver wraps this error in `NoHostAvailable`.

### Q10 — New features (`evidence/q10_new.txt`)
* **Tombstones** (scratch table `statcast.p3_scratch`):
  * 500 rows inserted with `NULL` read back as `500 live rows and 500 tombstone cells`
  * 500 rows inserted with `UNSET_VALUE` read back with `0 tombstone cells`
  * 500 rows inserted and 400 deleted read back as `100 live rows and 400 tombstone cells`
* **Memtable → SSTable → compaction**: SSTable count goes from 0 to 2 after two flushes, then to 1 after `nodetool compact` (25,945 → 17,765 bytes). The same three reads then show 0 tombstones. The script sets `gc_grace_seconds` to 0 for the compaction and restores the default afterwards.
* **Bloom filter**: a query for a pitcher that does not exist shows `Bloom filter allows skipping sstable ...` and reads 0 SSTables.

---

## 4. What the script creates, and how to remove it

The main table `statcast.pitches_by_player` is only read. The script adds three small tables and one keyspace:

```bash
docker exec cassandra cqlsh -e "DROP TABLE IF EXISTS statcast.pitch_types; DROP TABLE IF EXISTS statcast.skew_demo; DROP TABLE IF EXISTS statcast.p3_scratch; DROP KEYSPACE IF EXISTS pacelc_demo;"
```

---

## 5. Limits of these tests

* **Single node.** Q7 shows one token range dominating, not one machine. Q9 simulates missing replicas with a replication factor larger than the cluster; a stale read cannot be observed on one node.
* **Extrapolation.** The 9.5 s lookup-join figure in Q6 is extrapolated from 2,000 lookups.

---

## 6. Troubleshooting

* `No nodes present in the cluster` or `NoHostAvailable` right after starting: the node is still starting. Wait for `ready` (section 1).
* `No module named 'cassandra'`: the virtual environment is not active. Run `source .venv/bin/activate`.
* Stop the container with `docker compose stop`, not `down`. The compose file has no volume, so `down` discards the loaded data.
