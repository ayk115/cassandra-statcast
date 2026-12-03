#!/usr/bin/env python3
"""
phase3.py - Phase 3 mapping experiments, questions 6-10, for Cassandra 5.0 (table statcast.pitches_by_player).

Run one experiment at a time and keep the output as your evidence file:

    python phase3.py check 2>&1 | tee evidence/00_check.txt     # step 0: data there? tombstones?
    python phase3.py q6    2>&1 | tee evidence/q6_join.txt
    python phase3.py all                                        # everything, about 5 minutes

Experiments: check q6 q7 q8 q9 q10
Cassandra has no EXPLAIN. The "plan" printed here is the query trace (same data as TRACING ON in cqlsh).
"""
import collections
import logging
import re
import shlex
import statistics
import subprocess
import sys
import time
import traceback

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.query import UNSET_VALUE, SimpleStatement

logging.getLogger("cassandra").setLevel(logging.ERROR)   # server warnings are printed by run() instead

HOST, PORT = "127.0.0.1", 9042
CONTAINER = "cassandra"                 # container_name in docker-compose.yml
T = "statcast.pitches_by_player"

# Partitions picked from the CSV (rows = pitches thrown by that pitcher, 2021-2025)
BIG = "Cease, Dylan"            # largest partition: 16,357 rows in 177 games
P90 = "Okert, Steven"           # 4,509 rows
MEDIAN = "Cole, A.J."           # 190 rows (the median partition)
TINY = "Shepherd, Chandler"     # 1 row
WARM = "Wheeler, Zack"          # 15,785 rows; only q8 touches it, so it starts "cold"

MIN_TOKEN, MAX_TOKEN = -2**63, 2**63 - 1
READ_RE = re.compile(r"Read (\d+) live rows and (\d+) tombstone cells")


# ----------------------------------------------------------------------------- helpers
def banner(title):
    print("\n" + "=" * 100 + "\n" + title + "\n" + "=" * 100)


def docker(*args, grep=None):
    """Run a command inside the Cassandra container and print its output (optionally filtered)."""
    cmd = ["docker", "exec", CONTAINER, *args]
    print("\n$ " + shlex.join(cmd))
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=900)
    except Exception as e:                       # docker missing, timeout, ...
        print(f"   (could not run it: {e})")
        return ""
    out = p.stdout + p.stderr
    for line in out.splitlines():
        if grep is None or any(g.lower() in line.lower() for g in grep):
            print("   " + line)
    return out


def nodetool(*args, grep=None):
    return docker("nodetool", *args, grep=grep)


def print_trace(traces, raw=False):
    """Print the trace as a 'plan'. raw=True prints every event; otherwise repeated events are collapsed."""
    events = [e for t in traces for e in t.events]
    live = tomb = 0
    steps = {}                                   # activity with digits masked -> [count, first example, stage]
    for e in events:
        m = READ_RE.search(e.description)
        if m:
            live += int(m.group(1))
            tomb += int(m.group(2))
        stage = re.sub(r"[-:]?\d+$", "", e.thread_name or "")
        if raw:
            us = int(e.source_elapsed.total_seconds() * 1e6) if e.source_elapsed is not None else 0
            print(f"      {us:>9} us | {stage:<26} | {e.description[:150]}")
        else:
            steps.setdefault(re.sub(r"\d+", "#", e.description), [0, e.description, stage])[0] += 1
    for count, example, stage in steps.values():
        print(f"      {count:>4}x | {stage:<26} | {example[:150]}")
    server_ms = sum(t.duration.total_seconds() for t in traces if t.duration) * 1000
    print(f"   trace: {len(events)} events, {server_ms:.1f} ms on the server | "
          f"rows READ from storage: {live:,} live rows + {tomb:,} tombstone cells")
    return {"live": live, "tomb": tomb, "server_ms": server_ms}


def run(s, cql, label="", trace=False, raw=False, show=0, cl=None, fetch_size=5000, timeout=60.0):
    """Execute one statement, pull every page, print rows / time / (optional) trace. Returns None on error."""
    print(f"\n-- {label}\n   {cql}")
    stmt = SimpleStatement(cql, fetch_size=fetch_size, consistency_level=cl)
    t0 = time.perf_counter()
    try:
        rs = s.execute(stmt, trace=trace, timeout=timeout)
        rows = list(rs)                          # drains all pages
    except Exception as e:
        ms = (time.perf_counter() - t0) * 1000
        print(f"   !! {type(e).__name__} after {ms:,.0f} ms: {str(e)[:700]}")
        return None
    ms = (time.perf_counter() - t0) * 1000
    print(f"   -> {len(rows):,} row(s) returned in {ms:,.1f} ms (client wall time)")
    for r in rows[:show]:
        print(f"      {r}")
    warnings = rs.response_future.warnings or []
    if warnings:
        print(f"   server warnings: {len(warnings)}, first one: {warnings[0][:230]}")
    result = {"rows": rows, "ms": ms, "live": None, "tomb": None}
    if trace:
        try:
            result.update(print_trace(rs.get_all_query_traces(max_wait_sec_per=15), raw=raw))
        except Exception as e:
            print(f"   (trace not available: {e})")
    return result


def timeit(s, cql, n=7, fetch_size=5000):
    """Median client wall time in ms over n runs (all pages pulled). Returns (median_ms, rows_of_last_run)."""
    stmt = SimpleStatement(cql, fetch_size=fetch_size)
    times, rows = [], []
    try:
        for _ in range(n):
            t0 = time.perf_counter()
            rows = list(s.execute(stmt, timeout=60.0))
            times.append((time.perf_counter() - t0) * 1000)
    except Exception as e:
        print(f"   !! {type(e).__name__}: {str(e)[:300]}")
        return float("nan"), []
    return statistics.median(times), rows


def token_slices(n):
    """Cut the Murmur3 ring into n equal (lo, hi] slices: token(pk) > lo AND token(pk) <= hi."""
    step = 2**64 // n
    cuts = [MIN_TOKEN + i * step for i in range(n)] + [MAX_TOKEN]
    return list(zip(cuts[:-1], cuts[1:]))


def sliced_count(s, table, pk, n=64, extra="", concurrency=8):
    """Full-table count(*) as n token-range queries (one big count(*) would hit the 10 s range timeout)."""
    ps = s.prepare(f"SELECT count(*) FROM {table} WHERE token({pk}) > ? AND token({pk}) <= ? {extra}")
    t0 = time.perf_counter()
    results = execute_concurrent_with_args(s, ps, token_slices(n), concurrency=concurrency)
    total = sum(r.result_or_exc.one()[0] for r in results)
    return total, time.perf_counter() - t0


def scratch(s):
    s.execute("CREATE TABLE IF NOT EXISTS statcast.p3_scratch (k text, i int, v text, PRIMARY KEY (k, i))")


# ----------------------------------------------------------------------------- step 0
def check(s, cluster):
    banner("STEP 0 - is the data there, and did the loader leave tombstones behind?")
    nodetool("status")
    r = run(s, f"SELECT game_pk, pitch_type, release_speed FROM {T} WHERE player_name = '{BIG}' LIMIT 100",
            "100 rows of the largest partition, traced", trace=True)
    if r and r["live"]:
        per_row = r["tomb"] / r["live"]
        print(f"\n   tombstone cells per live row: {per_row:.2f}")
        if per_row > 0.5:
            print("   ==> every NULL the loader bound (None) was stored as a tombstone. Save this output, then purge them\n"
                  "       (ALTER TABLE ... gc_grace_seconds = 0; nodetool flush; nodetool compact) before timing anything.")
    try:
        total, secs = sliced_count(s, T, "player_name")
        print(f"\n   total rows: {total:,} (the CSV has 3,846,145) - counted in {secs:.1f} s as 64 token slices, 8 at a time")
    except Exception as e:
        print(f"\n   !! row count failed: {type(e).__name__}: {str(e)[:300]}")
    nodetool("tablestats", T, grep=["sstable count", "space used (live)", "number of partitions", "tombstones per slice"])
    docker("sh", "-c", "/opt/cassandra/tools/bin/sstablemetadata /var/lib/cassandra/data/statcast/pitches_by_player-*/*-Data.db",
           grep=["sstable:", "droppable tombstones", "totalrows"])


# ----------------------------------------------------------------------------- Q6 joins
def q6(s, cluster):
    banner("Q6 JOIN STRATEGY - there is no join; what replaces the broadcast-vs-shuffle decision?")
    s.execute("CREATE TABLE IF NOT EXISTS statcast.pitch_types (code text PRIMARY KEY, family text)")
    families = {"FF": "fastball", "SI": "fastball", "FC": "fastball", "FA": "fastball",
                "SL": "breaking", "ST": "breaking", "SV": "breaking", "CU": "breaking", "KC": "breaking", "CS": "breaking",
                "CH": "offspeed", "FS": "offspeed", "FO": "offspeed", "SC": "offspeed", "KN": "offspeed", "EP": "offspeed"}
    for code, family in families.items():
        s.execute("INSERT INTO statcast.pitch_types (code, family) VALUES (%s, %s)", (code, family))

    run(s, f"SELECT family, count(*) FROM {T} JOIN statcast.pitch_types ON pitch_type = code "
           f"WHERE player_name = '{BIG}' GROUP BY family", "what we would write in Spark SQL")

    fact = f"SELECT pitch_type FROM {T} WHERE player_name = '{BIG}'"
    print("\n-- option 1, 'broadcast' join done by the client: read the small table once, hash it, probe locally")
    t0 = time.perf_counter()
    dim = {r.code: r.family for r in s.execute("SELECT code, family FROM statcast.pitch_types")}
    out = collections.Counter(dim.get(r.pitch_type, "unknown") for r in s.execute(SimpleStatement(fact, fetch_size=5000)))
    ms_hash = (time.perf_counter() - t0) * 1000
    n_fact = sum(out.values())
    print(f"   2 statements, {n_fact:,} fact rows joined in {ms_hash:.0f} ms -> {dict(out)}")

    print("-- option 2, lookup join: one key read on the small table per fact row (first 2,000 rows only)")
    probe = s.prepare("SELECT family FROM statcast.pitch_types WHERE code = ?")
    rows = list(s.execute(SimpleStatement(fact + " LIMIT 2000", fetch_size=5000)))
    t0 = time.perf_counter()
    out = collections.Counter()
    for r in rows:
        hit = s.execute(probe, (r.pitch_type,)).one() if r.pitch_type else None
        out[hit.family if hit else "unknown"] += 1
    ms_loop = (time.perf_counter() - t0) * 1000
    per_row = ms_loop / max(len(rows), 1)
    print(f"   {len(rows):,} lookups in {ms_loop:.0f} ms = {per_row:.2f} ms per row "
          f"-> all {n_fact:,} rows would take about {per_row * n_fact / 1000:.1f} s (option 1 took {ms_hash / 1000:.1f} s)")

    run(s, f"SELECT pitch_type, pitch_name FROM {T} WHERE player_name = '{BIG}' LIMIT 3",
        "option 3, denormalise: the CSV already stores pitch_name next to pitch_type in every row (join paid at write time)", show=3)


# ----------------------------------------------------------------------------- Q7 skew
HOT_ROWS, COLD_KEYS, COLD_ROWS = 200_000, 200, 1_000


def q7(s, cluster):
    banner("Q7 SKEW - does one hot key dominate the work?")
    print("-- natural skew in our table (rows per pitcher): read time follows partition size")
    for name in (TINY, MEDIAN, P90, BIG):
        ms, rows = timeit(s, f"SELECT count(*) FROM {T} WHERE player_name = '{name}'")
        print(f"   {name:<22}{(rows[0][0] if rows else 0):>8,} rows   count(*) median {ms:>8.1f} ms")

    print(f"\n-- artificial skew: key 'HOT' with {HOT_ROWS:,} rows next to {COLD_KEYS} keys with {COLD_ROWS:,} rows each")
    s.execute("CREATE TABLE IF NOT EXISTS statcast.skew_demo (k text, i int, v text, PRIMARY KEY (k, i))")
    last_row = f"SELECT i FROM statcast.skew_demo WHERE k = 'cold-{COLD_KEYS - 1:03d}' AND i = {COLD_ROWS - 1}"
    if s.execute(last_row).one() is None:                                 # not loaded yet
        ins = s.prepare("INSERT INTO statcast.skew_demo (k, i, v) VALUES (?, ?, ?)")
        keys = [("HOT", HOT_ROWS)] + [(f"cold-{c:03d}", COLD_ROWS) for c in range(COLD_KEYS)]
        t0 = time.perf_counter()
        for key, n in keys:
            for start in range(0, n, 10_000):
                batch = [(key, i, "x" * 20) for i in range(start, min(start + 10_000, n))]
                execute_concurrent_with_args(s, ins, batch, concurrency=64)
        print(f"   loaded {HOT_ROWS + COLD_KEYS * COLD_ROWS:,} rows in {time.perf_counter() - t0:.0f} s")
    nodetool("flush", "statcast", "skew_demo")

    hot_token = s.execute("SELECT token(k) FROM statcast.skew_demo WHERE k = 'HOT' LIMIT 1").one()[0]
    ps = s.prepare("SELECT count(*) FROM statcast.skew_demo WHERE token(k) > ? AND token(k) <= ?")
    sliced_count(s, "statcast.skew_demo", "k", n=16)                      # warm-up pass, not reported
    print("\n-- scan the table as 16 equal token ranges (what 16 Spark tasks reading Cassandra would each get)")
    stats = []
    for idx, (lo, hi) in enumerate(token_slices(16)):
        t0 = time.perf_counter()
        n = s.execute(ps, (lo, hi)).one()[0]
        ms = (time.perf_counter() - t0) * 1000
        stats.append((n, ms))
        print(f"   range {idx:>2}: {n:>8,} rows {ms:>9.1f} ms" + ("   <-- contains token(HOT)" if lo < hot_token <= hi else ""))
    rows_total, ms_total = sum(n for n, _ in stats), sum(ms for _, ms in stats)
    hot_n, hot_ms = max(stats)
    print(f"   hottest range: {hot_n / rows_total:.0%} of the rows, {hot_ms / ms_total:.0%} of the scan time; "
          f"median range {statistics.median(ms for _, ms in stats):.1f} ms")

    for key in ("HOT", "cold-000"):
        ms, rows = timeit(s, f"SELECT count(*) FROM statcast.skew_demo WHERE k = '{key}'")
        print(f"   count(*) WHERE k = '{key}': {(rows[0][0] if rows else 0):>8,} rows, median {ms:.1f} ms")
    nodetool("getendpoints", "statcast", "skew_demo", "HOT")
    nodetool("tablehistograms", "statcast", "skew_demo")


# ----------------------------------------------------------------------------- Q8 caching
def q8(s, cluster):
    banner("Q8 CACHING - is anything reused between runs, and can we see it being used?")
    nodetool("invalidatekeycache")
    nodetool("invalidaterowcache")
    nodetool("info", grep=["key cache", "row cache", "chunk cache"])
    cql = f"SELECT game_pk, pitch_type, release_speed FROM {T} WHERE player_name = '{WARM}' LIMIT 50"
    for i in (1, 2, 3):
        run(s, cql, f"run {i} of the same query (look for 'Partition index found' vs 'Key cache hit' / 'Row cache hit')",
            trace=True, raw=True)
    nodetool("info", grep=["key cache", "row cache", "chunk cache"])
    ms, _ = timeit(s, cql, n=21)
    print(f"\n   median of 21 warm runs: {ms:.2f} ms")
    docker("cqlsh", "-e", f"DESCRIBE TABLE {T}", grep=["caching"])


# ----------------------------------------------------------------------------- Q9 PACELC
def q9(s, cluster):
    banner("Q9 PACELC - consistency is chosen per request; what happens when replicas are missing?")
    print("   Python driver default consistency level:",
          ConsistencyLevel.value_to_name[cluster.profile_manager.default.consistency_level])
    docker("cqlsh", "-e", "CONSISTENCY")
    nodetool("status")
    s.execute("DROP KEYSPACE IF EXISTS pacelc_demo")
    run(s, "CREATE KEYSPACE IF NOT EXISTS pacelc_demo WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}",
        "a keyspace that wants 3 replicas on a 1-node cluster = 2 of 3 replicas permanently unreachable")
    run(s, "CREATE TABLE IF NOT EXISTS pacelc_demo.kv (k int PRIMARY KEY, v text)", "table")
    for name in ("ONE", "QUORUM", "ALL"):
        level = getattr(ConsistencyLevel, name)
        run(s, f"INSERT INTO pacelc_demo.kv (k, v) VALUES (1, 'written at {name}')", f"WRITE at consistency {name}", cl=level)
        run(s, "SELECT k, v FROM pacelc_demo.kv WHERE k = 1", f"READ  at consistency {name}", cl=level, show=1)


# ----------------------------------------------------------------------------- Q10 new things
def q10(s, cluster):
    banner("Q10 NEW THINGS - the LSM storage engine: tombstones, memtable -> SSTable -> compaction, bloom filters")
    scratch(s)
    run(s, "ALTER TABLE statcast.p3_scratch WITH gc_grace_seconds = 864000", "reset the scratch table to the default gc_grace")
    ins = s.prepare("INSERT INTO statcast.p3_scratch (k, i, v) VALUES (?, ?, ?)")
    delete = s.prepare("DELETE FROM statcast.p3_scratch WHERE k = ? AND i = ?")
    execute_concurrent_with_args(s, ins, [("null", i, None) for i in range(500)])            # what init.py does
    execute_concurrent_with_args(s, ins, [("unset", i, UNSET_VALUE) for i in range(500)])    # the fix
    execute_concurrent_with_args(s, ins, [("deleted", i, "x") for i in range(500)])
    execute_concurrent_with_args(s, delete, [("deleted", i) for i in range(400)])
    queries = [("500 rows inserted with v = None", "SELECT * FROM statcast.p3_scratch WHERE k = 'null'"),
               ("500 rows inserted with v = UNSET_VALUE", "SELECT * FROM statcast.p3_scratch WHERE k = 'unset'"),
               ("500 rows inserted, 400 of them deleted", "SELECT * FROM statcast.p3_scratch WHERE k = 'deleted'")]
    print("\n-- 1. a NULL and a DELETE are both WRITES (tombstones) that every later read has to step over")
    for label, cql in queries:
        run(s, cql, label, trace=True)

    print("\n-- 2. memtable -> immutable SSTable files -> compaction")
    stats = ["sstable count", "memtable cell count", "space used (live)"]
    nodetool("tablestats", "statcast.p3_scratch", grep=stats)
    nodetool("flush", "statcast", "p3_scratch")
    execute_concurrent_with_args(s, ins, [("second-flush", i, "x") for i in range(500)])
    nodetool("flush", "statcast", "p3_scratch")
    nodetool("tablestats", "statcast.p3_scratch", grep=stats)
    docker("sh", "-c", "ls -l /var/lib/cassandra/data/statcast/p3_scratch-*/")
    run(s, "ALTER TABLE statcast.p3_scratch WITH gc_grace_seconds = 0", "let compaction drop tombstones immediately")
    time.sleep(2)
    nodetool("compact", "statcast", "p3_scratch")
    run(s, "ALTER TABLE statcast.p3_scratch WITH gc_grace_seconds = 864000", "back to the default, so reads count tombstones again")
    nodetool("tablestats", "statcast.p3_scratch", grep=stats)
    print("\n-- same three reads after compaction: the tombstones are physically gone")
    for label, cql in queries:
        run(s, cql, label, trace=True)

    run(s, f"SELECT * FROM {T} WHERE player_name = 'Nobody, Mister'",
        "3. bloom filter: a key that does not exist is answered without touching the data file", trace=True, raw=True)
    nodetool("tablestats", T, grep=["bloom filter"])


# ----------------------------------------------------------------------------- main
EXPERIMENTS = {"check": check, "q6": q6, "q7": q7, "q8": q8, "q9": q9, "q10": q10}


def main():
    names = [a.lower() for a in sys.argv[1:] if not a.startswith("--")] or ["check"]
    if "all" in names:
        names = list(EXPERIMENTS)
    unknown = [n for n in names if n not in EXPERIMENTS]
    if unknown:
        sys.exit(f"unknown experiment(s) {unknown}; choose from {list(EXPERIMENTS)}")
    cluster = Cluster([HOST], port=PORT)
    session = cluster.connect()
    session.default_timeout = 60.0      # the client waits long enough that any timeout we see is the SERVER's
    try:
        for name in names:
            try:
                EXPERIMENTS[name](session, cluster)
            except Exception:
                print(f"\n!! {name} stopped early:")
                traceback.print_exc(file=sys.stdout)
    finally:
        cluster.shutdown()


if __name__ == "__main__":
    main()