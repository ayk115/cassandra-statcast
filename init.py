#!/usr/bin/env python3
"""
init_and_load.py
================
Single script to:
1. Connect to local Cassandra (127.0.0.1:9042).
2. Create the 'statcast' keyspace and table (pitches_by_player).
3. Stream and ingest Statcast CSV data in concurrent batches.
4. Run verification queries to confirm data integrity.

Usage:
    python init_and_load.py
"""

import os
import sys
import csv
import time
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.util import Date


# -----------------------------------------------------------------------------
# Configuration
# -----------------------------------------------------------------------------
HOST = "127.0.0.1"
PORT = 9042
KEYSPACE = "statcast"
CSV_FILENAME = "statcast_multiseason.csv"
BATCH_SIZE = 1000
CONCURRENCY = 50

DDL_KEYSPACE = f"""
CREATE KEYSPACE IF NOT EXISTS {KEYSPACE}
WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}};
"""

DDL_TABLE = f"""
CREATE TABLE IF NOT EXISTS {KEYSPACE}.pitches_by_player (
    game_pk bigint,
    at_bat_number bigint,
    pitch_number bigint,
    game_year bigint,
    game_date date,
    pitch_type text,
    pitch_name text,
    player_name text,
    pitcher bigint,
    batter bigint,
    stand text,
    p_throws text,
    home_team text,
    away_team text,
    home_score bigint,
    away_score bigint,
    inning bigint,
    inning_topbot text,
    outs_when_up bigint,
    balls bigint,
    strikes bigint,
    release_speed double,
    effective_speed double,
    release_spin_rate bigint,
    release_extension double,
    spin_axis bigint,
    launch_speed double,
    launch_angle bigint,
    hit_distance_sc bigint,
    events text,
    description text,
    zone bigint,
    pfx_x double,
    pfx_z double,
    plate_x double,
    plate_z double,
    bat_speed double,
    swing_length double,
    delta_run_exp double,
    PRIMARY KEY ((player_name), game_pk, at_bat_number, pitch_number)
);
"""

INSERT_CQL = f"""
INSERT INTO {KEYSPACE}.pitches_by_player (
    game_pk, at_bat_number, pitch_number, game_year, game_date, pitch_type,
    pitch_name, player_name, pitcher, batter, stand, p_throws,
    home_team, away_team, home_score, away_score, inning, inning_topbot,
    outs_when_up, balls, strikes, release_speed, effective_speed,
    release_spin_rate, release_extension, spin_axis, launch_speed,
    launch_angle, hit_distance_sc, events, description, zone,
    pfx_x, pfx_z, plate_x, plate_z, bat_speed, swing_length, delta_run_exp
) VALUES (
    ?, ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?,
    ?, ?, ?, ?,
    ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?, ?, ?
)
"""

# -----------------------------------------------------------------------------
# Type Conversion Helpers
# -----------------------------------------------------------------------------
def to_int(v):
    if v is None or v == '' or v == 'null':
        return None
    try:
        return int(float(v))
    except (ValueError, TypeError):
        return None

def to_float(v):
    if v is None or v == '' or v == 'null':
        return None
    try:
        return float(v)
    except (ValueError, TypeError):
        return None

def to_str(v):
    if v is None or v == '' or v == 'null':
        return None
    return str(v).strip()

def to_date(v):
    if v is None or v == '' or v == 'null':
        return None
    try:
        clean = str(v).strip()[:10]
        return Date(clean)
    except Exception:
        return None


# -----------------------------------------------------------------------------
# Main Routine
# -----------------------------------------------------------------------------
def main():
    # Locate statcast_multiseason.csv in the same folder as this script
    script_dir = os.path.dirname(os.path.abspath(__file__))
    csv_path = os.path.join(script_dir, CSV_FILENAME)
    if not os.path.exists(csv_path):
        print(f"Error: '{CSV_FILENAME}' not found in script directory: {script_dir}")
        sys.exit(1)

    print("=" * 70)
    print("EN.601.412/612 Big Data Systems: Cassandra Schema & Data Loader")
    print("=" * 70)
    print(f"Target Cluster: {HOST}:{PORT}")
    print(f"Source Dataset: {csv_path} ({os.path.getsize(csv_path) / (1024*1024):.1f} MB)")
    print("-" * 70)

    # 1. Connect to Cassandra
    print(f"[1/4] Connecting to Cassandra at {HOST}:{PORT}...")
    try:
        cluster = Cluster([HOST], port=PORT)
        session = cluster.connect()
    except Exception as e:
        print(f"Error connecting to Cassandra: {e}")
        print("Ensure Cassandra Docker container is running ('docker ps').")
        sys.exit(1)

    # 2. Setup Schema
    print(f"[2/4] Initializing keyspace '{KEYSPACE}' and table 'pitches_by_player'...")
    session.execute(DDL_KEYSPACE)
    session.set_keyspace(KEYSPACE)
    session.execute(DDL_TABLE)
    print("  Schema successfully verified.")

    # 3. Prepare Insertion
    prepared_stmt = session.prepare(INSERT_CQL)

    # 4. Ingestion Loop
    print(f"[3/4] Streaming and ingesting data from CSV...")
    batch = []
    total_loaded = 0
    start_time = time.time()

    with open(csv_path, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            game_pk = to_int(row.get('game_pk'))
            at_bat_number = to_int(row.get('at_bat_number'))
            pitch_number = to_int(row.get('pitch_number'))
            player_name = to_str(row.get('player_name'))
            if None in (game_pk, at_bat_number, pitch_number, player_name):
                continue

            params = (
                game_pk,
                at_bat_number,
                pitch_number,
                to_int(row.get('game_year')),
                to_date(row.get('game_date')),
                to_str(row.get('pitch_type')),
                to_str(row.get('pitch_name')),
                player_name,
                to_int(row.get('pitcher')),
                to_int(row.get('batter')),
                to_str(row.get('stand')),
                to_str(row.get('p_throws')),
                to_str(row.get('home_team')),
                to_str(row.get('away_team')),
                to_int(row.get('home_score')),
                to_int(row.get('away_score')),
                to_int(row.get('inning')),
                to_str(row.get('inning_topbot')),
                to_int(row.get('outs_when_up')),
                to_int(row.get('balls')),
                to_int(row.get('strikes')),
                to_float(row.get('release_speed')),
                to_float(row.get('effective_speed')),
                to_int(row.get('release_spin_rate')),
                to_float(row.get('release_extension')),
                to_int(row.get('spin_axis')),
                to_float(row.get('launch_speed')),
                to_int(row.get('launch_angle')),
                to_int(row.get('hit_distance_sc')),
                to_str(row.get('events')),
                to_str(row.get('description')),
                to_int(row.get('zone')),
                to_float(row.get('pfx_x')),
                to_float(row.get('pfx_z')),
                to_float(row.get('plate_x')),
                to_float(row.get('plate_z')),
                to_float(row.get('bat_speed')),
                to_float(row.get('swing_length')),
                to_float(row.get('delta_run_exp'))
            )
            batch.append(params)

            if len(batch) >= BATCH_SIZE:
                execute_concurrent_with_args(session, prepared_stmt, batch, concurrency=CONCURRENCY)
                total_loaded += len(batch)
                elapsed = time.time() - start_time
                rate = total_loaded / elapsed if elapsed > 0 else 0
                print(f"  -> Ingested {total_loaded:>9,} rows | {rate:>5.0f} rows/s | Elapsed: {elapsed:>5.1f}s", end="\r")
                batch = []

        # Flush remaining rows
        if batch:
            execute_concurrent_with_args(session, prepared_stmt, batch, concurrency=CONCURRENCY)
            total_loaded += len(batch)

    total_time = time.time() - start_time
    avg_rate = total_loaded / total_time if total_time > 0 else 0
    print(f"\n  [Done] Ingested {total_loaded:,} total rows in {total_time:.1f}s (Average: {avg_rate:.0f} rows/sec)")

    # 4. Verification Queries
    print(f"\n[4/4] Verifying data in Cassandra...")
    sample_rows = list(session.execute(f"SELECT game_pk, at_bat_number, pitch_number, game_year, player_name, pitch_name, release_speed FROM {KEYSPACE}.pitches_by_player LIMIT 3;"))
    print("  Sample records retrieved from Cassandra:")
    for r in sample_rows:
        print(f"    Game: {r.game_pk} | AB #{r.at_bat_number} | Pitch #{r.pitch_number} | Year: {r.game_year} | {r.player_name} ({r.pitch_name}, {r.release_speed} mph)")

    cluster.shutdown()
    print("-" * 70)
    print("Cassandra initialization and data load complete!")
    print("=" * 70)

if __name__ == "__main__":
    main()
