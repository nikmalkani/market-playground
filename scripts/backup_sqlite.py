#!/usr/bin/env python3
"""Back up the collector database locally or to one S3 object.

For a local backup, the first run creates a consistent full copy. Later runs
append rows whose IDs are newer than the last row in the backup.
"""

from __future__ import annotations

from contextlib import closing
import os
from pathlib import Path
import shutil
import sqlite3
import sys


TABLES = ("spx_market_snapshots", "spx_option_snapshots")
BATCH_SIZE = 10_000
MIN_FREE_BYTES_AFTER_SNAPSHOT = 1024**3


def sqlite_path_from_env(repo_dir: Path) -> Path:
    raw = os.environ.get("DB_URL", f"sqlite:///{repo_dir / 'spx_options.db'}")
    if not raw.startswith("sqlite:///"):
        raise ValueError(f"backup_sqlite.py only supports sqlite DB_URL values. Got: {raw!r}")
    path = raw[len("sqlite:///") :]
    if raw.startswith("sqlite:////"):
        path = "/" + raw[len("sqlite:////") :]
    return Path(path or repo_dir / "spx_options.db").expanduser()


def table_columns(conn: sqlite3.Connection, table: str) -> list[str]:
    rows = conn.execute(f'PRAGMA table_info("{table}")').fetchall()
    if not rows:
        raise ValueError(f"Missing expected SQLite table: {table}")
    return [str(row[1]) for row in rows]


def validate_schema(source: sqlite3.Connection, backup: sqlite3.Connection, table: str) -> list[str]:
    source_columns = table_columns(source, table)
    backup_columns = table_columns(backup, table)
    if source_columns != backup_columns:
        raise ValueError(
            f"Schema mismatch for {table}; source={source_columns!r}, backup={backup_columns!r}"
        )
    if "id" not in source_columns or "snapshot_ts" not in source_columns:
        raise ValueError(f"{table} must contain id and snapshot_ts for incremental backup")
    return source_columns


def append_new_rows(source: sqlite3.Connection, backup: sqlite3.Connection, table: str, columns: list[str]) -> int:
    last_id = backup.execute(f'SELECT COALESCE(MAX("id"), 0) FROM "{table}"').fetchone()[0]
    quoted = ", ".join(f'"{column}"' for column in columns)
    placeholders = ", ".join("?" for _ in columns)
    query = f'SELECT {quoted} FROM "{table}" WHERE "id" > ? ORDER BY "id"'
    insert = f'INSERT INTO "{table}" ({quoted}) VALUES ({placeholders})'
    inserted = 0
    cursor = source.execute(query, (last_id,))
    while True:
        rows = cursor.fetchmany(BATCH_SIZE)
        if not rows:
            break
        backup.executemany(insert, rows)
        inserted += len(rows)
    return inserted


def run(source_path: Path, backup_path: Path) -> dict[str, object]:
    if not source_path.is_file():
        raise FileNotFoundError(f"SQLite DB not found at {source_path}")
    backup_path.parent.mkdir(parents=True, exist_ok=True)
    source = sqlite3.connect(f"file:{source_path}?mode=ro", uri=True)
    try:
        if not backup_path.exists() or backup_path.stat().st_size == 0:
            # SQLite's online backup API creates a consistent initial copy.
            backup = sqlite3.connect(backup_path)
            try:
                source.backup(backup)
            finally:
                backup.close()
            return {"mode": "initial", "inserted": 0, "path": str(backup_path)}

        backup = sqlite3.connect(backup_path)
        try:
            counts = {}
            with backup:
                for table in TABLES:
                    columns = validate_schema(source, backup, table)
                    counts[table] = append_new_rows(source, backup, table, columns)
            return {"mode": "incremental", "inserted": counts, "path": str(backup_path)}
        finally:
            backup.close()
    finally:
        source.close()


def publish_s3_snapshot(snapshot: Path, bucket: str, key: str) -> None:
    import boto3
    from boto3.s3.transfer import TransferConfig

    # S3 publishes the replacement only after the upload completes.
    boto3.client("s3").upload_file(
        str(snapshot),
        bucket,
        key,
        ExtraArgs={"ChecksumAlgorithm": "CRC32"},
        Config=TransferConfig(use_threads=False),
    )


def upload_s3_backup(source_path: Path, backup_path: Path, uri: str) -> None:
    import fcntl

    bucket, _, key = uri.removeprefix("s3://").partition("/")
    if not uri.startswith("s3://") or not bucket or not key or key.endswith("/"):
        raise ValueError("S3_BACKUP_URI must name one object, such as s3://bucket/spx-options.sqlite")

    backup_path.parent.mkdir(parents=True, exist_ok=True)
    stage = backup_path.resolve().with_name(f".{backup_path.name}.s3-staging")
    lock_path = stage.with_name(f"{stage.name}.lock")
    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        # A killed process releases its lock but can leave the staged copy behind.
        if stage.exists():
            shutil.rmtree(stage)
        with closing(sqlite3.connect(source_path.resolve().as_uri() + "?mode=ro", uri=True)) as source:
            page_count = source.execute("PRAGMA page_count").fetchone()[0]
            page_size = source.execute("PRAGMA page_size").fetchone()[0]
        required = page_count * page_size + MIN_FREE_BYTES_AFTER_SNAPSHOT
        if shutil.disk_usage(stage.parent).free < required:
            raise OSError("Insufficient free disk space to stage an S3 backup with 1 GiB of headroom")

        stage.mkdir(mode=0o700)
        try:
            snapshot = stage / "snapshot.sqlite"
            run(source_path, snapshot)
            with closing(sqlite3.connect(snapshot.as_uri() + "?mode=ro", uri=True)) as db:
                if db.execute("PRAGMA quick_check(1)").fetchall() != [("ok",)]:
                    raise sqlite3.DatabaseError("Staged SQLite snapshot failed its integrity check")
                for table in TABLES:
                    if db.execute(f'SELECT MAX(id) FROM "{table}"').fetchone()[0] is None:
                        raise sqlite3.DatabaseError(f"Staged SQLite snapshot has no rows in {table}")
            publish_s3_snapshot(snapshot, bucket, key)
        finally:
            shutil.rmtree(stage)


def main() -> int:
    repo_dir = Path(__file__).resolve().parent.parent
    source_path = sqlite_path_from_env(repo_dir)
    backup_path = Path(os.environ.get("BACKUP_PATH", repo_dir / "backups/sqlite/spx_options.db.backup"))
    s3_uri = os.environ.get("S3_BACKUP_URI")
    if s3_uri:
        upload_s3_backup(source_path, backup_path, s3_uri)
        print("Uploaded the latest SQLite snapshot to S3")
        return 0
    result = run(source_path, backup_path)
    print(result)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"backup_sqlite.py: {exc}", file=sys.stderr)
        raise SystemExit(1)
