#!/usr/bin/env python3
"""BM-02.c: log bytes for one updated row that stays on its page, with full old rows, page images counted apart.

Run inside ci/with_postgres.py with TYN_PG_OPTIONS='-c wal_level=logical'. The argument names the report file.
It counts bytes and times nothing, so any host with the pinned PostgreSQL gives the same answer.
"""

import json
import os
from pathlib import Path
import re
import subprocess
import sys

WIDTHS = (16, 40, 100, 400, 1000)
ROWS = 1000
RECORD = re.compile(r"^rmgr: Heap\s+len \(rec/tot\):\s*(\d+)/\s*\d+,.*?desc: (HOT_UPDATE|UPDATE)\b(.*)$", re.M)


def limit(width):
    return 2 * width + 120


def pad_length(width):
    """id takes 8 bytes and n takes 4; a short text has a 1-byte header, a longer one 4 bytes."""
    return width - 13 if width - 13 <= 126 else width - 16


def update_bytes(dump, locator):
    """Record bytes, page image excluded, of each update of one relation; and how many left their page or carry an image."""
    sizes, other = [], 0
    for size, operation, rest in RECORD.findall(dump):
        if f"rel {locator} " not in rest:
            continue
        if operation == "HOT_UPDATE" and not re.search(r"\bFP[WI]\b", rest):
            sizes.append(int(size))
        else:
            other += 1
    return sizes, other


def measure(sql, waldump, width):
    table = f"w{width}"
    sql(f"CREATE TABLE {table}(id bigint PRIMARY KEY, n integer NOT NULL, pad text NOT NULL) "
        "WITH (fillfactor = 30, autovacuum_enabled = false)")
    sql(f"ALTER TABLE {table} ALTER COLUMN pad SET STORAGE EXTERNAL")
    sql(f"ALTER TABLE {table} REPLICA IDENTITY FULL")
    sql(f"INSERT INTO {table} SELECT g, 0, repeat('x', {pad_length(width)}) FROM generate_series(1, {ROWS}) g")
    stored = int(sql(f"SELECT max(pg_column_size(t.*)) - 24 FROM {table} t"))
    sql(f"VACUUM {table}")
    sql("CHECKPOINT")
    sql(f"UPDATE {table} SET n = n + 1")  # takes the page images, so the measured pass has none
    locator = sql("SELECT format('%s/%s/%s', COALESCE(NULLIF(c.reltablespace, 0), d.dattablespace), d.oid, "
                  f"pg_relation_filenode(c.oid)) FROM pg_class c, pg_database d WHERE c.relname = '{table}' "
                  "AND d.datname = current_database()")
    start = sql("SELECT pg_current_wal_insert_lsn()")
    sql(f"UPDATE {table} SET n = n + 1")
    end = sql("SELECT pg_current_wal_insert_lsn()")
    sql("SELECT pg_switch_wal()")
    sizes, other = update_bytes(waldump(start, end), locator)
    entry = {"row_bytes": stored, "records": len(sizes), "left_page_or_imaged": other, "limit_bytes": limit(width)}
    if stored != width or len(sizes) != ROWS or other:
        return {**entry, "status": "pending", "reason": "not every row of the stated width was updated on its page"}
    mean = sum(sizes) / len(sizes)
    return {**entry, "mean_bytes": mean, "max_bytes": max(sizes), "status": "match" if mean <= limit(width) else "mismatch"}


def report(sql, waldump):
    widths = {str(width): measure(sql, waldump, width) for width in WIDTHS}
    states = [entry["status"] for entry in widths.values()]
    status = next((state for state in ("mismatch", "pending") if state in states), "match")
    return {"status": status, "rows": ROWS, "widths": widths}


def main():
    def sql(query):
        return subprocess.run(["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-c", query], check=True,
                              capture_output=True, text=True, timeout=120).stdout.strip()

    def waldump(start, end):
        return subprocess.run(["pg_waldump", "-p", Path(os.environ["TYN_PG_DATA"]) / "pg_wal", "-s", start, "-e", end],
                              check=True, capture_output=True, text=True, timeout=120).stdout

    result = report(sql, waldump)
    Path(sys.argv[1]).write_text(json.dumps(result, indent=1) + "\n", encoding="utf-8")
    print(json.dumps({"status": result["status"]}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
