"""Create a database, load the orders test table and print its checksum.

The interface is fixed in docs/testing.md. The connection comes from PGHOST,
PGPORT, PGUSER and PGDATABASE. A database that already has the given name is
dropped first, so every load starts empty.
"""

import argparse
import json
import re
import subprocess
import sys
import tomllib
from pathlib import Path

TOOL = "tyn-orders/1"
VERSIONS = Path(__file__).resolve().parents[2] / "versions.toml"

# One row takes 172 bytes of a page: header 24, id 8, status 4, pad 4 + 128,
# together 168, plus a line pointer of 4. A page has 8192 - 24 = 8168 usable
# bytes and so holds 47 rows. 1 GiB is 131072 pages, and 131072 * 47 = 6160384.
FULL_ROWS = 131072 * 47

# Orders 7, 8 and 9 must exist.
MIN_ROWS = 9
# shortcut: the checksum collects 32 bytes per row in one value of at most 1 GiB,
# hash in groups if a larger table is ever needed.
MAX_ROWS = 33_000_000

SERVER = "SELECT current_setting('server_version');"

CREATE = """
DROP DATABASE IF EXISTS :"db";
CREATE DATABASE :"db" TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER libc LOCALE 'C';
"""

# The content depends only on the seed and the id. With h = sha512('<seed>:<id>'),
# pad is h as 128 hex digits and status is the first byte of h modulo 4. Orders 7,
# 8 and 9 get their fixed status. The ids run from 1 to rows + 1 without 10.
# OFFSET 0 keeps the planner from computing the hash twice.
LOAD = """
BEGIN;
CREATE TABLE orders (id bigint, status integer, pad text NOT NULL);
INSERT INTO orders
SELECT id,
       CASE WHEN id IN (7, 8) THEN 0 WHEN id = 9 THEN NULL ELSE get_byte(h, 0) % 4 END,
       {pad}
FROM (SELECT id, sha512(convert_to(:'seed' || ':' || id, 'UTF8')) AS h
      FROM generate_series(1, :'rows'::bigint + 1) AS id
      WHERE id <> 10
      OFFSET 0) AS source;
ALTER TABLE orders ADD PRIMARY KEY (id);
COMMIT;
VACUUM (FREEZE, ANALYZE) orders;
"""

# --wide puts 16 such hashes of h in pad, 2,048 digits, for the wide-row reads.
PAD = "encode(h, 'hex')"
WIDE_PAD = ("(SELECT string_agg(encode(sha512(h || int4send(n)), 'hex'), '' ORDER BY n) "
            "FROM generate_series(1, 16) AS n)")

# SHA-256 over the SHA-256 of each row in id order. A row is '<id>:<status>:<pad>'
# with 'null' for SQL NULL. An absent row adds nothing, so it differs from NULL.
CHECKSUM = """
SELECT encode(sha256(coalesce(string_agg(
           sha256(convert_to(id || ':' || coalesce(status::text, 'null') || ':' || pad, 'UTF8')),
           ''::bytea ORDER BY id), ''::bytea)), 'hex')
FROM orders;
"""

FACTS = "SELECT count(*), pg_relation_size('orders') FROM orders;"


class UsageError(Exception):
    pass


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise UsageError(message)


def database_name(text):
    if not re.fullmatch(r"tyn_[a-z0-9_]{1,59}", text):
        raise argparse.ArgumentTypeError(
            "the name must be tyn_ and 1 to 59 of a-z, 0-9 and _"
        )
    return text


def row_count(text):
    if not re.fullmatch(r"[0-9]{1,9}", text) or not MIN_ROWS <= int(text) <= MAX_ROWS:
        raise argparse.ArgumentTypeError(f"must be from {MIN_ROWS} to {MAX_ROWS}")
    return int(text)


def psql(sql, database=None, **variables):
    """Run SQL and return its output. Values go in as psql variables, which psql quotes."""
    command = ["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=terse"]
    for name, value in variables.items():
        command += ["-v", f"{name}={value}"]
    if database:
        command += ["-d", database]
    try:
        done = subprocess.run(command, input=sql, capture_output=True, text=True)
    except FileNotFoundError:
        raise UsageError("psql is not installed") from None
    if done.returncode == 2:
        # The text of psql names the host here, so it is not repeated.
        raise ConnectionError("no connection to the server, or the connection was lost")
    if done.returncode != 0:
        raise RuntimeError(f"psql exit code {done.returncode}: {done.stderr.strip()}")
    return done.stdout.strip()


def generate(arguments):
    parser = Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--database", required=True, type=database_name)
    size = parser.add_mutually_exclusive_group(required=True)
    size.add_argument("--rows", type=row_count)
    size.add_argument("--full", action="store_true", help="a table of 1 GiB")
    parser.add_argument("--wide", action="store_true", help="a pad of 2,048 characters in place of 128")
    options = parser.parse_args(arguments)
    rows = FULL_ROWS if options.full else options.rows
    seed = tomllib.loads(VERSIONS.read_text())["fixture"]["seed"]

    try:
        server = psql(SERVER)
    except ConnectionError as error:
        raise UsageError(str(error)) from None
    psql(CREATE, db=options.database)
    psql(LOAD.format(pad=WIDE_PAD if options.wide else PAD), options.database, seed=seed, rows=rows)
    checksum = psql(CHECKSUM, options.database)
    count, heap_bytes = map(int, psql(FACTS, options.database).split("|"))
    if count != rows:
        raise RuntimeError(f"expected {rows} rows, found {count}")
    return {
        "database": options.database,
        "seed": seed,
        "rows": count,
        "heap_bytes": heap_bytes,
        "checksum": checksum,
        "server": server,
    }


def main():
    facts = {}
    try:
        facts = generate(sys.argv[1:])
        code, status = 0, "match"
    except UsageError as error:
        print(f"generate.py: {error}", file=sys.stderr)
        code, status = 2, "usage"
    except (Exception, KeyboardInterrupt) as error:
        print(f"generate.py: {type(error).__name__}: {error}", file=sys.stderr)
        code, status = 4, "unfinished"
    print(json.dumps({"tool": TOOL, "status": status, **facts}))
    return code


if __name__ == "__main__":
    sys.exit(main())
