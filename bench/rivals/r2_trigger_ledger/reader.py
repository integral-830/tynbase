"""Read sealed rival ledgers using one controller connection per clone."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
import uuid

ROOT = Path(__file__).resolve().parents[3]
BATCH = 1000
MAX_BYTES = 512 * 1024 * 1024
SETTINGS = """SET search_path = pg_catalog, pg_temp;
SET DateStyle = 'ISO';
SET IntervalStyle = 'postgres';
SET extra_float_digits = 1;
SET bytea_output = 'hex';
SET TimeZone = 'UTC';
SET standard_conforming_strings = on;
SET statement_timeout = '180s';"""
HOST = """SELECT jsonb_build_object(
    'version', current_setting('server_version'), 'wal_level', current_setting('wal_level'),
    'system_id', (SELECT system_identifier::text FROM pg_control_system()),
    'data_dir', current_setting('data_directory'),
    'controller', session_user = 'tyn_control' AND current_user = 'tyn_control'
        AND coalesce(system_user LIKE 'peer:%', false) AND inet_client_addr() IS NULL
        AND NOT pg_is_in_recovery(),
    'fenced', NOT EXISTS (SELECT FROM pg_stat_activity
        WHERE backend_type = 'client backend' AND pid <> pg_backend_pid())
        AND NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'tyn_agent' AND rolcanlogin)
        AND NOT pg_has_role('tyn_agent', 'tyn_ledger_owner', 'MEMBER')
        AND NOT has_schema_privilege('tyn_agent', 'tyn_capture', 'USAGE, CREATE'),
    'logical_slots', EXISTS (SELECT FROM pg_replication_slots WHERE slot_type = 'logical'),
    'publication', EXISTS (SELECT FROM pg_publication),
    'settings', (SELECT jsonb_object_agg(name, setting) FROM pg_settings WHERE name IN (
        'autovacuum', 'checkpoint_completion_target', 'checkpoint_timeout', 'data_checksums',
        'fsync', 'full_page_writes', 'max_connections', 'max_prepared_transactions',
        'restart_after_crash', 'shared_buffers', 'synchronous_commit', 'wal_buffers',
        'wal_init_zero', 'wal_level', 'wal_recycle', 'work_mem')),
    'prepared', EXISTS (SELECT FROM pg_prepared_xacts),
    'mode', (SELECT mode FROM tyn_capture.installation),
    'gaps', (SELECT count(*) FROM tyn_capture.gaps) + (SELECT count(*) FROM tyn_capture.coverage_gaps));"""
METADATA = """SELECT jsonb_build_object(
    'oid', c.oid::int8, 'schema', n.nspname, 'name', c.relname,
    'ledger_schema', ln.nspname, 'ledger_name', lc.relname,
    'usable_key', r.usable_key, 'key_attnums', r.key_attnums,
    'columns', coalesce((SELECT jsonb_agg(jsonb_build_object(
        'attnum', a.attnum, 'name', a.attname, 'type_oid', a.atttypid::int8,
        'type_sql', format_type(a.atttypid, a.atttypmod),
        'collation', CASE WHEN col.oid IS NULL THEN NULL
            ELSE format('%I.%I', cn.nspname, col.collname) END)
        ORDER BY a.attnum)
        FROM pg_attribute AS a
        LEFT JOIN pg_collation AS col ON col.oid = a.attcollation
        LEFT JOIN pg_namespace AS cn ON cn.oid = col.collnamespace
        WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped), '[]'::jsonb))
    FROM (SELECT DISTINCT logical_oid, ledger_oid, usable_key, key_attnums FROM tyn_capture.relations) AS r
    JOIN pg_class AS c ON c.oid = r.logical_oid
    JOIN pg_namespace AS n ON n.oid = c.relnamespace
    LEFT JOIN pg_class AS lc ON lc.oid = r.ledger_oid
    LEFT JOIN pg_namespace AS ln ON ln.oid = lc.relnamespace
    ORDER BY n.nspname, c.relname, c.oid;"""
MARKERS = """SELECT jsonb_build_object('version', version, 'kind', kind,
    'attempt', attempt_id::text, 'generation', generation, 'nonce', encode(nonce, 'hex'),
    'boot', boot_id::text, 'pool', pool_load_guid::text,
    'epoch_ok', server_start = pg_postmaster_start_time(),
    'parent', parent_attempt_id, 'parent_generation', parent_generation)
    FROM tyn_capture.markers ORDER BY sequence;"""


class Incomplete(Exception):
    """An incomplete capture must not produce a partial set of facts."""


def require(condition, reason):
    if not condition:
        raise Incomplete(reason)


class Session:
    def __init__(self, service):
        require(re.fullmatch(r"[A-Za-z0-9_.-]+", service), "invalid service alias")
        self.service = service

    def __enter__(self):
        env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
        for name in ("PGSERVICEFILE", "PGPASSFILE"):
            if name in os.environ:
                env[name] = os.environ[name]
        env.update(LC_ALL="C", PGCONNECT_TIMEOUT="10", PGCLIENTENCODING="UTF8")
        self.process = subprocess.Popen(
            ["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-U", "tyn_control", "-d", f"service={self.service}"],
            env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, encoding="utf-8", errors="strict")
        self.warning = threading.Event()
        self.total_bytes = 0
        self.drain = threading.Thread(target=self._drain, daemon=True)
        self.drain.start()
        try:
            self.all(SETTINGS)
        except BaseException:
            self.__exit__(*sys.exc_info())
            raise
        return self

    def _drain(self):
        try:
            while os.read(self.process.stderr.fileno(), 4096):
                self.warning.set()
        except (OSError, UnicodeError):
            self.warning.set()

    def query(self, sql):
        token = "tyn_end_" + uuid.uuid4().hex
        self.process.stdin.write(sql.rstrip() + "\n\\echo " + token + "\n")
        self.process.stdin.flush()
        while True:
            line = self.process.stdout.readline(MAX_BYTES + 1)
            require(line, "controller connection ended before the query completed")
            if line.rstrip("\n") == token:
                break
            self.total_bytes += len(line.encode("utf-8"))
            require(self.total_bytes <= MAX_BYTES, "ledger result exceeded the read limit")
            yield json.loads(line)
        require(not self.warning.is_set(), "controller emitted diagnostics")

    def all(self, sql):
        return list(self.query(sql))

    def one(self, sql):
        rows = self.all(sql)
        require(len(rows) == 1, "expected exactly one controller row")
        return rows[0]

    def __exit__(self, kind, *_):
        try:
            if self.process.poll() is None:
                self.process.stdin.write("\\q\n")
                self.process.stdin.flush()
        except (OSError, UnicodeError):
            self.warning.set()
        finally:
            try:
                self.process.stdin.close()
            except OSError:
                self.warning.set()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
            self.drain.join(timeout=2)
            self.process.stdout.close()
            self.process.stderr.close()
        if kind is None:
            require(self.process.returncode == 0 and not self.warning.is_set(),
                    "controller session did not finish cleanly")


def ident(name):
    return '"' + name.replace('"', '""') + '"'


def literal(value):
    require("\0" not in value, "invalid text value")
    return "'" + value.replace("'", "''") + "'"


def qualified(schema, name):
    return f"{ident(schema)}.{ident(name)}"


def array(expressions):
    return "jsonb_build_array(" + ", ".join(expressions) + ")"


def key_columns(relation):
    columns = {column["attnum"]: column for column in relation["columns"]}
    return [columns[number] for number in relation["key_attnums"]]


def encoded_key(relation, values):
    columns = key_columns(relation)
    require(len(values) == len(columns) and all(isinstance(value, str) for value in values),
            "key has a missing or nontext component")
    result = bytearray()
    for column, value in zip(columns, values, strict=True):
        data = value.encode("utf-8")
        result.extend(column["type_oid"].to_bytes(4, "big"))
        result.extend(len(data).to_bytes(4, "big"))
        result.extend(data)
    return result.hex()


def state(relation, key, first, last):
    key = list(key)
    columns = relation["columns"]
    positions = {column["attnum"]: i for i, column in enumerate(columns)}
    for image in (first, last):
        if image is not None:
            require(isinstance(image, list) and len(image) == len(columns)
                    and all(v is None or isinstance(v, str) for v in image),
                    "row image has the wrong shape")
            require([image[positions[n]] for n in relation["key_attnums"]] == key,
                    "row image and key disagree")
    return {"key": {"relation": relation["oid"], "encoded": encoded_key(relation, key)},
            "first": first, "last": last}


def ledger_name(relation):
    require(relation["ledger_schema"] == "tyn_capture", "ledger outside protected schema")
    require(relation["ledger_name"] == f"r_{relation['oid']}", "ledger identity mismatch")
    return qualified(relation["ledger_schema"], relation["ledger_name"])


def lookup_sql(relation, key_source):
    """Use the typed primary-key equality join plus exact canonical-text equality."""
    keys = key_columns(relation)
    joins = []
    for index, column in enumerate(keys, 1):
        actual = f"r.{ident(column['name'])}"
        value = f"k.k{index}"
        typed = f"{value}::{column['type_sql']}"
        if column["collation"]:
            typed += f" COLLATE {column['collation']}"
        joins.append(f"{actual} = ({typed}) AND {actual}::text COLLATE pg_catalog.\"C\" = {value}")
    key = array(f"k.k{i}" for i in range(1, len(keys) + 1))
    image = array(f"r.{ident(column['name'])}::text" for column in relation["columns"])
    table = qualified(relation["schema"], relation["name"])
    present = f"r.{ident(keys[0]['name'])} IS NOT NULL"
    return f"""WITH k AS ({key_source})
      SELECT jsonb_build_object('key', {key}, 'image', CASE WHEN {present} THEN {image} END)
      FROM k LEFT JOIN {table} AS r ON {" AND ".join(joins)};"""


def distinct_keys_sql(relation):
    columns = ", ".join(f'k{i}::text COLLATE pg_catalog."C" AS k{i}'
                        for i in range(1, len(key_columns(relation)) + 1))
    return f"SELECT DISTINCT {columns} FROM {ledger_name(relation)}"


def batch_sql(keys):
    width = len(keys[0])
    values = ", ".join("(" + ", ".join(literal(value) + '::text COLLATE pg_catalog."C"'
                                       for value in key) + ")" for key in keys)
    aliases = ", ".join(f"k{i}" for i in range(1, width + 1))
    return f"SELECT * FROM (VALUES {values}) AS v({aliases})"


def key_facts(sealed, seed, relation):
    # Both read paths use indexed equality against typed keys, with one reused session each.
    last_rows = {}
    for row in sealed.query(lookup_sql(relation, distinct_keys_sql(relation))):
        key = tuple(row["key"])
        encoded_key(relation, key)
        require(key not in last_rows, "duplicate sealed key")
        last_rows[key] = row["image"]
    keys = list(last_rows)
    facts = []
    seen = set()
    for start in range(0, len(keys), BATCH):
        batch = keys[start:start + BATCH]
        batch_keys = set(batch)
        for row in seed.query(lookup_sql(relation, batch_sql(batch))):
            key = tuple(row["key"])
            require(key in batch_keys and key not in seen, "unexpected seed key")
            seen.add(key)
            facts.append(state(relation, key, row["image"], last_rows[key]))
    require(len(seen) == len(keys), "missing seed row lookup")
    return facts


def append_facts(relation, rows):
    states = {}
    previous = 0
    for row in rows:
        sequence = row["sequence"]
        require(type(sequence) is int and sequence > previous, "unordered append ledger")
        previous = sequence
        kind = row["kind"]
        require(kind in ("old", "new") and row["image"] is not None, "unresolved append event")
        key = tuple(row["key"])
        if key not in states:
            states[key] = (row["image"] if kind == "old" else None, None)
        states[key] = (states[key][0], row["image"] if kind == "new" else None)
    return [state(relation, key, first, last) for key, (first, last) in states.items()]


def append_sql(relation):
    image = array(f"(image).{ident(column['name'])}::text" for column in relation["columns"])
    key = array(f"(image).{ident(column['name'])}::text" for column in key_columns(relation))
    return f"""SELECT jsonb_build_object('sequence', sequence, 'kind', image_kind,
        'key', {key}, 'image', CASE WHEN image_kind <> 'truncate' THEN {image} END)
        FROM {ledger_name(relation)} ORDER BY sequence;"""


def summary_sql(relation):
    key = array(f"k{i}::text" for i in range(1, len(key_columns(relation)) + 1))
    first = array(f"(first_image).{ident(column['name'])}::text" for column in relation["columns"])
    last = array(f"(last_image).{ident(column['name'])}::text" for column in relation["columns"])
    return f"""SELECT jsonb_build_object('key', {key}, 'touched', touched,
        'first', CASE WHEN first_present THEN {first} END, 'last', CASE WHEN last_present THEN {last} END)
        FROM {ledger_name(relation)};"""


def summary_facts(relation, rows):
    facts = []
    seen = set()
    for row in rows:
        require(row["touched"] is True, "untouched summary entry")
        fact = state(relation, row["key"], row["first"], row["last"])
        encoded = fact["key"]["encoded"]
        require(encoded not in seen, "duplicate summary key")
        seen.add(encoded)
        facts.append(fact)
    return facts


def verify_host(session, mode):
    facts = session.one(HOST)
    version = tomllib.loads((ROOT / "versions.toml").read_text())["postgresql"]["version"]
    require(facts["version"].split()[0] == version and facts["wal_level"] == "replica"
            and facts["controller"] and facts["fenced"] and not facts["logical_slots"]
            and not facts["publication"] and not facts["prepared"] and facts["mode"] == mode
            and facts["gaps"] == 0, "host, fence, mode or coverage check failed")
    return facts


def verify_catalog(session, expected):
    require(session.one((ROOT / "sql/controls/catalog.sql").read_text()) == expected,
            "seed capture catalog versions differ")


def verify_markers(session, args, nonce):
    markers = session.all(MARKERS)
    require(len(markers) == 2, "expected one OPEN and one SEAL")
    expected = {"version": 1, "attempt": str(args.attempt), "generation": args.generation,
                "nonce": nonce.hex(), "boot": str(args.boot_id), "pool": str(args.pool_load_guid),
                "epoch_ok": True, "parent": None, "parent_generation": None}
    for marker, kind in zip(markers, ("OPEN", "SEAL"), strict=True):
        require(marker == {**expected, "kind": kind}, "incorrect marker binding or server epoch")


def collect(sealed, seed, mode, args, nonce, expected):
    verify_catalog(sealed, expected)
    sealed.all("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;")
    host = verify_host(sealed, mode)
    verify_markers(sealed, args, nonce)
    relations = sealed.all(METADATA)
    require(len({r["oid"] for r in relations}) == len(relations), "duplicate logical relation")
    if seed is not None:
        verify_catalog(seed, expected)
        seed.all("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;")
        original = verify_host(seed, mode)
        require(original["data_dir"] != host["data_dir"] and original["system_id"] == host["system_id"]
                and seed.all(METADATA) == relations and original["settings"] == host["settings"]
                and not seed.all(MARKERS),
                "seed and sealed clone do not match or seed has markers")
    facts = []
    for relation in relations:
        if not relation["usable_key"]:
            # Nonempty writes to these relations would already have recorded a gap.
            if relation["ledger_name"] is not None:
                require(not sealed.one(f"SELECT to_jsonb(EXISTS (SELECT FROM {ledger_name(relation)}));"),
                        "unkeyed relation contains capture entries")
            continue
        if mode == "key":
            require(not seed.one(f"SELECT to_jsonb(EXISTS (SELECT FROM {ledger_name(relation)}));"),
                    "seed key ledger is not empty")
            facts.extend(key_facts(sealed, seed, relation))
        elif mode == "append":
            facts.extend(append_facts(relation, sealed.query(append_sql(relation))))
        else:
            facts.extend(summary_facts(relation, sealed.query(summary_sql(relation))))
    sealed.all("COMMIT;")
    verify_catalog(sealed, expected)
    verify_host(sealed, mode)
    verify_markers(sealed, args, nonce)
    if seed is not None:
        seed.all("COMMIT;")
        verify_catalog(seed, expected)
        verify_host(seed, mode)
    order = {relation["oid"]: (relation["schema"], relation["name"]) for relation in relations}
    facts.sort(key=lambda fact: (*order[fact["key"]["relation"]], fact["key"]["encoded"]))
    return {"format": "tyn-rival-facts/1", "mode": mode, "capture_status": "complete",
            "verdict": None, "server_settings": host["settings"], "relations": relations, "keys": facts,
            "differences": [fact["key"] for fact in facts if fact["first"] != fact["last"]],
            "touched": [fact["key"] for fact in facts],
            "unchanged_touched": [fact["key"] for fact in facts if fact["first"] == fact["last"]]}


def publish(path, report):
    # Never overwrite an earlier result. Sync both the file and its containing directory.
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, delete=False) as output:
        temporary = Path(output.name)
        try:
            json.dump(report, output, separators=(",", ":"), ensure_ascii=False)
            output.write("\n")
            output.flush()
            os.fsync(output.fileno())
            os.link(temporary, path)
        finally:
            temporary.unlink()
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def main(mode):
    parser = argparse.ArgumentParser(description=f"Read the sealed {mode} ledger; no verdict is issued.")
    parser.add_argument("--sealed-service", required=True)
    if mode == "key":
        parser.add_argument("--seed-service", required=True)
    parser.add_argument("--catalog", type=Path, required=True, help="recorded seed catalog.json")
    parser.add_argument("--attempt", type=uuid.UUID, required=True)
    parser.add_argument("--generation", type=int, required=True)
    parser.add_argument("--nonce-file", type=Path, required=True, help="private 32-byte marker nonce")
    parser.add_argument("--boot-id", type=uuid.UUID, required=True)
    parser.add_argument("--pool-load-guid", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    started = time.monotonic_ns()
    try:
        require(not args.output.exists(), "report already exists")
        require(args.generation >= 0 and 0 < args.pool_load_guid < 2**64, "invalid marker input")
        with args.nonce_file.open("rb") as nonce_file:
            nonce = nonce_file.read(33)
        require(len(nonce) == 32, "invalid nonce file")
        expected = json.loads(args.catalog.read_text())
        with Session(args.sealed_service) as sealed:
            if mode == "key":
                with Session(args.seed_service) as seed:
                    report = collect(sealed, seed, mode, args, nonce, expected)
            else:
                report = collect(sealed, None, mode, args, nonce, expected)
        status, code = "match", 0
    except (Incomplete, OSError, ValueError, KeyError, TypeError, OverflowError, subprocess.SubprocessError) as error:
        reason = str(error) if isinstance(error, Incomplete) else "could not read complete evidence"
        report = {"format": "tyn-rival-facts/1", "mode": mode, "capture_status": "incomplete",
                  "verdict": None, "reason": reason}
        status, code = "inconclusive", 3
    try:
        publish(args.output, report)
    except OSError:
        print(json.dumps({"status": "unfinished", "reason": "cannot save report"}))
        return 4
    report_synced = time.monotonic_ns()
    print(json.dumps({"status": status, "scope": "capture_facts", "report": str(args.output),
                      "reader_to_file_ns": report_synced - started,
                      "report_fsynced_monotonic_ns": report_synced}))
    return code
