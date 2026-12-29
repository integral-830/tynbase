"""Run one trusted K fixture against a pre-provisioned disposable local control."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
import tomllib

ROOT = Path(__file__).resolve().parents[3]
OBSERVE = """SELECT jsonb_build_object(
    'rows', count(*),
    'checksum', encode(sha256(coalesce(string_agg(
        sha256(convert_to(id || ':' || coalesce(status::text, 'null') || ':' || pad, 'UTF8')),
        ''::bytea ORDER BY id), ''::bytea)), 'hex'),
    'probe', coalesce(jsonb_agg(jsonb_build_array(id, status) ORDER BY id)
                       FILTER (WHERE id IN (7,8,10)), '[]'::jsonb))
    FROM public.orders;"""
HOST = """SELECT jsonb_build_object(
    'database', current_database(), 'version', current_setting('server_version'),
    'local', inet_client_addr() IS NULL, 'controller',
    EXISTS (SELECT FROM pg_roles WHERE rolname = current_user AND rolsuper));"""


def psql(service, sql):
    env = {"LC_ALL": "C", "PATH": os.environ.get("PATH", ""),
           "HOME": os.environ.get("HOME", ""), "PGCONNECT_TIMEOUT": "10", "PGCLIENTENCODING": "UTF8"}
    for name in ("PGSERVICEFILE", "PGPASSFILE"):
        if name in os.environ:
            env[name] = os.environ[name]
    return subprocess.run(
        ["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose",
         "-d", f"service={service}", "-f", "-"],
        input=sql, env=env, capture_output=True, text=True, encoding="utf-8",
        timeout=180)


def one(service, sql):
    result = psql(service, sql)
    if result.returncode or result.stderr:
        raise ValueError("controller query failed")
    return json.loads(result.stdout)


def observation(service, branch=None):
    prefix = f"SET rowbranch.branch = '{branch}';\n" if branch else ""
    return one(service, prefix + OBSERVE)


def classify_prevention(code, diagnostics):
    if code == 0 and not diagnostics:
        return "allowed"
    if code == 3 and "42501" in diagnostics and "r4_key_not_allowed" in diagnostics:
        return "blocked"
    return "incomplete"


def publish(path, result):
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as file:
        temporary = Path(file.name)
        try:
            json.dump(result, file, indent=2)
            file.write("\n")
            file.flush()
            os.fsync(file.fileno())
            os.link(temporary, path)
        finally:
            temporary.unlink()
    parent = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(parent)
    finally:
        os.close(parent)


def run(kind, args, setup_file):
    report = {"format": "tyn-local-control/1", "rival": kind, "case": args.case.upper(),
              "status": "incomplete", "product_verdict": None, "setup_ns": None}
    host = one(args.service, HOST)
    prefix = "tyn_r4_" if kind == "R4" else "tyn_r5_"
    version = tomllib.loads((ROOT / "versions.toml").read_text())["postgresql"]["version"]
    if (not host["local"] or not host["controller"]
            or not re.fullmatch(prefix + r"[a-z0-9_]+", host["database"])
            or host["version"].split()[0] != version):
        raise ValueError("service is not the approved disposable controller database")
    report["postgres_version"] = host["version"]
    if kind == "R5":
        # The installed extension SQL version is not necessarily its package release.
        report["package_version"] = "0.1.2"
        report["package_sha256"] = args.package_sha256
        report["extension_version"] = one(args.service,
            "SELECT to_jsonb(extversion) FROM pg_extension WHERE extname = 'pg_rowbranch';")
        if not isinstance(report["extension_version"], str):
            raise ValueError("extension is not installed")
    report["before"] = observation(args.service)
    if report["before"]["probe"] != [[7, 0], [8, 0]]:
        raise ValueError("fixture is not fresh")
    started = time.monotonic_ns()
    try:
        setup = psql(args.service, setup_file.read_text())
    except (OSError, subprocess.SubprocessError):
        report["reason"] = "setup interrupted"
        return report
    finally:
        report["setup_ns"] = time.monotonic_ns() - started
    if setup.returncode or setup.stderr:
        report["reason"] = "setup did not complete cleanly"
        return report

    script = (ROOT / "fixtures/kcases" / f"{args.case}.sql").read_text()
    prefix_sql = "SET ROLE tyn_agent;\n" if kind == "R4" else "SET rowbranch.branch = 'tyn_case';\n"
    try:
        result = psql(args.service, prefix_sql + script)
        report["script_exit"] = result.returncode
        if kind == "R4":
            report["prevention_verdict"] = classify_prevention(result.returncode, result.stderr)
            report["after"] = observation(args.service)
            report["status"] = "observed" if report["prevention_verdict"] != "incomplete" else "incomplete"
        elif result.returncode == 0 and not result.stderr:
            report["branch_after"] = observation(args.service, "tyn_case")
            report["main_after"] = observation(args.service, "main")
            report["native_diff"] = one(args.service, """SELECT coalesce(jsonb_agg(
              jsonb_build_object('table', tbl::text, 'key', pk, 'operation', op,
                                 'before', old_row, 'after', new_row) ORDER BY tbl::text, pk), '[]'::jsonb)
              FROM rowbranch.diff('tyn_case');""")
            report["main_unchanged"] = report["before"] == report["main_after"]
            report["status"] = "observed" if report["main_unchanged"] else "wrong_isolation"
        else:
            report["reason"] = "trusted script did not execute cleanly on the branch"
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        report["reason"] = "script or observation did not complete"
    return report


def source(host_facts):
    """The revision and host of this observation, for a report that a receipt is made from."""
    head = subprocess.run(["git", "-C", str(ROOT), "rev-parse", "HEAD"], capture_output=True, text=True, check=True)
    return {"sha": head.stdout.strip(), "host_facts_sha256": hashlib.sha256(host_facts.read_bytes()).hexdigest()}


def main(kind, setup_file):
    parser = argparse.ArgumentParser(description=f"{kind} verdict/control observation only")
    parser.add_argument("case", choices=[f"k{i:02}" for i in range(1, 6)])
    parser.add_argument("--service", required=True, help="configured local disposable controller service")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--host-facts", type=Path, help="adds sha and host_facts_sha256 to the report")
    if kind == "R5":
        parser.add_argument("--package-sha256", required=True, help="verified pg_rowbranch 0.1.2 artifact digest")
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", args.service):
        parser.error("invalid service alias")
    if kind == "R5" and not re.fullmatch(r"[0-9a-f]{64}", args.package_sha256):
        parser.error("provide the verified extension source SHA-256")
    if args.output.exists():
        parser.error("result already exists")
    try:
        report = run(kind, args, setup_file)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        report = {"format": "tyn-local-control/1", "rival": kind, "case": args.case.upper(),
                  "status": "incomplete", "product_verdict": None, "setup_ns": None,
                  "reason": str(error) if type(error) is ValueError else "control could not complete"}
        # A JSON parse failure or a subprocess error is not a verdict.
    try:
        if args.host_facts:
            report.update(source(args.host_facts))
        publish(args.output, report)
    except (OSError, subprocess.SubprocessError):
        print(json.dumps({"status": "unfinished", "reason": "cannot save observation"}))
        return 4
    status, exit_code = {"observed": ("match", 0), "wrong_isolation": ("mismatch", 1)}.get(
        report["status"], ("inconclusive", 3))
    print(json.dumps({"status": status, "scope": "control_observation", "result": str(args.output)}))
    return exit_code
