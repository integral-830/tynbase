#!/usr/bin/env python3
"""Run a command against a new, empty PostgreSQL cluster and remove the cluster afterwards.

Usage: ci/with_postgres.py <command> [args...]
The server listens only on a socket in a private folder. TYN_PG_BIN names the program folder.
TYN_PG_OPTIONS adds server options.
A version other than the pinned one is refused unless TYN_PG_ANY_VERSION=1 is set for a local try.
"""
import json
import os
import pathlib
import signal
import subprocess
import sys
import tempfile
import tomllib

ROOT = pathlib.Path(__file__).resolve().parent.parent


def main():
    # A time limit sends SIGTERM. Exit normally so the server is still stopped.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(4))
    if len(sys.argv) < 2:
        print(__doc__, file=sys.stderr)
        return 2
    want = tomllib.loads((ROOT / "versions.toml").read_text())["postgresql"]["version"]
    bin_dir = pathlib.Path(os.environ.get("TYN_PG_BIN", f"/usr/lib/postgresql/{want.split('.')[0]}/bin"))
    if not (bin_dir / "initdb").exists():
        print(f"with_postgres: no initdb in {bin_dir}", file=sys.stderr)
        return 2
    found = subprocess.run([bin_dir / "postgres", "--version"], check=True, capture_output=True, text=True).stdout.split()[2]
    if found != want and os.environ.get("TYN_PG_ANY_VERSION") != "1":
        print(f"with_postgres: found PostgreSQL {found}, need {want}", file=sys.stderr)
        return 2
    print(f"with_postgres: PostgreSQL {found}", flush=True)
    # A socket path must stay short, so the folder is in /tmp and not in TMPDIR.
    # A caller that may have to kill this program names the folder's parent, so that it can clean up.
    with tempfile.TemporaryDirectory(prefix="tynpg", dir=os.environ.get("TYN_PG_TMP", "/tmp")) as tmp:
        data, log = f"{tmp}/data", f"{tmp}/server.log"
        subprocess.run([bin_dir / "initdb", "-D", data, "-U", "postgres", "-A", "trust", "-E", "UTF8", "--locale=C", "-N"],
                       check=True, stdout=subprocess.DEVNULL)
        options = f"-k {tmp} -c listen_addresses='' -c max_prepared_transactions=4 -c fsync=off {os.environ.get('TYN_PG_OPTIONS', '')}"
        ctl = [bin_dir / "pg_ctl", "-D", data, "-w"]
        try:
            subprocess.run([*ctl, "-l", log, "-o", options, "start"], check=True, stdout=subprocess.DEVNULL)
            env = {**os.environ, "PGHOST": tmp, "PGPORT": "5432", "PGUSER": "postgres", "PGDATABASE": "postgres",
                   "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}", "TYN_PG_DATA": data}
            code = subprocess.run(sys.argv[1:], env=env).returncode
        finally:
            if pathlib.Path(data, "postmaster.pid").exists():
                subprocess.run([*ctl, "-m", "immediate", "stop"], stdout=subprocess.DEVNULL)
        return 4 if code < 0 else code


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, subprocess.CalledProcessError) as e:
        print(f"with_postgres: {e}", file=sys.stderr)
        print(json.dumps({"tool": "tyn-ci/1", "status": "unfinished"}))
        sys.exit(4)
