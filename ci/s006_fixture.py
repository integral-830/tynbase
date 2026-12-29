#!/usr/bin/env python3
"""Seed loader for the common S006 stock fixture, unrelated-write table and named-case tables."""

import platform
import subprocess
import sys
from pathlib import Path


# The capture install and the grants of seed creation cover only tables that the seed already holds.
CASE_SETUPS = ("ncases/N21/setup.sql", "ncases/N23/setup.sql", "gcases/G10/setup.sql")


def main():
    if platform.system() != "Linux":
        raise SystemExit("S006 fixture loading requires the supplied Linux host")
    fixtures = Path(__file__).resolve().parents[1] / "fixtures"
    generator = fixtures / "orders/generate.py"
    subprocess.run([sys.executable, "-B", generator, "--database", "tyn_orders", "--full"], check=True)
    subprocess.run(["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-d", "tyn_orders", "-c",
                    "CREATE TABLE public.s006_unrelated(id bigint PRIMARY KEY, status integer NOT NULL); "
                    "INSERT INTO public.s006_unrelated SELECT id, 0 FROM generate_series(1, 100) id;"],
                   check=True)
    for setup in CASE_SETUPS:
        subprocess.run(["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-d", "tyn_orders", "-f", fixtures / setup],
                       check=True)


if __name__ == "__main__":
    main()
