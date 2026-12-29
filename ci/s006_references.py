#!/usr/bin/env python3
"""Make the S006 prior-gate receipts G04 and BM-01.c from an S004 result, then write the --references file.

    ci/s006_references.py --root DIR --s004 RUN/cases.json --host-facts FILE --choice log|key \\
        --out references.json [--previous SHA]

DIR is the receipt root of `receipts.py build`. The S004 result must be sealed, of this clean revision, and made
with the same host facts file; a --correctness-only S004 run records facts of its own and is refused.
The references file names every receipt found under DIR/gates and DIR/undo by the digest of its receipt.json.
BM-02.a and BM-04.a are timing: whatever produces them, run this again afterwards.
"""
import argparse
import json
import sys
from pathlib import Path

from accept import EXIT
from accept_s002 import clean_head
from accept_s006 import sha
from s006_host import GATES, UNDO, Pending, pack_run, publish

FROM_S004 = ("G04", "BM-01.c")


def make(root, s004, host_facts, head, choice, previous):
    gates, notes = {}, []
    for name in FROM_S004:
        try:
            pack_run(root, "gates", name, s004, host_facts, head)
            gates[name] = "packed"
        except (Pending, OSError, ValueError, KeyError, TypeError) as error:
            gates[name] = f"not packed: {type(error).__name__}: {error}"
    receipts = {}
    for name in sorted(GATES | UNDO):
        found = [path for area in ("gates", "undo") if (path := root / area / name / "receipt.json").is_file()]
        if found:
            receipts[name] = sha(found[0])
        if len(found) > 1:
            # receipts.py looks both up under the one name, so only one of them can be designated.
            notes.append(f"{name}: the gate receipt is named; the undo receipt of the same name stays pending")
    references = {"choice": choice, "receipts": receipts}
    if previous:
        references["previous_sha"] = previous
    return references, gates, notes


def main(args):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--s004", type=Path, required=True)
    parser.add_argument("--host-facts", type=Path, required=True)
    parser.add_argument("--choice", choices=("log", "key"), required=True)
    parser.add_argument("--previous")
    parser.add_argument("--out", type=Path, required=True)
    options = parser.parse_args(args)
    try:
        root = options.root.resolve(strict=True)
        out = options.out.resolve()
        if out.is_relative_to(root):
            raise ValueError("the references file belongs outside the receipt root")
        references, gates, notes = make(root, options.s004.resolve(strict=True), options.host_facts, clean_head(),
                                        options.choice, options.previous)
        publish(out, references, extend=True)  # a later run names more receipts
    except (OSError, RuntimeError, ValueError) as error:
        print(f"S006 references unfinished ({type(error).__name__}: {error})", file=sys.stderr)
        return EXIT["unfinished"]
    print(json.dumps({"references": str(out), "gates": gates, "named": sorted(references["receipts"]),
                      "notes": notes}, indent=1))
    return 0 if set(gates.values()) == {"packed"} else EXIT["inconclusive"]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
