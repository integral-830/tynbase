"""Measured-host-only S003 fault drills on their own recorded scratch clones."""

import fcntl
import json
import os
import re
import select
import signal
import stat
import subprocess
import tempfile
import time
from pathlib import Path

from accept import EXIT, ROOT, Stop, verify_seed_manifest
from accept_s002 import stop_group
from accept_s003 import REFUSALS, attempt_path, checked, recorded_dataset, seed_path
from accept_s004 import recovery_receipt, transcript_text


def zfs(*args):
    return checked("sudo", "-n", "zfs", *args, timeout=30).strip()


def seed_identity(manifest):
    identity = (zfs("get", "-H", "-o", "value", "guid", manifest["dataset"]),
                zfs("get", "-H", "-o", "value", "guid", manifest["snapshot"]),
                zfs("get", "-H", "-o", "value", "readonly", manifest["dataset"]))
    if identity[2] != "on":
        raise ValueError("drill requires a read-only seed")
    return identity


def clone_identity(directory, attempt, manifest):
    dataset = recorded_dataset(directory, attempt)
    guid, mount, mounted, origin = zfs("list", "-Hp", "-o", "guid,mountpoint,mounted,origin", dataset).split("\t")
    parent, parent_mounted = zfs("list", "-H", "-o", "mountpoint,mounted", dataset.rsplit("/", 1)[0]).split("\t")
    data = Path(mount) / "data"
    if (mounted != "yes" or parent_mounted != "yes" or origin != manifest["snapshot"]
            or Path(mount) != Path(parent) / attempt or not data.is_dir() or data.resolve() != data
            or data.stat().st_uid != os.getuid()
            or zfs("get", "-H", "-o", "value,source", "tynbase:attempt_id", dataset) != f"{attempt}\tlocal"
            or zfs("get", "-H", "-o", "value,source", "tynbase:seed_snapshot", dataset) != f"{origin}\tlocal"):
        raise ValueError("drill clone does not match its recorded identity")
    return dataset, guid, Path(parent), data


def inactive(directory, data, port):
    if os.path.lexists(data / "postmaster.pid") or (directory / "socket").is_symlink():
        raise ValueError("postmaster PID file or invalid socket directory remains")
    socket = directory / "socket"
    if socket.exists() and any(socket.iterdir()):
        raise ValueError("drill socket directory is not empty")
    guard = data / ".tynbase-worker.lock"
    if port is None:
        if os.path.lexists(guard) or socket.exists():
            raise ValueError("pre-start drill reached the startup path")
    elif guard.is_symlink() or guard.read_text() != f"{socket}/.s.PGSQL.{port}\n":
        raise ValueError("drill socket guard differs from recorded endpoint")


def destroy_drill(directory, attempt, manifest, identity, port):
    """The pre-start crash has no worker guard, so recover only this verified clone."""
    dataset, guid, parent, data = identity
    parent_fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(parent_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if clone_identity(directory, attempt, manifest) != identity:
            raise ValueError("drill clone identity changed")
        data_fd = os.open(data, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            fcntl.flock(data_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            inactive(directory, data, port)
            if zfs("list", "-H", "-r", "-t", "filesystem,volume,snapshot", "-o", "name", dataset).splitlines() != [dataset]:
                raise ValueError("drill clone has dependent datasets or snapshots")
        finally:
            os.close(data_fd)
        # The parent lock prevents a product cell from launching or replacing this clone.
        zfs("destroy", dataset)
        children = zfs("list", "-H", "-d", "1", "-o", "name", dataset.rsplit("/", 1)[0]).splitlines()
        if dataset in children or data.exists():
            raise ValueError("drill clone still exists")
    finally:
        os.close(parent_fd)
    return {"dataset_present": False, "socket_present": False, "postmaster_present": False,
            "clone_guid": guid}


def event(process, pending, wanted):
    deadline = time.monotonic() + 40
    while b"\n" not in pending:
        left = deadline - time.monotonic()
        if left <= 0 or not select.select([process.stdout], [], [], left)[0]:
            raise TimeoutError("drill checkpoint expired")
        chunk = os.read(process.stdout.fileno(), 4096)
        if not chunk:
            raise ValueError("drill exited before its checkpoint")
        pending += chunk
        if len(pending) > 8192:
            raise ValueError("drill checkpoint oversized")
    line, _, pending = pending.partition(b"\n")
    result = json.loads(line)
    if result.get("event") != wanted:
        raise ValueError("unexpected drill checkpoint")
    return result, pending


def owned_postmaster(process, directory, data, ready, pg_bin):
    port = ready["port"]
    if type(port) is not int or not 49152 <= port <= 65535:
        raise ValueError("invalid private port")
    pid, recorded_data, _, recorded_port, socket, *_ = (data / "postmaster.pid").read_text().splitlines()
    if Path(recorded_data) != data or recorded_port != str(port) or Path(socket) != directory / "socket":
        raise ValueError("postmaster PID file differs from the attempt")
    pid = int(pid)
    if pid <= 1:
        raise ValueError("invalid postmaster PID")
    fd = os.pidfd_open(pid)
    try:
        proc = Path("/proc") / str(pid)
        ppid = next(line.split()[1] for line in (proc / "status").read_text().splitlines() if line.startswith("PPid:"))
        if int(ppid) != process.pid or (proc / "exe").resolve() != (Path(pg_bin) / "postgres").resolve():
            raise ValueError("postmaster is not the owned child of this cell")
        signal.pidfd_send_signal(fd, signal.SIGKILL)
        if not select.select([fd], [], [], 15)[0]:
            raise TimeoutError("postmaster did not exit after SIGKILL")
        return pid
    finally:
        os.close(fd)


def manual_recovery(directory, data, port, database, pg_bin, old_pid, diagnose=None):
    """Start the same dataset directly, outside the cell, after its original process ended."""
    socket = directory / "socket"
    config = directory / "postgresql.conf"
    command = [Path(pg_bin) / "postgres", "-D", data, "-p", str(port)]
    settings = {"config_file": config, "data_directory": data, "hba_file": config.with_suffix(".worker-hba.conf"),
                "ident_file": config.with_suffix(".worker-ident.conf"), "unix_socket_directories": socket,
                "listen_addresses": "", "restart_after_crash": "off", "shared_buffers": "128MB",
                "external_pid_file": "", "logging_collector": "off"}
    for name, value in settings.items():
        command += ["-c", f"{name}={value}"]
    with (directory / "manual-recovery.log").open("wb") as log:
        process = subprocess.Popen(command, env={"LC_ALL": "C"}, cwd=ROOT, stdin=subprocess.DEVNULL,
                                   stdout=subprocess.DEVNULL, stderr=log, start_new_session=True)
        try:
            if process.pid == old_pid:
                raise ValueError("manual start reused the original PID")
            deadline = time.monotonic() + 40
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise ValueError("manual recovery postmaster exited")
                try:
                    pidfile = (data / "postmaster.pid").read_text().splitlines()
                except FileNotFoundError:
                    pidfile = []
                if (len(pidfile) >= 8 and pidfile[0] == str(process.pid) and pidfile[1] == str(data)
                        and pidfile[3] == str(port) and pidfile[4] == str(socket) and pidfile[7].strip() == "ready"):
                    result = checked(Path(pg_bin) / "psql", "-XqAtw", "-h", socket, "-p", str(port),
                                     "-U", "tyn_agent", "-d", database, "-v", "ON_ERROR_STOP=1",
                                     "-c", "SELECT status FROM public.orders WHERE id=7", env={}, timeout=10)
                    if result.strip() != "1":
                        raise Stop("mismatch", "acknowledged synchronous commit did not recover")
                    if diagnose is not None:
                        diagnose(directory, port)
                    process.send_signal(signal.SIGQUIT)
                    if process.wait(timeout=30):
                        raise ValueError("manual recovery shutdown failed")
                    return True
                time.sleep(0.05)
            raise TimeoutError("manual recovery readiness expired")
        finally:
            stop_group(process)


def run_refusal(binary, seed, database, pg_bin, script, kind, receipt):
    """One start that expects another C0, identifier or role than the clone has. It must be refused."""
    try:
        done = subprocess.run([binary, "cell", "drill", kind, "--seed", seed, "--script", script], cwd=ROOT,
                              env={**os.environ, "PGDATABASE": database, "TYN_PG_BIN": pg_bin},
                              stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=120)
        attempt, = re.findall(r"^attempt ([0-9a-f]{32}) dataset ", done.stderr, re.M)
        receipt["attempt"] = attempt
        directory = attempt_path(attempt)
        dataset = recorded_dataset(directory, attempt)
        present = zfs("list", "-H", "-r", "-o", "name", dataset.rsplit("/", 1)[0]).splitlines()
        receipt["cleanup"] = {"dataset_present": dataset in present,
                              "socket_entries": sum(1 for _ in (directory / "socket").glob(".s.PGSQL.*"))}
        ready = '"event":"ready"' in done.stdout
        log = directory / "postgresql.seed-check.stderr"
        said = log.read_text() if log.exists() else ""
        # A digest refusal prints no reason of its own, so it must not carry one of the startup script's.
        reason = REFUSALS[kind]
        proved = ("seed_mismatch" in said and (reason in said if reason else
                  not any(other in said for other in (*filter(None, REFUSALS.values()), "unsafe worker roles"))))
        if done.returncode == 0 or ready or any(receipt["cleanup"].values()):
            receipt.update(status="mismatch", reason="a substituted branch became ready or was left behind")
        elif (done.returncode == EXIT["unfinished"]
                and "ready: seed_mismatch: the worker failed seed or role verification" in done.stderr and proved):
            receipt["status"] = "match"
        else:
            receipt.update(status="unfinished", reason="the refusal did not come from the expected startup check")
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError, KeyboardInterrupt, SystemExit) as error:
        receipt.update(status="unfinished", reason=f"startup substitution incomplete ({type(error).__name__})")
    if receipt.get("cleanup") != {"dataset_present": False, "socket_entries": 0}:
        receipt["recovery"]["status"] = "required"
    else:
        receipt["recovery"] = {"status": "confirmed_clean"}
    return receipt


def run_drill(binary, seed, database, pg_bin, script, kind, receipt, diagnose=None):
    transcript = Path(receipt["transcript_directory"]) if "transcript_directory" in receipt else Path(tempfile.mkdtemp(prefix=f"drill-{kind}-", dir=binary.parent))
    info = transcript.stat(follow_symlinks=False)
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("drill transcript directory is not private")
    receipt["transcript_directory"] = str(transcript)
    manifest = identity = directory = port = process = None
    cleaned = False
    with (transcript / "stderr.log").open("xb") as errors_file:
        try:
            verify_seed_manifest(ROOT / seed_path(seed))
            manifest = json.loads((ROOT / seed_path(seed)).read_text())
            before = seed_identity(manifest)
            process = subprocess.Popen([binary, "cell", "drill", kind, "--seed", seed, "--script", script],
                                       cwd=ROOT, env={**os.environ, "PGDATABASE": database, "TYN_PG_BIN": pg_bin},
                                       stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors_file,
                                       start_new_session=True)
            first, pending = event(process, b"", "cloned" if kind == "before-start" else "ready")
            attempt = first["attempt"]
            # Retain the name even when the on-disk record or ZFS lookup fails.
            recovery_receipt(receipt, json.dumps(first), transcript_text(transcript / "stderr.log"))
            if receipt.get("attempt") != attempt or receipt["recovery"].get("identity_conflict"):
                raise ValueError("drill checkpoint identity differs from its attempt record")
            directory = attempt_path(attempt)
            port = first.get("port") if kind in ("sync-crash", "capture-crash") else None
            identity = clone_identity(directory, attempt, manifest)
            data = identity[-1]
            if kind == "before-start":
                inactive(directory, data, None)
                process.kill()
                process.communicate(timeout=15)
                if process.returncode != -signal.SIGKILL:
                    raise Stop("mismatch", "cell was not killed before start")
                receipt["postmaster_started"] = False
            else:
                ack, pending = event(process, pending, "commit_ack")
                if ack["attempt"] != attempt or "COMMIT" not in (directory / "script.log").read_text().splitlines():
                    raise ValueError("synchronous commit acknowledgement missing")
                receipt["commit_acknowledged"] = True
                old_pid = owned_postmaster(process, directory, data, first, pg_bin)
                process.stdin.write(b"crashed\n")
                process.stdin.flush()
                process.communicate(timeout=30)
                errors = transcript_text(transcript / "stderr.log")
                if process.returncode != EXIT["unfinished"] or "server_restarted" not in errors:
                    raise Stop("mismatch", "the original cell did not end as server_restarted")
                if kind == "capture-crash":
                    if "evidence SEAL incomplete after crash" not in errors or (directory / "evidence/capture.json").exists():
                        raise Stop("mismatch", "original crash attempt did not remain incomplete before SEAL")
                    receipt["original_capture_incomplete"] = True
                if (data / "postmaster.pid").read_text().splitlines()[0] != str(old_pid):
                    raise Stop("mismatch", "original attempt restarted automatically")
                receipt["automatic_restart"] = False
                if clone_identity(directory, attempt, manifest) != identity:
                    raise ValueError("clone identity changed before manual recovery")
                receipt["recovered_commit"] = manual_recovery(directory, data, port, database, pg_bin, old_pid, diagnose)
            receipt["cleanup"] = destroy_drill(directory, attempt, manifest, identity, port)
            cleaned = True
            receipt["recovery"]["status"] = "confirmed_clean"
            receipt["recovery"].pop("action", None)
            if seed_identity(manifest) != before:
                raise Stop("mismatch", "seed identity changed during undo")
            receipt["seed_preserved"] = True
            receipt["status"] = "match"
        except Stop as error:
            receipt.update(status=error.status, reason=str(error))
        except (OSError, ValueError, RuntimeError, IndexError, KeyError, subprocess.SubprocessError,
                KeyboardInterrupt, SystemExit) as error:
            receipt.update(status="unfinished", reason=f"fault drill incomplete ({type(error).__name__})")
        finally:
            if process is None:
                receipt["recovery"] = {"status": "not_started"}
            else:
                try:
                    stop_group(process)
                except (OSError, RuntimeError, subprocess.SubprocessError):
                    receipt["status"] = "unfinished"
                if not cleaned:
                    directory = recovery_receipt(receipt, errors=transcript_text(transcript / "stderr.log"))
                    # The ordinary diagnostic cleanup can be retried once the original identity is known.
                    if directory is not None and receipt["recovery"]["status"] == "required":
                        try:
                            if identity is None and kind == "before-start":
                                identity = clone_identity(directory, receipt["attempt"], manifest)
                            if identity is not None and not receipt["recovery"].get("identity_conflict"):
                                receipt["cleanup"] = destroy_drill(directory, receipt["attempt"], manifest, identity, port)
                                receipt["recovery"]["status"] = "confirmed_clean"
                                receipt["recovery"].pop("action", None)
                        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
                            pass
    return receipt
