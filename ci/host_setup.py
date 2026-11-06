#!/usr/bin/env python3
"""Install the pinned software on one of the two hosts. See docs/host.md.

Usage: sudo python3 ci/host_setup.py load
       sudo python3 ci/host_setup.py kernel
       sudo python3 ci/host_setup.py server --disk <by-id name> --listen <address> --load <address> [--tuned]
       sudo python3 ci/host_setup.py beside --listen <address> --load <address> [--tuned]

`kernel` installs the pinned kernel on the measured host and makes it the boot default. Reboot after it.
`server` creates a ZFS pool on the disk named by --disk, and only if ci/device.py passes.
A disk with a signature is never touched, so a second run on the same disk refuses.
`beside` adds the second server of the S001 side-by-side pairs, on port 5433 and the same dataset.
`--tuned` gives that server the settings in TUNED, its log on its own dataset and huge pages.
"""
import argparse
import ipaddress
import os
import platform
import secrets
import subprocess
import sys
import tomllib
import urllib.parse
from pathlib import Path

import device
import install_pins

ROOT = Path(__file__).resolve().parent.parent
MOUNT = Path("/mnt/tyn")
WAL_MOUNT = Path("/mnt/tyn-wal")
POOL = "tyn"
DATASET = f"{POOL}/stock"
BIN = "/usr/lib/postgresql/18/bin"
ARC_BYTES = 64 * 2**30
PRIMARY_PORT = 5432
SECOND_PORT = 5433
# Stock server settings under test. fsync, synchronous_commit, checksums and full_page_writes keep their defaults.
TUNED = {"shared_buffers": "2GB", "huge_pages": "on", "max_wal_size": "16GB", "checkpoint_timeout": "1h",
         "wal_init_zero": "off", "wal_recycle": "off"}
CPU_LATENCY_UNIT = "tyn-cpu-latency.service"
CPU_LATENCY_CHECK = ["od", "-An", "-v", "-t", "x1", "-N4", "/dev/cpu_dma_latency"]
CPU_LATENCY_FACT = "cpu_dma_latency_us=0"
CPU_LATENCY_HOLDER = """\
import os
import socket
import struct
import threading

with open("/dev/cpu_dma_latency", "r+b", buffering=0) as request:
    if request.write(struct.pack("=i", 0)) != 4:
        raise RuntimeError("short CPU latency request")
    address = os.environ["NOTIFY_SOCKET"]
    if address.startswith("@"):
        address = "\\0" + address[1:]
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as notify:
        notify.sendto(b"READY=1", address)
    threading.Event().wait()
"""
# What building OpenZFS from source needs.
BUILD = ["build-essential", "autoconf", "automake", "libtool", "gawk", "uuid-dev", "libblkid-dev", "libudev-dev",
         "libssl-dev", "zlib1g-dev", "libaio-dev", "libattr1-dev", "libelf-dev", "libffi-dev", "libtirpc-dev",
         "libcurl4-openssl-dev", "python3-dev"]
FACTS = (["uname", "-srm"], ["cat", "/etc/os-release"], ["lscpu"], ["free", "-b"],
         ["lsblk", "-o", "NAME,MODEL,SERIAL,SIZE,MOUNTPOINTS,FSTYPE"], ["cat", "/sys/module/zfs/version"],
         ["zpool", "get", "-H", "all", POOL], ["zfs", "get", "-H", "all", DATASET],
         [f"{BIN}/postgres", "--version"], ["timedatectl"])


def arc_bytes():
    """The ZFS cache limit: 64 GiB, or half the memory of a smaller host."""
    return min(ARC_BYTES, os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE") // 2)


def cpu_latency_is_zero(output):
    return output.split() == ["00"] * 4


def system(cmd, **options):
    print("host_setup: " + " ".join(cmd), flush=True)
    if "input" not in options:
        options.setdefault("stdin", subprocess.DEVNULL)
    return subprocess.run(cmd, check=True, **options)


def address(text):
    found = ipaddress.ip_address(text)
    if not found.is_private or found.is_unspecified:
        raise argparse.ArgumentTypeError("a private address of one host is needed")
    return found


def parse(arguments):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    roles = parser.add_subparsers(dest="role", required=True)
    roles.add_parser("load")
    roles.add_parser("kernel")
    server = roles.add_parser("server")
    server.add_argument("--tuned", action="store_true")
    server.add_argument("--disk", required=True)
    server.add_argument("--listen", required=True, type=address)
    server.add_argument("--load", required=True, type=address)
    server.add_argument("--disk-write-bytes-per-second", type=int, metavar="BYTES_PER_SECOND",
                        help="measured sustained disk write rate, used to set zfs_dirty_data_max")
    server.add_argument("--zfs-txg-timeout", type=int, metavar="SECONDS",
                        help="ZFS transaction group timeout, using the module default when omitted")
    # A small spare disk is enough to try the setup. Every other disk check stays.
    size = server.add_mutually_exclusive_group()
    size.add_argument("--rehearsal", action="store_true")
    # A host smaller than H1, for the correctness checks only. The facts say so.
    size.add_argument("--reduced", action="store_true")
    beside = roles.add_parser("beside")
    beside.add_argument("--tuned", action="store_true")
    beside.add_argument("--listen", required=True, type=address)
    beside.add_argument("--load", required=True, type=address)
    options = parser.parse_args(arguments)
    if options.role == "server":
        if options.disk_write_bytes_per_second is not None and not 2 <= options.disk_write_bytes_per_second < 2**64:
            server.error("--disk-write-bytes-per-second must be an integer from 2 to 2^64 - 1")
        if options.zfs_txg_timeout is not None and not 0 < options.zfs_txg_timeout < 2**32:
            server.error("--zfs-txg-timeout must be a positive unsigned 32-bit integer")
    return options


def login_rules(load):
    """Every login needs the password, except the two case roles from the load host into case databases."""
    host = f"{load}/{load.max_prefixlen}"
    return (f"host /^tyn_oracle_ tyn_writer,tyn_other {host} trust\n"
            "local all all scram-sha-256\n"
            f"host all all {host} scram-sha-256\n")


def setup(options, run=system, check=device.check, fetch=install_pins.fetch, mount=MOUNT,
          facts=ROOT / "target" / "host-facts.txt", etc=Path("/etc"), cache=install_pins.CACHE,
          release=None, loaded=Path("/sys/module/zfs/version"), user=os.environ.get("SUDO_USER"),
          cgroups=Path("/sys/fs/cgroup"), wal_mount=WAL_MOUNT):
    pins = tomllib.loads((ROOT / "versions.toml").read_text())
    release = release or platform.release()
    if options.role in ("server", "beside") and not (cgroups / "cgroup.controllers").is_file():
        raise device.Refused("the measured host needs cgroup v2")

    def apt(*packages):
        run(["apt-get", "install", "-y", "-q", "--no-install-recommends", *packages])

    def write(path, text):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def hold_cpu_latency():
        directory = etc / "tyn"
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        holder = directory / "cpu_latency.py"
        write(holder, CPU_LATENCY_HOLDER)
        write(etc / "systemd" / "system" / CPU_LATENCY_UNIT,
              "[Unit]\nDescription=TynBase zero-microsecond CPU latency request\n"
              "AssertPathExists=/dev/cpu_dma_latency\n\n"
              "[Service]\nType=notify\nTimeoutStartSec=10s\n"
              "ExecStartPre=/usr/bin/chmod 0644 /dev/cpu_dma_latency\n"
              f'ExecStart=/usr/bin/python3 -I "{holder}"\n'
              "\n[Install]\nWantedBy=multi-user.target\n")
        run(["systemctl", "daemon-reload"])
        run(["systemctl", "enable", "--now", CPU_LATENCY_UNIT])
        run(["systemctl", "is-active", "--quiet", CPU_LATENCY_UNIT])
        if not cpu_latency_is_zero(run(CPU_LATENCY_CHECK, capture_output=True, text=True).stdout):
            raise device.Refused("the CPU latency request is not held at zero microseconds")

    def cluster(data, secret, port, tuned, huge_shares):
        """A new PostgreSQL cluster on the dataset, started, with the login rules.
        `huge_shares` is how many tuned servers the huge pages must hold."""
        run(["install", "-d", "-o", "postgres", "-g", "postgres", "-m", "700", str(data)])
        postgres = ["runuser", "-u", "postgres", "--"]
        log = []
        if tuned:
            wal = wal_mount / data.name
            run(["install", "-d", "-o", "postgres", "-g", "postgres", "-m", "700", str(wal)])
            log = ["-X", str(wal)]
        run([*postgres, f"{BIN}/initdb", "-D", str(data), "-E", "UTF8", "--locale=C", *log])
        rules = data / "pg_hba.conf"
        rules.write_text("local all postgres peer\n")  # only until the password is set
        with open(data / "postgresql.conf", "a", encoding="utf-8") as config:
            config.write(f"\nlisten_addresses = '{options.listen}'\nmax_prepared_transactions = 4\nport = {port}\n")
            if tuned:
                config.writelines(f"{name} = '{value}'\n" for name, value in TUNED.items())
            elif (data.parent / "pg" / "pg_wal").is_symlink():
                # Beside a tuned primary: the reserved huge pages are its alone, or this server would not be as before.
                config.write("huge_pages = 'off'\n")
        if tuned:
            pages = run([*postgres, f"{BIN}/postgres", "-D", str(data), "-C", "shared_memory_size_in_huge_pages"],
                        capture_output=True, text=True).stdout
            sysctl = etc / "sysctl.d" / "60-tyn-huge-pages.conf"
            write(sysctl, f"vm.nr_hugepages = {int(pages) * huge_shares}\n")
            run(["sysctl", "-p", str(sysctl)])
        unit = f"tyn-pg-{port}.service"
        control = f"{BIN}/pg_ctl -D {data}"
        write(etc / "systemd" / "system" / unit,
              f"[Unit]\nDescription=TynBase measured PostgreSQL on port {port}\n"
              f"AssertPathIsMountPoint={mount}\n"
              + (f"AssertPathIsMountPoint={wal_mount}\n" if tuned else "") + "\n"
              "[Service]\nType=forking\nUser=postgres\nGroup=postgres\nCPUAccounting=yes\nRestart=no\n"
              f"PIDFile={data / 'postmaster.pid'}\n"
              f"ExecStart={control} -l {data / 'server.log'} -w start\n"
              f"ExecStop={control} -w -m fast stop\nExecReload={control} reload\n")
        run(["systemctl", "daemon-reload"])
        run(["systemctl", "start", unit])
        run([*postgres, f"{BIN}/psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-p", str(port),
             "-d", "postgres"], input=f"ALTER ROLE postgres PASSWORD '{secret}';\n".encode())
        rules.write_text(login_rules(options.load))
        run(["systemctl", "reload", unit])

    if options.role == "beside":
        if not (mount / "pg").is_dir():
            raise device.Refused("run `server` first")
        run(["systemctl", "is-active", "--quiet", f"tyn-pg-{PRIMARY_PORT}.service"])
        # The same password, so the load host needs one.
        if options.tuned and not (wal_mount.is_dir() and (mount / "pg" / "pg_wal").is_symlink()):
            raise device.Refused("`beside --tuned` needs a primary set up with --tuned")
        cluster(mount / "pg2", (etc / "tyn" / "pgpassword").read_text().strip(), SECOND_PORT, options.tuned, 2)
        return
    if options.role == "server" and release != pins["kernel"]["release"]:
        raise device.Refused(f"the kernel is {release}: run `kernel`, reboot, then run this again")
    run(["systemctl", "disable", "--now", "apt-daily.timer", "apt-daily-upgrade.timer"])
    run(["apt-get", "update", "-q"])

    if options.role == "load":
        apt("git", "build-essential", "rustup")
        run([sys.executable, "-B", str(ROOT / "ci" / "install_pins.py")])
        hold_cpu_latency()
        write(facts, f"{CPU_LATENCY_FACT}\n")
        as_user = ["runuser", "-u", user, "--"] if user else []
        if user:  # the build must be able to write target/
            run(["chown", "-R", f"{user}:", str(ROOT / "target")])
        # The version is named because an older rustup does not read it from the tree.
        run([*as_user, "rustup", "toolchain", "install", pins["rust"]["version"]], cwd=ROOT)
        return

    cache.mkdir(parents=True, exist_ok=True)
    if options.role == "kernel":
        kernel = pins["kernel"]
        files = [fetch(kernel["pool"] + urllib.parse.quote(name), sha) for name, sha in kernel["files"].items()]
        apt(*map(str, files))
        write(etc / "default" / "grub.d" / "99-tyn.cfg",
              f'GRUB_DEFAULT="Advanced options for Ubuntu>Ubuntu, with Linux {kernel["release"]}"\n')
        run(["update-grub"])
        print("host_setup: reboot now (a reboot keeps the local disk, a stop does not)")
        return

    apt(*BUILD)
    run([sys.executable, "-B", str(ROOT / "ci" / "install_pins.py")])
    zfs = pins["zfs"]
    tarball = fetch(zfs["url"], zfs["sha256"])
    source = cache / f"zfs-{zfs['version']}"
    run(["tar", "-xzf", str(tarball), "-C", str(cache)])
    run(["./configure", f"--with-linux=/usr/src/linux-headers-{release}", "--disable-pyzfs"], cwd=source)
    run(["make", "-s", f"-j{os.cpu_count()}"], cwd=source)
    run(["make", "install"], cwd=source)
    run(["ldconfig"])
    # The Ubuntu kernel ships its own, older ZFS module. The built one must win.
    write(etc / "depmod.d" / "tyn-zfs.conf", "override zfs * extra\noverride spl * extra\n")
    write_rate = options.disk_write_bytes_per_second
    tuning = {"zfs_dirty_data_max": write_rate // 2 if write_rate is not None else None,
              "zfs_txg_timeout": options.zfs_txg_timeout}
    module_options = [f"zfs_arc_max={arc_bytes()}", "zfs_bclone_enabled=0"]
    module_options.extend(f"{name}={value}" for name, value in tuning.items() if value is not None)
    write(etc / "modprobe.d" / "tyn-zfs.conf", f"options zfs {' '.join(module_options)}\n")
    run(["depmod", "-a", release])
    run(["modprobe", "zfs"])
    have = loaded.read_text().strip()
    if have.split("-")[0] != zfs["version"]:
        raise device.Refused(f"the loaded ZFS module is {have}, not {zfs['version']}")
    live_tuning = {}
    for name, requested in tuning.items():
        try:
            value = int((loaded.parent / "parameters" / name).read_text())
        except (OSError, ValueError) as error:
            raise device.Refused(f"cannot read live {name}") from error
        if value <= 0 or (requested is not None and value != requested):
            raise device.Refused(f"live {name}={value} does not match setup (requested {requested})")
        live_tuning[name] = value

    floor = (device.REHEARSAL_BYTES if options.rehearsal else
             device.REDUCED_BYTES if options.reduced else device.MIN_BYTES)
    hold_cpu_latency()
    check(options.disk, min_bytes=floor)  # right before the only destructive command
    # No -f: zpool itself also refuses a disk that it sees in use.
    run(["zpool", "create", "-o", "autotrim=off", "-O", "mountpoint=none", POOL, f"/dev/disk/by-id/{options.disk}"])
    run(["zfs", "create", "-o", f"mountpoint={mount}", "-o", "recordsize=16K", "-o", "compression=lz4",
         "-o", "direct=disabled", DATASET])
    # Seed builds and their clones live under their own parents. A clone takes its settings from its new parent.
    run(["zfs", "create", "-o", "mountpoint=/mnt/tyn-seeds", "-o", "compression=lz4", "-o", "direct=disabled",
         f"{POOL}/seeds"])
    run(["zfs", "create", "-o", "mountpoint=/mnt/tyn-workers", "-o", "recordsize=16K", "-o", "compression=lz4",
         "-o", "direct=disabled", "-o", "sync=disabled", "-o", "atime=off", f"{POOL}/workers"])

    if options.tuned:
        run(["zfs", "create", "-o", f"mountpoint={wal_mount}", "-o", "recordsize=32K", "-o", "compression=lz4",
             "-o", "direct=disabled", f"{POOL}/wal"])

    # The password is made here, kept in a file only root can read, and never printed or passed as an argument.
    secret = secrets.token_urlsafe(32)
    (etc / "tyn").mkdir(mode=0o700, parents=True, exist_ok=True)
    keep = os.open(etc / "tyn" / "pgpassword", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(keep, "w") as out:
        out.write(secret + "\n")
    cluster(mount / "pg", secret, PRIMARY_PORT, options.tuned, 1)

    facts.parent.mkdir(parents=True, exist_ok=True)
    with open(facts, "w", encoding="utf-8") as out:
        out.write(f"{CPU_LATENCY_FACT}\n")
        if write_rate is not None:
            out.write(f"disk_write_bytes_per_second={write_rate}\n")
        for name, value in live_tuning.items():
            out.write(f"{name}={value}\n")
        if options.tuned:
            out.writelines(f"postgresql.{name}={value}\n" for name, value in TUNED.items())
            out.write(f"wal_dataset={POOL}/wal recordsize=32K\n")
        if options.rehearsal:
            out.write(f"{device.REHEARSAL_MARK}: set up with a small disk, never evidence\n")
        if options.reduced:
            out.write(f"{device.REDUCED_MARK}: smaller than H1\n")
        for cmd in FACTS:
            out.write(f"$ {' '.join(cmd)}\n")
            out.flush()
            run(cmd, stdout=out)
    print(f"host_setup: copy {facts} to the load host")


if __name__ == "__main__":
    chosen = parse(sys.argv[1:])
    if os.geteuid() != 0:
        sys.exit("host_setup: needs root")
    try:
        setup(chosen)
    except (device.Refused, OSError, subprocess.CalledProcessError) as error:
        sys.exit(f"host_setup: stopped: {error}")
