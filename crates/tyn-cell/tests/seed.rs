//! Builds a small seed against a real PostgreSQL, with a plain folder in place of ZFS. It checks
//! tests/cases/S002 on a small fixture only. The 1 GiB fixture, ZFS itself, the regression suite
//! and every timing need a host, so a pass here is not a pass of the step.
//! Run by `ci/run prep`.

#![allow(clippy::expect_used, clippy::unwrap_used)] // helpers of a test

use std::cell::Cell;
use std::path::{Path, PathBuf};
use std::process::Command;

use sha2::{Digest, Sha256};
use tyn_cell::seed::{Build, Fault, Mode, RECORD_SIZE, Result, Storage};
use tyn_core::manifest::{Capture, Manifest};

// The same definition as CHECKSUM in fixtures/orders/generate.py.
const CHECKSUM: &str = "SELECT count(*), encode(sha256(coalesce(string_agg(sha256(convert_to(\
    id || ':' || coalesce(status::text, 'null') || ':' || pad, 'UTF8')), ''::bytea ORDER BY id), \
    ''::bytea)), 'hex') FROM orders";

struct Folder {
    root: PathBuf,
    published: Cell<bool>,
}

impl Storage for Folder {
    fn dataset(&self) -> &str {
        "test/seed"
    }
    fn create(&self) -> Result<PathBuf> {
        std::fs::create_dir_all(&self.root).map_err(|e| e.to_string())?;
        Ok(self.root.clone())
    }
    fn block_size(&self, _file: &Path) -> Result<u64> {
        Ok(RECORD_SIZE)
    }
    fn publish(&self) -> Result<String> {
        self.published.set(true);
        Ok("test/seed@seed".into())
    }
    fn bytes(&self) -> Result<u64> {
        Ok(1)
    }
}

fn out(command: &mut Command) -> (bool, String) {
    let done = command.output().expect("program runs");
    let mut text = String::from_utf8_lossy(&done.stdout).into_owned();
    text.push_str(&String::from_utf8_lossy(&done.stderr));
    (done.status.success(), text)
}

fn build(pg_bin: &Path, root: &Path, fault: Option<Fault>) -> (Build, Folder) {
    let generator = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/orders/generate.py"
    );
    let load = [
        "python3",
        generator,
        "--database",
        "tyn_seedtest",
        "--rows",
        "2000",
    ];
    let build = Build {
        pg_bin: pg_bin.into(),
        database: "tyn_seedtest".into(),
        load: load.map(String::from).to_vec(),
        tenant_id: "00000000-0000-4000-8000-000000000001".into(),
        project_id: "00000000-0000-4000-8000-000000000002".into(),
        manifest: root.join("manifest.json"),
        fault,
    };
    (
        build,
        Folder {
            root: root.join("dataset"),
            published: Cell::new(false),
        },
    )
}

#[test]
#[ignore = "needs PostgreSQL, run by ci/run prep"]
fn a_seed_is_built() {
    let path = std::env::var_os("PATH").expect("PATH");
    let pg_bin = std::env::split_paths(&path)
        .find(|d| d.join("initdb").exists())
        .expect("initdb on PATH");
    let root = PathBuf::from(format!("/tmp/tynseedtest-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();

    for (name, fault) in [
        ("unfrozen", Fault::UnfrozenPage),
        ("stopped", Fault::StopAfterSlot),
    ] {
        let dir = root.join(name);
        std::fs::create_dir_all(&dir).unwrap();
        let (build, folder) = build(&pg_bin, &dir, Some(fault));
        let why = build.run(&folder).unwrap_err();
        let want = if fault == Fault::UnfrozenPage {
            "not frozen"
        } else {
            "injected"
        };
        assert!(why.contains(want), "{why}");
        assert!(!build.manifest.exists() && !folder.published.get());
        assert!(
            !folder.root.join("data/postmaster.pid").exists(),
            "server left running"
        );
    }

    // What the load leaves behind can refuse the seed.
    let table = "CREATE TABLE orders (id bigint PRIMARY KEY, status int, pad text)";
    for (name, left, want) in [
        (
            "definer",
            "CREATE FUNCTION f() RETURNS int LANGUAGE sql SECURITY DEFINER AS 'SELECT 1'",
            "SECURITY DEFINER",
        ),
        (
            "auto",
            "ALTER SYSTEM SET work_mem = '8MB'",
            "postgresql.auto.conf",
        ),
    ] {
        let dir = root.join(name);
        std::fs::create_dir_all(&dir).unwrap();
        let (mut build, folder) = build(&pg_bin, &dir, None);
        build.load = [
            "psql",
            "-Xq",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            "CREATE DATABASE tyn_seedtest",
            "-c",
            "\\c tyn_seedtest",
            "-c",
            table,
            "-c",
            left,
        ]
        .map(String::from)
        .to_vec();
        let why = build.run(&folder).unwrap_err();
        assert!(why.contains(want), "{why}");
        assert!(!build.manifest.exists() && !folder.published.get());
    }

    // The catalog rows come from PostgreSQL here, not from a sample.
    for mode in [Mode::Key, Mode::Append, Mode::Summary] {
        let dir = root.join(mode.name());
        std::fs::create_dir_all(&dir).unwrap();
        let (build, folder) = build(&pg_bin, &dir, None);
        let manifest = build
            .run_with_capture(&folder, mode)
            .unwrap_or_else(|why| panic!("{}: {why}", mode.name()));
        let Capture::Trigger { rows } = manifest.capture else {
            panic!("{}: not a trigger seed", mode.name());
        };
        assert!(rows.iter().any(|row| row.object.starts_with("trigger:")));
    }

    let (build, folder) = build(&pg_bin, &root, None);
    let manifest = build.run(&folder).expect("seed build");
    assert!(folder.published.get());
    assert_eq!(manifest.pg_version.split('.').next(), Some("18"));
    let table = &manifest.tables[0];
    assert_eq!(
        (table.name.as_str(), table.key_columns.as_slice()),
        ("orders", &["id".to_string()][..])
    );
    let again = build.run(&folder).unwrap_err();
    assert!(again.contains("already exists"), "{again}");
    let file = std::fs::read(&build.manifest).unwrap();
    assert_eq!(Manifest::read(&file).unwrap(), manifest);

    // Every check that starts PostgreSQL uses a scratch copy.
    let data = root.join("copy");
    assert!(
        out(Command::new("cp")
            .arg("-a")
            .arg(folder.root.join("data"))
            .arg(&data))
        .0
    );
    let pg_ctl = pg_bin.join("pg_ctl");
    let options = format!("-k {} -p 5432", root.display());
    let mut start = Command::new(&pg_ctl);
    start
        .arg("-D")
        .arg(&data)
        .args(["-w", "-o", &options, "-l"])
        .arg(root.join("copy.log"))
        .arg("start");
    assert!(start.status().unwrap().success());
    let sql = |text: &str| {
        let mut psql = Command::new(pg_bin.join("psql"));
        psql.args([
            "-XqAt",
            "-v",
            "ON_ERROR_STOP=1",
            "-v",
            "VERBOSITY=verbose",
            "-p",
            "5432",
        ]);
        psql.args(["-U", "tyn_control", "-d", "tyn_seedtest", "-h"])
            .arg(&root)
            .args(["-c", text]);
        out(&mut psql)
    };
    let value = |text: &str| {
        let (ok, answer) = sql(text);
        assert!(ok, "{answer}");
        answer.trim().to_string()
    };

    let settings = "SELECT string_agg(current_setting(n), ' ' ORDER BY o) FROM unnest(ARRAY[\
        'wal_level','max_prepared_transactions','max_replication_slots','restart_after_crash',\
        'log_connections','wal_init_zero','wal_recycle','logical_decoding_work_mem',\
        'data_checksums','full_page_writes']) WITH ORDINALITY AS s(n, o)";
    assert_eq!(
        value(settings),
        "logical 0 2 off authorization off off 64MB on on"
    );
    assert_eq!(
        value(
            "SELECT puballtables, pubviaroot, pubgencols FROM pg_publication WHERE pubname = 'tyn_all'"
        ),
        "f|f|s"
    );
    assert_eq!(
        value("SELECT string_agg(schemaname || '.' || tablename, ',') FROM pg_publication_tables"),
        "public.orders"
    );
    assert_eq!(
        value("SELECT relreplident FROM pg_class WHERE oid = 'public.orders'::regclass"),
        "f"
    );
    assert_eq!(
        value(
            "SELECT plugin, slot_type, database, confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = 'tyn_ev'"
        ),
        format!(
            "pgoutput|logical|tyn_seedtest|{}",
            manifest.start_position.as_deref().unwrap()
        )
    );
    for body in ["'x'::text", "'x'::bytea"] {
        let (ok, answer) = sql(&format!(
            "SET ROLE tyn_agent; SELECT pg_logical_emit_message(true, 'p', {body})"
        ));
        assert!(!ok && answer.contains("42501"), "{answer}");
    }
    let (ok, answer) = sql("SET ROLE tyn_agent; SELECT lo_create(0)");
    assert!(!ok && answer.contains("42501"), "{answer}");
    assert_eq!(
        value(
            "SELECT bool_or(has_database_privilege('tyn_agent', datname, 'CONNECT')) FILTER (WHERE datname <> 'tyn_seedtest') FROM pg_database"
        ),
        "f"
    );
    assert_eq!(
        value(
            "SELECT has_schema_privilege('tyn_agent', 'public', 'CREATE'), has_database_privilege('tyn_agent', current_database(), 'CREATE')"
        ),
        "f|f"
    );
    assert_eq!(
        value(
            "SELECT tableowner, has_table_privilege('tyn_agent', 'public.orders', 'SELECT,INSERT,UPDATE,DELETE') FROM pg_tables WHERE tablename = 'orders'"
        ),
        "tyn_owner|t"
    );
    assert_eq!(
        value(
            "SELECT rolsuper, rolconnlimit, rolcanlogin FROM pg_roles WHERE rolname = 'tyn_agent'"
        ),
        "f|50|f"
    );

    // The same rows as a stock server that loaded the same fixture.
    let generator = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/orders/generate.py"
    );
    let load = [generator, "--database", "tyn_seedstock", "--rows", "2000"];
    let (ok, answer) = out(Command::new("python3").args(load));
    assert!(ok, "{answer}");
    let (ok, stock) = out(Command::new(pg_bin.join("psql")).args([
        "-XqAt",
        "-d",
        "tyn_seedstock",
        "-c",
        CHECKSUM,
    ]));
    assert!(ok, "{stock}");
    assert_eq!(value(CHECKSUM), stock.trim());

    // The digests follow what matters and ignore what the agent may do in its scratch schema.
    let state = |script: &str| {
        let mut psql = Command::new(pg_bin.join("psql"));
        psql.args([
            "-XqAt",
            "-p",
            "5432",
            "-U",
            "tyn_control",
            "-d",
            "tyn_seedtest",
            "-h",
        ]);
        let (ok, text) = out(psql.arg(&root).args(["-c", script]));
        assert!(ok, "{text}");
        Sha256::digest(text.as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    };
    let scripts = [
        include_str!("../../../sql/seed/catalog_state.sql"),
        include_str!("../../../sql/seed/role_state.sql"),
        include_str!("../../../sql/seed/publication_state.sql"),
    ];
    let recorded = [
        manifest.catalog_digest.clone(),
        manifest.role_digest.clone(),
        manifest.publication_digest.clone().unwrap(),
    ];
    let now = || scripts.map(state);
    assert_eq!(now(), recorded, "a copy has the recorded state");
    value("CREATE TABLE tyn_scratch.mine (x int); GRANT SELECT ON tyn_scratch.mine TO tyn_agent");
    assert_eq!(now(), recorded, "scratch objects are not part of the state");
    for (change, which) in [
        ("ALTER TABLE orders ENABLE ROW LEVEL SECURITY", 0),
        ("ALTER ROLE tyn_owner LOGIN", 1),
        ("GRANT UPDATE (status) ON orders TO PUBLIC", 1),
        (
            "ALTER PUBLICATION tyn_all SET TABLE orders WHERE (id > 0)",
            2,
        ),
    ] {
        let before = state(scripts[which]);
        value(change);
        assert_ne!(state(scripts[which]), before, "{change}");
    }
    value(
        "ALTER PUBLICATION tyn_all SET TABLE orders; ALTER TABLE orders DISABLE ROW LEVEL SECURITY",
    );

    let peek = "SELECT count(*) FILTER (WHERE get_byte(data, 0) = ascii('U')), \
        count(*) FILTER (WHERE get_byte(data, 0) = ascii('B')) \
        FROM pg_logical_slot_peek_binary_changes('tyn_ev', NULL, NULL, \
        'proto_version', '4', 'publication_names', 'tyn_all')";
    assert_eq!(value(peek), "0|0");
    value(include_str!("../../../fixtures/kcases/k01.sql"));
    assert_eq!(value(peek), "1|1");
    let done = "SELECT status, (SELECT count(*) FROM orders) FROM orders WHERE id = 7";
    assert_eq!(value(done), "1|2000", "K01 by hand on the scratch copy");

    let mut stop = Command::new(&pg_ctl);
    assert!(
        stop.arg("-D")
            .arg(&data)
            .args(["-w", "-m", "fast", "stop"])
            .status()
            .unwrap()
            .success()
    );

    // Read the published seed again: what ran on the copy did not reach it.
    let again = root.join("again");
    assert!(
        out(Command::new("cp")
            .arg("-a")
            .arg(folder.root.join("data"))
            .arg(&again))
        .0
    );
    let pg = |action: &[&str]| {
        let mut command = Command::new(&pg_ctl);
        command.arg("-D").arg(&again).arg("-w").args(action);
        command.status().unwrap().success()
    };
    let log = root.join("again.log");
    assert!(pg(&["-o", &options, "-l", log.to_str().unwrap(), "start"]));
    assert_eq!(value(CHECKSUM), stock.trim(), "the seed is unchanged");
    assert!(pg(&["-m", "fast", "stop"]));
    std::fs::remove_dir_all(root).unwrap();
}

/// Foreign key actions run as the owner of the child table, `tyn_owner`, so they need its schema.
#[test]
#[ignore = "needs PostgreSQL, run by ci/run prep"]
fn a_key_action_reaches_a_schema_outside_public() {
    let path = std::env::var_os("PATH").expect("PATH");
    let pg_bin = std::env::split_paths(&path)
        .find(|d| d.join("initdb").exists())
        .expect("initdb on PATH");
    let root = PathBuf::from(format!("/tmp/tynseedkeys-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();

    let (mut build, folder) = build(&pg_bin, &root, None);
    let tables = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/ncases/N21/setup.sql"
    );
    build.load = [
        "psql",
        "-Xq",
        "-v",
        "ON_ERROR_STOP=1",
        "-c",
        "CREATE DATABASE tyn_seedtest",
        "-c",
        "\\c tyn_seedtest",
        "-f",
        tables,
    ]
    .map(String::from)
    .to_vec();
    build.run(&folder).expect("seed build");

    let data = folder.root.join("data");
    let pg_ctl = pg_bin.join("pg_ctl");
    let mut start = Command::new(&pg_ctl);
    start
        .arg("-D")
        .arg(&data)
        .args(["-w", "-o", &format!("-k {} -p 5432", root.display()), "-l"])
        .arg(root.join("server.log"))
        .arg("start");
    assert!(start.status().unwrap().success());
    let sql = |text: &str| {
        let mut psql = Command::new(pg_bin.join("psql"));
        psql.args(["-XqAt", "-v", "ON_ERROR_STOP=1", "-p", "5432"])
            .args(["-U", "tyn_control", "-d", "tyn_seedtest", "-h"])
            .arg(&root)
            .args(["-c", text]);
        out(&mut psql)
    };
    // As in N21: the writer may change only the parents.
    let (ok, answer) = sql(
        "REVOKE INSERT, UPDATE, DELETE ON n21.items, n21.customer_orders FROM tyn_agent;
         SET ROLE tyn_agent;
         DELETE FROM n21.orders WHERE id = 7;
         DELETE FROM n21.customers WHERE id = 9;
         SELECT (SELECT count(*) FROM n21.items),
                (SELECT count(*) FROM n21.customer_orders
                 WHERE billing_id IS NULL AND shipping_id IS NULL)",
    );
    let stopped = Command::new(&pg_ctl)
        .arg("-D")
        .arg(&data)
        .args(["-w", "stop"])
        .status()
        .unwrap();
    assert!(ok, "{answer}");
    assert_eq!(answer.trim(), "0|1");
    assert!(stopped.success());
    std::fs::remove_dir_all(&root).unwrap();
}
