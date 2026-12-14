//! Live-PostgreSQL integration tests for TRA-249:
//! oversize (>64 MiB COPY wire row) in initial snapshot or late-added backfill fails fatally
//! with table name + 64 MiB limit (zero destructive reset loop), while transient errors still retry.

use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

fn temp_dir(tag: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "tdb_tra249_{tag}_{}_{nanos}",
        std::process::id()
    ));
    let _ = fs::create_dir_all(&dir);
    dir
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind free port")
        .local_addr()
        .unwrap()
        .port()
}

fn find_pg_bin(name: &str) -> Option<PathBuf> {
    if let Ok(path_var) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let cand = dir.join(name);
            if cand.is_file() {
                return Some(cand);
            }
        }
    }
    for prefix in [
        "/usr/lib/postgresql/17/bin",
        "/usr/lib/postgresql/16/bin",
        "/usr/lib/postgresql/15/bin",
        "/usr/lib/postgresql/14/bin",
        "/opt/homebrew/opt/postgresql@17/bin",
        "/opt/homebrew/opt/postgresql@16/bin",
        "/opt/homebrew/opt/postgresql@15/bin",
        "/opt/homebrew/bin",
        "/usr/local/bin",
    ] {
        let cand = Path::new(prefix).join(name);
        if cand.is_file() {
            return Some(cand);
        }
    }
    None
}

fn find_trajectdb_bin() -> PathBuf {
    if let Ok(p) = std::env::var("CARGO_BIN_EXE_trajectdb") {
        let pb = PathBuf::from(p);
        if pb.is_file() {
            return pb;
        }
    }
    let exe = std::env::current_exe().expect("current_exe");
    for ancestor in exe.ancestors() {
        let cand = ancestor.join("trajectdb");
        if cand.is_file() {
            return cand;
        }
    }
    panic!("trajectdb binary not found (run `cargo build --bin trajectdb` first)");
}

struct LivePg {
    pgdata: PathBuf,
    port: u16,
    user: String,
    password: String,
    psql: PathBuf,
    pg_ctl: PathBuf,
}

impl LivePg {
    fn spawn(root: &Path) -> Self {
        let initdb = find_pg_bin("initdb")
            .expect("PostgreSQL initdb binary required for live TRA-249 tests");
        let pg_ctl = find_pg_bin("pg_ctl")
            .expect("PostgreSQL pg_ctl binary required for live TRA-249 tests");
        let psql =
            find_pg_bin("psql").expect("PostgreSQL psql binary required for live TRA-249 tests");

        let pgdata = root.join("pgdata");
        let sock_dir = root.join("pgsock");
        let _ = fs::create_dir_all(&sock_dir);
        let user = "tdb_cdc_249".to_string();
        let password = "tdb_cdc_249_pw".to_string();
        let pwfile = root.join("pgpw.txt");
        fs::write(&pwfile, format!("{password}\n")).unwrap();

        let init_out = Command::new(&initdb)
            .arg("-D")
            .arg(&pgdata)
            .arg("-U")
            .arg(&user)
            .arg("--pwfile")
            .arg(&pwfile)
            .arg("-A")
            .arg("scram-sha-256")
            .arg("--encoding=UTF8")
            .arg("--no-locale")
            .output()
            .expect("run initdb");
        assert!(init_out.status.success());

        let port = free_port();
        let mut conf = fs::OpenOptions::new()
            .append(true)
            .open(pgdata.join("postgresql.conf"))
            .unwrap();
        writeln!(
            conf,
            "listen_addresses = '127.0.0.1'\n\
             port = {port}\n\
             unix_socket_directories = '{}'\n\
             wal_level = logical\n\
             max_wal_senders = 10\n\
             max_replication_slots = 10\n\
             fsync = off\n\
             synchronous_commit = off\n",
            sock_dir.display()
        )
        .unwrap();

        let log_file = root.join("pg.log");
        let start_out = Command::new(&pg_ctl)
            .arg("-D")
            .arg(&pgdata)
            .arg("-l")
            .arg(&log_file)
            .arg("-w")
            .arg("start")
            .output()
            .expect("pg_ctl start");
        assert!(start_out.status.success());

        Self {
            pgdata,
            port,
            user,
            password,
            psql,
            pg_ctl,
        }
    }

    fn dsn(&self) -> String {
        format!(
            "postgres://{}:{}@127.0.0.1:{}/postgres?sslmode=disable",
            self.user, self.password, self.port
        )
    }

    fn exec_sql(&self, sql: &str) {
        let out = Command::new(&self.psql)
            .env("PGPASSWORD", &self.password)
            .arg("-h")
            .arg("127.0.0.1")
            .arg("-p")
            .arg(self.port.to_string())
            .arg("-U")
            .arg(&self.user)
            .arg("-d")
            .arg("postgres")
            .arg("-v")
            .arg("ON_ERROR_STOP=1")
            .arg("-c")
            .arg(sql)
            .output()
            .expect("run psql");
        assert!(
            out.status.success(),
            "psql failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

impl Drop for LivePg {
    fn drop(&mut self) {
        let _ = Command::new(&self.pg_ctl)
            .arg("-D")
            .arg(&self.pgdata)
            .arg("-m")
            .arg("immediate")
            .arg("stop")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

fn http_get(addr: &str, path: &str) -> Option<(u16, String)> {
    let mut s = TcpStream::connect(addr).ok()?;
    let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
    let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    s.write_all(req.as_bytes()).ok()?;
    let mut buf = String::new();
    s.read_to_string(&mut buf).ok()?;
    let (head, body) = buf.split_once("\r\n\r\n")?;
    let status = head
        .lines()
        .next()?
        .split_whitespace()
        .nth(1)?
        .parse::<u16>()
        .ok()?;
    Some((status, body.to_string()))
}

fn wait_readyz(maddr: &str, child: &mut Child, tag: &str) {
    let dl = Instant::now() + Duration::from_secs(30);
    while Instant::now() < dl {
        if let Some(st) = child.try_wait().unwrap() {
            panic!("pg-mirror exited early during {tag}: {st}");
        }
        if let Some((200, _)) = http_get(maddr, "/readyz") {
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
    let _ = child.kill();
    panic!("timed out waiting for /readyz during {tag}");
}

fn stop_graceful(child: &mut Child) {
    #[cfg(unix)]
    {
        let _ = Command::new("kill")
            .args(["-TERM", &child.id().to_string()])
            .status();
    }
    let dl = Instant::now() + Duration::from_secs(10);
    while Instant::now() < dl {
        if child.try_wait().unwrap().is_some() {
            return;
        }
        thread::sleep(Duration::from_millis(40));
    }
    let _ = child.kill();
    let _ = child.wait();
}

#[test]
fn test_tra249_oversize_snapshot_and_backfill_fail_fast_with_table_name() {
    let dir = temp_dir("oversize");
    let pg = LivePg::spawn(&dir);
    let bin = find_trajectdb_bin();
    let dsn = pg.dsn();

    pg.exec_sql(
        "CREATE TABLE public.a (id int primary key, v text); \
         INSERT INTO public.a SELECT g, md5(g::text) FROM generate_series(1, 5000) g; \
         CREATE TABLE public.z_bytea (id int primary key, f bytea); \
         INSERT INTO public.z_bytea VALUES (1, decode(repeat('ab', 36 * 1024 * 1024), 'hex')); \
         CREATE TABLE public.z_text (id int primary key, t text); \
         INSERT INTO public.z_text VALUES (1, repeat('x', 68 * 1024 * 1024)); \
         CREATE TABLE public.z_ok (id int primary key, f bytea); \
         INSERT INTO public.z_ok VALUES (1, decode(repeat('cd', 1024 * 1024), 'hex')); \
         CREATE PUBLICATION p_bytea FOR TABLE public.a, public.z_bytea; \
         CREATE PUBLICATION p_text FOR TABLE public.a, public.z_text; \
         CREATE PUBLICATION p_ok FOR TABLE public.a, public.z_ok; \
         CREATE PUBLICATION p_late FOR TABLE public.a;",
    );

    // 1. Oversize bytea (~72 MiB COPY hex): must exit non-zero quickly, name `public.z_bytea` + `64 MiB`.
    {
        let out = Command::new(&bin)
            .args([
                "pg-mirror",
                "--pg-dsn",
                &dsn,
                "--slot",
                "s_249_bytea",
                "--publication",
                "p_bytea",
                "--checkpoint",
                dir.join("s_bytea.pgcd").to_str().unwrap(),
                "--data",
                dir.join("d_bytea").to_str().unwrap(),
                "--allow-private-endpoints",
            ])
            .output()
            .expect("run pg-mirror bytea");
        assert!(
            !out.status.success(),
            "oversize bytea snapshot must fail fatally (exit non-zero)"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("public.z_bytea") && stderr.contains("64 MiB"),
            "stderr must name public.z_bytea and 64 MiB limit; got: {stderr}"
        );
    }

    // 2. Oversize 68 MiB text: must exit non-zero quickly, name `public.z_text` + `64 MiB`.
    {
        let out = Command::new(&bin)
            .args([
                "pg-mirror",
                "--pg-dsn",
                &dsn,
                "--slot",
                "s_249_text",
                "--publication",
                "p_text",
                "--checkpoint",
                dir.join("s_text.pgcd").to_str().unwrap(),
                "--data",
                dir.join("d_text").to_str().unwrap(),
                "--allow-private-endpoints",
            ])
            .output()
            .expect("run pg-mirror text");
        assert!(
            !out.status.success(),
            "oversize text snapshot must fail fatally (exit non-zero)"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("public.z_text") && stderr.contains("64 MiB"),
            "stderr must name public.z_text and 64 MiB limit; got: {stderr}"
        );
    }

    // 3. Late-added oversize table via warm-restart `--tables`: must fail fast naming `public.z_bytea`.
    {
        let ck_late = dir.join("s_late.pgcd");
        let data_late = dir.join("d_late");
        let maddr = format!("127.0.0.1:{}", free_port());
        let mut c1 = Command::new(&bin)
            .args([
                "pg-mirror",
                "--pg-dsn",
                &dsn,
                "--slot",
                "s_249_late",
                "--publication",
                "p_late",
                "--tables",
                "public.a",
                "--checkpoint",
                ck_late.to_str().unwrap(),
                "--data",
                data_late.to_str().unwrap(),
                "--allow-private-endpoints",
                "--metrics-bind",
                &maddr,
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn late boot");
        wait_readyz(&maddr, &mut c1, "late_boot");
        stop_graceful(&mut c1);

        pg.exec_sql("ALTER PUBLICATION p_late ADD TABLE public.z_bytea;");
        let out2 = Command::new(&bin)
            .args([
                "pg-mirror",
                "--pg-dsn",
                &dsn,
                "--slot",
                "s_249_late",
                "--publication",
                "p_late",
                "--tables",
                "public.a,public.z_bytea",
                "--checkpoint",
                ck_late.to_str().unwrap(),
                "--data",
                data_late.to_str().unwrap(),
                "--allow-private-endpoints",
            ])
            .output()
            .expect("run late-added oversize backfill");
        assert!(
            !out2.status.success(),
            "late-added oversize backfill must exit non-zero instead of looping"
        );
        let stderr2 = String::from_utf8_lossy(&out2.stderr);
        assert!(
            stderr2.contains("public.z_bytea") && stderr2.contains("64 MiB"),
            "late-added backfill stderr must name public.z_bytea and 64 MiB; got: {stderr2}"
        );
    }

    // 4. Positive control: 1 MiB bytea in `public.z_ok` completes snapshot and matches parity.
    {
        let ck_ok = dir.join("s_ok.pgcd");
        let data_ok = dir.join("d_ok");
        let maddr = format!("127.0.0.1:{}", free_port());
        let mut c_ok = Command::new(&bin)
            .args([
                "pg-mirror",
                "--pg-dsn",
                &dsn,
                "--slot",
                "s_249_ok",
                "--publication",
                "p_ok",
                "--checkpoint",
                ck_ok.to_str().unwrap(),
                "--data",
                data_ok.to_str().unwrap(),
                "--allow-private-endpoints",
                "--metrics-bind",
                &maddr,
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn control ok");
        wait_readyz(&maddr, &mut c_ok, "control_1mib_ok");
        stop_graceful(&mut c_ok);

        let vp = Command::new(&bin)
            .args([
                "pg-mirror",
                "--pg-dsn",
                &dsn,
                "--slot",
                "s_249_ok",
                "--publication",
                "p_ok",
                "--checkpoint",
                ck_ok.to_str().unwrap(),
                "--data",
                data_ok.to_str().unwrap(),
                "--allow-private-endpoints",
                "--verify-parity",
            ])
            .output()
            .expect("verify parity control");
        assert!(
            vp.status.success(),
            "1 MiB bytea control parity failed: {}",
            String::from_utf8_lossy(&vp.stderr)
        );
    }

    let _ = fs::remove_dir_all(&dir);
}
