//! Limits stop a run with an error that says which one it was.
use rustle_lang::error::{Error, Result};
use rustle_lang::{Database, Limits, Options, compile, write_json};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const N: &str = "table n { key id: Id  a: Int  t: Text }\n";

/// A table of 30,000 rows, about 800 KB as text.
fn folder(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rustle-{}-limits-{name}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let rows: String = (0..30_000).map(|i| format!("{i},{},some text {i}\n", i * 7 % 30_011)).collect();
    std::fs::write(dir.join("n.csv"), format!("id,a,t\n{rows}")).unwrap();
    dir
}

/// The rows that came out, and how it ended.
async fn run(place: &Path, query: &str, limits: Limits) -> (usize, Result<()>) {
    let mut out = vec![];
    let go = async {
        let db = Database::open(place, Options { limits, ..Options::default() })?;
        let plan = db.plan(&compile(&format!("{N}{query}"))?, &Default::default()).await?;
        db.run(plan, |b| write_json(&b, &mut out)).await
    };
    let r = go.await;
    (out.iter().filter(|b| **b == b'\n').count(), r)
}

fn stopped(r: &Result<()>, why: &str) -> bool {
    matches!(r, Err(Error::Limit(m)) if m.contains(why))
}

fn read(bytes: u64) -> Limits {
    Limits { read: Some(bytes), ..Limits::default() }
}

#[tokio::test]
async fn rows_stop_at_the_limit() {
    let d = folder("rows");
    for (max, out) in [(1, 1), (20_000, 20_000), (29_999, 29_999)] {
        let (n, r) = run(&d, "n", Limits { rows: Some(max), ..Limits::default() }).await;
        assert!(n == out && stopped(&r, "more than"), "{n} {r:?}");
    }
    let (n, r) = run(&d, "n", Limits { rows: Some(30_000), ..Limits::default() }).await;
    assert!(n == 30_000 && r.is_ok(), "{n} {r:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn reading_stops_at_the_limit() {
    let d = folder("read");
    let size = std::fs::metadata(d.join("n.csv")).unwrap().len();
    let (_, r) = run(&d, "n | count", read(size / 2)).await;
    assert!(stopped(&r, "KB, the most it may"), "{r:?}");
    // Checking the data reads the table three times, and the query once more.
    let (_, r) = run(&d, "n | count", read(size * 7 / 2)).await;
    assert!(stopped(&r, "needs to read"), "{r:?}");
    let (n, r) = run(&d, "n | count", read(size * 9 / 2)).await;
    assert!(n == 1 && r.is_ok(), "{r:?}");
}

async fn sqlite(name: &str) -> PathBuf {
    use sqlx::{ConnectOptions, Executor};
    let file = folder(name).join("n.db");
    let _ = std::fs::remove_file(&file);
    let o = sqlx::sqlite::SqliteConnectOptions::new().filename(&file).create_if_missing(true);
    let mut c = o.connect().await.unwrap();
    let rows = "WITH RECURSIVE r(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM r WHERE i < 29999) \
                INSERT INTO n SELECT i, i * 7 % 30011, 'some text ' || i FROM r";
    c.execute("CREATE TABLE n (id INTEGER PRIMARY KEY, a INTEGER NOT NULL, t TEXT NOT NULL)").await.unwrap();
    c.execute(rows).await.unwrap();
    file
}

#[tokio::test(flavor = "multi_thread")]
async fn a_database_has_the_same_limits() {
    let file = sqlite("sqlite").await;
    let (_, r) = run(&file, "n | group t | count", read(200_000)).await;
    assert!(stopped(&r, "195.3 KB"), "{r:?}");
    let (n, r) = run(&file, "n | group t | count", read(2_000_000)).await;
    assert!(n == 1 && r.is_ok(), "{r:?}");
    // What the database keeps to itself doesn't count.
    let (n, r) = run(&file, "n | where a == 7", read(20_000)).await;
    assert!(n == 1 && r.is_ok(), "{r:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn time_runs_out() {
    let d = folder("time");
    let slow = "n as x | select { id, c: n | where a > x.a && a * 3 < x.a + 5 | count } | sum(c)";
    for place in [d.clone(), sqlite("time-sqlite").await] {
        for ms in [1, 300] {
            let start = Instant::now();
            let time = Some(Duration::from_millis(ms));
            let (_, r) = run(&place, slow, Limits { time, ..Limits::default() }).await;
            let took = start.elapsed();
            assert!(stopped(&r, "the longest it may"), "{r:?}");
            assert!(took < Duration::from_millis(ms + 1500), "{took:?}");
        }
    }
    let time = Some(Duration::from_secs(60));
    let (n, r) = run(&d, "n | count", Limits { time, ..Limits::default() }).await;
    assert!(n == 1 && r.is_ok(), "{r:?}");
}
