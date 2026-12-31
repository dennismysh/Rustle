//! Limits stop a run with an error that says which one it was.
use rustle_lang::error::{Error, Result};
use rustle_lang::{Database, Limits, Options, Program, compile, write_json};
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
    with(place, query, Options { limits, ..Options::default() }).await
}

async fn with(place: &Path, query: &str, options: Options) -> (usize, Result<()>) {
    let mut out = vec![];
    let go = async {
        let db = Database::open(place, options)?;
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

/// Short queries that would fill any memory in one step.
#[test]
fn one_step_cannot_take_all_memory() {
    // Like the program itself, which has room for deep queries.
    let rt = || {
        let mut b = tokio::runtime::Builder::new_multi_thread();
        b.enable_all().thread_stack_size(256 << 20).build().unwrap().block_on(big_steps())
    };
    std::thread::Builder::new().stack_size(256 << 20).spawn(rt).unwrap().join().unwrap();
}

async fn big_steps() {
    let d = folder("memory");
    let doubled = |x: &str, last: &str| {
        let more: String = (0..30).map(|i| format!(" | with x{} = x{i} + x{i}", i + 1)).collect();
        format!("n | with x0 = {x}{more} | {last}")
    };
    let queries = [
        doubled("t", "select { id, size: length(x30) } | sort size desc, id | take 1"),
        doubled("t", "where length(x30) > 3 | count"),
        doubled("\"ab\"", "select { id, size: length(x30) } | sort size desc, id | take 1"),
        "n | flatten every 1.minute from @2020-01-01T00:00:00Z to @2036-01-01T00:00:00Z as m | count".into(),
        "n | select { id, all: every 1.day from @1990-01-01 to @2036-01-01 } | sort id | take 1".into(),
    ];
    let start = Instant::now();
    for q in &queries {
        let db = Database::open(&d, Options { memory: Some(200 << 20), ..Options::default() }).unwrap();
        let r = async { db.json(db.plan(&compile(&format!("{N}{q}"))?, &Default::default()).await?).await }.await;
        let e = r.expect_err(q).to_string();
        assert!(e.contains("needs more than the 200 MB it was given") || e.contains("a text of"), "{q}\n{e}");
    }
    assert!(start.elapsed() < Duration::from_secs(60), "{:?}", start.elapsed());
    // What fits still works.
    let (n, r) =
        run(&d, "n | with x = t + \" and \" + t | where x == \"some text 7 and some text 7\"", Limits::default()).await;
    assert!(n == 1 && r.is_ok(), "{r:?}");
}

/// The command that turns text into a vector is part of the run.
#[cfg(unix)]
#[tokio::test]
async fn a_slow_command_runs_out_of_time_too() {
    let d = folder("embed");
    let q = compile("table n { key id: Id  a: Int  t: Text }\nparam v: Vector\nn | count").unwrap();
    let given = [("v".to_string(), "some words".to_string())].into();
    let time = Some(Duration::from_millis(300));
    let mut db =
        Database::open(&d, Options { limits: Limits { time, ..Limits::default() }, ..Options::default() }).unwrap();
    db.embed = Some("sleep 20".into());
    let start = Instant::now();
    // One thread can still do other things meanwhile.
    let mut ticks = 0;
    let other = async {
        while ticks < 5 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            ticks += 1;
        }
        start.elapsed()
    };
    let (r, took) = tokio::join!(db.plan(&q, &given), other);
    assert!(stopped(&r.map(drop), "the longest it may"));
    assert!(took < Duration::from_millis(280) && start.elapsed() < Duration::from_secs(5), "{took:?}");
}

/// Rows matched with all others: the join has to stop now and then, or the clock never gets its turn on this one thread.
#[tokio::test]
async fn time_runs_out_in_a_join_that_never_ends() {
    let d = folder("turns");
    let limits = Limits { time: Some(Duration::from_millis(500)), ..Limits::default() };
    let start = Instant::now();
    for q in [
        "n as x | flatten n as y | flatten n as z | flatten n as w | count",
        "n as x | flatten n as y | flatten n as z | where x.a + y.a > z.a + 99999999 && x.t != z.t | count",
    ] {
        let (_, r) = run(&d, q, limits).await;
        assert!(stopped(&r, "the longest it may"), "{r:?}");
    }
    assert!(start.elapsed() < Duration::from_secs(20), "{:?}", start.elapsed());
}

/// With rules, asking where this number comes from makes a plan of many millions of parts, on any data.
#[tokio::test]
async fn time_runs_out_while_planning() {
    let query = r#"
        order_items as r1 | select { m3: (product.items as r4 | where ((qty - qty) <= qty) | avg(repeated(price))),
        m5: (product.items as r6 | where (order.status > r1.order.status) | min(repeated((order.payments as r7 | where (r6.order.customer is some) | count)))),
        m8: (product.items as r9 | where (match r1.order.status { Paid, Shipped => (order.customer?.city != some("Coffee")), Placed, Cancelled => (order.customer?.city is none) }) | avg(repeated((order.items as r10 | sum(repeated(price)))))),
        m11: (product.items as r12 | where (r1.order.customer is none) | sum(repeated((db.products as r13 | flatten (this.items | where (order.customer?.city is none)) as i14 | sum(repeated(i14.qty)))))),
        c15: product.items as r16 | where ((some(order.status) ?? order.status) == order.status) |
        select { c17: order.placed, c18: some((divide(price, qty, 20) ?? r1.price)), c19: order.items as r20, k21: order } |
        sort c18 desc, k21, c22: product.items as r23 | where (match order.status { Paid, Shipped => (month(order.placed) <= order.placed), Placed, Cancelled => (order.customer?.city is some) }) |
        where (product.items as r24 | where (order.customer is none) | empty) } |
        distinct | count
    "#;
    let shop = include_str!("../examples/shop/schema.rustle");
    let rule = "orders visible where status != Cancelled\n";
    let q = Program::new(&format!("{shop}\n{rule}"), query).compile().unwrap_or_else(|e| panic!("{e}"));
    let limits = Limits { time: Some(Duration::from_millis(500)), ..Limits::default() };
    let db = Database::open("examples/shop", Options { limits, ..Options::default() }).unwrap();
    let start = Instant::now();
    let r = db.why(&q, &Default::default(), None, &[], 10).await.map(drop);
    assert!(stopped(&r, "the longest it may"), "{r:?}");
    assert!(start.elapsed() < Duration::from_secs(20), "{:?}", start.elapsed());
}

/// Sets that many rows share are in memory once, however the rows go on.
#[tokio::test]
async fn shared_sets_take_their_room_once() {
    let d = folder("shared");
    let small = || Options { memory: Some(20_000_000), ..Options::default() };
    let few = "let few = n | where a < 1500 | select { id, a, t, k: if a < 500 then 1 else 2 }\n";
    // Written out for every row, most of these take far more.
    let queries = [
        "few as x | select { x.id, z: few } | sort id | take 2",
        "few as x | select { x.id, z: few | where k == x.k } | sort id | take 2",
        "few as x | select { x.id, z: few | where k == x.k | sort a } | sort id | take 2",
        "few as x | select { x.id, x.a, z: few | where a < 0, y: few } | where a > 7 | sort id | take 2",
    ];
    for q in queries {
        let (rows, r) = with(&d, &format!("{few}{q}"), small()).await;
        assert!(r.is_ok() && rows == 2, "{q}: {rows} {r:?}");
    }
    // One row that is too large stops the run instead.
    let (_, r) =
        with(&d, &format!("{few}{{ all: few as x | where a < 700 | select {{ x.a, z: few }} }}"), small()).await;
    assert!(r.is_err(), "{r:?}");
}

/// A set of everything is counted before its pieces are put together, so a run stops before it takes too much.
#[tokio::test]
async fn one_large_row_is_counted_whole() {
    let d = folder("whole");
    let q = "{ all: n | select { id, a, t, b: a + 1, c: a + 2, d: a + 3 } }";
    let of = |memory| Options { memory: Some(memory), threads: Some(4), ..Options::default() };
    // The row takes about 2 MB, and as much again while its pieces are put together.
    let (rows, r) = with(&d, q, of(7_000_000)).await;
    assert!(r.is_ok() && rows == 1, "{rows} {r:?}");
    let (_, r) = with(&d, q, of(4_500_000)).await;
    assert!(matches!(&r, Err(Error::Engine(m)) if m.contains("needs more than")), "{r:?}");
}
