//! Steps in time, and filling gaps with them.
use rustle_lang::{Database, Options, Program};
use std::path::PathBuf;

const SCHEMA: &str = r#"
table shops { key id: Int  name: Text  opened: Date  closed: Date?  orders: many orders via shop }
table orders { key id: Int  shop: shops  placed: Date  at: Instant  total: Decimal }
"#;
const SHOPS: &str = "id,name,opened,closed\n1,Oslo,2026-01-30,2026-02-02\n2,Bergen,2026-01-31,\n";
const ORDERS: &str = "id,shop,placed,at,total
1,1,2026-01-30,2026-01-30T23:30:00Z,2.50
2,1,2026-02-01,2026-02-01T00:00:00Z,4.00
3,2,2026-02-01,2026-02-01T02:59:59Z,1.25
";

fn folder(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rustle-every-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("shops.csv"), SHOPS).unwrap();
    std::fs::write(dir.join("orders.csv"), ORDERS).unwrap();
    dir
}

async fn run(name: &str, query: &str) -> Result<String, String> {
    let q = Program::new(SCHEMA, query).compile().map_err(|p| p.to_string())?;
    let db = Database::open(folder(name), Options::default()).unwrap();
    let plan = db.plan(&q, &Default::default()).await.map_err(|e| e.to_string())?;
    db.json(plan).await.map_err(|e| e.to_string())
}

#[tokio::test]
async fn days_without_orders_are_zero() {
    let q = "every 1.day from @2026-01-30 to @2026-02-02 as d
        | select { day: d.start, n: orders | where placed == d.start | count, total: orders | where placed == d.start | sum(total) }
        | sort day";
    let want = r#"{"day":"2026-01-30","n":1,"total":2.50}
{"day":"2026-01-31","n":0,"total":0.00}
{"day":"2026-02-01","n":2,"total":5.25}
{"day":"2026-02-02","n":0,"total":0.00}
"#;
    assert_eq!(run("days", q).await.unwrap(), want);
}

#[tokio::test]
async fn every_day_of_every_shop() {
    let q = "(shops as s | flatten every 1.day from s.opened to s.closed as d) as r
        | select { r.name, day: r.d.start, n: r.orders | where placed == r.d.start | count } | sort name, day";
    let want = r#"{"day":"2026-01-30","n":1,"name":"Oslo"}
{"day":"2026-01-31","n":0,"name":"Oslo"}
{"day":"2026-02-01","n":1,"name":"Oslo"}
{"day":"2026-02-02","n":0,"name":"Oslo"}
"#;
    assert_eq!(run("grid", q).await.unwrap(), want);
}

#[tokio::test]
async fn hours_from_the_first_to_the_last() {
    let q = "every 2.hours from (orders | min(at)) to (orders | max(at)) as h
        | where !(orders | where at >= h.start && at < h.next | empty)
        | select { h.start, n: orders | where at >= h.start && at < h.next | count } | sort start";
    let out = run("hours", q).await.unwrap();
    let n: Vec<_> = out.lines().map(|l| l.chars().rev().nth(1).unwrap()).collect();
    assert_eq!((out.lines().count(), n), (3, vec!['1', '1', '1']), "{out}");
}

#[tokio::test]
async fn months_keep_their_day_where_they_can() {
    let q = "every 1.month from @2026-01-31 to @2026-04-30 | sort start";
    let want = [("01-31", "02-28"), ("02-28", "03-31"), ("03-31", "04-30"), ("04-30", "05-31")];
    let out = run("months", q).await.unwrap();
    for (l, (a, b)) in out.lines().zip(want) {
        assert!(l.contains(&format!(r#""start":"2026-{a}""#)) && l.contains(&format!(r#""next":"2026-{b}""#)), "{out}");
    }
    assert_eq!(out.lines().count(), 4);
}

#[tokio::test]
async fn nothing_to_step_through() {
    for q in [
        "every 1.day from @2026-02-01 to @2026-01-01",
        "every 1.day from (orders | where id > 9 | min(placed)) to @2026-01-01",
    ] {
        assert_eq!(run("none", q).await.unwrap(), "", "{q}");
    }
}

#[tokio::test]
async fn mistakes() {
    for (q, want) in [
        ("every 0.days from @2026-01-01 to @2026-02-01", "needs a whole number above zero"),
        ("every 1.hour from @2026-01-01 to @2026-02-01", "use an `Instant` for hours and minutes"),
        ("every 1.day from @2026-01-01 to @2026-02-01T00:00:00Z", "start and end alike"),
        ("every 1.day from 1 to 2", "goes from one Date or Instant to another"),
        ("every 1.fortnight from @2026-01-01 to @2026-02-01", "fortnight"),
        ("every 1.minute from @1900-01-01T00:00:00Z to @2026-02-01T00:00:00Z | count", "take longer steps"),
        (
            "every 1.day from @2026-01-01 to @2026-02-01 as d | flatten orders as o | sum(o.total)",
            "count a value more than once",
        ),
    ] {
        let got = run("mistakes", q).await.unwrap_err();
        assert!(got.contains(want), "{q}: {got}");
        println!("{q}\n  {got}");
    }
}
