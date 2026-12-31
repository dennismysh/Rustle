//! Queries that gave a wrong answer, or an error of the engine's own, before a random test found them. They depend on how
//! the engine puts several stages together, so each runs as it would on small tables and as on large ones.
use rustle_lang::{Database, Options, compile};
use std::collections::HashMap;

const SCHEMA: &str = r#"
table t { key id: Id  g: Int  s: Text  x: Int  p: Decimal  day: Date  j: Json }
table people { key id: Id  name: Text  town: Text?  mail: Text? }
"#;

fn open(name: &str, rows: impl IntoIterator<Item = String>, options: Options) -> Database {
    let dir = std::env::temp_dir().join(format!("rustle-{}-{name}-{}", std::process::id(), options.eager));
    std::fs::create_dir_all(&dir).unwrap();
    let t: String = rows.into_iter().map(|r| r + "\n").collect();
    std::fs::write(dir.join("t.csv"), format!("id,g,s,x,p,day,j\n{t}")).unwrap();
    std::fs::write(dir.join("people.csv"), "id,name,town,mail\n1,Ann,X,X\n2,Bo,X,\n3,Cy,,Y\n4,Di,Y,Y\n5,Ed,Y,q\n")
        .unwrap();
    Database::open(&dir, options).unwrap()
}

async fn ask(db: &Database, q: &str) -> String {
    let q = compile(&format!("{SCHEMA}{q}")).unwrap_or_else(|e| panic!("{q}: {e}"));
    let plan = db.plan(&q, &HashMap::new()).await.unwrap();
    let rows = db.json(plan).await.unwrap_or_else(|e| panic!("{e}"));
    let mut rows: Vec<&str> = rows.lines().collect();
    if !q.ty.to_string().starts_with('[') {
        rows.sort();
    }
    let rows = rows.join(" ");
    // A single value.
    match rows.strip_prefix(r#"{"value":"#).and_then(|v| v.strip_suffix('}')) {
        Some(value) if !value.contains('{') => value.into(),
        _ => rows,
    }
}

async fn all_say(name: &str, cases: &[(&str, &str)]) {
    let rows = [
        r#"1,1,a,2,0.12,1500-03-09,"{""a"":1,""b"":5}""#,
        r#"2,1,b,3,1.55,2024-02-29,"{""a"":2,""b"":5}""#,
        r#"3,2,a,7,2.5,9999-12-31,"{""a"":9,""b"":1}""#,
        r#"4,2,b,-1,0.6,0001-05-05,"{""a"":1,""b"":1}""#,
    ];
    for eager in [false, true] {
        let db = open(name, rows.map(String::from), Options { eager, threads: Some(2), ..Options::default() });
        for (q, answer) in cases {
            assert_eq!(ask(&db, q).await, *answer, "{q} (eager: {eager})");
        }
    }
}

/// A group's key is unique among the groups, but no longer once they have been joined with other rows.
#[tokio::test]
async fn a_key_of_groups_repeats_after_flatten() {
    let pairs = "t | flatten (db.t | group g as k) as y | select { k: y.k, s } | distinct";
    all_say(
        "keys",
        &[
            (format!("{pairs} | count").as_str(), "4"),
            (format!("{pairs} | group k as h | count").as_str(), "2"),
            (format!("{pairs} | select {{ k }} | distinct | count").as_str(), "2"),
            (
                format!("{pairs} | group k as h | select {{ h, n: rows | count }}").as_str(),
                r#"{"h":1,"n":2} {"h":2,"n":2}"#,
            ),
            ("t | flatten (db.t | group g as k) as y | select { y, s } | group y.k as h | count", "2"),
            ("t | group g as k | flatten rows as y | select { k, x: y.x } | distinct | group k as h | count", "2"),
        ],
    )
    .await;
}

/// Several windows above each other, where one reads what another one made.
#[tokio::test]
async fn places_and_totals_in_a_chain() {
    all_say(
        "chains",
        &[
            ("t | sort id | lag as a | lag as b | lag as c | count", "4"),
            (
                "t | sort id | lag as a | lag as b | lag as c | select { z: c?.b?.a?.x }",
                r#"{"z":null} {"z":null} {"z":null} {"z":2}"#,
            ),
            (
                "t | sort id | lag as a | select { y: a?.x ?? 0 } | lag as b | lag as c | skip 2 | select { z: c?.b?.y }",
                r#"{"z":0} {"z":2}"#,
            ),
            (
                "t | sort id | lag as a | lag as b | scan m = 0 then m + x | scan n = 0 then n + m | lag as c
                   | select { n, z: c?.b?.x }",
                r#"{"n":2,"z":null} {"n":7,"z":null} {"n":19,"z":2} {"n":30,"z":3}"#,
            ),
        ],
    )
    .await;
}

/// Fields of a document, digits and texts that differ in one place only.
#[tokio::test]
async fn nearly_equal_calculations_are_kept_apart() {
    all_say(
        "nearly",
        &[
            // 3 and 10, against 13 and 12.
            ("t | group g | where (rows | sum(j.a.int() ?? 0)) > (db.t | sum(j.b.int() ?? 0)) | count", "0"),
            ("t | group g | where (rows | sum(j.b.int() ?? 0)) * 2 > (db.t | sum(j.a.int() ?? 0)) | select { g }", r#"{"g":1}"#),
            // 0 + 2 and 2 + 1, against 0.1 + 1.6 + 2.5 + 0.6.
            (
                "t | group g | where (rows | sum(divide(p, 1, 0) ?? 0)) * 2 > (db.t | sum(divide(p, 1, 1) ?? 0)) | select { g }",
                r#"{"g":2}"#,
            ),
            (
                "(t | group j.a.int() ?? 0 as k | select { k, n: rows | count })
                   | intersect (t | group j.b.int() ?? 0 as k | select { k, n: rows | count })",
                r#"{"k":1,"n":2}"#,
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn months_of_any_date() {
    all_say(
        "months",
        &[
            (
                "t | sort id | select { m: month(day), y: year(day) }",
                r#"{"m":"1500-03-01","y":"1500-01-01"} {"m":"2024-02-01","y":"2024-01-01"} {"m":"9999-12-01","y":"9999-01-01"} {"m":"0001-05-01","y":"0001-01-01"}"#,
            ),
            ("month(@9999-12-31)", r#""9999-12-01""#),
            ("t | where month(day) == month(@1500-03-31) | select { id }", r#"{"id":1}"#),
        ],
    )
    .await;
}

/// Two tests for all rows inside each other become joins by the same column, which one of them calculates.
#[tokio::test]
async fn all_inside_all() {
    let q = "people as o | where !(db.people as a | where !(db.people as b | where o.mail != mail | where town == o.town | empty)
        && o.town == mail | where !(db.people as d | where mail != o.town && o.town == mail | empty) | empty) | select { id }";
    all_say("inside", &[(q, "")]).await;
}

/// Sorted rows that something is calculated from afterwards, enough of them to go to several threads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_sorted_rows_stay_in_order() {
    const N: i64 = 60_000;
    let rows = (0..N).map(|i| {
        let id = i * 7919 % N;
        format!(r#"{id},1,a,{id},1.5,2024-01-01,"{{""a"":{id}}}""#)
    });
    let db = open("sorted", rows, Options { threads: Some(7), ..Options::default() });
    for _ in 0..5 {
        let got = ask(&db, "t | select { id, v: j.a.text() } | sort id desc").await;
        assert!(got.split(' ').eq((0..N).rev().map(|i| format!("{{\"id\":{i},\"v\":\"{i}\"}}"))));
    }
}
