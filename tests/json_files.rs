//! Files of JSON objects as tables.
use rustle_lang::{Database, Files, Limits, Options, compile};
use std::path::PathBuf;

fn folder(name: &str, files: &[(&str, &str)]) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rustle-json-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    for (n, t) in files {
        std::fs::write(dir.join(n), t).unwrap();
    }
    dir
}

async fn with(db: Database, src: &str) -> Result<String, String> {
    let q = compile(src).map_err(|e| e.to_string())?;
    let plan = db.plan(&q, &Default::default()).await.map_err(|e| e.to_string())?;
    db.json(plan).await.map_err(|e| e.to_string())
}
async fn run(dir: &PathBuf, src: &str) -> Result<String, String> {
    with(Database::open(dir, Options::default()).unwrap(), src).await
}

const T: &str = "table t { key id: Id  n: Int?  s: Text? }\nt | sort id";

#[tokio::test(flavor = "multi_thread")]
async fn lists_and_lines_read_the_same() {
    let want = "{\"id\":1,\"n\":5,\"s\":\"é \\\"x\\\"\"}\n{\"id\":2,\"n\":null,\"s\":null}\n{\"id\":3,\"n\":100,\"s\":\"7.50\"}\n";
    let (a, b, c) =
        (r#"{"id":1,"n":5.0,"s":"\u00e9 \"x\""}"#, r#"{"s":null,"id":2}"#, r#"{"id":"3","n":1e2,"s":7.50,"x":[{}]}"#);
    let all = [
        ("t.json", format!("[{a},{b},{c}]")),
        ("t.json", format!("\u{feff} [\n{a} ,\n\n{b},{c}\n]\n ")),
        ("t.json", format!("{a}{b} {c}")),
        ("t.json", format!("{a}\n{b}\n{c}\n")),
        ("t.json", format!("{}\n{b}\n{c}\n", a.replace(',', ",\n"))),
        ("t.jsonl", format!("{a}\n{b}\n{c}")),
        ("t.ndjson", format!("\u{feff}\r\n{a}\r\n\r\n  {b}\r\n{c}\r\n \r\n")),
    ];
    for (i, (name, text)) in all.iter().enumerate() {
        let dir = folder(&format!("same{i}"), &[(name, text)]);
        assert_eq!(run(&dir, T).await.unwrap(), want, "{text}");
        let files = Files::new([(name.to_string(), text.clone().into())]).await.unwrap();
        assert_eq!(with(Database::of(files, Options::default()).unwrap(), T).await.unwrap(), want, "{text}");
    }
    for (name, text) in [("t.json", ""), ("t.json", " [ ] "), ("t.jsonl", "\n\n")] {
        assert_eq!(run(&folder("empty", &[(name, text)]), T).await.unwrap(), "", "{text}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn damaged_files_are_errors_with_a_line() {
    for (name, text, want) in [
        ("t.json", "[{\"id\":1},\n{\"id\":2}", "t.json, line 2: the list that starts this file has no `]`"),
        ("t.json", "[{\"id\":1}\n{\"id\":2}]", "line 2: a `,` or the `]`"),
        ("t.json", "[{\"id\":1},\n]", "line 2"),
        ("t.json", "[,{\"id\":1}]", "line 1"),
        ("t.json", "[{\"id\":1}] {}", "line 1: there is more after the end"),
        ("t.json", "[{\"id\":1},\n 5]", "line 2: integer `5` stands where there should be an object"),
        ("t.json", "{\"id\":1}\n{\"id\":", "line 2: the file ends in the middle"),
        ("t.json", "{\"id\":1}\n{\"id\":01}", "line 2"),
        ("t.json", "[{\"id\":1,\n\"n\":NaN}]", "line 2"),
        ("t.jsonl", "{\"id\":1}\n\n{\"id\":2} {\"id\":3}\n", "t.jsonl, line 3"),
        ("t.jsonl", "{\"id\":1}\n{\"id\":2,\n\"n\":3}\n", "line 2"),
        ("t.jsonl", "[{\"id\":1}]\n", "line 1: sequence stands where"),
    ] {
        let e = run(&folder("damaged", &[(name, text)]), T).await.unwrap_err();
        assert!(e.contains(want), "{text}: {e}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn values_that_do_not_fit_are_named() {
    for (ty, value, want) in [
        (
            "Int",
            "1.5",
            "`t.v`: 1 row has a value that isn't a whole number that fits in 64 bits, such as 1.5 on line 2 of t.jsonl",
        ),
        ("Int", "9223372036854775808", "whole number"),
        ("Int", "\"x\"", "such as \"x\""),
        ("Int", "true", "whole number"),
        ("Bool", "1", "true or false"),
        ("Decimal", "\"1,5\"", "a decimal like 12.50"),
        ("Decimal", "1e40", "more than 38 digits"),
        ("Text", "{}", "isn't text"),
        ("Text", "false", "isn't text"),
        ("Date", "\"2026-02-30\"", "isn't a day"),
        ("Date", "\"2026-02-03T01:00:00Z\"", "isn't a day"),
        ("Date", "20260203", "isn't a day"),
        ("Instant", "1767225600", "isn't a moment"),
        ("Vector", "[1, \"a\"]", "isn't a list of numbers"),
        ("Int", "null", "nothing in a required field"),
        ("Color", "\"blue\"", "isn't one of `Color`'s cases, such as \"blue\""),
    ] {
        let dir = folder("misfit", &[("t.jsonl", &format!("\n{{\"id\":1,\"v\":{value}}}\n"))]);
        let q = format!("enum Color {{ red }}\ntable t {{ key id: Id  v: {ty} }}\nt | count");
        let e = run(&dir, &q).await.unwrap_err();
        assert!(e.contains(want), "{ty} {value}: {e}");
    }
    let dir = folder("misfit", &[("t.jsonl", "{\"id\":1}\n{\"id\":1}\n")]);
    assert!(
        run(&dir, "table t { key id: Id }\nt | count").await.unwrap_err().contains("more than one row has the key 1")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn paths_reach_into_objects() {
    let text = r#"[{"_id":{"$oid":"65a1"},"a":{"b":{"c":3},"x.y":1},"a.b":9,"l":[{"p":1}]},
        {"_id":{"$oid":"65a2"},"a":{"b":null}}, {"_id":{"$oid":"65a3"},"a":4}]"#;
    let dir = folder("paths", &[("t.json", text)]);
    let q = r#"table t { key id: Id from "_id.$oid"  c: Int? from "a.b.c"  b: Int? from "a.b" }
        t | sort id"#;
    // A field with the whole name goes before a path.
    let want = "{\"id\":\"65a1\",\"c\":3,\"b\":9}\n{\"id\":\"65a2\",\"c\":null,\"b\":null}\n{\"id\":\"65a3\",\"c\":null,\"b\":null}\n";
    assert_eq!(run(&dir, q).await.unwrap(), want);
    let q = r#"table t { key id: Id from "_id.$oid"  c: Int? from "a.b.c"  whole: Json? from "a"  l: Json? }
        t | sort id | select { id, c, k: whole.kind(), p: l.at(0)?.p.int() }"#;
    let want = "{\"id\":\"65a1\",\"c\":3,\"k\":\"object\",\"p\":1}\n{\"id\":\"65a2\",\"c\":null,\"k\":\"object\",\"p\":null}\n\
        {\"id\":\"65a3\",\"c\":null,\"k\":\"number\",\"p\":null}\n";
    assert_eq!(run(&dir, q).await.unwrap(), want);
    let e = run(&dir, "table t { key id: Id from \"_id.$oid\"  p: Int? from \"l.p\" }\nt | count").await.unwrap_err();
    assert!(e.contains("a list on the way to it"), "{e}");
}

/// Long files are read in parts by several threads, and objects longer than a piece of the file are read whole.
#[tokio::test(flavor = "multi_thread")]
async fn long_files_lose_nothing() {
    let (mut lines, mut list) = (String::new(), String::from("["));
    let mut sum = 0i64;
    for i in 0..60_000i64 {
        let pad = if i % 20_011 == 7 { "x".repeat(3 << 20) } else { "é".repeat((i * 7 % 150) as usize) };
        let row = format!("{{\"pad\":\"{pad}\",\"id\":{i},\"n\":{}}}", i * 3);
        sum += i * 3;
        lines += &row;
        lines.push('\n');
        list += if i > 0 { ",\n" } else { "" };
        list += &row;
    }
    list.push(']');
    for (name, text) in [("t.jsonl", &lines), ("t.json", &lines), ("t.json", &list)] {
        let dir = folder("long", &[(name, text)]);
        for threads in [1, 4] {
            let db = || Database::open(&dir, Options { threads: Some(threads), ..Options::default() }).unwrap();
            let t = "table t { key id: Id  n: Int  pad: Text }";
            assert_eq!(with(db(), &format!("{t} t | sum(n)")).await.unwrap(), format!("{{\"value\":{sum}}}\n"));
            assert_eq!(with(db(), &format!("{t} t | count")).await.unwrap(), "{\"value\":60000}\n");
        }
        let limits = Limits { read: Some(1 << 20), ..Limits::default() };
        let db = Database::open(&dir, Options { limits, ..Options::default() }).unwrap();
        let e = with(db, "table t { key id: Id }\nt | count").await.unwrap_err();
        assert!(e.contains("needs to read more than 1 MB"), "{e}");
    }
    // The line in a message counts from the start of the file, whichever part it's in.
    let bad = lines.replace("\"id\":59990,", "\"id\":[],");
    let e = run(&folder("long", &[("t.jsonl", &bad)]), "table t { key id: Id }\nt | count").await.unwrap_err();
    assert!(e.contains("such as [] on line 59991 of t.jsonl"), "{e}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_draft_fits_what_it_was_made_from() {
    let people = r#"[{"_id":{"$oid":"65a1"},"name":"Ann","address":{"city":"Durham","zip":1},"born":"1990-01-02",
          "at":{"$date":"2026-01-02T03:04:05.123Z"},"pay":{"$numberDecimal":"12.50"},"tags":["a"],"odd":1},
        {"_id":{"$oid":"65a2"},"name":"Bo","address":{},"at":{"$date":"2026-01-02T03:04:05+02:00"},
          "pay":{"$numberDecimal":"7"},"tags":[],"odd":"b"}]"#;
    let visits = "{\"id\":1,\"person_id\":{\"$oid\":\"65a1\"},\"n\":5.0}\n{\"id\":2,\"n\":7,\"person_id\":null}\n";
    let dir = folder(
        "draft",
        &[("people.json", people), ("visits.jsonl", visits), ("moods.asked.jsonl", "{}"), ("n.json", "5")],
    );
    let draft = Database::open(&dir, Options::default()).unwrap().draft().await.unwrap();
    for want in [
        "key _id: Id from \"_id.$oid\"",
        "born: Date?",
        "at: Instant from \"at.$date\"",
        "pay: Decimal from \"pay.$numberDecimal\"",
        "address: Json  // with city, zip",
        "tags: Json  // lists",
        "odd: Text  // some are numbers",
        "person: people? from \"person_id.$oid\"",
        "visits: many visits via person",
        "n: Int\n",
        "Left out n.json: n.json, line 1: integer `5`",
        "from \\\"address.city\\\"".replace('\\', "").as_str(),
    ] {
        assert!(draft.contains(want), "{want}: {draft}");
    }
    assert!(!draft.contains("moods"), "{draft}");
    let q = format!("{draft}\npeople | sort name | select {{ name, pay, n: this.visits | sum(n), at }}");
    let want = "{\"name\":\"Ann\",\"pay\":12.5,\"n\":5,\"at\":\"2026-01-02T03:04:05.123Z\"}\n\
        {\"name\":\"Bo\",\"pay\":7.0,\"n\":0,\"at\":\"2026-01-02T01:04:05Z\"}\n";
    assert_eq!(run(&dir, &q).await.unwrap(), want);
}
