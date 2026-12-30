//! Columns of JSON whose shape varies.
use rustle_lang::{Database, Options, Program};
use std::collections::HashMap;

const SCHEMA: &str = r#"
table people { key id: Id  name: Text  events: many events via who }
table events { key id: Id  who: people  data: Json  extra: Json? }
"#;

const PEOPLE: &str = "id,name\n1,Ann\n2,Bo\n";
const EVENTS: &str = r#"id,who,data,extra
1,1,"{""age"": 41, ""tags"": [""a"", ""b""], ""address"": {""city"": ""Oslo"", ""zip"": null}, ""lines"": [{""qty"": 2, ""price"": 1.50}, {""qty"": ""3"", ""price"": ""2.25""}]}","{""x"":1}"
2,1,"{""age"": ""41"", ""tags"": ""a"", ""address"": ""Oslo"", ""odd name"": {""a.b"": true}, ""at"": ""2026-01-31T02:30:00+02:00"", ""day"": ""2026-01-31""}",
3,2,"[1, 2.50, ""x"", null, [true]]",null
4,2,null,"[]"
5,2,"{""age"": 41.0, ""age"": 7.5, ""big"": 9007199254740993, ""small"": 0.1000000000000000055, ""lines"": []}","{""lines"":[{""qty"":1}]}"
"#;

fn folder(name: &str, events: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("rustle-json-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("people.csv"), PEOPLE).unwrap();
    std::fs::write(dir.join("events.csv"), events).unwrap();
    dir
}

async fn run(dir: &std::path::Path, query: &str) -> Result<String, String> {
    let q = Program::new(SCHEMA, query).compile().map_err(|p| p.to_string())?;
    let db = Database::open(dir, Options::default()).unwrap();
    let plan = db.plan(&q, &HashMap::new()).await.map_err(|e| e.to_string())?;
    db.json(plan).await.map_err(|e| e.to_string())
}

/// The values of a field `x` for events 1 to 5, or the whole answer.
#[tokio::test]
async fn each_type_is_none_where_it_does_not_fit() {
    let dir = folder("types", EVENTS);
    for (x, want) in [
        ("data.age", "41 | \"41\" | null | null | 7.5"),
        ("data.age.int()", "41 | 41 | null | null | null"),
        ("data.age.decimal(1)", "41.0 | 41.0 | null | null | 7.5"),
        ("data.age.text()", "\"41\" | \"41\" | null | null | \"7.5\""),
        ("data.age.kind()", "\"number\" | \"text\" | \"none\" | \"none\" | \"number\""),
        ("data.kind()", "\"object\" | \"object\" | \"list\" | \"none\" | \"object\""),
        ("data.address.city.text() ?? \"?\"", "\"Oslo\" | \"?\" | \"?\" | \"?\" | \"?\""),
        ("data.address.zip.kind()", "\"none\" | \"none\" | \"none\" | \"none\" | \"none\""),
        ("data.address", "{\"city\":\"Oslo\",\"zip\":null} | \"Oslo\" | null | null | null"),
        ("data.get(\"odd name\").get(\"a.b\").bool()", "null | true | null | null | null"),
        ("data.at.instant()", "null | \"2026-01-31T00:30:00Z\" | null | null | null"),
        ("data.day.date()", "null | \"2026-01-31\" | null | null | null"),
        ("data.at(1).decimal(2)", "null | null | 2.50 | null | null"),
        ("data.at(4).at(0).bool()", "null | null | true | null | null"),
        ("data.big.int()", "null | null | null | null | 9007199254740993"),
        ("data.small.decimal(19)", "null | null | null | null | 0.1000000000000000055"),
        ("data.tags.items() | count", "2 | 0 | 0 | 0 | 0"),
        ("data.items() | count", "0 | 0 | 5 | 0 | 0"),
        ("data.entries() | count", "4 | 6 | 0 | 0 | 4"),
        (
            "data.lines.items() | sum((value.qty.int() ?? 0) * (value.price.decimal(2) ?? 0))",
            "9.75 | 0.00 | 0.00 | 0.00 | 0.00",
        ),
        ("extra", "{\"x\":1} | null | null | [] | {\"lines\":[{\"qty\":1}]}"),
        ("extra is none", "false | true | false | false | false"),
        ("extra.kind()", "\"object\" | \"none\" | \"none\" | \"list\" | \"object\""),
        ("extra?.x.int()", "1 | null | null | null | null"),
        ("extra?.x is none", "false | true | false | false | false"),
        ("extra.get(\"x\") is none", "false | true | false | false | false"),
        ("extra?.lines.items() | sum(value.qty.int() ?? 0)", "0 | 0 | 0 | 0 | 1"),
        ("extra ?? data.age", "{\"x\":1} | \"41\" | null | [] | {\"lines\":[{\"qty\":1}]}"),
        (
            "{ a: data.age, b: some(data.age) }",
            "{\"a\":41,\"b\":41} | {\"a\":\"41\",\"b\":\"41\"} | {\"a\":null,\"b\":null} | {\"a\":null,\"b\":null} | {\"a\":7.5,\"b\":7.5}",
        ),
    ] {
        let q = format!("events | select {{ id, x: ({x}) }} | sort id");
        let got = run(&dir, &q).await.unwrap_or_else(|e| panic!("{x}\n{e}"));
        let field = |l: &str| l.split_once("\"x\":").unwrap().1.strip_suffix('}').unwrap().to_string();
        let got: Vec<_> = got.lines().map(field).collect();
        assert_eq!(got.join(" | "), want, "{x}");
    }
}

#[tokio::test]
async fn parts_are_rows() {
    let dir = folder("parts", EVENTS);
    for (q, want) in [
        (
            "events | flatten data.lines.items() as l | select { id, l.at, qty: l.value.qty.int() } | sort id, at",
            "{\"id\":1,\"at\":0,\"qty\":2}\n{\"id\":1,\"at\":1,\"qty\":3}\n",
        ),
        (
            "events | where data.big.int() is some | flatten data.entries() as e | sort e.name | select { e.name, e.value }",
            "{\"name\":\"age\",\"value\":7.5}\n{\"name\":\"big\",\"value\":9007199254740993}\n{\"name\":\"lines\",\"value\":[]}\n{\"name\":\"small\",\"value\":0.1000000000000000055}\n",
        ),
        // Grouping by a value read from the data, and following a reference beside it.
        (
            "events | flatten data.tags.items() as t | group (t.value.text() ?? \"\") as tag | select { tag, n: rows | count } | sort tag",
            "{\"tag\":\"a\",\"n\":1}\n{\"tag\":\"b\",\"n\":1}\n",
        ),
        ("people | select { id, lines: this.events } | sort id | take 0", ""),
        (
            "(events | sort id | first)?.data?.tags.items() | sort at desc | select { value }",
            "{\"value\":\"b\"}\n{\"value\":\"a\"}\n",
        ),
        ("events | where (data.lines.items() | any(value.qty.int() == some(3))) | select { id }", "{\"id\":1}\n"),
        (
            "events as e | where (data.lines.items() | any(true)) | select { id, l: data.lines.items() | sort at | select { q: value.qty, e.who.name } }",
            "{\"id\":1,\"l\":[{\"q\":2,\"name\":\"Ann\"},{\"q\":\"3\",\"name\":\"Ann\"}]}\n",
        ),
        ("events | select { k: data.lines } | distinct | count", "{\"value\":3}\n"),
    ] {
        let got = run(&dir, q).await.unwrap_or_else(|e| format!("{q}\n{e}"));
        assert_eq!(got, want, "{q}");
    }
}

#[tokio::test]
async fn mistakes_say_what_to_do() {
    let dir = folder("mistakes", EVENTS);
    for (q, want) in [
        ("events | where data.age == 41", "read a type from it first"),
        ("events | sort data.age", "read a type from it first"),
        ("events | group data.age as a", "read a type from it first"),
        ("events | max(data.age)", "read a type from it first"),
        ("events | where data.age in (events | select { x: data } | select { x })", "cannot look for"),
        ("events | where this == this", "read a type from it first"),
        ("events | sum(data.age)", "`.int()`"),
        ("events | where data.age is none", "`.kind()`"),
        ("events | flatten data.lines as l", "`.items()`"),
        ("events | select { id, x: extra.x }", "`?.x`"),
        ("events | select { id, x: data.age.number() }", "`Json` has text, int"),
        ("events | select { id, x: data.at(id) }", "written out"),
        ("events | select { id, x: data.get(who.name) }", "written out"),
        ("events | select { id, x: data.age.decimal(21) }", "from 0 to 20"),
        (
            "events | flatten who.events as e | flatten e.data.lines.items() as l | sum(l.value.qty.int() ?? 0)",
            "more than once",
        ),
    ] {
        let e = run(&dir, q).await.expect_err(q);
        assert!(e.contains(want), "{q}\n{e}");
    }
    let key = Program::new("table a { key id: Json }", "a | count").compile().err().unwrap().to_string();
    assert!(key.contains("can't be `Json`"), "{key}");
}

#[tokio::test]
async fn broken_data_is_reported() {
    for bad in ["{\"\"a\"\":}", "{", "nul", "1 2", "[1,]", "\"\"a", "{'a': 1}", "01", "NaN"] {
        let dir = folder("broken", &format!("id,who,data,extra\n1,1,\"{bad}\",\n"));
        let e = run(&dir, "events | count").await.expect_err(bad);
        assert!(e.contains("`events.data`: 1 row has a value that isn't JSON"), "{e}");
        // Without checking, what can't be read is missing.
        let q = Program::new(SCHEMA, "events | select { id, data, a: data.a.int(), n: data.items() | count }");
        let mut db = Database::open(&dir, Options::default()).unwrap();
        db.check = false;
        let plan = db.plan(&q.compile().unwrap(), &HashMap::new()).await.unwrap();
        let got = db.json(plan).await.unwrap();
        serde_json::from_str::<serde_json::Value>(&got).unwrap_or_else(|e| panic!("{bad}\n{got}\n{e}"));
        assert!(got.contains("\"a\":null"), "{bad}\n{got}");
    }
}

/// What the guide and the README show.
#[tokio::test]
async fn the_examples_run() {
    let dir = folder("examples", EVENTS);
    let blocks = |text: &'static str| text.split("```\n").filter(|b| b.starts_with("events")).collect::<Vec<_>>();
    let readme =
        include_str!("../README.md").split("```\n").find(|b| b.contains("data.lines.items() as line")).unwrap();
    let readme = readme.split_once("\n\n").unwrap().1;
    let mut queries: Vec<&str> = blocks(rustle_lang::GUIDE).iter().flat_map(|b| b.lines()).collect();
    assert_eq!(queries.len(), 3);
    queries.push(readme);
    for q in queries {
        let got = run(&dir, q).await.unwrap_or_else(|e| panic!("{q}\n{e}"));
        assert!(!got.is_empty(), "{q}");
    }
}

#[tokio::test]
async fn why_reads_through_json() {
    let dir = folder("why", EVENTS);
    let q = Program::new(SCHEMA, "events | select { id, n: data.lines.items() | sum(value.qty.int() ?? 0) }");
    let db = Database::open(&dir, Options::default()).unwrap();
    let at = [("id".to_string(), "1".to_string())];
    let w = db.why(&q.compile().unwrap(), &HashMap::new(), Some("n"), &at, 9).await.unwrap();
    assert_eq!(w.parts[0].rows.len(), 2, "{:?}", w.parts[0].rows);
    assert!(
        w.parts[0].rows[0].contains("\"value\":3") || w.parts[0].rows[0].contains("\"qty\":\"3\""),
        "{:?}",
        w.parts[0].rows
    );
}

#[tokio::test]
async fn a_draft_finds_json() {
    let dir = folder("draft", EVENTS);
    let d = Database::open(&dir, Options::default()).unwrap().draft().await.unwrap();
    // Event 3 has a list, event 4 a bare `null`, which could as well be a word.
    assert!(d.contains("data: Text"), "{d}");
    let text = EVENTS.replace("4,2,null,", "4,2,{},").replace(",null\n", ",\n");
    let d = Database::open(folder("draft", &text), Options::default()).unwrap().draft().await.unwrap();
    assert!(d.contains("data: Json\n") && d.contains("extra: Json?"), "{d}");
}
