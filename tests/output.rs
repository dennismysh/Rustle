use rustle_lang::output::{Format, Room};
use rustle_lang::{Database, Options, compile};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const NOTES: &str = "table notes { key id: Id  text: Text  more: Text?  size: Decimal  data: Json }\n";
const SHOP: &str = include_str!("../examples/shop/schema.rustle");

fn folder(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("rustle-output-{}-{name}", std::process::id()));
    std::fs::remove_dir_all(&d).ok();
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn notes(name: &str) -> PathBuf {
    let d = folder(name);
    let rows = "id,text,more,size,data\n\
                1,\"a, \"\"b\"\"\nc\",none,1.50,\"{\"\"a\"\": 1}\"\n\
                2,\"\", x ,20,[]\n\
                3,\"\x1b[31mred\",,0.125,null\n";
    std::fs::write(d.join("notes.csv"), rows).unwrap();
    d
}

async fn written(d: &Path, src: &str, format: Format, room: Room) -> Result<String, String> {
    let q = compile(src).map_err(|e| e.to_string())?;
    let db = Database::open(d, Options::default()).unwrap();
    let out = db.write(&q, &HashMap::new(), format, vec![], room).await.map_err(|e| e.to_string())?;
    Ok(String::from_utf8(out).unwrap())
}

#[tokio::test]
async fn csv_keeps_odd_text() {
    let d = notes("csv");
    let q = format!("{NOTES}notes | select {{ id, r: {{ text, more }}, size, data }} | sort id");
    let csv = written(&d, &q, Format::Csv, Room::default()).await.unwrap();
    let want = "id,r.text,r.more,size,data\n\
                1,\"a, \"\"b\"\"\nc\",none,1.5,\"{\"\"a\"\":1}\"\n\
                2,\"\",\" x \",20,[]\n\
                3,\x1b[31mred,,0.125,null\n";
    assert_eq!(csv, want);
    // A line can't be empty, or readers would skip it.
    let q = format!("{NOTES}notes | select {{ id, more }} | sort id desc | take 1 | select {{ more }}");
    assert_eq!(written(&d, &q, Format::Csv, Room::default()).await.unwrap(), "more\n\"\"\n");
    // What it writes it can read.
    let same = folder("csv-again");
    let all = format!("{NOTES}notes | sort id");
    std::fs::write(same.join("notes.csv"), written(&d, &all, Format::Csv, Room::default()).await.unwrap()).unwrap();
    assert_eq!(
        written(&same, &all, Format::Json, Room::default()).await.unwrap(),
        written(&d, &all, Format::Json, Room::default()).await.unwrap(),
    );
}

#[tokio::test]
async fn csv_has_no_place_for_sets() {
    let d = Path::new("examples/shop");
    for (q, at) in
        [("customers | select { id, r: { theirs: this.orders } }", "`r.theirs`"), ("orders | group status", "`rows`")]
    {
        let e = written(d, &format!("{SHOP}{q}"), Format::Csv, Room::default()).await.unwrap_err();
        assert!(e.contains(at) && e.contains("flatten"), "{e}");
    }
}

#[tokio::test]
async fn a_table_shows_nested_rows_beside_theirs() {
    let d = Path::new("examples/shop");
    let q = format!(
        "{SHOP}customers | sort id | take 2 | select {{ name, city, orders: this.orders | sort id | take 2 \
         | select {{ status, spent: items | sum(qty * price) }} }}"
    );
    let want = "\
name  city    orders.status  orders.spent
────  ──────  ─────────────  ────────────
Bo    none    Paid                   0
              Cancelled             19.98
────  ──────  ─────────────  ────────────
Ann   Durham  Cancelled             32.99
              Shipped                7.5

2 rows
";
    assert_eq!(written(d, &q, Format::Table, Room::default()).await.unwrap(), want);
    let first = written(d, &q, Format::Table, Room { rows: Some(1), ..Room::default() }).await.unwrap();
    assert!(first.contains("the first 1 row,") && !first.contains("Durham"), "{first}");
}

#[tokio::test]
async fn a_table_is_safe_to_look_at() {
    let d = notes("table");
    let q = format!("{NOTES}notes | sort id");
    let all = written(&d, &q, Format::Table, Room::default()).await.unwrap();
    for s in ["a, \"b\"\\nc", "\"none\"", "\"\"", "\\u{1b}[31mred", "  1.5 ", " 20 ", " 0.125"] {
        assert!(all.contains(s), "{s}\n{all}");
    }
    let day = "notes | sort id | take 1 | select { long: \"0123456789012345678901234567890\", n: 123456789012345678, \
               t: @2026-01-03T04:00:00.5Z - @2026-01-01T00:00:00Z }";
    let cut = written(&d, &format!("{NOTES}{day}"), Format::Table, Room { width: Some(40), ..Room::default() })
        .await
        .unwrap();
    let small = written(&d, &q, Format::Table, Room { memory: Some(1000), ..Room::default() }).await.unwrap_err();
    assert!(small.contains("--format json"), "{small}");
    // Numbers are never cut.
    assert!(cut.contains("01234567890…  123456789012345678  2d 4h 0.5s"), "{cut}");
}

#[tokio::test]
async fn fields_stand_as_written() {
    let d = Path::new("examples/shop");
    for q in [
        "(customers | select { name, id }) | union (customers | select { id, name })",
        "customers | select { name, id } | sort id | first",
        "customers | select { name, id, o: this.orders | select { status, id } } | sort name, id | take 2",
    ] {
        let json = written(d, &format!("{SHOP}{q}"), Format::Json, Room::default()).await.unwrap();
        let line = json.lines().next().unwrap();
        assert!(line.find("name").unwrap() < line.find("\"id\"").unwrap(), "{q}\n{line}");
    }
}

fn rustle(d: &Path, query: &str, args: &[&str]) -> Output {
    std::fs::write(d.join("q.rustle"), format!("{NOTES}{query}")).unwrap();
    let mut c = Command::new(env!("CARGO_BIN_EXE_rustle"));
    c.current_dir(d).args(["run", "q.rustle"]).args(args).output().unwrap()
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

#[test]
fn files_are_whole_or_not_there() {
    let d = notes("files");
    let ok = |o: Output| assert!(o.status.success() && o.stdout.is_empty(), "{}", text(&o.stderr));
    ok(rustle(&d, "notes | select { id } | sort id", &["--out", "ids.csv"]));
    assert_eq!(std::fs::read_to_string(d.join("ids.csv")).unwrap(), "id\n1\n2\n3\n");
    // A query that fails leaves the old file alone, and nothing else.
    let o = rustle(
        &d,
        "param n: Int\nnotes | select { id, n: n + 9223372036854775807 }",
        &["--n", "1", "--out", "ids.csv"],
    );
    assert!(text(&o.stderr).contains("overflow"), "{}", text(&o.stderr));
    let o = rustle(&d, "notes | sort id", &["--out", "ids.csv", "--max-rows", "2"]);
    assert!(text(&o.stderr).contains("more than 2 rows"), "{}", text(&o.stderr));
    assert_eq!(std::fs::read_to_string(d.join("ids.csv")).unwrap(), "id\n1\n2\n3\n");
    let names: Vec<_> = std::fs::read_dir(&d).unwrap().map(|f| f.unwrap().file_name()).collect();
    assert!(names.iter().all(|n| !n.to_string_lossy().ends_with(".part")), "{names:?}");
    // Nor does it write over its own tables.
    let o = rustle(&d, "notes | sort id", &["--out", "./notes.csv"]);
    assert!(text(&o.stderr).contains("holds the table `notes`"), "{}", text(&o.stderr));
    // Parquet comes back as it was.
    std::fs::create_dir_all(d.join("copy")).unwrap();
    ok(rustle(&d, "notes", &["--out", "copy/notes.parquet"]));
    let (a, b) = (rustle(&d, "notes | sort id", &[]), rustle(&d, "notes | sort id", &["--data", "copy"]));
    assert_eq!(text(&a.stdout), text(&b.stdout), "{}", text(&b.stderr));
    assert_eq!(text(&a.stdout).lines().count(), 3);
}

#[test]
fn options_say_what_is_wrong() {
    let d = notes("options");
    for (args, why) in [
        (["--format", "xml"], "table, json, csv or parquet"),
        (["--out", "x.xlsx"], "which format is `x.xlsx`"),
        (["--show", "few"], "a whole number, or `all`"),
        (["--out", "no/such/x.csv"], "can't write no/such/x.csv"),
    ] {
        let o = rustle(&d, "notes", &args);
        assert!(!o.status.success() && text(&o.stderr).contains(why), "{args:?}: {}", text(&o.stderr));
    }
    // A parameter of the query goes first.
    let o = rustle(&d, "param show: Int\nnotes | select { id, n: show } | sort id | take 1", &["--show", "7"]);
    assert_eq!(text(&o.stdout), "{\"id\":1,\"n\":7}\n", "{}", text(&o.stderr));
}
