//! Files and folders as other tools leave them, and files that change.
use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::Float32Type;
use datafusion::parquet::arrow::ArrowWriter;
use rustle_lang::{Database, Options, compile};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

const T: &str = "table t { key id: Int  a: Text  b: Text? }\n";

fn folder(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("rustle-odd-{}-{name}", std::process::id()));
    std::fs::remove_dir_all(&d).ok();
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn put(d: &Path, name: &str, text: &str) {
    std::fs::create_dir_all(d.join(name).parent().unwrap()).unwrap();
    std::fs::write(d.join(name), text).unwrap();
}

fn parquet(d: &Path, name: &str, columns: Vec<(&str, ArrayRef)>) {
    put(d, name, "");
    let rows = RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, a)| (n, a, true))).unwrap();
    let mut w = ArrowWriter::try_new(std::fs::File::create(d.join(name)).unwrap(), rows.schema(), None).unwrap();
    w.write(&rows).unwrap();
    w.close().unwrap();
}

fn one(d: &Path, name: &str, id: i64, a: &str) {
    parquet(d, name, vec![("id", Arc::new(Int64Array::from(vec![id]))), ("a", Arc::new(StringArray::from(vec![a])))]);
}

async fn run(d: &Path, src: &str) -> Result<String, String> {
    let q = compile(src).unwrap();
    let db = Database::open(d, Options::default()).unwrap();
    let plan = db.plan(&q, &HashMap::new()).await.map_err(|e| e.to_string())?;
    db.json(plan).await.map_err(|e| e.to_string())
}

#[tokio::test(flavor = "multi_thread")]
async fn csv_files_of_a_folder_need_the_same_columns() {
    let d = folder("columns");
    let q = format!("{T}t | sort id");
    put(&d, "t.csv/1.csv", "id,a,b\n1,A,B\n");
    put(&d, "t.csv/2/2.csv", "id,a,b\n2,C,D\n");
    put(&d, "t.csv/3.csv", "");
    let want = "{\"id\":1,\"a\":\"A\",\"b\":\"B\"}\n{\"id\":2,\"a\":\"C\",\"b\":\"D\"}\n";
    assert_eq!(run(&d, &q).await.unwrap(), want);
    // The values of one column would count as another's.
    put(&d, "t.csv/4.csv", "id,b,a\n4,B,A\n");
    let e = run(&d, &q).await.unwrap_err();
    assert!(e.contains("4.csv with id,b,a") && e.contains("same order"), "{e}");
}

#[tokio::test(flavor = "multi_thread")]
async fn folders_inside_are_read_and_hidden_files_are_not() {
    let d = folder("inside");
    let q = "table t { key id: Int  a: Text }\nt | select { id } | sort id";
    one(&d, "t/1.parquet", 1, "x");
    one(&d, "t/2025/2.parquet", 2, "x");
    one(&d, "t/year=2026/3.parquet", 3, "x");
    one(&d, "t/year=2026/more/4.parquet", 4, "x");
    one(&d, "t/_temporary/0/5.parquet", 5, "x");
    one(&d, "t/.6.parquet", 6, "x");
    assert_eq!(run(&d, q).await.unwrap(), "{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n{\"id\":4}\n");
    // What is left of a file that was never finished.
    put(&d, "t/7.parquet", "");
    let e = run(&d, q).await.unwrap_err();
    assert!(e.contains("7.parquet is empty"), "{e}");
    std::fs::remove_file(d.join("t/7.parquet")).unwrap();
    one(&d, "t.parquet", 9, "x");
    let e = run(&d, q).await.unwrap_err();
    assert!(e.contains("in two places"), "{e}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_name_stands_for_itself() {
    let d = folder("names").join("d[1]");
    put(&d, "a1.csv", "id,a\n1,wrong\n");
    put(&d, "a[1].csv", "id,a\n2,right\n");
    one(&d, "u?.parquet", 3, "x");
    let q = "table t { key id: Int  a: Text } from \"a[1].csv\"\ntable u { key id: Int } from \"u?.parquet\"\n\
             t | select { a, u: u | sum(id) }";
    assert_eq!(run(&d, q).await.unwrap(), "{\"a\":\"right\",\"u\":3}\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn durations_keep_their_unit() {
    let d = folder("durations");
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("id", Arc::new(Int64Array::from(vec![1]))),
        ("s", Arc::new(DurationSecondArray::from(vec![3600]))),
        ("ms", Arc::new(DurationMillisecondArray::from(vec![3_600_000]))),
        ("us", Arc::new(DurationMicrosecondArray::from(vec![3_600_000_000]))),
        ("ns", Arc::new(DurationNanosecondArray::from(vec![3_600_000_000_000]))),
    ];
    parquet(&d, "t.parquet", columns);
    let schema = Database::open(&d, Options::default()).unwrap().draft().await.unwrap();
    assert!(schema.contains("ns: Duration"), "{schema}");
    let q = format!("{schema}t | select {{ a: s == ms, b: ms == us, c: us == ns, d: s == 1.hours }}");
    assert_eq!(run(&d, &q).await.unwrap(), "{\"a\":true,\"b\":true,\"c\":true,\"d\":true}\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn saved_durations_can_be_read_back() {
    use rustle_lang::output::{Format, Room};
    let d = folder("spans");
    let all = "0\n1\n-1\n-1500000\n5400000000\n34560000000001\n9223372036854775807\n-9223372036854775808\n\n";
    let rows: String = all.lines().enumerate().map(|(i, us)| format!("{i},{us}\n")).collect();
    put(&d, "t.csv", &format!("id,x\n{rows}"));
    let q = "table t { key id: Int  x: Duration? }\nt | sort id";
    let want = run(&d, q).await.unwrap();
    assert!(want.contains("\"PT5400S\"") && want.contains("null"), "{want}");
    for (format, ending) in
        [(Format::Csv, "csv"), (Format::Json, "json"), (Format::Json, "jsonl"), (Format::Parquet, "parquet")]
    {
        let db = Database::open(&d, Options::default()).unwrap();
        let out = db.write(&compile(q).unwrap(), &HashMap::new(), format, vec![], Room::default()).await.unwrap();
        let to = folder(&format!("spans-{ending}"));
        std::fs::write(to.join(format!("t.{ending}")), out).unwrap();
        assert_eq!(run(&to, q).await.unwrap(), want, "{ending}");
        let schema = Database::open(&to, Options::default()).unwrap().draft().await.unwrap();
        assert!(schema.contains("x: Duration?"), "{schema}");
    }
    let e = "`t.x`: 1 row has a value that isn't a duration like PT1.5S or P1DT2H";
    for odd in ["P1M", "1 day", "1.5"] {
        put(&d, "t.csv", &format!("id,x\n1,PT1S\n2,{odd}\n"));
        assert!(run(&d, q).await.unwrap_err().contains(e), "{odd}");
    }
    std::fs::remove_file(d.join("t.csv")).unwrap();
    put(&d, "t.json", "{\"id\":1,\"x\":\"P1M\"}");
    assert!(run(&d, q).await.unwrap_err().contains(e));
    // Codes that look a little like durations stay text.
    put(&d, "t.json", "{\"id\":1,\"x\":\"P1D\"}");
    assert!(Database::open(&d, Options::default()).unwrap().draft().await.unwrap().contains("x: Text"));
}

#[tokio::test(flavor = "multi_thread")]
async fn moments_are_cut_to_microseconds() {
    let d = folder("moments");
    let fine = "2026-01-31T09:30:00.123456789Z";
    put(&d, "c.csv", &format!("id,at\n1,{fine}\n"));
    put(&d, "j.json", &format!("{{\"id\":1,\"at\":\"{fine}\",\"x\":{{\"at\":\"{fine}\"}}}}"));
    let ns = TimestampNanosecondArray::from(vec![1_769_851_800_123_456_789]).with_timezone("UTC");
    parquet(&d, "p.parquet", vec![("id", Arc::new(Int64Array::from(vec![1]))), ("at", Arc::new(ns))]);
    let schema = Database::open(&d, Options::default()).unwrap().draft().await.unwrap();
    assert_eq!(schema.matches("at: Instant").count(), 3, "{schema}");
    let q = format!(
        "{schema}j | select {{ at, c: c | max(at), p: p | max(at), x: x.at.instant(), t: instant(\"{fine}\") }}"
    );
    let at = "\"2026-01-31T09:30:00.123456Z\"";
    let want = format!("{{\"at\":{at},\"c\":{at},\"p\":{at},\"x\":{at},\"t\":{at}}}\n");
    assert_eq!(run(&d, &q).await.unwrap(), want);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_column_can_be_without_a_type() {
    let d = folder("null");
    parquet(&d, "t.parquet", vec![("id", Arc::new(Int64Array::from(vec![1]))), ("x", Arc::new(NullArray::new(1)))]);
    let schema = Database::open(&d, Options::default()).unwrap().draft().await.unwrap();
    assert!(schema.contains("x: Text?  // no values yet"), "{schema}");
    for ty in ["Text", "Int", "Decimal", "Bool", "Date", "Instant", "Duration", "Json", "Vector", "t"] {
        let table = |ty: &str| format!("table t {{ key id: Int  x: {ty} }}\nt | select {{ x }}");
        assert_eq!(run(&d, &table(&format!("{ty}?"))).await.unwrap(), "{\"x\":null}\n", "{ty}");
        let e = run(&d, &table(ty)).await.unwrap_err();
        assert!(e.contains("nothing in a required field"), "{ty}: {e}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_vector_is_all_numbers() {
    let d = folder("vectors");
    let q = "table t { key id: Int  v: Vector }\nt | select { v }";
    let lists = |l: Vec<Option<f32>>| {
        vec![
            ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
            ("v", Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>([Some(l)]))),
        ]
    };
    parquet(&d, "t.parquet", lists(vec![Some(1.5), Some(2.0)]));
    assert_eq!(run(&d, q).await.unwrap(), "{\"v\":[1.5,2.0]}\n");
    for odd in [vec![Some(1.0), None], vec![Some(f32::NAN)], vec![Some(f32::INFINITY)], vec![]] {
        parquet(&d, "t.parquet", lists(odd));
        let e = run(&d, q).await.unwrap_err();
        assert!(e.contains("`t.v`: 1 row has a list"), "{e}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn odd_decimals_are_named() {
    let d = folder("decimals");
    for odd in ["1-2", "1.2.3", "--5", ".", "-"] {
        put(&d, "t.csv", &format!("id,x\n1,2.50\n2,{odd}\n"));
        let e = run(&d, "table t { key id: Int  x: Decimal }\nt").await.unwrap_err();
        assert!(e.contains("`t.x`: 1 row has") && e.contains(&format!("{odd:?}")), "{e}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_can_be_called_from() {
    let d = folder("from");
    put(&d, "from.csv", "id,from\n1,x\n");
    let schema = Database::open(&d, Options::default()).unwrap().draft().await.unwrap();
    assert!(schema.contains("table from_ {") && schema.contains("} from \"from.csv\""), "{schema}");
    assert_eq!(run(&d, &format!("{schema}from_ | select {{ from }}")).await.unwrap(), "{\"from\":\"x\"}\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_changes_under_a_query_stops_it() {
    let d = folder("changes");
    put(&d, "t.csv", "id,a,b\n1,A,\n");
    let q = compile(&format!("{T}t | count")).unwrap();
    let mut db = Database::open(&d, Options::default()).unwrap();
    let plan = db.plan(&q, &HashMap::new()).await.unwrap();
    put(&d, "t.csv", "id,a,b\n1,A,\n2,B,\n");
    let e = db.json(plan).await.unwrap_err().to_string();
    assert!(e.contains("t.csv changed while this query read it"), "{e}");
    // The next one starts over.
    let plan = db.plan(&q, &HashMap::new()).await.unwrap();
    assert_eq!(db.json(plan).await.unwrap(), "{\"value\":2}\n");
    // Whoever skips the checks takes what there is, as for a log that never rests.
    db.check = false;
    let plan = db.plan(&q, &HashMap::new()).await.unwrap();
    put(&d, "t.csv", "id,a,b\n1,A,\n2,B,\n3,C,\n");
    assert!(db.json(plan).await.is_ok());
}

/// Runs a query that writes its result to `out`.
fn write(d: &Path, schema: &str, data: &str, out: &str) -> Result<(), String> {
    put(d, "q.rustle", &format!("{schema}\nt | select {{ id }}"));
    let mut c = Command::new(env!("CARGO_BIN_EXE_rustle"));
    c.current_dir(d).args(["run", "q.rustle", "--format", "csv", "--data", data, "--out", out]);
    let r = c.env("XDG_CACHE_HOME", d.join("cache")).output().unwrap();
    if r.status.success() { Ok(()) } else { Err(String::from_utf8(r.stderr).unwrap()) }
}

#[test]
fn a_result_never_replaces_the_data() {
    let d = folder("replaces");
    let named = "table t { key id: Int } from \"sub/data 1.csv\"";
    put(&d, "sub/data 1.csv", "id,a\n1,x\n");
    let e = write(&d, named, ".", "sub/data 1.csv").unwrap_err();
    assert!(e.contains("holds the table `t`"), "{e}");
    write(&d, named, ".", "sub/data 2.csv").unwrap();

    let own = "table t { key id: Int }";
    put(&d, "t.csv/1.csv", "id,a\n1,x\n");
    for out in ["t.csv/1.csv", "t.csv/2.csv"] {
        let e = write(&d, own, ".", out).unwrap_err();
        assert!(e.contains("holds the table `t`"), "{e}");
    }
    write(&d, own, ".", "u.csv").unwrap();
    assert_eq!(std::fs::read_to_string(d.join("t.csv/1.csv")).unwrap(), "id,a\n1,x\n");

    for data in ["shop.db", "sqlite:shop.db", "sqlite://shop.db?mode=ro"] {
        put(&d, "shop.db", "");
        let e = write(&d, own, data, "shop.db").unwrap_err();
        assert!(e.contains("holds the database"), "{data}: {e}");
    }
}
