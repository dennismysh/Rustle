//! Reading databases in place. These use SQLite, which needs no server. `tests/differential` covers the others.
use rustle_lang::{Database, Options, compile};
use sqlx::Connection;
use std::path::{Path, PathBuf};

async fn database(name: &str, sql: &'static str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rustle-{}-{name}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("test.db");
    let _ = std::fs::remove_file(&file);
    let address = format!("sqlite:{}?mode=rwc", file.display());
    let mut c = sqlx::SqliteConnection::connect(&address).await.unwrap();
    sqlx::raw_sql(sql).execute(&mut c).await.unwrap();
    c.close().await.unwrap();
    file
}

async fn go(places: &[&Path], src: &str, explain: bool) -> Result<String, String> {
    let q = compile(src).map_err(|e| e.to_string())?;
    let mut db = Database::open(places[0], Options::default()).unwrap();
    places[1..].iter().for_each(|p| db.also(p));
    let plan = db.plan(&q, &Default::default()).await.map_err(|e| e.to_string())?;
    let out = if explain { db.explain(plan).await } else { db.json(plan).await };
    out.map_err(|e| e.to_string())
}
async fn run(file: &Path, src: &str) -> Result<String, String> {
    go(&[file], src, false).await
}

const SHOP: &str = r#"
    create table "Client List" ("Client No" integer primary key, name text not null, joined text not null);
    insert into "Client List" values (1, 'Ann', '2026-01-31'), (2, 'Bo', '2025-06-01');
    create table orders (id integer primary key, client int not null, status text not null, fee decimal(9, 2) not null,
      paid int not null, at datetime);
    insert into orders values (1, 1, 'Paid', 0.1, 1, '2026-01-31 09:30:00'), (2, 1, 'Open', 0.2, 0, null),
      (3, 2, 'Paid', 12, 1, '2026-02-01T00:00:00.5Z');
"#;
const SCHEMA: &str = r#"
enum Status { Open, Paid }
table clients { key id: Id from "Client No"  name: Text  joined: Date  orders: many orders via client } from "Client List"
table orders { key id: Id  client: clients  status: Status  fee: Decimal  paid: Bool  at: Instant? }
"#;

#[tokio::test]
async fn a_database_is_read_exactly() {
    let f = database("exact", SHOP).await;
    let q = format!("{SCHEMA}clients | sort id | select {{ id, joined, fees: this.orders | sum(fee) }}");
    let want =
        "{\"id\":1,\"joined\":\"2026-01-31\",\"fees\":0.3}\n{\"id\":2,\"joined\":\"2025-06-01\",\"fees\":12.0}\n";
    assert_eq!(run(&f, &q).await.unwrap(), want);
    let q = format!("{SCHEMA}orders | sort id | select {{ status, paid, at, c: client.name }}");
    let want = "{\"status\":\"Paid\",\"paid\":true,\"at\":\"2026-01-31T09:30:00Z\",\"c\":\"Ann\"}\n\
        {\"status\":\"Open\",\"paid\":false,\"at\":null,\"c\":\"Ann\"}\n\
        {\"status\":\"Paid\",\"paid\":true,\"at\":\"2026-02-01T00:00:00.500Z\",\"c\":\"Bo\"}\n";
    assert_eq!(run(&f, &q).await.unwrap(), want);
}

#[tokio::test]
async fn the_database_does_the_filtering() {
    let f = database("filter", SHOP).await;
    for (test, sql, n) in [
        ("status == Paid", "WHERE \"status\" IN (?) with [\"Paid\"]", 2),
        ("status != Paid && fee < 3", "WHERE \"status\" IN (?) AND \"fee\" <= 3.0 with [\"Open\"]", 1),
        ("fee > 0.1", "WHERE \"fee\" >= 0.1", 2),
        ("paid && at != none", "WHERE \"paid\" <> 0 AND \"at\" IS NOT NULL", 2),
        ("!paid", "WHERE \"paid\" = 0", 1),
        ("client.name == \"Ann\"", "FROM \"Client List\" WHERE \"name\" = ? with [\"Ann\"]", 2),
    ] {
        let plan = go(&[&f], &format!("{SCHEMA}orders | where {test} | select {{ id }}"), true).await.unwrap();
        assert!(plan.contains(sql), "{test}: {plan}");
        let n = format!("{{\"value\":{n}}}\n");
        assert_eq!(run(&f, &format!("{SCHEMA}orders | where {test} | count")).await.unwrap(), n, "{test}");
    }
}

#[tokio::test]
async fn only_rows_with_the_right_keys_are_read() {
    let sql = "create table a (id integer primary key, name text not null);
        insert into a values (1, 'x'), (2, 'y');
        create table b (id integer primary key, a int not null, v text not null);
        insert into b values (1, 1, '5'), (2, 2, 'bad');";
    let f = database("keys", sql).await;
    let schema = "table a { key id: Id  name: Text  bs: many b via a }\ntable b { key id: Id  a: a  v: Int }\n";
    let q = |name: &str| format!("{schema}a | where name == \"{name}\" | select {{ id, s: bs | sum(v) }}");
    // Reading the other row would stop the query, because `bad` isn't a number.
    assert_eq!(run(&f, &q("x")).await.unwrap(), "{\"id\":1,\"s\":5}\n");
    let e = run(&f, &q("y")).await.unwrap_err();
    assert!(e.contains("`b.v`: \"bad\" isn't a whole number"), "{e}");
}

#[tokio::test]
async fn data_that_breaks_the_schema_is_refused() {
    let sql = "create table t (id int, name text, status text, x double, at text);
        insert into t values (1, 'a', 'Paid', 0.1, '2026-01-01'), (1, null, 'paid', 0.30000000000000004, 'soon');
        create table u (id int, t int); insert into u values (1, 7);
        create table v (id int, name text); insert into v values (1, 'a');";
    let f = database("broken", sql).await;
    for (table, message) in [
        ("table t { key id: Id }", "more than one row has the key 1"),
        ("table t { key id: Id  name: Text }", "`t.name`: 1 row has nothing in a required field"),
        ("enum S { Paid, Open }\ntable t { key id: Id  status: S }", "1 row has a value that isn't one of `S`'s cases"),
        ("table t { key id: Id  x: Decimal }", "stored as a rounded number"),
        ("table t { key id: Id  nme: Text }", "has no column `nme`, only id, name, status, x, at; if it has another"),
        ("table t { key id: Id } from \"tt\"", "no data for table `t`: looked for tt in"),
    ] {
        let e = run(&f, &format!("{table}\nt | count")).await.unwrap_err();
        assert!(e.contains(message), "{table}: {e}");
    }
    let q = "table v { key id: Id  name: Text }\ntable u { key id: Id  t: v }\nu | select { id, n: t.name }";
    assert!(run(&f, q).await.unwrap_err().contains("`u.t` refers to 7, which isn't in `v`"));
}

#[tokio::test]
async fn files_and_databases_mix() {
    let f = database("mix", SHOP).await;
    let dir = f.parent().unwrap().join("files");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("notes.csv"), "id,Client,text\n1,2,hello\n").unwrap();
    let schema = format!("{SCHEMA}table notes {{ key id: Id  about: clients from \"Client\"  text: Text }}\n");
    let q = format!("{schema}notes | select {{ text, who: about.name }}");
    assert_eq!(go(&[&f, &dir], &q, false).await.unwrap(), "{\"text\":\"hello\",\"who\":\"Bo\"}\n");
    std::fs::write(dir.join("orders.csv"), "id,client,status,fee,paid,at\n").unwrap();
    let e = go(&[&f, &dir], &format!("{schema}orders | count"), false).await.unwrap_err();
    assert!(e.contains("table `orders` is in two places"), "{e}");
}

#[tokio::test]
async fn a_failed_connection_keeps_the_password_to_itself() {
    for place in [
        "postgres://me:hun?ter2@127.0.0.1:1/x",
        "postgres://me:hunter2@127.0.0.1:1/x",
        "mysql://me:hunter2@127.0.0.1:1/x",
    ] {
        let e = run(Path::new(place), "table t { key id: Id }\nt | count").await.unwrap_err();
        assert!(e.contains("127.0.0.1:1/x") && !e.contains("hun") && !e.contains("ter2"), "{e}");
    }
}

async fn draft(place: &Path) -> String {
    Database::open(place, Options::default()).unwrap().draft().await.unwrap()
}

#[tokio::test]
async fn a_draft_has_what_the_database_declares_and_what_the_data_shows() {
    let sql = r#"
        create table people (id integer primary key, "Full Name" text not null, boss_id int, joined datetime, photo blob);
        insert into people values (1, 'Ann', null, '2026-01-31 09:30:00', x'00'), (2, 'Bo', 1, null, null);
        create table visits (person_id int not null, day date not null, place_id int, primary key (person_id, day));
        insert into visits values (1, '2026-01-01', 1), (1, '2026-01-02', 1), (2, '2026-01-01', 2), (2, '2026-01-02', 1),
          (2, '2026-01-03', 1), (2, '2026-01-04', 9);
        create table places (id int, name text, fee decimal(9, 2));
        insert into places values (1, 'Durham', 1.5), (2, 'Boone', 2);
        create table many_ (a text, b text); insert into many_ values ('x', 'y'), ('x', 'y');"#;
    let f = database("draft", sql).await;
    let d = draft(&f).await;
    for want in [
        "table people {\n  key id: Id\n  full_name: Text from \"Full Name\"\n  boss: people? from \"boss_id\"\n  joined: Instant?\n",
        "  people: many people via boss\n",
        "  // left out photo: holds raw bytes, which Rustle can't read\n",
        "table visits {\n  key (person, day)\n  person: people from \"person_id\"\n  day: Date\n",
        "  place: loose places from \"place_id\"  // 1 of 6 aren't in places\n",
        "table places {\n  key id: Id\n  name: Text\n  fee: Decimal\n",
        "table many_ {\n  key row: Auto  // no key found, so rows are numbered\n",
    ] {
        assert!(d.contains(want), "{want}\nin\n{d}");
    }
    let q = format!("{d}\nvisits | where place?.name == some(\"Boone\") | select {{ who: person.full_name }}");
    assert_eq!(run(&f, &q).await.unwrap(), "{\"who\":\"Bo\"}\n");
}

#[tokio::test]
async fn a_draft_of_files_keeps_codes_as_text() {
    let dir = std::env::temp_dir().join(format!("rustle-{}-draft-files", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("Order List.csv"), "No,zip,total,when\n1,02134,1.50,2026-01-31\n2,28202,2,2026-02-01\n")
        .unwrap();
    let d = draft(&dir).await;
    let want = "table order_list {\n  key No: Int  // no two rows share one so far\n  zip: Text\n  total: Decimal\n  \
        when: Date\n} from \"Order List.csv\"\n";
    assert!(d.contains(want), "{d}");
}

#[tokio::test]
async fn sqlite_columns_hold_what_they_like() {
    let sql = "create table t (code, name text, x real, at datetime);
        insert into t values (1, 'a', 3.0, 1700000000), (2, cast(x'ff41' as text), 4.0, 1700000000);
        create table u (id integer primary key, t int); insert into u values (1, 2);";
    let f = database("likes", sql).await;
    let t = "table t { key code: Id  x: Int }\ntable u { key id: Id  t: t }\n";
    assert_eq!(run(&f, &format!("{t}u | select {{ x: this.t.x }}")).await.unwrap(), "{\"x\":4}\n");
    // A count of seconds, or of thousandths? A name that isn't text?
    for (field, want) in [("at: Instant", "\"1700000000\" isn't a moment"), ("name: Text", "isn't stored as UTF-8")] {
        let e = run(&f, &format!("table t {{ key code: Id  {field} }}\nt")).await.unwrap_err();
        assert!(e.contains(want), "{field}: {e}");
    }
    let d = draft(&f).await;
    assert!(d.contains("left out name"), "{d}");
    assert!(d.contains("t: t"), "{d}");
}

#[tokio::test]
async fn a_draft_does_without_what_cannot_be_read() {
    let sql = "create table film (film_id integer primary key, title text); insert into film values (1, 'a'), (2, 'b');
        create table film_text (film_id integer primary key, t text); insert into film_text values (1, 'a'), (2, 'b');
        create view gone as select * from nowhere;";
    let f = database("without", sql).await;
    let d = draft(&f).await;
    assert!(d.contains("// Left out gone: "), "{d}");
    // Its own key doesn't refer to another table that has the same one.
    assert!(d.contains("table film {\n  key film_id: Id\n"), "{d}");
    assert!(run(&f, &format!("{d}\nfilm | count")).await.is_ok());
}

#[tokio::test]
async fn columns_worked_out_from_others_are_there_too() {
    let sql = "create table t (id integer primary key, a int not null, b int generated always as (a * 2) virtual,
          c int generated always as (a * 3) stored);
        insert into t (id, a) values (1, 5);
        create virtual table notes using fts5(body); insert into notes values ('hello');";
    let f = database("generated", sql).await;
    let t = "table t { key id: Id  b: Int  c: Int }\n";
    assert_eq!(run(&f, &format!("{t}t | where b == 10 | select {{ b, c }}")).await.unwrap(), "{\"b\":10,\"c\":15}\n");
    let d = draft(&f).await;
    assert!(d.contains("  b: Int\n  c: Int\n"), "{d}");
    // Where the search table keeps its data isn't a table of anyone's.
    assert!(d.contains("table notes {") && !d.contains("notes_"), "{d}");
}

#[tokio::test]
async fn a_reference_to_another_kind_of_key_says_which_column_is_wrong() {
    let a = database("keys-a", "create table people (id integer primary key); insert into people values (1);").await;
    let b = database(
        "keys-b",
        "create table visits (id integer primary key, who text); insert into visits values (1, 'x');",
    );
    let q = "table people { key id: Id }\ntable visits { key id: Id  who: loose people? }\nvisits | select { who }";
    let e = go(&[&a, &b.await], q, false).await.unwrap_err();
    assert!(e.contains("`visits.who`: 1 row has a value that isn't a whole number"), "{e}");
}
