//! Tables that are only in memory, as in the playground.
use rustle_lang::{Database, Files, Options, compile};
use std::collections::HashMap;

async fn files(all: &[(&str, &'static str)]) -> Database {
    let all = all.iter().map(|(n, t)| (n.to_string(), t.as_bytes().into()));
    Database::of(Files::new(all).await.unwrap(), Options::default()).unwrap()
}

async fn run(db: &Database, src: &str) -> Result<String, String> {
    let q = compile(src).unwrap();
    let plan = db.plan(&q, &HashMap::new()).await.map_err(|e| e.to_string())?;
    db.json(plan).await.map_err(|e| e.to_string())
}

const CITIES: &str = "id,name\n1,Durham\n2,Boone\n";
const PEOPLE: &str = "id,city,full name\n1,1,Ada\n2,,Bo\n3,1,Cy\n";
const SCHEMA: &str = r#"
table cities { key id: Id  name: Text  people: many people via city }
table people { key id: Id  city: cities?  name: Text from "full name" }
"#;

#[tokio::test(flavor = "multi_thread")]
async fn tables_can_be_files_in_memory() {
    let db = files(&[("cities.csv", CITIES), ("people.csv", PEOPLE)]).await;
    let q =
        format!("{SCHEMA} cities | select {{ name, who: this.people | select {{ name }} | sort name }} | sort name");
    let rows = run(&db, &q).await.unwrap();
    assert_eq!(
        rows,
        "{\"name\":\"Boone\",\"who\":[]}\n{\"name\":\"Durham\",\"who\":[{\"name\":\"Ada\"},{\"name\":\"Cy\"}]}\n"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn they_can_have_any_name_and_a_drafted_schema() {
    let db = files(&[
        ("cities.csv", CITIES),
        ("the people (2).csv", PEOPLE),
        ("漢字 <é>.csv", "id\n7\n"),
        ("notes.txt", "hello"),
    ])
    .await;
    let schema = db.draft().await.unwrap();
    assert!(schema.contains("from \"the people (2).csv\""), "{schema}");
    assert!(schema.contains(": cities?"), "{schema}");
    assert_eq!(run(&db, &format!("{schema}\n cities | count")).await.unwrap(), "{\"value\":2}\n");
    let q = "table odd { key id: Id } from \"漢字 <é>.csv\"\nodd";
    assert_eq!(run(&db, q).await.unwrap(), "{\"id\":7}\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_file_and_a_bad_name_are_explained() {
    let db = files(&[("cities.csv", CITIES)]).await;
    let e = run(&db, &format!("{SCHEMA} people | count")).await.unwrap_err();
    assert!(e.contains("no data for table `people`") && e.contains("the files given"), "{e}");
    let e = Files::new([("a#b.csv".to_string(), Default::default())]).await.unwrap_err();
    assert!(e.to_string().contains("rename the file"), "{e}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_folder_can_be_added() {
    let mut db = files(&[("nothing.csv", "a\n")]).await;
    db.also(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/shop"));
    let schema = include_str!("../examples/shop/schema.rustle");
    assert_eq!(run(&db, &format!("{schema}\ncustomers | count")).await.unwrap().lines().count(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unclosed_quote_is_an_error_in_memory_too() {
    let db = files(&[("cities.csv", "id,name\n1,\"Durham\n2,\"Boone\"\n3,Cary\n")]).await;
    let e = run(&db, &format!("{SCHEMA} cities | count")).await.unwrap_err();
    assert!(e.contains("cities.csv") && e.contains("line 2 "), "{e}");
}
