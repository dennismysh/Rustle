//! The spec's test queries on the sample shop. The expected rows were checked against SQLite and the simulator by
//! `tests/differential/spec_queries.py`, which also tries them on random shops.
use rustle_lang::{Database, Options, compile};
use std::collections::HashMap;
use std::fs::read_to_string;

#[tokio::test]
async fn spec_queries_give_the_expected_rows() {
    let mut wrong = vec![];
    for n in 1..=24 {
        let (folder, params) = if n == 24 { ("people", vec![("boss", "1")]) } else { ("shop", vec![]) };
        let schema = read_to_string(format!("examples/{folder}/schema.rustle")).unwrap();
        let q = compile(&(schema + &read_to_string(format!("tests/queries/{n:02}.rustle")).unwrap())).unwrap();
        let db = Database::open(format!("examples/{folder}"), Options::default()).unwrap();
        let params: HashMap<_, _> = params.into_iter().map(|(a, b)| (a.to_string(), b.to_string())).collect();
        let plan = db.plan(&q, &params).await.unwrap();
        let mut rows: Vec<String> = db.json(plan).await.unwrap().lines().map(String::from).collect();
        // Nested sets have no order either, so compare the characters of each row in a fixed order too.
        if !q.ty.to_string().starts_with('[') {
            rows.sort_by_key(|r| (sorted(r), r.clone()));
        }
        let file = format!("tests/queries/{n:02}.expected");
        if std::env::var("UPDATE_EXPECTED").is_ok() {
            std::fs::write(&file, rows.iter().map(|r| format!("{r}\n")).collect::<String>()).unwrap();
        }
        let want: Vec<String> = read_to_string(&file).unwrap().lines().map(String::from).collect();
        let same =
            rows.len() == want.len() && rows.iter().zip(&want).all(|(a, b)| a == b || n == 6 && sorted(a) == sorted(b));
        if !same {
            wrong.push(n);
        }
    }
    assert!(wrong.is_empty(), "these queries changed their answers: {wrong:?}");
}

fn sorted(s: &str) -> Vec<char> {
    let mut c: Vec<char> = s.chars().collect();
    c.sort_unstable();
    c
}
