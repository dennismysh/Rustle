//! The guide's examples run, and its schema is the one of the sample shop.
use rustle_lang::{Database, Options, Program};
use std::collections::HashMap;

/// The code blocks of the guide: what follows `rustle` on the first line, and the code.
fn blocks() -> Vec<(&'static str, &'static str)> {
    let parts = rustle_lang::GUIDE.split("```rustle").skip(1);
    parts.map(|p| p.split("```").next().unwrap().split_once('\n').unwrap()).collect()
}

#[tokio::test]
async fn every_example_runs() {
    let schema = blocks()[0].1;
    let full = include_str!("../examples/shop/schema.rustle");
    let db = Database::open("examples/shop", Options::default()).unwrap();
    assert!(blocks().len() > 8);
    for (with, query) in &blocks()[1..] {
        let params: HashMap<String, String> = with
            .trim()
            .trim_start_matches("with ")
            .split_once('=')
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .into_iter()
            .collect();
        for schema in [schema, full] {
            if schema == full && query.contains("fn total") {
                continue;
            }
            let q = Program::new(schema, query).compile().unwrap_or_else(|p| panic!("{query}\n{p}"));
            let plan = db.plan(&q, &params).await.unwrap_or_else(|e| panic!("{query}\n{e}"));
            for t in &q.tests {
                assert_eq!(t.run(&q, Options::default()).await.unwrap(), None, "{query}");
            }
            assert!(!db.json(plan).await.unwrap().is_empty(), "no rows from\n{query}");
        }
    }
}

/// The pieces of code in tables and sentences, put into a query that gives them the names they use.
#[test]
fn every_snippet_checks() {
    let schema = blocks()[0].1;
    let guide = rustle_lang::GUIDE.replace("\\|", "|");
    for (code, query) in [
        ("select { id, total: … }", "orders | select { id, total: 1 }"),
        ("with total = …", "orders | with total = 1"),
        ("group status", "orders | group status"),
        ("group month(placed) as m", "orders | group month(placed) as m"),
        ("sort a desc, b", "orders | sort placed desc, id | take 5"),
        ("flatten items as i", "orders | flatten items as i"),
        ("a | union b", "(orders | where status == Paid) | union orders"),
        ("scan r = 0 then r + x", "order_items | sort order, line | scan r = 0 then r + qty"),
        ("lag as prev", "orders | sort id | lag as prev"),
        ("| where !(this.orders | empty)", "customers | where !(this.orders | empty)"),
        ("city ?? \"unknown\"", "customers | select { id, x: city ?? \"unknown\" }"),
        ("city is some", "customers | where city is some"),
        ("city is none", "customers | where city is none"),
        ("customer?.name", "orders | select { id, x: customer?.name }"),
        ("city == some(\"Oslo\")", "customers | where city == some(\"Oslo\")"),
        ("(city ?? \"\") == \"Oslo\"", "customers | where (city ?? \"\") == \"Oslo\""),
        (
            "match city { some(c) => upper(c), none => \"?\" }",
            "customers | select { id, x: match city { some(c) => upper(c), none => \"?\" } }",
        ),
        ("(a / b) ?? 0", "order_items | select { order, line, x: (price / qty) ?? 0 }"),
        ("placed + 30.days", "orders | select { id, x: placed + 30.days }"),
        ("@2026-01-31T09:30:00Z", "orders | select { id, x: @2026-01-31T09:30:00Z }"),
        (
            "if qty > 5 then \"bulk\" else \"single\"",
            "order_items | select { order, line, x: if qty > 5 then \"bulk\" else \"single\" }",
        ),
        (
            "match status { Paid, Shipped => 1, Placed, Cancelled => 0 }",
            "orders | select { id, x: match status { Paid, Shipped => 1, Placed, Cancelled => 0 } }",
        ),
        (
            "{ c: city } in (db.customers | select { c: city })",
            "customers | where { c: city } in (db.customers | select { c: city })",
        ),
        ("(status == Paid || status == Shipped)", "orders | where (status == Paid || status == Shipped)"),
    ] {
        assert!(guide.contains(code), "the guide no longer says `{code}`");
        Program::new(schema, query).compile().map(|_| ()).unwrap_or_else(|p| panic!("{query}\n{p}"));
    }
}
