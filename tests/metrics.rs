//! Metrics: one definition that measures any rows of its table.
use rustle_lang::{Database, Options, Program};
use std::collections::HashMap;

const METRICS: &str = r#"
metric revenue "Money from orders that were paid" =
  orders
  | where status == Paid || status == Shipped
  | sum(total(this))
metric order_count = orders | count
metric average_order = divide(revenue, order_count, 2)
metric newest = orders | max(placed)
metric biggest "How many orders are as large as the largest" =
  orders | where some(total(this)) == (orders | max(total(this))) | count
metric units = order_items | sum(qty)
"#;

fn program(query: &str) -> Program {
    Program::new(&(include_str!("../examples/shop/schema.rustle").to_string() + METRICS), query)
}

async fn run(query: &str) -> String {
    let q = program(query).compile().unwrap_or_else(|p| panic!("{query}\n{p}"));
    let db = Database::open("examples/shop", Options::default()).unwrap();
    db.json(db.plan(&q, &HashMap::new()).await.unwrap()).await.unwrap()
}

fn refused(query: &str) -> rustle_lang::Problem {
    *program(query).compile().map(|c| c.ty.to_string()).expect_err(query)
}

/// A metric gives what its definition gives when written out over the same rows.
#[tokio::test]
async fn a_metric_measures_the_rows_it_is_given() {
    let written_out = |rows: &str| {
        let paid = format!("({rows} | where status == Paid || status == Shipped | sum(total(this)))");
        format!(
            "a: {paid}, b: divide({paid}, {rows} | count, 2), c: {rows} | max(placed), \
             d: {rows} | where some(total(this)) == ({} | max(total(this))) | count",
            rows
        )
    };
    for (query, rows) in [
        ("(orders | group month(placed) as m) as g | select { m, * } | sort m", "g.rows"),
        ("(orders | group status | where (rows | count) > 1) as g | select { status, * } | sort status", "g.rows"),
        ("(orders | with m = month(placed) | group m) as g | select { m, * } | sort m", "g.rows"),
        ("customers as c | select { id, * } | sort id", "c.orders"),
        ("{ * }", "orders"),
    ] {
        let used = format!("a: {rows} | revenue, b: {rows} | average_order, c: {rows} | newest, d: {rows} | biggest");
        let got = run(&query.replace('*', &used)).await;
        assert!(!got.is_empty());
        assert_eq!(got, run(&query.replace('*', &written_out(rows))).await, "{query}");
    }
    assert_eq!(run("revenue").await, run("orders | revenue").await);
    assert_eq!(run("{ x: average_order }").await, run("{ x: orders | average_order }").await);
    let few = "orders | sort placed desc, id | take 3";
    assert_eq!(run(&format!("{few} | revenue")).await, run(&format!("({few}) | revenue")).await);
    assert!(run("products | select { sku, n: items | units } | sort sku").await.contains("\"n\""));
}

#[test]
fn a_metric_refuses_rows_that_would_mislead_it() {
    for (query, want) in [
        // The same total in every row
        ("orders | group status | select { status, x: revenue }", "`revenue` needs the rows to measure"),
        // An order in one row for each of its items
        ("orders | flatten items as i | revenue", "each standing once"),
        ("order_items | revenue", "measures rows of `orders`"),
        ("orders | select { id, status } | revenue", "measures rows of `orders`"),
        ("orders | revenue(1)", "takes no arguments"),
    ] {
        let p = refused(query).to_string();
        assert!(p.contains(want), "{query}: {p}");
    }
    let p = refused("orders | group status | select { status, revenue }");
    assert_eq!(p.corrected.unwrap(), "orders | group status | select { status, revenue: rows | revenue }");
    assert_eq!(refused("orders | revenu").corrected.unwrap(), "orders | revenue");
}

#[test]
fn a_definition_has_to_make_sense() {
    for (definition, want) in [
        ("metric x = orders", "must be one plain value"),
        ("metric x = orders | sort id | first", "must be one plain value"),
        ("metric x = 3", "reads no table"),
        ("metric x = (orders | count) + (customers | count)", "reads both `customers` and `orders`"),
        ("metric x = revenue + units", "reads both `order_items` and `orders`"),
        ("metric x = y + 1\nmetric y = x + 1", "in terms of itself"),
        ("metric count = orders | count", "pick another name"),
        ("metric revenue = orders | count", "defined twice"),
        ("metric x = orders | sum(nope)", "unknown name `nope`"),
        ("metric x = order_items | sum(order.placed)", "needs a number"),
    ] {
        // Also when nothing uses it.
        let p = refused(&format!("{definition}\norders")).to_string();
        assert!(p.contains(want), "{definition}: {p}");
    }
}

#[tokio::test]
async fn metric_is_still_a_name() {
    let q = "let metric = orders | count\n{ metric: metric }";
    assert!(run(q).await.starts_with("{\"metric\":"));
}
