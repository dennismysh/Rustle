//! The rows behind a number.
use rustle_lang::error::Error;
use rustle_lang::{Database, Options, Program, Why};
use serde_json::Value;
use std::collections::HashMap;

const MORE: &str = r#"
metric revenue = orders | where status == Paid || status == Shipped | sum(total(this))
fn lines(o: orders) = o.items | count
"#;

async fn why(query: &str, field: &str, at: &[(&str, &str)]) -> Result<Why, Error> {
    let schema = include_str!("../examples/shop/schema.rustle").to_string() + MORE;
    let q = Program::new(&schema, query).compile().unwrap_or_else(|p| panic!("{query}\n{p}"));
    let db = Database::open("examples/shop", Options::default()).unwrap();
    let at: Vec<_> = at.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect();
    let field = Some(field).filter(|f| !f.is_empty());
    db.why(&q, &HashMap::new(), field, &at, 100).await
}

/// The totals behind a number, each with its field, its value and what its rows gave.
async fn parts(query: &str, field: &str, at: &[(&str, &str)]) -> Vec<String> {
    let w = why(query, field, at).await.unwrap_or_else(|e| panic!("{query}\n{e}"));
    let gave = |r: &String| {
        let r: Value = serde_json::from_str(r).unwrap();
        r.get("value").unwrap_or(&r["id"]).to_string()
    };
    let show = |p: &rustle_lang::why::Part| {
        assert_eq!(p.rows.len() as u64, p.count, "{query}");
        let rows: Vec<_> = p.rows.iter().map(gave).collect();
        format!("{} {} {} [{}]", p.field, p.total, p.value.as_deref().unwrap_or("-"), rows.join(" "))
    };
    w.parts.iter().map(show).collect()
}

async fn refused(query: &str, field: &str, at: &[(&str, &str)]) -> String {
    why(query, field, at).await.expect_err(query).to_string()
}

#[tokio::test]
async fn a_number_is_followed_to_its_rows() {
    let four = [("id", "4")];
    for (query, field, at, want) in [
        ("orders | where id == id | count", "", &[][..], "34"),
        ("customers | select { id, n: this.orders | count }", "n", &four, ""),
        // Handed on by later stages, under other names.
        (
            "customers | with a = (this.orders | count) | select { id, b: a } | where b > 0 | select { id, n: b } | sort n",
            "n",
            &four,
            "",
        ),
        // Through a function.
        ("orders | select { id, n: lines(this) }", "n", &four, ""),
        ("{ here: { n: orders | count } }", "here.n", &[], "34"),
        ("customers | select { id, n: this.orders | count } | sort id | first", "", &[], ""),
    ] {
        let p = parts(query, field, at).await;
        assert_eq!(p.len(), 1, "{query}\n{p:?}");
        assert!(p[0].contains(" count ") && p[0].contains(want), "{query}\n{p:?}");
    }
}

#[tokio::test]
async fn a_number_can_have_several_parts() {
    let q = "customers | with n = (this.orders | count) | where n > 0
        | select { id, each: divide(this.orders | revenue, n, 2), last: (this.orders | max(placed)) }";
    let p = parts(q, "each", &[("id", "9")]).await;
    assert_eq!(
        p.iter().map(|p| p.split(' ').take(2).collect::<Vec<_>>().join(" ")).collect::<Vec<_>>(),
        ["each sum", "n count"]
    );
    // A branch that wasn't taken has no part in it.
    let q = "customers | select { id, n: if name == \"\" then (this.orders | count) else (this.orders | where status == Paid | count) }";
    assert_eq!(parts(q, "n", &[("id", "9")]).await.len(), 1);
    let q = "customers | select { id, n: (this.orders | where status == Paid | max(total(this))) ?? 0 }";
    assert_eq!(parts(q, "n", &[("id", "9")]).await.len(), 1);
    // The row that `first` picked.
    let q = "customers | select { id, last: (this.orders | sort placed desc, id | first)?.status }";
    let p = parts(q, "last", &[("id", "9")]).await;
    assert!(p.len() == 1 && p[0].starts_with("last first - ["), "{p:?}");
}

#[tokio::test]
async fn what_mattered_most_comes_first() {
    let q = "{ total: order_items | sum(qty * price), low: payments | min(amount) }";
    for (field, up) in [("total", false), ("low", true)] {
        let w = why(q, field, &[]).await.unwrap();
        let gave = |r: &String| serde_json::from_str::<Value>(r).unwrap()["value"].as_f64().unwrap();
        let gave: Vec<f64> = w.parts[0].rows.iter().map(gave).collect();
        assert!(gave.len() > 5 && gave.is_sorted_by(|a, b| if up { a <= b } else { a >= b }), "{gave:?}");
    }
    let w = why("orders | with value = total(this) | sum(value)", "", &[]).await.unwrap();
    assert!(w.parts[0].rows[0].contains("\"value\":") && w.parts[0].rows[0].contains("\"value_\":"));
}

#[tokio::test]
async fn it_says_what_it_needs_to_know() {
    let months =
        "(orders | group month(placed) as m) as g | select { m, n: g.rows | count, top: g.rows | max(total(this)) }";
    for (query, field, at, says) in [
        (months, "", &[][..], "which number? This result has `n`, `top`"),
        (months, "n", &[], "say which with a value for `m`, as in `m=VALUE`"),
        (months, "x", &[], "no field `x`"),
        (months, "n", &[("m", "1999-01-01")], "no row of the result has these values"),
        (months, "n", &[("m", "May")], "`m` is a `Date`, and `May` isn't one"),
        (months, "n", &[("y", "1")], "no field `y`"),
        (months, "m", &[], "`m` isn't worked out from other rows"),
        ("orders | select { id }", "", &[], "nothing in this result is worked out"),
        ("customers | select { name, n: this.orders | count }", "n", &[], "equal rows of this result may have merged"),
        (
            "customers | select { id, os: this.orders | select { id, n: this.items | count } }",
            "os",
            &[],
            "ask about a field inside it, such as `os.id`, `os.n`",
        ),
        (
            "customers | select { id, os: this.orders | select { id, n: this.items | count } }",
            "os.n",
            &[],
            "a value for `id`, `os.id`",
        ),
        ("customers | select { id, n: this.orders | count } | distinct", "n", &[], "not supported yet"),
        (
            "customers | select { id, n: this.orders | count } | sort id | scan t = 0 then t + n",
            "t",
            &[("id", "4")],
            "a running total",
        ),
    ] {
        let m = refused(query, field, at).await;
        assert!(m.contains(says), "{query}\n{m}");
    }
}
