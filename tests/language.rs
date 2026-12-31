//! Rules of the language, each on a few rows of data.
use rustle_lang::{Database, Options, compile};
use std::collections::HashMap;
use std::path::PathBuf;

fn folder(name: &str, files: &[(&str, &str)]) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rustle-{}-{name}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for (f, text) in files {
        std::fs::write(dir.join(f), text).unwrap();
    }
    dir
}

async fn run_with(dir: &PathBuf, src: &str, params: &[(&str, &str)], options: Options) -> Result<Vec<String>, String> {
    let q = compile(src).map_err(|e| e.to_string())?;
    let db = Database::open(dir, options).map_err(|e| e.to_string())?;
    let params: HashMap<_, _> = params.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect();
    let plan = db.plan(&q, &params).await.map_err(|e| e.to_string())?;
    let mut rows: Vec<String> = db.json(plan).await.map_err(|e| e.to_string())?.lines().map(String::from).collect();
    if !q.ty.to_string().starts_with('[') {
        rows.sort();
    }
    Ok(rows)
}
async fn run(dir: &PathBuf, src: &str) -> Result<Vec<String>, String> {
    run_with(dir, src, &[], Options::default()).await
}

const NUMBERS: &str = "table n { key id: Id  g: Int  a: Int  b: Int  d: Decimal }\n";

fn numbers(name: &str) -> PathBuf {
    let max = i64::MAX;
    let rows = format!("id,g,a,b,d\n1,1,{max},1,1.5\n2,1,5,2,2.25\n3,2,7,0,0.125\n");
    folder(name, &[("n.csv", &rows)])
}

#[tokio::test]
async fn overflow_stops_the_query() {
    let d = numbers("overflow");
    for q in [
        "n | select { id, x: a + b }",
        "n | select { id, x: a * 2 }",
        "n | where a + b > 0",
        "n | sum(a)",
        "n | group g | select { g, s: rows | sum(a) }",
        "n | sort id | scan t = 0 then t + a",
        "n | select { x: a + 1 }",
        "n | sort a + b | select { id }",
        "n | select { id, x: some(a + b) }",
        "n | any(a + b < 0)",
        "n | max(a + b)",
    ] {
        let r = run(&d, &format!("{NUMBERS}{q}")).await;
        assert!(r.as_ref().is_err_and(|e| e.starts_with("overflow")), "{q}: {r:?}");
    }
}

#[tokio::test]
async fn a_check_on_no_rows_finds_nothing() {
    let d = folder("no-rows", &[("days.csv", "id,day\n1,2026-01-01\n"), ("b.csv", "id,a,x\n1,1,5\n")]);
    let schema = "table days { key id: Id  day: Date }\ntable b { key id: Id  a: days  x: Int }\n";
    let q = "b | where a.day > @2030-01-01 | select { y: if a.day + 40.days == @2026-01-01 then x + x else x }";
    assert_eq!(run(&d, &format!("{schema}{q}")).await, Ok(vec![]));
}

#[tokio::test]
async fn overflow_in_rows_nobody_needs_is_ignored() {
    let d = numbers("unneeded");
    let cases = [
        ("n | where b != 1 | select { x: a + b }", vec![r#"{"x":7}"#]),
        ("n | where b != 1 && a + b > 0 | select { id }", vec![r#"{"id":2}"#, r#"{"id":3}"#]),
        ("n | where a + b > 0 && b != 1 | select { id }", vec![r#"{"id":2}"#, r#"{"id":3}"#]),
        (
            "n | select { id, x: if b == 1 then 0 else a + b }",
            vec![r#"{"id":1,"x":0}"#, r#"{"id":2,"x":7}"#, r#"{"id":3,"x":7}"#],
        ),
        ("n | group g | where g == 2 | select { g, s: rows | sum(a) }", vec![r#"{"g":2,"s":7}"#]),
        (
            "n | group g | where g == 2 | select { g, s: rows | select { id, x: a + 1 } }",
            vec![r#"{"g":2,"s":[{"id":3,"x":8}]}"#],
        ),
        ("n | group g | where g == 2 | select { g, s: rows | where a + 1 > 0 | count }", vec![r#"{"g":2,"s":1}"#]),
        (
            "n as p | where p.b != 1 | flatten (db.n | where id == p.id) as q | where q.a + 1 > 0 | count",
            vec![r#"{"value":2}"#],
        ),
        // The total is too large along the way, and fits at the end.
        ("n | sum(if b == 2 then -5 else if b == 0 then 0 else a)", vec![r#"{"value":9223372036854775802}"#]),
    ];
    for (q, want) in cases {
        assert_eq!(run(&d, &format!("{NUMBERS}{q}")).await.unwrap(), want, "{q}");
    }
}

#[tokio::test]
async fn decimals_are_exact() {
    let d = numbers("decimals");
    let cases = [
        ("n | sum(d)", r#"{"value":3.875}"#),
        ("n | sum(d * d)", r#"{"value":7.328125}"#),
        ("n | where d == 2.25000 | sum(d + 1)", r#"{"value":3.250}"#),
        ("0.1 + 0.2 == 0.3", r#"{"value":true}"#),
    ];
    for (q, want) in cases {
        assert_eq!(run(&d, &format!("{NUMBERS}{q}")).await.unwrap(), [want], "{q}");
    }
}

#[tokio::test]
async fn identical_rows_both_count() {
    let d = folder("auto", &[("payments.csv", "amount\n5.00\n5.00\n1.50\n")]);
    let q = std::fs::read_to_string("tests/queries/25.rustle").unwrap();
    assert_eq!(run(&d, &q).await.unwrap(), [r#"{"value":11.50}"#]);
}

const PEOPLE: &str =
    "table people { key id: Id  boss: people?  born: Date  mentor: loose people\n  team: many people via boss }\n";

fn people(name: &str) -> PathBuf {
    // 1 and 2 are each other's boss; nobody has the ID 9
    folder(
        name,
        &[(
            "people.csv",
            "id,boss,born,mentor\n1,2,1990-01-31,9\n2,1,1985-06-01,1\n3,1,2001-12-31,2\n4,3,1999-02-28,3\n",
        )],
    )
}

#[tokio::test]
async fn expand_finishes_on_a_cycle() {
    let d = people("cycle");
    let q = "people | where born == @1990-01-31 | expand team as depth | select { id, depth }";
    let want = [r#"{"id":1,"depth":0}"#, r#"{"id":2,"depth":1}"#, r#"{"id":3,"depth":1}"#, r#"{"id":4,"depth":2}"#];
    assert_eq!(run(&d, &format!("{PEOPLE}{q}")).await.unwrap(), want);
    let q = format!("{PEOPLE}param who: people\npeople | where id == who | expand team to 1 | count");
    assert_eq!(run_with(&d, &q, &[("who", "3")], Options::default()).await.unwrap(), [r#"{"value":2}"#]);
}

#[tokio::test]
async fn loose_references_and_membership() {
    let d = people("loose");
    let q = "people | select { id, m: mentor?.born }";
    let want = [
        r#"{"id":1,"m":null}"#,
        r#"{"id":2,"m":"1990-01-31"}"#,
        r#"{"id":3,"m":"1985-06-01"}"#,
        r#"{"id":4,"m":"2001-12-31"}"#,
    ];
    assert_eq!(run(&d, &format!("{PEOPLE}{q}")).await.unwrap(), want);
    let q = "people | where { b: born } in (db.people | sort born desc | take 2 | select { b: born }) | select { id }";
    assert_eq!(run(&d, &format!("{PEOPLE}{q}")).await.unwrap(), [r#"{"id":3}"#, r#"{"id":4}"#]);
    let q = "people | select { id, next: month(born + 1.days) }";
    let want = [
        r#"{"id":1,"next":"1990-02-01"}"#,
        r#"{"id":2,"next":"1985-06-01"}"#,
        r#"{"id":3,"next":"2002-01-01"}"#,
        r#"{"id":4,"next":"1999-03-01"}"#,
    ];
    assert_eq!(run(&d, &format!("{PEOPLE}{q}")).await.unwrap(), want);
}

#[tokio::test]
async fn bad_data_is_refused() {
    let cases = [
        ("id,boss,born,mentor\n1,,1990-01-31,1\n1,,1990-01-31,1\n", "more than one row has the key 1"),
        ("id,boss,born,mentor\n1,7,1990-01-31,1\n", "`people.boss` refers to 7"),
        ("id,boss,born,mentor\n1,,,1\n", "`people.born`: 1 row has nothing in a required field"),
        ("id,boss,mentor\n1,,1\n", "has no column `born`"),
    ];
    for (i, (csv, want)) in cases.into_iter().enumerate() {
        let d = folder(&format!("bad{i}"), &[("people.csv", csv)]);
        let e = run(&d, &format!("{PEOPLE}people | select {{ id, boss: boss?.born }}")).await.unwrap_err();
        assert!(e.starts_with("bad data") && e.contains(want), "{e}");
    }
}

#[test]
fn mistakes_are_explained() {
    let shop = std::fs::read_to_string("examples/shop/schema.rustle").unwrap();
    let cases = [
        ("orders | select { total: total(this) } | sum(total)", "after the key was lost"),
        ("orders | select { id, n: customer.name }", "use `?.name`"),
        ("customers | where city == \"Durham\"", "wrap the value in `some(...)`"),
        ("customers | where (orders | empty)", "write `this.orders` or `db.orders`"),
        ("customers | select { id, x: db.orders | where city is some }", "belongs to an outer row"),
        ("orders | select { id, s: match status { Paid => 1, Placed => 2 } }", "missing `Shipped`, `Cancelled`"),
        ("orders | where placed + 5.hours > placed", "moves only by whole days"),
        ("orders | take 3", "add `sort` first"),
        ("orders\n| select\n  id\n  items: items\n    | select\n      line\n  status", "write `end items` first"),
        ("orders\n\t| count", "indent with spaces"),
        ("orders | wher id", "unknown stage `wher`"),
        ("orders | select { id, id }", "appears twice"),
    ];
    for (q, want) in cases {
        let e = compile(&format!("{shop}{q}")).err().map(|e| e.to_string()).unwrap_or_default();
        assert!(e.contains(want), "{q}\n  said: {e}\n  want: {want}");
    }
}

#[test]
fn totals_count_each_value_once() {
    let shop = std::fs::read_to_string("examples/shop/schema.rustle").unwrap();
    let items = "orders | with fee = 5 | flatten items as i";
    let refused = [
        // `flatten` repeats what was there before it
        (format!("{items} | sum(fee)"), "`fee` repeats for each `i`"),
        (format!("{items} | avg(fee)"), "`fee` repeats for each `i`"),
        (format!("{items} | sum(i.qty * i.price - fee)"), "`fee` repeats for each `i`"),
        (format!("{items} | with double = fee * 2 | sum(double)"), "`double` repeats for each `i`"),
        (format!("{items} | select {{ id, i, f: fee }} | sum(f)"), "`f` repeats for each `i`"),
        (format!("{items} | group i.product as p | select {{ p, s: rows | sum(fee) }}"), "`fee` repeats for each `i`"),
        (format!("{items} | sort id, i.line | scan t = 0 then t + fee"), "`fee` repeats for each `i`"),
        (format!("{items} | sum(total(this))"), "`items` repeats for each `i`"),
        (format!("{items} | select {{ id, line: i.line, fee }} | distinct | sum(fee)"), "`fee` repeats for each `i`"),
        // two lists side by side repeat each other
        ("orders | flatten items as i | flatten this.payments as p | sum(p.amount)".into(), "`p.amount`"),
        ("orders | flatten items as i | flatten this.payments as p | sum(i.qty)".into(), "`i.qty` repeats"),
        // several rows can point at one
        ("order_items | sum(total(order))".into(), "shared by every row with the same `order`"),
        ("orders as o | select { id, x: items | sum(total(o)) }".into(), "same in every row"),
        // one field of a record can repeat where another doesn't
        ("order_items | with r = { q: qty, t: total(order) } | sum(r.t)".into(), "shared by every row"),
        ("order_items | select { order, line, r: { a: { q: qty, t: total(order) } } } | sum(r.a.t)".into(), "`r.a.t`"),
        ("order_items | sum({ q: qty, t: total(order) }.t)".into(), "shared by every row"),
        ("order_items | with r = some({ q: qty, t: total(order) }) | sum(r?.t ?? 0)".into(), "shared by every row"),
        (
            "order_items | with r = if qty > 1 then { q: qty, t: total(order) } else { q: 0, t: 0.0 } | sum(r.t)"
                .into(),
            "shared by every row",
        ),
        (
            "order_items | select { order, r: { a: total(order), b: product.items | count } } | distinct | sum(r.a)"
                .into(),
            "`r.a`",
        ),
        // what stands once in each order can still stand in many
        (
            "orders | flatten (items | group product as p | select { p, n: p.items | count }) as x | sum(x.n)".into(),
            "`x.n` is shared by every row with the same `p`",
        ),
        (
            "orders | flatten (items | select { product, n: product.items | count } | distinct) as x | sum(x.n)".into(),
            "shared by every row with the same `product`",
        ),
        (
            "customers | flatten (this.orders | union db.orders | distinct) as o | flatten o.items as i | sum(i.qty)"
                .into(),
            "`i.qty`",
        ),
    ];
    for (q, want) in refused {
        let e = compile(&format!("{shop}{q}")).err().map(|e| e.to_string()).unwrap_or_default();
        assert!(e.starts_with("type error") && e.contains(want), "{q}\n  said: {e}\n  want: {want}");
    }
    let fine = [
        format!("{items} | sum(repeated(fee))"),
        format!("{items} | sum(i.qty * fee)"),
        format!("{items} | max(fee)"),
        format!("{items} | sum(i.qty)"),
        format!("{items} | sum(1)"),
        format!("{items} | select {{ id, fee }} | distinct | sum(fee)"),
        format!("{items} | group id as o | select {{ o, fee: rows | max(fee) }} | sum(fee ?? 0)"),
        "order_items | select { order, t: total(order) } | distinct | sum(t)".into(),
        "order_items | group order | select { order, t: total(order) } | sum(t)".into(),
        "orders | flatten customer as c | sum(total(this))".into(),
        "customers | sum(this.orders | sum(total(this)))".into(),
        "order_items | with r = { q: qty, t: total(order) } | sum(r.q)".into(),
        "order_items | group product as p | select { p, n: p.items | count } | sum(n)".into(),
        "orders | flatten (items | group product as p | select { p, n: rows | sum(qty) }) as x | sum(x.n)".into(),
        "orders | flatten (items | select { qty } | distinct) as x | sum(x.qty)".into(),
        "customers | flatten (this.orders | union this.orders | distinct) as o | sum(total(o))".into(),
    ];
    for q in fine {
        assert!(compile(&format!("{shop}{q}")).is_ok(), "{q}: {:?}", compile(&format!("{shop}{q}")).err());
    }
}

#[tokio::test]
async fn joins_and_sorts_finish_in_little_memory() {
    let n = 200_000i64;
    let mut a = String::from("id,ref,x\n");
    for i in 0..n {
        a += &format!("{i},{},{}\n", (i * 7919) % n, (i * 104_729) % 1_000_003);
    }
    let d = folder("memory", &[("t.csv", &a)]);
    let src = "table t { key id: Id  ref: t  x: Int  back: many t via ref }\n";
    for q in [
        "t | select { id, y: ref.x, s: back | sum(x) } | sum(repeated(y) + s)",
        "t | sort x desc | scan r = 0 then r + x | max(r)",
    ] {
        let full =
            run_with(&d, &format!("{src}{q}"), &[], Options { threads: Some(4), ..Options::default() }).await.unwrap();
        let tight = Options { threads: Some(4), memory: Some(12 << 20), ..Options::default() };
        assert_eq!(run_with(&d, &format!("{src}{q}"), &[], tight).await.unwrap(), full, "{q}");
    }
}

#[tokio::test]
async fn a_false_part_settles_a_condition_across_a_join() {
    let d = numbers("settles");
    let q = "n as x | where (n as y | any(y.id == x.id && y.b > 99)) && x.a + 1 == x.a | select { x.id }";
    assert_eq!(run(&d, &format!("{NUMBERS}{q}")).await, Ok(vec![]));
}

#[tokio::test]
async fn an_earlier_filter_across_a_join_settles_a_later_one() {
    let max = i64::MAX;
    let files = [("t.csv", format!("id,up,a\n1,,5\n2,1,{max}\n"))];
    let d = folder("earlier", &files.each_ref().map(|f| (f.0, f.1.as_str())));
    let schema = "table t { key id: Id  up: t?  a: Int  under: many t via up }\n";
    let q = "t | where up?.a is none | where a + a > 0 | select { id }";
    assert_eq!(run(&d, &format!("{schema}{q}")).await, Ok(vec!["{\"id\":1}".into()]));
}

/// Even when nothing that the first filter looked at is left.
#[tokio::test]
async fn a_dropped_row_cannot_overflow() {
    let notes = format!("id,by,size\n1,1,8\n2,2,{}\n", i64::MAX);
    let d = folder("dropped", &[("people.csv", "id,region\n1,E\n2,W\n"), ("notes.csv", &notes)]);
    let schema = "table people { key id: Id  region: Text }\ntable notes { key id: Id  by: people  size: Int }\n";
    for q in [
        "notes | where by.region == \"E\" | group size as s | select { s } | where s + 1 > 6",
        "notes | where by.region == \"E\" | where size + 1 > 6 | select { s: size }",
    ] {
        assert_eq!(run(&d, &format!("{schema}{q}")).await, Ok(vec!["{\"s\":8}".into()]), "{q}");
    }
}

/// A bracket on a new line begins the query, whatever the definition above it ends with.
#[tokio::test]
async fn a_query_can_begin_with_a_bracket() {
    let d = folder("bracket", &[("t.csv", "id,a\n1,5\n")]);
    let q = "table t { key id: Id  a: Int }\nfn same(x: t) = x.a\n(t | where a > 1) | count";
    assert_eq!(run(&d, q).await, Ok(vec!["{\"value\":1}".into()]));
}

#[tokio::test]
async fn rows_whose_grandparents_are_gone_are_not_needed() {
    let schema = include_str!("../examples/shop/schema.rustle");
    let items = format!("order,line,product,qty,price\n1,2,s,{},1.00\n", i64::MAX);
    let d = folder(
        "grandparents",
        &[
            ("customers.csv", "id,name,email,city\n"),
            ("products.csv", "sku,name,category\ns,Mug,Gear\n"),
            ("orders.csv", "id,customer,placed,status\n1,,2025-10-01,Paid\n"),
            ("order_items.csv", &items),
            ("payments.csv", "id,order,amount\n1,1,1.00\n"),
        ],
    );
    let q = "products as p | where (if (db.orders as o | empty) then p.category else p.name) < p.name
        | select { a: db.order_items as i | select { b: order.payments as y | select { c: (db.orders as r | min(i.qty * i.line)) } } }";
    for eager in [false, true] {
        let options = Options { threads: Some(2), eager, ..Options::default() };
        assert_eq!(run_with(&d, &format!("{schema}{q}"), &[], options).await, Ok(vec![]), "eager: {eager}");
    }
}

#[tokio::test]
async fn division_with_chosen_digits() {
    let d = numbers("digits");
    for (q, want) in [
        ("divide(1, 3, 30)", "0.333333333333333333333333333333"),
        ("divide(2, 3, 2)", "0.67"),
        ("divide(5, 2, 0)", "2"),
        ("divide(7, 2, 0)", "4"),
        ("divide(-1, 3000000000, 20)", "-0.00000000033333333333"),
        ("divide(1, 0, 30)", "null"),
        // Lining up either pair takes more than 38 digits.
        ("(divide(1, 3, 30) ?? 0.0) < 9223372036854775807", "true"),
        ("(divide(1, 1, 30) ?? 0.0) == 9223372036854775807", "false"),
    ] {
        let got = run(&d, &format!("{NUMBERS}n | where b == 1 | select {{ x: {q} }}")).await;
        assert_eq!(got, Ok(vec![format!("{{\"x\":{want}}}")]), "{q}");
    }
    let r = run(&d, &format!("{NUMBERS}n | select {{ x: divide(a, 1, 30) }}")).await;
    assert!(r.as_ref().is_err_and(|e| e.starts_with("overflow")), "{r:?}");
    for q in ["divide(1, 3, 31)", "divide(1, 3, -1)", "divide(1, 3, b)", "divide(1, 3)", "divide(true, 3, 2)"] {
        let r = run(&d, &format!("{NUMBERS}n | select {{ x: {q} }}")).await;
        assert!(r.as_ref().is_err_and(|e| e.starts_with("type")), "{q}: {r:?}");
    }
}

#[tokio::test]
async fn division_and_averages() {
    let d = numbers("division");
    let one = |q: &str| format!("{NUMBERS}{q}");
    for (q, want) in [
        (
            "n | select { b, x: 1 / b } | sort b",
            r#"{"b":0,"x":null}|{"b":1,"x":1.000000000000}|{"b":2,"x":0.500000000000}"#,
        ),
        ("n | sum(d / 3 ?? 0)", "1.291666666667"),
        ("n | avg(d)", "1.291666666667"),
        ("n | avg(a)", "3074457345618258606.333333333333"),
        ("n | where false | avg(d)", "null"),
        ("n | group g | select { g, x: rows | avg(b) }", r#"{"g":1,"x":1.500000000000}|{"g":2,"x":0.000000000000}"#),
        ("n | where a > 5 | select { b, x: ((a + 1) / b) is some } | where b == 0", r#"{"b":0,"x":false}"#),
    ] {
        let got = run(&d, &one(q)).await;
        assert!(got.as_ref().is_ok_and(|r| r.join("|").contains(want)), "{q}: {got:?}");
    }
    for q in ["n | select { id, x: (a + 1) / b }", "n | avg(a + 1)", "n | select { id, x: 1 / (a + 1) }"] {
        let r = run(&d, &one(q)).await;
        assert!(r.as_ref().is_err_and(|e| e.starts_with("overflow")), "{q}: {r:?}");
    }
}

#[tokio::test]
async fn a_union_keeps_each_field_apart() {
    let d = numbers("union");
    // Both fields are one column on the left, and differ on the right.
    let q = "n | where id.g == 2 | select { x: b, y: b } | union (n | where g == 2 | select { x: a, y: b })";
    assert_eq!(run(&d, &format!("{NUMBERS}{q}")).await.unwrap(), [r#"{"x":0,"y":0}"#, r#"{"x":7,"y":0}"#]);
    // A field that is always missing takes its type from the other side, whichever that is.
    let (all, none) = ("n | where g == 2 | select { b, d: some(d) }", "n | where g == 2 | select { b, d: none }");
    for q in [format!("{all} | union ({none})"), format!("{none} | union ({all})")] {
        let rows = run(&d, &format!("{NUMBERS}{q}")).await.unwrap();
        assert_eq!(rows, [r#"{"b":0,"d":0.125}"#, r#"{"b":0,"d":null}"#], "{q}");
    }
    assert!(compile(&format!("{NUMBERS}{all} | union (n | select {{ b, d: some(b) }})")).is_err());
    assert!(compile(&format!("{NUMBERS}{all} | minus ({none})")).is_err());
}

#[tokio::test]
async fn an_if_on_arithmetic_can_choose_options() {
    let d = numbers("branch");
    let q = "n | where g == 2 | select { id, x: if a * 2 > 9 then some(b) else none, y: if a + 1 > 9 then some(\"y\") else none }";
    assert_eq!(run(&d, &format!("{NUMBERS}{q}")).await.unwrap(), [r#"{"id":3,"x":0,"y":null}"#]);
    // Nothing says which way it goes when the arithmetic overflows, so the query stops.
    for q in [
        "n | select { id, x: if a * 2 > 9 then some(b) else none }",
        "n | where (if a * 2 > 9 then some(b) else none) is none",
    ] {
        let r = run(&d, &format!("{NUMBERS}{q}")).await;
        assert!(r.as_ref().is_err_and(|e| e.starts_with("overflow")), "{q}: {r:?}");
    }
}

#[tokio::test]
async fn a_value_picked_by_comparing_it_can_be_told_apart() {
    let d = numbers("picked");
    let pick = "n | where a < 9 | select { g, x: if a > g then a else 1 }";
    let all = run(&d, &format!("{NUMBERS}{pick} | distinct")).await.unwrap();
    assert!(!all.is_empty());
    let with = format!("{NUMBERS}{pick} | union ({pick})");
    assert_eq!(run(&d, &with).await.unwrap(), all);
}

#[tokio::test]
async fn files_are_read_as_they_are_or_not_at_all() {
    let d = folder("asis", &[("t.csv", "id,a,at,day\n1,NULL,2026-01-31T09:30:00Z,2026-01-31T00:00:00\n")]);
    for (field, want) in [
        ("a: Int", "`t.a`: 1 row has a value that isn't a whole number that fits in 64 bits, such as \"NULL\""),
        ("a: Bool", "that isn't true or false"),
        ("a: Date", "that isn't a day like 2026-01-31"),
        ("a: Instant", "that isn't a moment like"),
        ("at: Date", "or that has a time of day too"),
    ] {
        let e = run(&d, &format!("table t {{ key id: Id  {field} }}\nt")).await.unwrap_err();
        assert!(e.starts_with("bad data") && e.contains(want), "{field}: {e}");
    }
    let t = "table t { key id: Id  day: Date }\n";
    assert_eq!(run(&d, &format!("{t}t | select {{ day }}")).await.unwrap(), [r#"{"day":"2026-01-31"}"#]);

    // Parquet has types of its own.
    let d = folder("astypes", &[("t.csv", "id\n1\n")]);
    let q =
        "table t { key id: Id }\nt | select { id, x: 1.5, y: 2.0, l: db.t | select { id }, at: @2026-01-31T09:30:00Z }";
    let db = Database::open(&d, Options::default()).unwrap();
    let format = rustle_lang::output::Format::named("parquet").unwrap();
    let bytes = db.write(&compile(q).unwrap(), &HashMap::new(), format, vec![], Default::default()).await.unwrap();
    std::fs::write(d.join("p.parquet"), bytes).unwrap();
    for (field, want) in [
        ("x: Int", "a value that isn't a whole number"),
        ("l: Text", "which can't be a `Text`"),
        ("at: Date", "has a time of day too"),
        ("at: Int", "which can't be a `Int`"),
    ] {
        let e = run(&d, &format!("table p {{ key id: Id  {field} }}\np")).await.unwrap_err();
        assert!(e.starts_with("bad data") && e.contains(want), "{field}: {e}");
    }
    assert_eq!(run(&d, "table p { key id: Id  y: Int }\np | sum(y)").await.unwrap(), [r#"{"value":2}"#]);

    std::fs::write(d.join("p.csv"), "id,y\n2,3\n").unwrap();
    let e = run(&d, "table p { key id: Id  y: Int }\np | sum(y)").await.unwrap_err();
    assert!(e.contains("table `p` is in two places"), "{e}");
    assert_eq!(run(&d, "table p { key id: Id  y: Int } from \"p.csv\"\np | sum(y)").await.unwrap(), [r#"{"value":3}"#]);
}

#[tokio::test]
async fn a_date_no_calendar_has_is_an_overflow() {
    let d = people("far");
    let q = "people | select { id, far: born + 99999999.days }";
    let e = run(&d, &format!("{PEOPLE}{q}")).await.unwrap_err();
    assert!(e.contains("a date in this query is too far away"), "{e}");
}

#[tokio::test]
async fn a_loose_reference_can_be_flattened() {
    let d = people("flat");
    let q = "people as p | flatten p.mentor as m | select { p.id, m: m.id }";
    let all = run(&d, &format!("{PEOPLE}{q}")).await.unwrap();
    let q = "people | where mentor?.id is some | count";
    let n = run(&d, &format!("{PEOPLE}{q}")).await.unwrap();
    assert_eq!(n, [format!(r#"{{"value":{}}}"#, all.len())]);
}

#[test]
fn queries_that_double_at_every_step_finish() {
    // The program runs on a stack this large too.
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    std::thread::Builder::new().stack_size(256 << 20).spawn(move || rt.block_on(doubling())).unwrap().join().unwrap();
}

async fn doubling() {
    let d = numbers("doubles");
    let steps = |f: &str| {
        (0..40).map(|i| f.replace("$1", &(i + 1).to_string()).replace('$', &i.to_string())).collect::<String>()
    };
    // Written out, each of these would be longer than any memory.
    let q = format!("n | with a0 = b {} | where a40 == 0 | count", steps("| with a$1 = a$ + a$ "));
    assert_eq!(run(&d, &format!("{NUMBERS}{q}")).await.unwrap(), [r#"{"value":1}"#]);
    let same = format!("n | with a0 = b {} | where a40 == 0", steps("| with a$1 = a$ + a$ "));
    let q = format!("{{ a: {same} | group g | select {{ g, n: rows | count }} | count, b: {same} | count }}");
    assert_eq!(run(&d, &format!("{NUMBERS}{q}")).await.unwrap(), [r#"{"a":1,"b":1}"#]);
    let q = format!("let v0 = 0\n{}v40", steps("let v$1 = v$ + v$\n"));
    let f = format!("fn f0(x: Int) = x\n{}f40(0)", steps("fn f$1(x: Int) = f$(x) + f$(x)\n"));
    for q in [q, f] {
        let e = compile(&format!("{NUMBERS}{q}")).err().unwrap().to_string();
        assert!(e.contains("gets too long to run"), "{e}");
    }
    for (open, close) in [("(", ")"), ("!", ""), ("-", "")] {
        let e = compile(&format!("{}true{}", open.repeat(100_000), close.repeat(100_000))).err().unwrap().to_string();
        assert!(e.contains("inside each other"), "{e}");
    }
}

#[tokio::test]
async fn places_in_a_list() {
    let d = numbers("places");
    let of = async |q: &str| run(&d, &format!("{NUMBERS}{q}")).await.unwrap();
    assert_eq!(of("n | sort b | skip 1 | select { b }").await, ["{\"b\":1}", "{\"b\":2}"]);
    assert_eq!(of("n | sort b desc | skip 1 | take 1 | select { b }").await, ["{\"b\":1}"]);
    assert_eq!(of("n | sort b | skip 9 | select { b }").await, [""; 0]);
    assert_eq!(of("{ n: n | sort b | skip 9 | count }").await, ["{\"n\":0}"]);
    // Rows that sort the same share a rank, but not a number.
    assert_eq!(
        of("n | sort g | number as i | rank as r | select { i, r }").await,
        ["{\"i\":1,\"r\":1}", "{\"i\":2,\"r\":1}", "{\"i\":3,\"r\":3}"]
    );
    assert_eq!(of("n | sort 1 | rank as r | select { r }").await, ["{\"r\":1}"; 3]);
    // Within each group.
    assert_eq!(
        of("n | group g | flatten (rows | sort b desc | number as i) as r | select { r.b, r.i }").await,
        ["{\"b\":0,\"i\":1}", "{\"b\":1,\"i\":2}", "{\"b\":2,\"i\":1}"]
    );
    // A list is a set again after `distinct`.
    assert_eq!(of("n | sort b desc | take 2 | select { g } | distinct | group g | select { g }").await, ["{\"g\":1}"]);
    let e = run(&d, &format!("{NUMBERS}n | skip 1")).await.unwrap_err();
    assert!(e.contains("`skip` needs a sorted list"), "{e}");
    let e = run(&d, &format!("{NUMBERS}n | sort b | number as b")).await.unwrap_err();
    assert!(e.contains("field `b` already exists"), "{e}");
}

#[tokio::test]
async fn texts_are_read_and_written() {
    let d =
        folder("texts", &[("t.csv", "id,x,at\n1,\" 12 \",2024-05-31T23:30:00-02:00\n2,añb👍c,2024-01-01T00:00:00Z\n")]);
    let of = async |q: &str| {
        run(&d, &format!("table t {{ key id: Id  x: Text  at: Instant }}\n t | select {{ {q} }}")).await.unwrap()
    };
    assert_eq!(
        of("id, i: int(x), d: decimal(x, 1)").await,
        ["{\"id\":1,\"i\":12,\"d\":12.0}", "{\"id\":2,\"i\":null,\"d\":null}"]
    );
    assert_eq!(
        of("id, n: length(x), p: substring(x, 2, 3)").await,
        ["{\"id\":1,\"n\":4,\"p\":\"12 \"}", "{\"id\":2,\"n\":5,\"p\":\"ñb👍\"}"]
    );
    assert_eq!(
        of("id, a: like(x, \"a_b%\"), b: like(x, \"%c\"), c: like(x, \"%C\")").await,
        ["{\"id\":1,\"a\":false,\"b\":false,\"c\":false}", "{\"id\":2,\"a\":true,\"b\":true,\"c\":false}"]
    );
    // Days, months and years are those of UTC.
    assert_eq!(
        of("id, d: date(at), m: month(at), y: text(date(at))").await,
        [
            "{\"id\":1,\"d\":\"2024-06-01\",\"m\":\"2024-06-01\",\"y\":\"2024-06-01\"}",
            "{\"id\":2,\"d\":\"2024-01-01\",\"m\":\"2024-01-01\",\"y\":\"2024-01-01\"}"
        ]
    );
    assert_eq!(of("id, d: date(\"2024-02-30\") is none, t: text(-5)").await[0], "{\"id\":1,\"d\":true,\"t\":\"-5\"}");
}

#[tokio::test]
async fn an_unclosed_quote_is_an_error() {
    let table = "table t { key id: Id  x: Text }\n t | sort id";
    for (name, file, line) in [
        ("end", "id,x\n1,\"a\n2,b\n3,c\n", 2),
        // The quotes that follow would close the value again, with rows inside of it.
        ("later", "id,x\n0,z\n1,\"a\n2,\"b\"\n3,c\n", 3),
        ("twice", "id,x\n1,\"a\n2,b\n3,\"c\n4,d\n", 2),
        ("first", "x,id\n\"a,1\n\"b\",2\n\"c\",3\n", 2),
        ("header", "id,\"x\n1,\"a\"\n2,b\n", 1),
        ("spaces", "id,x\n1,\"a\" \"\n2,b\n", 2),
        ("slash", "id,x\n1,\"a\\\"b\"\n2,b\n", 2),
        // Proper CSV, but for a quote in a value without quotes.
        ("comma", "id,x,y\n1,\"a,b\n2,\",c\"\n3,d,e\n", 2),
        ("pair", "id,x,y\n1,\"a,b\n2,\"\"\",c\"\n3,d,e\n", 2),
        ("old", "id,x\r1,\"a\r2,\"b\"\r", 2),
    ] {
        let d = folder(&format!("quote-{name}"), &[("t.csv", file)]);
        let e = run(&d, table).await.unwrap_err();
        assert!(e.contains("in quotes") && e.contains(&format!("line {line} ")), "{name}: {e}");
    }
    for (name, file, rows) in [
        ("lines", "id,x\n1,\"a\nb \"\"c\"\"\"\n2,b\n", 2),
        ("empty", "id,x\r\n1,\"\"\r\n2,\"\"\"\"\r\n3,\"a\"", 3),
        ("inside", "id,x\n1,5\" pipe\n2,b\n", 2),
        // Inches beside a text with lines, which doesn't end where a value could start.
        ("inches", "id,x\n1,\"a\nb\"\n2,5\" pipe\n", 2),
        ("letter", "id,x\n1,\"Dear Ann,\n\"\n2,\"5\"\" pipe\"\n", 2),
        ("space", "id,x\n1,\"a\" \n2,\"b\"\n", 2),
        ("mark", "\u{feff}\"id\",\"x\"\n1,\"a\"\n2,b\n", 2),
    ] {
        let d = folder(&format!("quoted-{name}"), &[("t.csv", file)]);
        assert_eq!(run(&d, table).await.unwrap().len(), rows, "{name}");
    }
}

#[tokio::test]
async fn line_breaks_in_a_large_file() {
    // Over 10 MB, files are read in parts. Lines inside of these values look like rows.
    let lines = "7,8,filler to make the file large enough\n".repeat(100);
    let mut file = String::from("id,n,x\n");
    for i in 0..3000 {
        file += &format!("{i},1,\"{lines}\"\n");
    }
    assert!(file.len() > 11_000_000);
    let d = folder("large-lines", &[("t.csv", &file)]);
    let table = "table t { key id: Id  n: Int  x: Text }\n";
    assert_eq!(
        run(&d, &format!("{table}t | group n | select {{ n, c: rows | count }}")).await.unwrap(),
        [r#"{"n":1,"c":3000}"#]
    );
}

const PARCELS: &str = "type Money = Decimal\ntype Weight = Decimal\ntype Code = Text\ntype Day = Date\ntype Place = Int
table p { key id: Id  w: Weight  m: Money  n: Int  c: Code  d: Day  s: Place  o: Money? }\n";

#[tokio::test]
async fn named_types() {
    let rows = "id,w,m,n,c,d,s,o\n1,2.5,10,3,ab,2024-01-31,7,\n2,5,1.5,2,Cd,2024-02-01,2,4\n";
    let d = folder("named", &[("p.csv", rows)]);
    let ty = |q: &str| compile(&format!("{PARCELS}{q}")).map(|c| c.shown.to_string()).map_err(|e| e.to_string());
    for (q, want) in [
        ("m * 2", "Money"),
        ("2 * m", "Money"),
        ("m * n", "Money"),
        ("m + 1", "Money"),
        ("1.5 - m", "Money"),
        ("-m", "Money"),
        ("m / m", "Decimal?"),
        ("m / n", "Money?"),
        ("divide(m, 3, 2)", "Money?"),
        ("s * 2", "Place"),
        ("s * 1.5", "Decimal"),
        ("s / 2", "Decimal?"),
        ("o ?? 0", "Money"),
        ("if n > 1 then 0 else m", "Money"),
        ("match o { some(x) => x, none => 0 }", "Money"),
        ("match o { none => 0, some(x) => x }", "Money"),
        ("Decimal(m) + Decimal(w)", "Decimal"),
        ("Decimal(s)", "Decimal"),
        ("Money(n)", "Money"),
        ("Decimal(o)", "Decimal?"),
        ("lower(c)", "Code"),
        ("c + \"!\"", "Text"),
        ("d + 1.days", "Day"),
        ("d - d", "Duration"),
        ("month(d)", "Date"),
        ("m > 5 && w < 3.5 && c == \"ab\" && d > @2024-01-01 && o == some(4)", "Bool"),
    ] {
        assert_eq!(
            ty(&format!("p | select {{ id, x: {q} }}")).unwrap(),
            format!("{{ {{ id: Id<p>, x: {want} }} }}"),
            "{q}"
        );
    }
    for (q, want) in [
        ("sum(m)", "Money"),
        ("avg(m)", "Money?"),
        ("avg(s)", "Decimal?"),
        ("max(d)", "Day?"),
        ("sort id | scan t = 0 then t + m | select { t }", "[ { t: Money } ]"),
        ("group m | select { m }", "{ { m: Money } }"),
    ] {
        assert_eq!(ty(&format!("p | {q}")).unwrap(), want, "{q}");
    }
    for (q, why) in [
        ("m + w", "`+` can't mix `Money` and `Weight`; they mean different things"),
        ("m < w", "cannot compare `Money` with `Weight`"),
        ("m == n", "write `Money(…)` around the `Int` if it is one"),
        ("m * w", "`*` between `Money` and `Weight` has no type"),
        ("1 / m", "`/` between `Int` and `Money` has no type"),
        ("Money(w)", "write `Money(Decimal(…))`"),
        ("Money(c)", "`Money(…)` needs a plain `Decimal`, found `Code`"),
        ("Place(1.5)", "`Place(…)` needs a `Int`, found `Decimal`"),
        ("if n > 1 then w else m", "the branches of `if` differ"),
        ("d - @2024-01-01 + (Date(d) - d)", "`-` can't mix"),
    ] {
        let e = ty(&format!("p | select {{ id, x: {q} }}")).unwrap_err();
        assert!(e.contains(why), "{q}\n{e}");
    }
    for (types, why) in [
        ("type Int = Decimal", "a type of Rustle's own"),
        ("type A = Json", "a named type is made of"),
        ("type A = Int type B = A", "a named type is made of"),
        ("type A = Int enum A { x }", "defined twice"),
    ] {
        let e = compile(&format!("{types} table t {{ key id: Id }} t")).map(|_| ()).unwrap_err().to_string();
        assert!(e.contains(why), "{types}\n{e}");
    }
    let q = format!(
        "{PARCELS}param least: Money = 2\nfn twice(x: Money) = x * 2\np | where m > least | select {{ id, a: twice(m), b: twice(1) }}"
    );
    assert_eq!(run(&d, &q).await.unwrap(), ["{\"id\":1,\"a\":20.0,\"b\":2}"]);
}

/// Rows that go together because both have nothing, or the same.
#[tokio::test]
async fn optional_values_are_compared_with_other_rows() {
    let schema = "table people { key id: Id  name: Text  city: Text? }\ntable orders { key id: Id  by: people? }\n";
    let people = "id,name,city\n1,Rome,Oslo\n2,Oslo,\n3,Bern,Rome\n4,Kyiv,Bonn\n5,Bonn,Kyiv\n6,Bonn,Kyiv\n";
    let d = folder("optional", &[("people.csv", people), ("orders.csv", "id,by\n1,1\n2,2\n3,\n4,4\n")]);
    let q = "people as o | flatten (orders as m | where by?.name == o.city) as m | select { id, m: m.id }";
    let rows = |rows: &[&str]| Ok(rows.iter().map(|r| r.to_string()).collect::<Vec<_>>());
    let want = rows(&[
        "{\"id\":1,\"m\":2}",
        "{\"id\":2,\"m\":3}",
        "{\"id\":3,\"m\":1}",
        "{\"id\":5,\"m\":4}",
        "{\"id\":6,\"m\":4}",
    ]);
    assert_eq!(run(&d, &format!("{schema}{q}")).await, want);
    let q = "people as o | where (orders as m | where by?.name == o.city \
        | where (people as p | where some(name) == m.by?.city && id != o.id | any(m.by?.name == city)) | empty) | select { id }";
    assert_eq!(run(&d, &format!("{schema}{q}")).await, rows(&["{\"id\":1}", "{\"id\":2}", "{\"id\":3}", "{\"id\":4}"]));
}

/// Dates that don't fit in 64 bits of nanoseconds.
#[tokio::test]
async fn months_and_years_of_far_dates() {
    let days = "id,d,at\n1,9999-12-31,1969-12-31T23:59:59Z\n2,0001-01-01,1969-01-01T00:00:00Z\n";
    let d = folder("far", &[("days.csv", days)]);
    let q = "table days { key id: Id  d: Date  at: Instant }\n\
        days | select { m: month(d), y: year(d), am: month(at), ay: year(at) }";
    let want = [
        r#"{"m":"0001-01-01","y":"0001-01-01","am":"1969-01-01","ay":"1969-01-01"}"#,
        r#"{"m":"9999-12-01","y":"9999-01-01","am":"1969-12-01","ay":"1969-01-01"}"#,
    ];
    assert_eq!(run(&d, q).await.unwrap(), want);
}

/// Many items lead to one order, and many orders to one customer. Each reference says less than the one before it.
#[test]
fn a_second_reference_can_lead_to_the_same_row() {
    let schema = "table a { key id: Id  score: Int }\ntable b { key id: Id  a: a }\ntable c { key id: Id  b: b }\n";
    let sum = |q: &str| compile(&format!("{schema}{q}")).map(|_| ()).map_err(|e| e.to_string());
    let e = sum("c | select { this.b, n: this.b.a.score } | distinct | sum(n)").unwrap_err();
    assert!(e.contains("count a value more than once"), "{e}");
}

/// Two groups with the same key are different ones if each belongs to another row.
#[test]
fn a_key_holds_in_one_collection() {
    let schema = "table a { key id: Id  bs: many b via a }\ntable b { key id: Id  a: a  to: c }\n\
                  table c { key id: Id  qty: Int }\n";
    let sum = |of: &str, n: &str| {
        let q = format!("b as o | flatten ({of}) as g | select {{ g, n: g.{n} }} | distinct | sum(n)");
        compile(&format!("{schema}{q}")).map(|_| ()).map_err(|e| e.to_string())
    };
    for (of, n) in [("this.a.bs | group this.to as to", "to.qty"), ("db.c | with z = qty + o.to.qty", "qty")] {
        let e = sum(of, n).expect_err(of);
        assert!(e.contains("count a value more than once"), "{e}");
    }
    // Here every row has the same groups, or the key is that of a table.
    for (of, n) in [
        ("db.b | group this.to as to", "to.qty"),
        ("db.c | with z = qty + 1", "qty"),
        ("db.c | where qty > o.to.qty", "qty"),
    ] {
        assert_eq!(sum(of, n), Ok(()), "{of}");
    }
}

#[test]
fn definitions_that_contradict_themselves_are_refused() {
    let orders = "table orders { key id: Id  placed: Date }\n";
    for (more, want) in [
        ("enum E { a, b, a }", "`E` has the case `a` twice"),
        ("fn f(x: Int, x: Int) = x", "`f` has two parameters called `x`"),
        ("fn f(x: { a: Int, a: Text }) = 1", "field `a` appears twice"),
        ("table t { key (a, a) a: Int }", "the key names `a` twice"),
        // Working out what such an id is used to never end.
        ("table a { key id: b }\ntable b { key id: a }", "the key of `a` refers to `b`, whose key leads back to it"),
        ("table a { key id: b }\ntable b { key id: c }\ntable c { key id: a }", "the key of `a` refers to `b`"),
    ] {
        let e = compile(&format!("{orders}{more}\norders | count")).err().map(|e| e.to_string()).unwrap_or_default();
        assert!(e.contains(want), "{more}\n  said: {e}");
    }
    for more in [
        "enum E {\n  a,\n  b,\n}",
        "table a { key id: a }\ntable b { key id: a }\ntable c { key id: b }",
        "table games { key id: Id  match: Int }",
    ] {
        assert!(compile(&format!("{orders}{more}\norders | count")).is_ok(), "{more}");
    }
}

/// Some words start a block at the end of a line, but fields can have those names too.
#[tokio::test]
async fn a_field_can_be_called_match() {
    let d = folder("match", &[("games.csv", "id,match\n1,7\n2,8\n")]);
    let q = "table games { key id: Id  match: Int }\ngames | where this.match == 7\n| with where = 1\n| select { id, match: this.match, x: this.where }\n| sort id";
    assert_eq!(run(&d, q).await, Ok(vec!["{\"id\":1,\"match\":7,\"x\":1}".into()]));
}

/// What counts is the length of the step, not what a field is called.
#[tokio::test]
async fn a_date_moves_by_whole_days_only() {
    let d = folder("whole-days", &[("t.csv", "id,on\n1,2026-01-31\n")]);
    let t = "table t { key id: Id  on: Date }\n";
    let e = run(&d, &format!("{t}t | with days = 5.hours | select {{ d: on + this.days }}")).await.unwrap_err();
    assert!(e.contains("moves only by whole days"), "{e}");
    let week = run(&d, &format!("{t}let week = 7.days\nt | select {{ d: on + week }}")).await;
    assert_eq!(week, Ok(vec!["{\"d\":\"2026-02-07\"}".into()]));
}

/// Without its row, a required field would be missing, which the types say can't be.
#[tokio::test]
async fn a_parameter_refers_to_a_row_that_exists() {
    let d = folder("referred", &[("t.csv", "id,up,a\n1,,5\n2,1,6\n")]);
    let t = "table t { key id: Id  up: t?  a: Int  under: many t via up }\n";
    let ask = async |q: &str, x: &str| run_with(&d, &format!("{t}{q}"), &[("x", x)], Options::default()).await;
    for q in ["param x: t\nt | where a != x.a | count", "param x: t\nx.under | count", "param x: t?\n{ a: x?.a }"] {
        assert!(ask(q, "1").await.is_ok(), "{q}");
        let e = ask(q, "9").await.unwrap_err();
        assert!(e.contains("a parameter refers to 9, which isn't in `t`"), "{q}: {e}");
    }
    assert_eq!(ask("param x: t\nt | where up == some(x) | count", "9").await, Ok(vec!["{\"value\":0}".into()]));
    assert_eq!(ask("param x: loose t\n{ a: x?.a }", "9").await, Ok(vec!["{\"a\":null}".into()]));
}

#[test]
fn rows_that_double_in_size_are_refused() {
    let lags: String = (0..40).map(|i| format!(" | lag as p{i}")).collect();
    let e = compile(&format!("table t {{ key id: Id }}\nt | sort id{lags}")).err().unwrap().to_string();
    assert!(e.contains("too large to run"), "{e}");
}

/// The same whether a function is called or used as a stage.
#[test]
fn a_written_number_takes_the_type_a_stage_wants() {
    let t =
        "type Money = Decimal\ntable t { key id: Id  a: Money }\nfn over(all: { t }, x: Money) = all | where a > x\n";
    for q in ["over(t, 5) | count", "t | over(5) | count"] {
        assert!(compile(&format!("{t}{q}")).is_ok(), "{q}");
    }
}

#[tokio::test]
async fn a_scan_that_starts_with_an_option_is_not_a_bug() {
    let d = folder("scan-option", &[("t.csv", "id,a\n1,5\n")]);
    let e = run(&d, "table t { key id: Id  a: Int }\nt | sort id | scan r = none then some(a)").await.unwrap_err();
    assert!(e.contains("does more than add to its running value"), "{e}");
}

#[test]
fn mistakes_in_unused_definitions_are_reported() {
    let schema = "table orders { key id: Id  fee: Decimal  note: Text?  items: many items via order }\n\
                  table items { key id: Id  order: orders  qty: Int }\n";
    let check = |more: &str, q: &str| compile(&format!("{schema}{more}\n{q}")).map(|_| ()).map_err(|e| e.to_string());
    for (more, want) in [
        ("let bad = orders | where fees > 1", "unknown name `fees`"),
        ("let a = b\nlet b = a", "defined in terms of itself"),
        ("fn f(o: orders) = o.fees", "no field `fees`"),
        ("fn f(o: orders) = f(o)", "`f` calls itself"),
        ("fn f(x: Foo) = 1", "unknown type `Foo`"),
        ("fn f(x: Text) = x + 1", "found `Text`"),
        // The function that is wrong, and one that calls it.
        ("fn f(x: Int) = g(x)\nfn g(x: Int) = x.a", "in `g`"),
    ] {
        let e = check(more, "orders").expect_err(more);
        assert!(e.contains(want), "{more}\n{e}");
        assert!(check(more, "").unwrap_err().contains(want), "{more}");
    }
    for more in [
        "param least: Decimal\nlet big = orders | where fee > least",
        "let nothing = none",
        "fn total(o: orders) = o.items | sum(qty)",
        "fn cost(all: { orders }) = all | sum(fee)",
        "fn note(x: Text?) = x ?? \"\"",
        "fn first(all: [ orders ]) = all | first",
        // Records may be keyed by any of their fields, so these can be used.
        "fn n(all: { { a: Int, b: Int } }) = all | select { a } | count",
        "fn n(all: { { a: Int, b: Int, .. } }) = all | sum(b)",
        // Too long to run, which only matters if it does.
        &(0..40).fold("let x0 = 1".into(), |s, i| format!("{s}\nlet x{} = x{i} + x{i}", i + 1)),
    ] {
        assert_eq!(check(more, "orders"), Ok(()), "{more}");
    }
    // What a function is given decides where it is used, also in a rule.
    let rule = "fn ok(r: { fee: Decimal, .. }) = r.note == none\norders visible where ok(this)";
    assert_eq!(check(rule, "orders"), Ok(()));
}
