//! Mistakes come back as data, with a repair that has been tried.
use rustle_lang::{Problem, Program};

const SHOP: &str = include_str!("../examples/shop/schema.rustle");

fn problem(query: &str) -> Problem {
    *Program::new(SHOP, query).compile().map(|c| c.ty.to_string()).expect_err(query)
}

#[test]
fn common_mistakes_are_repaired() {
    let mut wrong = vec![];
    for (query, want) in [
        // Habits from SQL
        ("order_items | where line = 3", "order_items | where line == 3"),
        ("order_items | where line <> 3", "order_items | where line != 3"),
        ("customers | where name == 'Ann'", "customers | where name == \"Ann\""),
        ("order_items | where line == 3;", "order_items | where line == 3"),
        ("order_items | where line > 3 and line < 9", "order_items | where line > 3 && line < 9"),
        ("order_items | where line > 3 OR line == 1", "order_items | where line > 3 || line == 1"),
        ("customers | where city is null", "customers | where city is none"),
        ("customers | where city IS NOT NULL", "customers | where city is some"),
        ("customers | where city != null", "customers | where city != none"),
        ("order_items | where not line == 3", "order_items | where !(line == 3)"),
        ("order_items | where line not in (1, 2)", "order_items | where !(line == 1 || line == 2)"),
        ("orders | where status in (Paid, Shipped)", "orders | where (status == Paid || status == Shipped)"),
        ("order_items | where line between 3 and 9", "order_items | where (line >= 3 && line <= 9)"),
        ("orders | order by placed desc", "orders | sort placed desc"),
        ("orders | sort placed asc", "orders | sort placed"),
        ("orders | sort id | limit 5", "orders | sort id | take 5"),
        ("orders | sort id | LIMIT 5", "orders | sort id | take 5"),
        ("orders | count(*)", "orders | count"),
        ("customers | select { id, c: coalesce(city, \"?\") }", "customers | select { id, c: (city ?? \"?\") }"),
        ("orders -- all of them", "orders // all of them"),
        (
            "payments | group order as o | select { o, n: count }",
            "payments | group order as o | select { o, n: rows | count }",
        ),
        (
            "payments | group order as o | select { o, n: sum(amount) }",
            "payments | group order as o | select { o, n: rows | sum(amount) }",
        ),
        // Names
        ("custmers", "customers"),
        ("orders | selct { id }", "orders | select { id }"),
        ("orders | select { id, plcaed }", "orders | select { id, placed }"),
        ("orders | where status == paid", "orders | where status == Paid"),
        ("order_items | wher line == 3", "order_items | where line == 3"),
        ("orders | select { id, n: customer?.nam }", "orders | select { id, n: customer?.name }"),
        ("products | select { sku, n: title }", ""),
        ("customers | select { id, n: uper(name) }", "customers | select { id, n: upper(name) }"),
        ("param $min: Int\norder_items | where line > min", "param min: Int\norder_items | where line > min"),
        ("param min: Integer\norder_items | where line > min", "param min: Int\norder_items | where line > min"),
        // Values that may be missing, and values of the wrong type
        ("orders | select { id, n: customer.name }", "orders | select { id, n: customer?.name }"),
        (
            "order_items | select { order, line, n: product?.name }",
            "order_items | select { order, line, n: product.name }",
        ),
        ("customers | where city == \"Oslo\"", "customers | where city == some(\"Oslo\")"),
        ("orders | where status == \"paid\"", "orders | where status == Paid"),
        ("orders | where placed > \"2026-01-31\"", "orders | where placed > @2026-01-31"),
        (
            "orders | select { id, w: match customer { some(c) => c.name, non => \"\" } }",
            "orders | select { id, w: match customer { some(c) => c.name, none => \"\" } }",
        ),
        // Punctuation
        ("orders | select { id placed }", "orders | select { id, placed }"),
        ("order_items where line == 3", "order_items | where line == 3"),
        ("order_items | where (line == 3", "order_items | where (line == 3)"),
        ("order_items | select { order, line, qty * price }", "order_items | select { order, line, qty: qty * price }"),
        ("customers | select { id, this.orders | count }", "customers | select { id, count: this.orders | count }"),
        // Layout
        ("orders\n| select\n\tid\n\tplaced", "orders\n| select\n  id\n  placed"),
        (
            "customers\n| select\n  id\n  latest: this.orders\n    | sort id\n    | first\n  end latest\n  city",
            "customers\n| select\n  id\n  latest: this.orders\n    | sort id\n    | first\n  city",
        ),
        (
            "customers\n| select\n  id\n  paid: this.orders\n    | select\n      id\n      placed\n  city",
            "customers\n| select\n  id\n  paid: this.orders\n    | select\n      id\n      placed\n  end paid\n  city",
        ),
        // Several at once
        (
            "ordrs\n| where status = 'paid' and customer is not null\n| select\n  id\n  who: customer.nme\n| order by id asc\n| limit 5;",
            "orders\n| where status == Paid && customer is some\n| select\n  id\n  who: customer?.name\n| sort id\n| take 5",
        ),
    ] {
        let p = problem(query);
        if p.corrected.as_deref().unwrap_or("") != want {
            wrong.push(format!("{query}\n  gives {:?}\n  {p}", p.corrected));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
}

#[test]
fn a_problem_says_where_it_is() {
    let p = problem("order_items\n| where qty = 3").json();
    assert_eq!(p["kind"], "syntax");
    assert_eq!((p["in"].as_str(), p["line"].as_u64(), p["column"].as_u64()), (Some("query"), Some(2), Some(13)));
    assert_eq!(p["fix"], serde_json::json!({ "line": 2, "column": 13, "old": "=", "new": "==" }));
    assert_eq!(p["corrected"], "order_items\n| where qty == 3");

    let p = Program::new("table t {\n  key id: Idd\n}", "t").compile().map(|_| ()).unwrap_err();
    assert!(p.in_schema && p.corrected.is_none());
    assert_eq!(p.to_string().lines().next(), Some("in the schema: type error at 2:11: unknown type `Idd`"));
    assert_eq!(p.fix.unwrap().new, "Id");
}

#[test]
fn a_repair_never_picks_between_two_meanings() {
    // Both `this.orders` and `db.orders` check here, and they count different orders.
    let p = problem("customers | select { id, n: orders | count }");
    assert!(p.fix.is_none() && p.error.to_string().contains("`this.orders` or `db.orders`"), "{p}");
    // Nor does it wave through a total that counts twice.
    let p = problem("orders | flatten items as i | sum(id * 2)");
    assert!(p.corrected.is_none(), "{p}");
}

#[test]
fn sql_gets_advice() {
    for (query, want) in [
        ("SELECT * FROM orders", "starts from a table"),
        ("delete from orders", "only reads"),
        ("orders | join customers", "there is no join"),
        ("customers | where name like \"A%\"", "starts_with"),
        ("customers | select { id, n: len(name) }", "the functions are"),
        ("orders | where id == 3", "param wanted: orders"),
    ] {
        let p = problem(query);
        assert!(p.help.as_ref().is_some_and(|h| h.contains(want)), "{query}: {p}");
    }
}

/// Whatever is wrong with a query, looking for a repair doesn't fail and gives something that checks.
#[test]
fn mangled_queries_are_handled() {
    let mut seed = 7u64;
    let mut random = |n: usize| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (seed >> 33) as usize % n
    };
    let bits = [
        "'", "$", "é", "(", ")", "}", "{", "=", "not ", " in (", "between ", "end ", "\"", "|", ",", "\t", "–", "?.",
        "\n",
    ];
    let (mut broken, mut repaired) = (0, 0);
    for n in 1..=23 {
        let query = std::fs::read_to_string(format!("tests/queries/{n:02}.rustle")).unwrap();
        let chars: Vec<char> = query.chars().collect();
        for _ in 0..12 {
            let at = random(chars.len());
            let cut = random(4);
            let bit = if random(3) == 0 { "" } else { bits[random(bits.len())] };
            let text: String = chars[..at].iter().collect::<String>()
                + bit
                + &chars[(at + cut).min(chars.len())..].iter().collect::<String>();
            if let Err(p) = Program::new(SHOP, &text).compile() {
                broken += 1;
                if let Some(q) = p.corrected {
                    repaired += 1;
                    assert!(Program::new(SHOP, &q).compile().is_ok(), "{text}\n{q}");
                }
            }
        }
    }
    println!("{repaired} of {broken} repaired");
    assert!(broken > 100 && repaired > 15);
}
