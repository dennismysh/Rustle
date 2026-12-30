//! `rustle from-sql`. Whether translations give the same rows is up to `tests/differential/from_sql.py`.
use rustle_lang::Program;
use rustle_lang::sql::{Flavour, translate};

const SHOP: &str = include_str!("../examples/shop/schema.rustle");

fn to(flavour: Flavour, sql: &str) -> (String, Vec<String>) {
    let t = translate(SHOP, sql, flavour).unwrap_or_else(|e| panic!("{sql}\n{e}"));
    Program::new(SHOP, &t.to_string()).compile().unwrap_or_else(|p| panic!("{t}\n{p}"));
    (t.text, t.notes)
}

/// The translation on one line, and without any notes.
fn plain(sql: &str) -> String {
    let (text, notes) = to(Flavour::Any, sql);
    assert!(notes.is_empty(), "{sql}\n{notes:?}");
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn refused(sql: &str) -> String {
    match translate(SHOP, sql, Flavour::Any) {
        Ok(t) => panic!("{sql}\nwas translated as\n{t}"),
        Err(e) => e.to_string(),
    }
}

fn noted(flavour: Flavour, sql: &str, part: &str) -> String {
    let (text, notes) = to(flavour, sql);
    assert!(notes.iter().any(|n| n.contains(part)), "no `{part}` in {notes:?}\n{text}");
    text
}

#[test]
fn joins_become_references() {
    let sql = "SELECT o.id, c.name FROM orders o LEFT JOIN customers c ON c.id = o.customer_id";
    assert_eq!(plain(sql), "orders | select { id, name: customer?.name }");
    let sql = "SELECT p.category, SUM(i.qty * i.price) AS sales FROM order_items i JOIN products p ON p.sku = i.product \
               JOIN orders o ON o.id = i.order_id WHERE o.status <> 'Cancelled' GROUP BY p.category ORDER BY sales DESC";
    assert_eq!(
        plain(sql),
        "order_items | where order.status != Cancelled | group product.category as category \
         | select { category, sales: rows | sum(qty * price) } | sort sales desc"
    );
    let sql = "SELECT id FROM customers c WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer = c.id)";
    assert_eq!(plain(sql), "customers | where (this.orders | empty) | select { id }");
    let sql = "SELECT id, (SELECT name FROM customers c WHERE c.id = o.customer) AS buyer FROM orders o";
    assert_eq!(plain(sql), "orders | select { id, buyer: customer?.name }");
}

#[test]
fn a_left_join_with_totals_needs_no_group() {
    let sql = "SELECT c.id, c.name, COUNT(o.id) AS n FROM customers c LEFT JOIN orders o ON o.customer = c.id GROUP BY c.id, c.name";
    assert_eq!(plain(sql), "customers | select { id, name, n: this.orders | count }");
}

#[test]
fn a_left_join_to_many_rows_is_two_queries() {
    let sql = "SELECT o.id, i.line FROM orders o LEFT JOIN order_items i ON i.order_id = o.id ORDER BY o.id";
    let text = noted(Flavour::Any, sql, "a row can also hold the set of its matches");
    assert!(text.contains("| union (orders | where (items | empty) | select { id, line: none })"), "{text}");
}

#[test]
fn what_is_missing_is_neither_equal_nor_different() {
    let of = |c: &str| plain(&format!("SELECT id FROM customers WHERE {c}"));
    assert_eq!(of("city = 'Oslo'"), "customers | where city == some(\"Oslo\") | select { id }");
    assert_eq!(of("city <> 'Oslo'"), "customers | where city is some && city != some(\"Oslo\") | select { id }");
    assert_eq!(of("NOT (city = 'Oslo')"), of("city <> 'Oslo'"));
    assert_eq!(of("NOT (city = 'Oslo' OR name = 'Bo')"), of("city <> 'Oslo' AND name <> 'Bo'"));
    assert_eq!(of("city NOT IN ('Oslo', NULL)"), "customers | where false | select { id }");
    assert_eq!(
        of("city > 'M'"),
        "customers | where match city { some(v) => v > \"M\", none => false } | select { id }"
    );
}

#[test]
fn double_counting_is_pointed_out() {
    let sql = "SELECT o.id, SUM(p.amount) FROM orders o JOIN payments p ON p.order_id = o.id JOIN order_items i ON i.order_id = o.id GROUP BY o.id";
    assert!(noted(Flavour::Any, sql, "more than once").contains("sum(repeated(p.amount))"));
    let sql = "SELECT o.id, SUM(p.amount) FROM orders o LEFT JOIN payments p ON p.order_id = o.id LEFT JOIN order_items i ON i.order_id = o.id GROUP BY o.id";
    assert!(refused(sql).contains("the join with `i` makes SQL count its values more than once"));
}

#[test]
fn a_sum_of_nothing() {
    let sql = "SELECT id, (SELECT SUM(amount) FROM payments p WHERE p.order_id = o.id) AS paid FROM orders o";
    assert_eq!(noted(Flavour::Any, sql, "NULL in SQL"), "orders | select { id, paid: this.payments | sum(amount) }");
    let sql = sql.replace("SUM(amount)", "COALESCE(SUM(amount), 0)");
    assert_eq!(plain(&sql), "orders | select { id, paid: this.payments | sum(amount) }");
    let sql = "SELECT id FROM orders o WHERE (SELECT SUM(amount) FROM payments p WHERE p.order_id = o.id) < 5";
    assert!(plain(sql).contains("where !(this.payments | empty) && (this.payments | sum(amount)) < 5"));
    // What is worked out from the sum is NULL too.
    let half = sql.replace("SUM(amount)", "0.5 * SUM(amount)");
    assert!(plain(&half).contains("where !(this.payments | empty) && 0.5 * (this.payments | sum(amount)) < 5"));
    let none = "SELECT id FROM orders o WHERE (SELECT 1 + SUM(amount) FROM payments p WHERE p.order_id = o.id) IS NULL";
    assert_eq!(plain(none), "orders | where (this.payments | empty) | select { id }");
    // One more than nothing isn't 0.
    let sql =
        "SELECT id, COALESCE((SELECT 1 + SUM(amount) FROM payments p WHERE p.order_id = o.id), 0) AS n FROM orders o";
    let more = "if !(this.payments | empty) then 1 + (this.payments | sum(amount)) else 0";
    assert_eq!(plain(sql), format!("orders | select {{ id, n: {more} }}"));
}

#[test]
fn ids_and_placeholders_become_parameters() {
    let text = noted(Flavour::Any, "SELECT status FROM orders WHERE id = 5", "`--the_order 5`");
    assert!(text.starts_with("param the_order: orders\norders\n| where id == the_order\n"), "{text}");
    let text = plain("SELECT id FROM orders WHERE placed >= :since AND status = $1 AND customer = ?");
    assert!(
        text.starts_with("param since: Date param the_status: Status param the_customer: customers orders"),
        "{text}"
    );
    let text = noted(Flavour::Any, "SELECT id FROM orders WHERE placed > CURRENT_DATE - INTERVAL '2 weeks'", "--today");
    assert!(text.contains("placed > today - 14.days"), "{text}");
}

#[test]
fn rows_that_look_the_same_stay_apart() {
    let text = noted(Flavour::Any, "SELECT city FROM customers", "`id` is added");
    assert_eq!(text, "customers | select { city, id }");
    assert_eq!(plain("SELECT DISTINCT city FROM customers"), "customers | select { city }");
    let sql = "SELECT id FROM orders WHERE status = 'Paid' UNION ALL SELECT id FROM orders";
    assert!(noted(Flavour::Any, sql, "`part` tells").contains("with part = 1"));
}

#[test]
fn queries_in_with_and_from() {
    let sql = "WITH busy AS (SELECT customer_id, COUNT(*) AS n FROM orders GROUP BY customer_id) \
               SELECT c.name, b.n FROM busy b JOIN customers c ON c.id = b.customer_id WHERE b.n > 2";
    let (text, _) = to(Flavour::Any, sql);
    assert!(
        text.starts_with("let busy = orders | group customer | select { customer, n: rows | count }\nbusy"),
        "{text}"
    );
    let sql = "SELECT t.customer_id FROM (SELECT customer_id FROM orders GROUP BY customer_id) t";
    assert_eq!(plain(sql), "(orders | group customer | select { customer }) | select { customer }");
}

#[test]
fn databases_differ() {
    let sql = "SELECT id FROM customers WHERE name LIKE 'a%'";
    assert!(to(Flavour::Postgres, sql).0.contains("starts_with(name, \"a\")"));
    assert!(to(Flavour::Sqlite, sql).0.contains("starts_with(lower(name), \"a\")"));
    let sql = "SELECT id FROM customers ORDER BY city DESC, id";
    assert!(to(Flavour::Postgres, sql).0.contains("sort"), "{}", to(Flavour::Postgres, sql).0);
    assert!(to(Flavour::Postgres, sql).0.contains("(city is some), city desc, id"));
    assert!(to(Flavour::MySql, sql).0.contains("sort city desc, id"));
}

#[test]
fn what_it_refuses() {
    for (sql, why) in [
        ("DELETE FROM orders", "doesn't change data"),
        ("SELECT id FROM order", "the schema has no such table"),
        ("SELECT nme FROM customers", "there is no such column"),
        ("SELECT id FROM orders o JOIN customers c ON c.id = o.customer", "several tables"),
        ("SELECT id FROM orders WHERE status = 'paid'", "Status has no such case; it has Placed, Paid"),
        ("SELECT id FROM orders WHERE placed > 5", "can't be compared"),
        ("SELECT id, DENSE_RANK() OVER (ORDER BY placed) FROM orders", "Rustle has `number`, `rank`, `lag`"),
        ("SELECT id FROM orders WHERE ROW_NUMBER() OVER (ORDER BY id) < 3", "can only stand in SELECT and ORDER BY"),
        ("SELECT id FROM orders ORDER BY id LIMIT 5 OFFSET 2 + 3", "has to be written out"),
        ("SELECT id FROM customers WHERE name LIKE 'a\\'", "nothing follows the character that escapes"),
        ("SELECT id, SUBSTRING(name, 0, 3) FROM customers", "as a number from 1"),
        ("SELECT id FROM orders UNION ALL SELECT id FROM payments", "those don't mix"),
        ("SELECT id, COALESCE(customer, 0) FROM orders", "an id can't be written out"),
        ("SELECT status, placed FROM orders GROUP BY status", "neither in GROUP BY nor inside a total"),
        ("SELEC id FROM orders", "can't read this SQL"),
        ("SELECT id FROM orders; SELECT id FROM customers", "one SQL query at a time"),
    ] {
        let e = refused(sql);
        assert!(e.contains(why), "{sql}\n{e}");
    }
}

#[test]
fn counts_after_a_later_left_join() {
    let sql = "SELECT c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer \
               LEFT JOIN customers d ON d.id = o.customer LEFT JOIN orders p ON p.customer = d.id GROUP BY c.name";
    let text = to(Flavour::Postgres, sql).0;
    assert!(
        text.contains("rows as row | flatten (db.orders | where customer is some && customer == row.customer?.id)"),
        "{text}"
    );
}

#[test]
fn what_real_queries_brought_up() {
    // What every side of an OR says joins tables too.
    let sql = "SELECT COUNT(*) FROM order_items i, products p WHERE (p.sku = i.product AND i.qty > 5) \
               OR (p.sku = i.product AND p.category = 'Toys')";
    assert_eq!(plain(sql), "{ count: order_items | where qty > 5 || product.category == \"Toys\" | count }");
    // Months are worked out where the day is written.
    let sql = "SELECT id FROM orders WHERE placed < DATE '2024-01-31' + INTERVAL '1' MONTH";
    assert_eq!(plain(sql), "orders | where placed < @2024-02-29 | select { id }");
    let sql = "SELECT id FROM orders WHERE placed + INTERVAL '1' MONTH < DATE '2024-01-31'";
    assert!(refused(sql).contains("not months or years"));
    // SQLite takes texts in double quotes.
    let sql = "SELECT id FROM customers WHERE name LIKE \"%nn%\"";
    assert!(to(Flavour::Sqlite, sql).0.contains("contains(lower(name), \"nn\")"));
    assert!(refused(sql).contains("a pattern has to be written out"));
    // A union in brackets has each row once.
    let sql = "SELECT COUNT(*) FROM (SELECT city FROM customers UNION SELECT name FROM customers) t";
    let text = to(Flavour::Any, sql).0;
    assert!(text.contains("| distinct"), "{text}");
    let sql = "SELECT id FROM orders UNION SELECT qty FROM order_items";
    assert!(refused(sql).contains("those don't mix"));
}

#[test]
fn pages_and_patterns() {
    let sql = "SELECT id FROM orders ORDER BY id LIMIT 5 OFFSET 10";
    assert_eq!(plain(sql), "orders | select { id } | sort id | skip 10 | take 5");
    assert_eq!(plain("SELECT id FROM orders ORDER BY id OFFSET 10 ROWS FETCH NEXT 5 ROWS ONLY"), plain(sql));
    assert!(to(Flavour::MySql, "SELECT id FROM orders ORDER BY id LIMIT 10, 5").0.contains("| skip 10\n| take 5"));
    assert!(to(Flavour::Sqlite, "SELECT id FROM orders ORDER BY id LIMIT -1 OFFSET 10").0.ends_with("| skip 10"));
    let of = |f, p: &str| to(f, &format!("SELECT id FROM customers WHERE name LIKE {p}")).0;
    assert!(of(Flavour::Postgres, "'a_c%'").contains("where like(name, \"a_c%\")"));
    assert!(of(Flavour::Postgres, "'%10\\%'").contains("where ends_with(name, \"10%\")"));
    assert!(of(Flavour::Postgres, "'%10\\%_'").contains("where like(name, \"%10\\%_\")"));
    assert!(of(Flavour::Postgres, "'a!_c%' ESCAPE '!'").contains("where starts_with(name, \"a_c\")"));
    // SQLite has no escape of its own, and the backslash is one in Rustle.
    assert!(of(Flavour::Sqlite, "'A\\_'").contains("where like(lower(name), \"a\\\\_\")"));
}

#[test]
fn parts_of_dates_and_texts() {
    let of = |x: &str| to(Flavour::Postgres, &format!("SELECT id, {x} AS x FROM orders")).0;
    assert!(of("EXTRACT(MONTH FROM placed)").contains("x: int(substring(text(placed), 6, 2))"));
    assert!(of("EXTRACT(YEAR FROM placed)").contains("x: year(placed)"));
    assert!(of("to_char(placed, 'YYYY-MM-DD')").contains("x: substring(text(placed), 1, 10)"));
    let sql = "SELECT id, SUBSTRING(name FROM 2 FOR 3) AS part, LENGTH(name) AS n, CAST(name AS INT) AS i, \
               CAST(name AS DECIMAL(9, 2)) AS d FROM customers";
    let text = noted(Flavour::Postgres, sql, "Postgres stops there");
    for part in ["part: substring(name, 2, 3)", "n: length(name)", "i: int(name)", "d: decimal(name, 2)"] {
        assert!(text.contains(part), "{text}");
    }
    let sql = "SELECT id FROM orders WHERE strftime('%Y', placed) = '2026'";
    assert!(to(Flavour::Sqlite, sql).0.contains("where year(placed) == @2026-01-01"));
    let sql = "SELECT id FROM customers WHERE name > 12";
    assert!(noted(Flavour::Sqlite, sql, "as two texts").contains("where name > \"12\""));
    assert!(refused(sql).contains("can't be compared"));
    assert_eq!(plain("SELECT sku FROM products WHERE CHAR_LENGTH(sku) > '3'").matches("length(sku) > 3").count(), 1);
}

#[test]
fn over() {
    let sql = "SELECT id, ROW_NUMBER() OVER (PARTITION BY customer ORDER BY placed DESC) AS n FROM orders";
    assert_eq!(
        plain(sql),
        "orders | group customer as part | flatten (rows | sort placed desc | number as n) as row | select { row.id, row.n }"
    );
    // Those with the same groups go together, and one that needs no groups comes last.
    let sql = "SELECT id, RANK() OVER (ORDER BY placed) AS r, COUNT(*) OVER (PARTITION BY customer) AS n, \
               LAG(placed) OVER (PARTITION BY customer ORDER BY placed) AS was FROM orders";
    assert_eq!(
        plain(sql),
        "orders | group customer as part | with n = (rows | count) | flatten (rows | sort placed | lag as was) as row \
         | sort row.placed | rank as r | select { row.id, r, n, was: row.was?.placed }"
    );
    let sql = "SELECT category, RANK() OVER (ORDER BY COUNT(*) DESC) AS r FROM products GROUP BY category";
    assert_eq!(plain(sql), "products | group category | sort (rows | count) desc | rank as r | select { category, r }");
    let sql = "SELECT id, SUM(amount) OVER (ORDER BY id) AS so_far FROM payments";
    let text = noted(Flavour::Any, sql, "each have their own running total");
    assert!(text.contains("| scan so_far = 0.0 then so_far + amount"), "{text}");
    // A set again, where one is needed.
    let sql = "SELECT DISTINCT ROW_NUMBER() OVER (ORDER BY id) AS n FROM orders";
    assert_eq!(plain(sql), "orders | sort id | number as n | select { n } | distinct");
    let sql = "SELECT id, city, ROW_NUMBER() OVER (PARTITION BY city ORDER BY id) AS n, \
               (SELECT COUNT(*) FROM customers d WHERE d.city = c.city) AS m FROM customers c";
    assert!(refused(sql).contains("regroups the rows"));
}

#[test]
fn a_query_in_brackets_that_may_give_several_rows() {
    let sql = "SELECT id FROM customers WHERE city = (SELECT city FROM customers WHERE name = 'Bo')";
    let text = noted(Flavour::Any, sql, "any of them will do");
    assert!(text.contains("(customers | where name == \"Bo\" | any("), "{text}");
    let sql = "SELECT sku FROM products WHERE category = (SELECT category FROM products GROUP BY category ORDER BY COUNT(*) DESC LIMIT 1)";
    assert!(plain(sql).contains("| sort (rows | count) desc | take 1 | select { category } | first)?.category"));
    let sql = "SELECT status, COUNT(*) AS n FROM (SELECT * FROM orders ORDER BY placed DESC LIMIT 9) o GROUP BY status";
    assert!(plain(sql).contains("| take 9 | distinct) | group status"));
}

#[test]
fn parameters_get_named_types() {
    let shop = format!("type Money = Decimal\ntype City = Text\n{SHOP}").replace("amount: Decimal", "amount: Money");
    let shop = shop.replace("city:   Text?", "city:   City?");
    assert!(shop.contains("City?") && shop.contains("amount: Money"));
    let sql = "SELECT id FROM payments WHERE amount BETWEEN :least AND :most";
    let text = translate(&shop, sql, Flavour::Any).unwrap().text;
    assert!(text.starts_with("param least: Money\nparam most: Money\npayments"), "{text}");
    let text = translate(&shop, "SELECT id FROM customers WHERE city = $1 AND name = $2", Flavour::Any).unwrap().text;
    assert!(text.contains(": City\nparam") && text.contains(": Text\ncustomers"), "{text}");
}
