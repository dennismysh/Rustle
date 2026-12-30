//! Help for editors: what is offered, what is said about a name, and what is marked as wrong.
use rustle_lang::editor::{Colour, Draft};

const SCHEMA: &str = "
enum Status { Placed, Paid, Shipped, Cancelled }
table customers { key id: Id  name: Text  city: Text?  orders: many orders via customer }
table products { key sku: Text  name: Text  category: Text }
table orders {
  key id: Id
  customer: customers?
  placed: Date
  status: Status
  note: Json
  items: many order_items via order
}
table order_items { key (order, line)  order: orders  line: Int  product: products  qty: Int  price: Decimal }
metric revenue \"Money from orders\" = orders | flatten items as i | sum(i.qty * i.price)
fn total(o: orders) = this.o.items | sum(qty * price)
";

/// What is offered at the `§`.
fn offers(text: &str) -> Vec<String> {
    let at = text.find('§').unwrap();
    let items = Draft::new(SCHEMA, &text.replace('§', "")).complete(at);
    items.into_iter().map(|i| i.name).collect()
}

/// The text after picking one of the offers at the `§`.
fn pick(text: &str, name: &str) -> String {
    let at = text.find('§').unwrap();
    let text = text.replace('§', "");
    let items = Draft::new(SCHEMA, &text).complete(at);
    let i = items.iter().find(|i| i.name == name).unwrap_or_else(|| panic!("no `{name}` at {at} in {text}"));
    format!("{}{}{}", &text[..i.edit.range.start], i.edit.new, &text[i.edit.range.end..])
}

fn hover(text: &str) -> String {
    let at = text.find('§').unwrap();
    Draft::new(SCHEMA, &text.replace('§', "")).hover(at).map_or(String::new(), |h| h.1)
}

#[track_caller]
fn has(text: &str, all: &[&str], none: &[&str]) {
    let got = offers(text);
    for n in all {
        assert!(got.iter().any(|g| g == n), "no `{n}` in {text}: {got:?}");
    }
    for n in none {
        assert!(!got.iter().any(|g| g == n), "`{n}` in {text}: {got:?}");
    }
}

#[test]
fn stages_fit_the_rows() {
    has("orders | §", &["where", "sum", "group", "expand", "revenue"], &["take", "lag", "total"]);
    has(
        "orders | sort placed | wh§",
        &["take", "first", "lag", "scan", "where", "skip", "number", "rank", "distinct"],
        &["group", "union"],
    );
    has("orders | select { status } | §", &["where", "distinct"], &["sum", "count", "expand", "revenue"]);
    has("orders | group status | select { status, n: rows | §", &["count", "revenue"], &[]);
    has("orders\n| select\n    id\n    s: items\n      | §", &["sum"], &["take", "revenue"]);
}

#[test]
fn names_are_those_in_scope() {
    has("§", &["orders", "revenue", "param", "let", "every"], &["Paid", "status"]);
    has("orders | where §", &["status", "this", "Paid", "customers", "lower", "if"], &["name", "revenue", "where"]);
    has("orders as o | select { a: customers as c | where §", &["name", "o", "c"], &["placed"]);
    has("orders | select { id, §, n: 1 }", &["status"], &["id"]);
    has("orders | select { id, again: § }", &["id"], &[]);
    // A field that is called like a table has to say so.
    has("customers | where §", &["this.orders", "db.orders", "name"], &["orders"]);
    has("orders | sort placed §", &["desc"], &["status"]);
    has("orders | flatten items §", &["as"], &[]);
    has("orders | where status is §", &["some", "none"], &["status"]);
    assert_eq!(offers("orders | where status == §")[..4], ["Placed", "Paid", "Shipped", "Cancelled"]);
    assert_eq!(offers("orders | select { k: match status { Paid => 1, §"), ["Placed", "Shipped", "Cancelled"]);
    assert_eq!(offers("fn f(o: orders) = o.§"), ["id", "customer", "placed", "status", "note", "items"]);
    has("orders\n| select\n  id\n  s: match st§\n    Paid => 1", &["status"], &[]);
    has("every 1.§ from", &["days", "months", "years"], &[]);
}

#[test]
fn text_around_does_not_matter() {
    // Mistakes before, and what is defined after.
    has("orders | select { a: nope, b: bad.x } | wher | select { c: § }", &["a", "b"], &["status"]);
    has("orders | where § && ( }}\n| count\nlet late = 1\nfn g(x: Int) = x", &["status", "late", "g"], &[]);
    assert!(offers("orders | where \"§\"").is_empty());
    assert!(offers("orders // §").is_empty());
    assert!(offers("orders | where placed > @20§").is_empty());
    assert!(offers("orders | take 1§").is_empty());
}

#[test]
fn definitions_and_tests() {
    has("param x: §\norders", &["Int", "Status", "orders"], &["Id", "Auto"]);
    has("table a { key id: §", &["Id", "Auto", "loose", "many"], &["check"]);
    has("table a { key id: Id  b: many §", &["orders"], &["Int"]);
    assert_eq!(offers("table a { key id: Id  b: many order_items via §"), Vec::<String>::new());
    assert_eq!(offers("table b { key id: Id  a: a?  c: Int }\ntable a { key id: Id  b: many b via § }"), ["a"]);
    assert_eq!(offers("table a { key id: Id  b: many b via § }\ntable b { key id: Id  a: a?  c: Int }"), ["a"]);
    has("orders | count\ntest \"a\" { given § }", &["orders", "customers"], &["Int"]);
    let t = "orders | count\ntest \"a\" { given orders = [{ id: 1, § }] }";
    assert_eq!(offers(t), ["customer", "placed", "status", "note"]);
    has("orders | count\ntest \"a\" { given orders = [{ status: § }] }", &["Paid"], &["orders"]);
    has("orders | select { id, s: status }\ntest \"a\" { expect [{ §", &["id", "s"], &["status"]);
}

#[test]
fn picking_writes_the_rest() {
    assert_eq!(pick("orders | where customer.na§", "name"), "orders | where customer?.name");
    assert_eq!(
        pick("orders | flatten items as i | select { i?.§ }", "qty"),
        "orders | flatten items as i | select { i.qty }"
    );
    assert_eq!(pick("orders | sel§", "select"), "orders | select { $0 }");
    assert_eq!(pick("orders | sel§ { id }", "select"), "orders | select { id }");
    assert_eq!(pick("orders | where note.a.§", "int"), "orders | where note.a.int()");
    assert_eq!(pick("orders | select { x: tot§ }", "total"), "orders | select { x: total($0) }");
    assert_eq!(pick("orders | select { x: tot§(this) }", "total"), "orders | select { x: total(this) }");
    assert_eq!(
        pick("customers | select { n: ord§ | count }", "this.orders"),
        "customers | select { n: this.orders | count }"
    );
}

#[test]
fn hover_shows_types() {
    #[track_caller]
    fn says(text: &str, part: &str) {
        let got = hover(text);
        assert!(got.contains(part), "{text}: {got}");
    }
    says("ord§ers | count", "items: many order_items via order");
    says("orders | wh§ere status == Paid", "```rustle\n{ orders }\n```");
    says("orders | where sta§tus == Paid", "status: Status");
    says("orders | where status == Pa§id", "enum Status { Placed, Paid, Shipped, Cancelled }");
    says("orders | select { id, to§tal: items | sum(qty * price) }", "total: Decimal");
    says("orders | select { id, to§tal: (items | count) }", "total: Int");
    says("orders | with n§ = (items | count)", "n: Int");
    says("orders | group status as s§ | count", "s: Status");
    says("orders | flatten items as i§ | count", "i: order_items");
    says("orders as o§ | select { o.id }", "o: orders");
    says("orders | select { x: customer?.na§me }", "name: Text?");
    says("orders | select { x: tot§al(this) }", "fn total(o: orders)");
    says("orders | rev§enue", "Money from orders");
    says("orders | select { x: note.a.in§t() }", "Int?");
    says("let big§ = orders | count\nbig", "big: Int");
    // It works before a mistake, and after one of type.
    says("orders | select { t§: placed, u: (", "t: Date");
    says("orders | where nope | select { t§: placed }", "t: Date");
    assert_eq!(hover("orders | where §status == Paid // orders"), hover("orders | where status§ == Paid"));
    assert_eq!(hover("orders // ord§ers"), "");
}

#[test]
fn mistakes_have_a_place_and_a_repair() {
    let find = |text: &str| Draft::new(SCHEMA, text).mistake();
    assert!(find("orders | count").is_none());
    // Nothing there yet.
    assert!(find("").is_none() && find("// soon\n").is_none() && find("param x: Int").is_none());
    let text = "// é\norders | where statu == Paid";
    let m = find(text).unwrap();
    assert_eq!(&text[m.range.clone()], "statu");
    assert_eq!((m.repairs.len(), m.repairs[0].0.as_str()), (1, "Write `status` instead of `statu`"));
    let m = find("orders | where statu = Paid | cout").unwrap();
    assert_eq!(m.repairs.len(), 2);
    assert_eq!(m.repairs[1].1.new, "orders | where status == Paid | count");
    let m = Draft::new("table a { key id: Nope }", "a").mistake().unwrap();
    assert_eq!((m.range, m.message.contains("in the schema at 1:")), (0..1, true));

    // A schema on its own.
    assert!(Draft::new("", SCHEMA).mistake().is_none());
    let wrong = SCHEMA.replace("placed: Date", "placed: Dat");
    let m = Draft::new("", &wrong).mistake().unwrap();
    assert_eq!((&wrong[m.range], m.repairs[0].1.new.as_str()), ("Dat", "Date"));
}

/// Text that breaks off or lost a piece anywhere gets some answer, in time.
#[test]
fn nothing_breaks_it() {
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/queries");
    let files = std::fs::read_dir(folder).unwrap().map(|f| f.unwrap().path());
    let mut texts: Vec<_> = files.filter(|f| f.extension().is_some_and(|e| e == "rustle")).collect();
    texts.sort();
    let mut texts: Vec<_> = texts.iter().map(|f| std::fs::read_to_string(f).unwrap()).collect();
    texts.push("orders | where note.é.int() == \"ü\" // ß\n| select { \"".into());
    for (n, text) in texts.iter().chain([&SCHEMA.to_string()]).enumerate() {
        for (at, _) in text.char_indices().filter(|(i, _)| i % 5 == n % 5) {
            let rest = &text[text.ceil_char_boundary(at + 1 + at % 13)..];
            for t in [&text[..at], &format!("{}{rest}", &text[..at])] {
                let d = Draft::new(if n < texts.len() { SCHEMA } else { "" }, t);
                d.complete(at);
                d.hover(at);
                let colours = d.colours();
                assert!(colours.windows(2).all(|w| w[0].0.end <= w[1].0.start), "{t}: {colours:?}");
            }
        }
    }
}

#[test]
fn colours() {
    let text = "orders // all\n| where status == Paid && placed > @2026-01-01\n| select { id, n: lower(\"A\") }";
    let got: Vec<_> = Draft::new(SCHEMA, text).colours().into_iter().map(|(r, c)| (&text[r], c)).collect();
    use Colour::*;
    let want = [
        ("orders", Table),
        ("// all", Comment),
        ("where", Word),
        ("status", Field),
        ("Paid", Case),
        ("placed", Field),
        ("@2026-01-01", Number),
        ("select", Word),
        ("id", Field),
        ("n", Field),
        ("lower", Function),
        ("\"A\"", Text),
    ];
    assert_eq!(got, want);
    // The colours of VS Code know every stage as well.
    let grammar = include_str!("../editors/vscode/syntaxes/rustle.tmLanguage.json");
    let words: Vec<_> = grammar.split(|c: char| !c.is_ascii_alphanumeric()).collect();
    let stages = [offers("order_items | §"), offers("order_items | sort line | §")].concat();
    assert!(stages.iter().all(|s| words.contains(&s.as_str())), "{stages:?}");
}

#[test]
fn named_types_are_offered_and_explained() {
    let text = "type Money = Decimal\ntable a { key id: Id  x: Mo";
    let items = Draft::new("", text).complete(text.len());
    let money = items.iter().find(|i| i.name == "Money").expect("the type is offered");
    assert!(money.about.as_ref().is_some_and(|a| a.contains("type Money = Decimal")));
    let text = "type Money = Decimal\ntable a { key id: Id  x: Money }\na | select { id, y: x + 1 }";
    let hover = |part: &str| Draft::new("", text).hover(text.rfind(part).unwrap()).unwrap().1;
    assert!(hover("Money").contains("type Money = Decimal"), "{}", hover("Money"));
    assert!(hover("x + 1").contains("x: Money"), "{}", hover("x + 1"));
}
