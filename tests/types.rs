//! `rustle types`. That the languages accept what it writes is up to `tests/differential/languages.py`.
use rustle_lang::Program;
use rustle_lang::types::{Language, write};

const SCHEMA: &str = r#"
enum Status { Placed, Paid }
enum Unused { A }
table customers { key id: Int  name: Text  orders: many orders via customer }
table orders { key id: Id  customer: customers?  placed: Date  status: Status  total: Decimal }
"#;

fn types(to: Language, queries: &[(&str, &str)]) -> String {
    let compiled = |(f, q): &(&str, &str)| (f.to_string(), Program::new(SCHEMA, q).compile().unwrap());
    write(to, &queries.iter().map(compiled).collect::<Vec<_>>())
}

fn has(text: &str, parts: &[&str]) {
    for p in parts {
        assert!(text.contains(p), "no `{p}` in\n{text}");
    }
}

const SALES: (&str, &str) = (
    "big-sales.rustle",
    "param from: Date
     param least: Decimal?
     param many: Int = 3
     customers | select { name, class: 1, best: this.orders | where placed >= from | select { id, status, total } }",
);

#[test]
fn a_row_its_nested_rows_and_the_parameters() {
    let ts = types(Language::TypeScript, &[SALES]);
    has(
        &ts,
        &[
            "export type Status = \"Placed\" | \"Paid\";",
            "export interface BigSalesBest {\n  id: number | string;\n  status: Status;\n  total: number; // a decimal\n}",
            "export interface BigSales {\n  name: string;\n  class: number;\n  best: BigSalesBest[];\n}",
            "  from: string; // a date, such as 2026-01-31\n  least?: number; // a decimal\n  many?: number;\n}",
        ],
    );
    assert!(!ts.contains("Unused"));
    has(
        &types(Language::Python, &[SALES]),
        &[
            "Status = Literal[\"Placed\", \"Paid\"]",
            "    class_: int\n    best: list[BigSalesBest]\n",
            "        class_=x[\"class\"],\n        best=[_BigSalesBest(v0) for v0 in x[\"best\"]],",
            "    from_: Date\n    least: Decimal | None = None\n    many: int | None = None\n",
            "def read_big_sales(line: str | bytes) -> BigSales:",
        ],
    );
    has(
        &types(Language::Rust, &[SALES]),
        &["    pub id: Id,\n    pub status: Status,\n    pub total: Decimal,\n", "    pub least: Option<Decimal>,"],
    );
}

#[test]
fn a_reference_is_what_the_key_it_points_at_is() {
    let q = ("q.rustle", "orders");
    has(&types(Language::TypeScript, &[q]), &["  id: number | string;\n  customer: number | null;\n"]);
}

#[test]
fn a_result_without_fields_is_called_value() {
    for (q, want) in [
        ("orders | count", "export interface Q {\n  value: number;\n}"),
        ("orders | sort id | first", "export interface Q {\n  value: Orders | null;\n}"),
        ("orders | select { status } | sort status | first", "  value: QValue | null;\n"),
        ("none", "  value: null;\n"),
    ] {
        has(&types(Language::TypeScript, &[("q.rustle", q)]), &[want]);
    }
}

#[test]
fn names_that_are_taken() {
    // Two files with one name, one called like the enum, and one called like a type of a language.
    let q = "orders as o | select { o, class: 1, class_: 2 }";
    let all = [("a.rustle", q), ("a.rustle", q), ("status.rustle", q), ("option.rustle", q), ("2024.rustle", q)];
    let ts = types(Language::TypeScript, &all);
    for name in ["A", "ARow", "StatusRow", "OptionRow", "Q2024", "Orders"] {
        assert_eq!(ts.matches(&format!("export interface {name} {{")).count(), 1, "{name} in\n{ts}");
    }
    has(&types(Language::Python, &all), &["    class_: int\n    class__: int\n", "def read_a(", "def read_a_row("]);
}

#[test]
fn the_command() {
    let dir = std::env::temp_dir().join(format!("rustle-types-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for (f, t) in
        [("schema.rustle", SCHEMA), ("a.rustle", "orders | count"), ("b.rustle", "customers"), ("c.rustle", "x")]
    {
        std::fs::write(dir.join(f), t).unwrap();
    }
    let run = |args: &str| {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_rustle"))
            .current_dir(&dir)
            .args(args.split(' '))
            .output()
            .unwrap();
        String::from_utf8([out.stdout, out.stderr].concat()).unwrap()
    };
    // A schema among the queries is passed over.
    has(
        &run("types a.rustle b.rustle schema.rustle --schema schema.rustle --to ts"),
        &["export interface A {", "export interface B {"],
    );
    has(&run("types a.rustle c.rustle --schema schema.rustle --to rust"), &["in c.rustle:", "unknown name `x`"]);
    has(&run("types a.rustle --schema schema.rustle"), &["in which language?"]);
    has(&run("types a.rustle --to java"), &["takes typescript, python or rust, not `java`"]);
    has(&run("types --to py"), &["which query?"]);
    has(&run("types a.rustle --to py --data x"), &["only takes `--to` and `--schema`"]);
}
