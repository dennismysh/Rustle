//! However a file stores its numbers, queries give the same.
use datafusion::arrow::array::*;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::*;
use datafusion::parquet::arrow::ArrowWriter;
use rustle_lang::{Database, Options, compile};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

const SCHEMA: &str = "table sales { key id: Int  shop: Int  qty: Int  price: Decimal  rate: Decimal  paid: Decimal?  day: Date  note: Text }\n";

/// Some rows with decimals of these types, including the largest and smallest that fit in `price`.
fn rows(from: i64, to: i64, price: &DataType, rate: &DataType) -> RecordBatch {
    let n = |f: &dyn Fn(i64) -> i64| Int64Array::from_iter_values((from..to).map(f));
    let odd = |i: i64, x: i64| match i % 500 {
        7 => 999_999_999_999_999,
        8 => -999_999_999_999_999,
        _ => x,
    };
    let decimal = |a: Int64Array, p, s, t: &DataType| {
        let a: Decimal128Array = a.iter().map(|x| x.map(i128::from)).collect();
        cast(&a.with_precision_and_scale(p, s).unwrap(), t).unwrap()
    };
    let paid: Int64Array = (from..to).map(|i| (i % 3 > 0).then_some(odd(i, i * 7919 % 30_000))).collect();
    let days = Date32Array::from_iter_values((from..to).map(|i| (i * 31 % 700) as i32));
    let notes = StringArray::from_iter_values((from..to).map(|i| format!("note {}", i % 50)));
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("id", Arc::new(n(&|i| i))),
        ("shop", Arc::new(n(&|i| i % 11))),
        ("qty", Arc::new(n(&|i| i * 13 % 17))),
        ("price", decimal(n(&|i| odd(i, i * 7919 % 100_003 - 20_000)), 15, 2, price)),
        ("rate", decimal(n(&|i| i % 11), 4, 2, rate)),
        ("paid", decimal(paid, 15, 2, price)),
        ("day", Arc::new(days)),
        ("note", Arc::new(notes)),
    ];
    RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, a)| (n, a, n == "paid"))).unwrap()
}

fn write(path: &Path, rows: RecordBatch) {
    let mut w = ArrowWriter::try_new(std::fs::File::create(path).unwrap(), rows.schema(), None).unwrap();
    w.write(&rows).unwrap();
    w.close().unwrap();
}

/// How a query would run, and its rows.
async fn explained(dir: &Path, q: &str) -> (String, Vec<String>) {
    let c = compile(&format!("{SCHEMA}{q}")).unwrap();
    let db = Database::open(dir, Options::default()).unwrap();
    let plan = db.plan(&c, &HashMap::new()).await.unwrap();
    (db.explain(plan).await.unwrap(), run(dir, false, q).await.unwrap())
}

async fn run(dir: &Path, eager: bool, q: &str) -> Result<Vec<String>, String> {
    let q = compile(&format!("{SCHEMA}{q}")).map_err(|e| e.to_string())?;
    let db = Database::open(dir, Options { eager, ..Options::default() }).map_err(|e| e.to_string())?;
    let plan = db.plan(&q, &HashMap::new()).await.map_err(|e| e.to_string())?;
    let mut rows: Vec<String> = db.json(plan).await.map_err(|e| e.to_string())?.lines().map(String::from).collect();
    rows.sort();
    Ok(rows)
}

#[tokio::test]
async fn decimals_are_the_same_in_any_width() {
    use DataType::{Decimal32, Decimal64, Decimal128};
    let dir = std::env::temp_dir().join(format!("rustle-{}-stored", std::process::id()));
    // Files with 128 bits come first, because they are read the plain way. Those with 15 digits are stored in 64 bits.
    let kinds = [
        ("wide", [(Decimal128(30, 2), Decimal128(30, 2)), (Decimal128(30, 2), Decimal128(30, 2))]),
        ("narrow", [(Decimal128(15, 2), Decimal128(4, 2)), (Decimal128(15, 2), Decimal128(4, 2))]),
        ("marked", [(Decimal64(15, 2), Decimal32(4, 2)), (Decimal64(15, 2), Decimal32(4, 2))]),
        ("half", [(Decimal128(15, 2), Decimal128(19, 2)), (Decimal128(15, 2), Decimal128(19, 2))]),
    ];
    for (name, files) in &kinds {
        let table = dir.join(name).join("sales");
        std::fs::create_dir_all(&table).unwrap();
        for (i, (price, rate)) in files.iter().enumerate() {
            let i = i as i64;
            write(&table.join(format!("{i}.parquet")), rows(i * 3000, i * 3000 + 3000, price, rate));
        }
    }
    for q in [
        "sales | where price > 120.5 | select { id, price, rate, paid }",
        "sales | where 120.50 <= price && price < 900 | select { id }",
        "sales | where price == 9999999999999.99 | select { id, price }",
        "sales | where price < 99999999999999999.99 && day < @1970-06-01 | sum(price)",
        "sales | where price > 120.505 | count",
        "sales | where price != 120.50 && like(note, \"%7\") | select { id, double: price + price }",
        "sales | where price > rate && rate > 0.03 | select { id, x: price * (1 - rate), y: rate - price }",
        "sales | where paid ?? 0 > 3 | select { id, paid }",
        "sales | where paid == some(price) | select { id }",
        "sales | where day < @1971-01-01 | sum(price * rate)",
        "sales | where day < @1971-01-01 | avg(price)",
        "sales | where day < @1971-01-01 | max(price)",
        "sales | where day < @1971-01-01 | group shop | select { shop, a: rows | sum(price), b: rows | sum(price * (1 - rate)), c: rows | max(rate), d: rows | avg(rate) }",
        "sales | where day < @1971-01-01 | group rate | select { rate, n: rows | count, a: rows | sum(rate) }",
        "sales | where day < @1971-01-01 && price > 5 | group note | select { note, a: rows | sum(price), b: rows | any(price > 7) }",
        "sales | where price > 100 | sort price | take 9 | select { id, price }",
        "sales | where price == 1.00 || price == 2.5 || rate == 0.05 | select { id, price }",
        "sales | where price < -99999 | count",
        // The sort leaves out the column with a single value, and each window checks that the rows are in order.
        "sales as s | where rate == 0.05 | flatten (sales | where id == s.qty) as t | select { s.id, r: s.rate, u: t.shop } | sort r desc, u | take 3 | lag as a | lag as b | select { id, was: b?.a?.id }",
        // Joins pass decimals on, and drop rows by their keys.
        "sales as s | where id < 17 && rate > 0.02 | flatten (sales | where qty == s.id) as t | select { s.id, t: t.id, t.price, s.paid, x: t.price * (1 - s.rate) }",
        "sales as s | where price > 900 && id < 12 | where !(sales | where shop == s.id && price < 5 | empty) | select { id, price, paid }",
        "sales as s | where price > 300 && id < 12 | where (sales | where shop == s.id && price > 9999999 && id < 2000 | empty) | select { id, price }",
        "sales as s | flatten (sales | where id == s.qty && rate > 0.04) as t | select { s.id, t: t.id, t.shop, s.price, t.paid } | group shop | select { shop, a: rows | sum(repeated(price)), b: rows | sum(repeated(paid ?? 0)), c: rows | max(price) }",
        "sales as s | flatten (sales | where id == s.qty && price > s.price) as t | select { s.id, t.price }",
        "sales as s | where shop == 4 | select { id, r: (sales | where qty == s.id | sum(rate)), p: (sales | where id == s.shop | select { price, paid }) }",
        "sales as s | flatten (sales | where id == s.qty && shop < 3) as t | sort s.price desc, s.id | take 7 | select { s.id, s.price, t.paid }",
    ] {
        let want = run(&dir.join("wide"), false, q).await;
        assert!(want.as_ref().is_ok_and(|w| !w.is_empty()), "{q}: {want:?}");
        for (name, _) in &kinds {
            for eager in [false, true] {
                assert_eq!(run(&dir.join(name), eager, q).await, want, "{name} {eager} {q}");
            }
        }
    }
}

#[tokio::test]
async fn several_texts_make_one_key() {
    use DataType::{Dictionary, Int32, Utf8, Utf8View};
    let dir = std::env::temp_dir().join(format!("rustle-{}-texts", std::process::id()));
    let schema = "table sales { key id: Int  a: Text  b: Text?  c: Text  d: Text  price: Decimal }\n";
    // Files name the type a text had when it was written, and that isn't to matter. In the second half are other texts.
    for (name, t) in [("text", Utf8), ("view", Utf8View), ("code", Dictionary(Box::new(Int32), Box::new(Utf8)))] {
        std::fs::create_dir_all(dir.join(name).join("sales")).unwrap();
        for half in 0..2 {
            let ids = half * 3000..half * 3000 + 3000;
            let text =
                |f: &dyn Fn(i64) -> Option<String>| cast(&ids.clone().map(f).collect::<StringArray>(), &t).unwrap();
            let prices = Decimal128Array::from_iter_values(ids.clone().map(|i| i as i128 * 7919 % 10_000));
            let columns: Vec<(&str, ArrayRef)> = vec![
                ("id", Arc::new(Int64Array::from_iter_values(ids.clone()))),
                ("a", text(&|i| Some(["", "1 x", "é", "- "][(i % 3 + half) as usize].into()))),
                ("b", text(&|i| (i % 5 > 0).then(|| ["", "1 x", "2 3 ", "y"][(i % 4) as usize].into()))),
                ("c", text(&|i| Some(format!("{}", i % 700 / 100)))),
                ("d", text(&|i| Some(format!("a longer text, number {}", i % 1000)))),
                ("price", Arc::new(prices.with_precision_and_scale(15, 2).unwrap())),
            ];
            let rows = RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, a)| (n, a, n == "b")));
            write(&dir.join(name).join(format!("sales/{half}.parquet")), rows.unwrap());
        }
    }
    let ask = async |name: &str, eager: bool, q: &str| -> (String, Vec<String>) {
        let c = compile(&format!("{schema}{q}")).unwrap();
        let db = Database::open(dir.join(name), Options { eager, ..Options::default() }).unwrap();
        let plan = db.plan(&c, &HashMap::new()).await.unwrap();
        let mut rows: Vec<String> = db.json(plan.clone()).await.unwrap().lines().map(String::from).collect();
        rows.sort();
        (db.explain(plan).await.unwrap(), rows)
    };
    for (q, together, groups) in [
        (
            "sales | group { a, b } as k | select { k.a, k.b, n: rows | count, s: rows | sum(price), m: rows | avg(price) }",
            true,
            20,
        ),
        (
            "sales | where id > 100 | group { b, c, a } as k | select { k.c, k.a, k.b, m: rows | avg(price), n: rows | count }",
            true,
            140,
        ),
        // Too many to put together ahead of time.
        (
            "sales | group { a, d } as k | select { k.a, k.d, s: rows | sum(price), m: rows | avg(price), n: rows | count }",
            false,
            4000,
        ),
        // One of them is looked at before.
        ("sales | where a != \"\" | group { a, b } as k | select { k.a, k.b, n: rows | count }", false, 15),
        // Texts that are tested once each, together with other tests or read again later.
        ("sales | where a == \"é\" && price > 50 | select { id, b }", false, 1001),
        ("sales | where b == none || b == some(\"y\") | select { id, b }", false, 2400),
        ("sales | where b is some && b != some(\"y\") && contains(d, \"77\") | select { id, c }", false, 90),
        ("sales | where (c == \"3\" || c < \"1\") && !(like(d, \"%9\")) | select { d, price }", false, 1620),
        // Sorting by a text that is the same everywhere is left out, which has to stay right.
        ("sales | where a == \"é\" && c != \"3\" | sort a, c, id | select { id, a, c }", false, 1700),
        ("sales | where c == \"nothing\" || a == c || id < 3 | select { id }", false, 3),
    ] {
        let (plan, want) = ask("text", false, q).await;
        assert_eq!(plan.contains("together("), together, "{plan}");
        // Only a test of one text by itself has the same answer wherever that comes up.
        let alone = q.contains("where") && !q.contains("where id") && !q.contains("a == c");
        assert_eq!(plan.contains("once("), alone, "{plan}");
        assert_eq!(want.len(), groups, "{q}");
        for name in ["text", "view", "code"] {
            for eager in [false, true] {
                let (plan, got) = ask(name, eager, q).await;
                // Those that are written as codes are read as texts first, for now.
                let together = q.contains("group") && (eager || together && name != "code");
                assert_eq!(plan.contains("together("), together, "{plan}");
                assert_eq!(got, want, "{name} {eager} {q}");
            }
        }
    }
}

#[tokio::test]
async fn groups_that_are_used_twice_are_made_once() {
    let dir = std::env::temp_dir().join(format!("rustle-{}-twice", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let all = rows(0, 5000, &DataType::Decimal128(15, 2), &DataType::Decimal128(4, 2));
    write(&dir.join("sales.parquet"), all);
    let shops = "sales | where day < @1971-01-01 | group shop | select { shop, n: rows | count, r: rows | sum(rate) }";
    // The same totals, others of the same groups, some that need another column, and groups of other rows.
    for (other, shared) in [
        ("sales | where day < @1971-01-01 | group shop | select { x: rows | count } | max(x)", true),
        ("sales | where day < @1971-01-01 | group shop | select { x: (rows | max(rate)) ?? 0 } | max(x)", true),
        ("sales | where day < @1971-01-01 | group shop | select { x: rows | sum(qty) } | max(x)", false),
        ("sales | where day < @1971-01-02 | group shop | select { x: rows | count } | max(x)", false),
        ("sales | where day < @1971-01-01 | group qty | select { x: rows | count } | max(x)", false),
        // Totals of everything come from those of the groups.
        ("sales | where day < @1971-01-01 | sum(rate)", true),
        ("(sales | where day < @1971-01-01 | max(rate)) ?? 0", true),
        ("sales | where day < @1971-01-01 | count", true),
        ("sales | where day < @1971-01-01 | sum(qty)", false),
        ("sales | where day < @1971-01-02 | count", false),
    ] {
        let both = format!("{{ a: {shops}, b: {other} }}");
        let (plan, got) = explained(&dir, &both).await;
        assert_eq!(plan.matches(", shared").count(), if shared { 2 } else { 0 }, "{both}\n{plan}");
        let (a, b) =
            (run(&dir, false, shops).await.unwrap(), run(&dir, false, &format!("{{ b: {other} }}")).await.unwrap());
        let got: serde_json::Value = serde_json::from_str(&got[0]).unwrap();
        let mut rows: Vec<String> = got["a"].as_array().unwrap().iter().map(|r| r.to_string()).collect();
        let mut want: Vec<String> =
            a.iter().map(|r| serde_json::from_str::<serde_json::Value>(r).unwrap().to_string()).collect();
        rows.sort();
        want.sort();
        assert_eq!(rows, want, "{both}");
        assert_eq!(got["b"], serde_json::from_str::<serde_json::Value>(&b[0]).unwrap()["b"], "{both}");
    }
}

#[tokio::test]
async fn references_that_drop_most_rows_are_followed_first() {
    let dir = std::env::temp_dir().join(format!("rustle-{}-order", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    const TOWNS: i64 = 100;
    const SHOPS: i64 = 5000;
    const GOODS: i64 = 40_000;
    let save = |name: &str, n: i64, cols: &[(&str, &dyn Fn(i64) -> i64)]| {
        let all = [("id", &(|i| i) as &dyn Fn(i64) -> i64)].into_iter().chain(cols.iter().copied());
        let cols =
            all.map(|(name, f)| (name, Arc::new(Int64Array::from_iter_values((0..n).map(f))) as ArrayRef, false));
        write(&dir.join(format!("{name}.parquet")), RecordBatch::try_from_iter_with_nullable(cols).unwrap());
    };
    let (town, shop, good) = (|s: i64| s * 7 % TOWNS, |v: i64| v * 31 % SHOPS, |v: i64| v * 17 % GOODS);
    save("towns", TOWNS, &[("size", &|t| t)]);
    save("shops", SHOPS, &[("town", &town)]);
    save("goods", GOODS, &[("price", &|g| g % 1000)]);
    save("visits", 100_000, &[("shop", &shop), ("good", &good)]);
    let tables = "table towns { key id: Id  size: Int }\ntable shops { key id: Id  town: towns }\n\
        table goods { key id: Id  price: Int }\ntable visits { key id: Id  shop: shops  good: goods }\n";
    for few in [1, 30, 100] {
        let q = format!(
            "{tables}visits | where good.price >= 0 && shop.town.size < {few} | group shop.town | select {{ t: this.town.size, n: rows | count, p: rows | sum(repeated(good.price)) }}"
        );
        let mut totals = std::collections::BTreeMap::new();
        for v in (0..100_000).filter(|v| town(shop(*v)) < few) {
            let t = totals.entry(town(shop(v))).or_insert((0, 0));
            (t.0, t.1) = (t.0 + 1, t.1 + good(v) % 1000);
        }
        let mut want: Vec<String> =
            totals.into_iter().map(|(t, (n, p))| format!("{{\"t\":{t},\"n\":{n},\"p\":{p}}}")).collect();
        want.sort();
        for eager in [false, true] {
            assert_eq!(run(&dir, eager, &q).await.unwrap(), want, "{few} {eager}");
        }
        let (plan, _) = explained(&dir, &q).await;
        // Few towns have few shops, and few goods are sold there.
        assert_eq!(plan.contains("outer rows first"), few == 1, "{plan}");
        let at = |table: &str| plan.find(&format!("{table}.parquet")).unwrap();
        assert!(few == 100 || at("shops") < at("goods") && at("shops") < at("towns"), "{plan}");
    }
}

#[tokio::test]
async fn joins_tell_the_larger_side_which_keys_there_are() {
    let dir = std::env::temp_dir().join(format!("rustle-{}-told", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let all = rows(0, 5000, &DataType::Decimal128(15, 2), &DataType::Decimal128(4, 2));
    write(&dir.join("sales.parquet"), all);
    // `qty` is `id * 13 % 17`, so each of its 17 values has as many rows as the next, give or take one.
    let many = |ids: &dyn Fn(i64) -> bool| (0..5000).filter(|i| ids(i * 13 % 17)).count();
    let small = "sales as s | where id < 40 && shop == 3";
    for (q, n) in [
        (
            format!("{small} | flatten (sales | where qty == s.id) as t | select {{ t.id }}"),
            many(&|q| q == 3 || q == 14),
        ),
        (format!("{small} | where !(sales | where qty == s.id | empty) | select {{ id }}"), 2),
        (format!("{small} | where (sales | where qty == s.id | empty) | select {{ id }}"), 2),
    ] {
        let (plan, rows) = explained(&dir, &q).await;
        assert!(plan.contains("TellExec") && plan.contains("wanted("), "{q}: {plan}");
        assert_eq!(rows.len(), n, "{q}");
        assert_eq!(run(&dir, true, &q).await.unwrap(), rows, "{q}");
    }
    // Decimals are widened after joining.
    let (plan, _) =
        explained(&dir, &format!("{small} | flatten (sales | where qty == s.id) as t | select {{ t.price }}")).await;
    let (wide, join) = (plan.find("Decimal128(15, 2)"), plan.find("HashJoinExec"));
    assert!(wide.is_some() && wide < join, "{plan}");
}

/// Visits of people to shops, both in towns.
#[tokio::test]
async fn what_follows_from_a_key_is_used() {
    let dir = std::env::temp_dir().join(format!("rustle-{}-follows", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    const TOWNS: i64 = 100;
    const VISITS: i64 = 60_000;
    type Column<'a> = (&'a str, &'a dyn Fn(i64) -> Option<i64>);
    let save = |name: &str, n: i64, cols: &[Column]| {
        let all = [("id", &(|i| Some(i)) as &dyn Fn(i64) -> Option<i64>)].into_iter().chain(cols.iter().copied());
        let cols =
            all.map(|(name, f)| (name, Arc::new((0..n).map(f).collect::<Int64Array>()) as ArrayRef, name == "person"));
        write(&dir.join(format!("{name}.parquet")), RecordBatch::try_from_iter_with_nullable(cols).unwrap());
    };
    let (shop, person) = (|v: i64| v * 31 % 500, |v: i64| (v % 9 > 0).then_some(v * 17 % 20_000));
    let host = |v: i64| v * 13 % 20_000;
    let (shops_town, home) = (|s: i64| s * 7 % TOWNS, |p: i64| p * 3 % TOWNS);
    save("towns", TOWNS, &[("size", &|t| Some(t))]);
    save("shops", 500, &[("town", &|s| Some(shops_town(s)))]);
    save("people", 20_000, &[("town", &|p| Some(home(p))), ("age", &|p| Some(p % 90))]);
    save(
        "visits",
        VISITS,
        &[("shop", &|v| Some(shop(v))), ("person", &person), ("host", &|v| Some(host(v))), ("paid", &|v| Some(v % 70))],
    );
    let tables = "table towns { key id: Id  size: Int }\ntable shops { key id: Id  town: towns }\n\
        table people { key id: Id  town: towns  age: Int }\n\
        table visits { key id: Id  shop: shops  person: people?  host: people  paid: Int }\n\
        table regulars { key id: Id  shop: shops  person: people }\n";

    // Where the shop's town is small and the person lives there too, only people from small towns count.
    let q = format!(
        "{tables}visits | where host.town == shop.town && shop.town.size < 20 | select {{ id, age: host.age }}"
    );
    let near = |v: &i64| home(host(*v)) == shops_town(shop(*v)) && home(host(*v)) < 20;
    let row = |v| format!("{{\"id\":{v},\"age\":{}}}", host(v) % 90);
    let mut want: Vec<String> = (0..VISITS).filter(near).map(row).collect();
    want.sort();
    assert!(want.len() > 50);
    let (plan, got) = explained(&dir, &q).await;
    assert_eq!(got, want);
    // So the towns are read for the shops and for the people.
    assert_eq!(plan.matches("towns.parquet").count(), 2, "{plan}");
    assert_eq!(run(&dir, true, &q).await.unwrap(), want);

    // Regulars are only needed for the few people who are that young. Each row has the keys of the visit and of the
    // regular in it, though under another name, so none comes up twice.
    let (who, at) = (|r: i64| r % 20_000, |r: i64| (r % 20_000 * 7 + r / 20_000) % 500);
    save("regulars", 80_000, &[("shop", &|r| Some(at(r))), ("person", &|r| Some(who(r)))]);
    let q = format!(
        "{tables}visits as v | flatten (people | where id == v.host.id && age < 3) as guest \
        | flatten (regulars | where shop == v.shop && person == v.guest.id) as r | select {{ id, shop, person: guest.id, since: r.id }}"
    );
    let mut want = vec![];
    let young: Vec<i64> = (0..VISITS).filter(|v| host(*v) % 90 < 3).collect();
    for r in (0..80_000).filter(|r| who(*r) % 90 < 3) {
        for v in young.iter().filter(|v| host(**v) == who(r) && shop(**v) == at(r)) {
            want.push(format!("{{\"id\":{v},\"shop\":{},\"person\":{},\"since\":{r}}}", at(r), who(r)));
        }
    }
    want.sort();
    assert!(want.len() > 5);
    let (plan, got) = explained(&dir, &q).await;
    assert_eq!(got, want);
    assert_eq!(plan.matches("people.parquet").count(), 2, "{plan}");
    assert!(!plan.contains("AggregateExec"), "{plan}");
    assert_eq!(run(&dir, true, &q).await.unwrap(), want);

    // The age and the town are looked up once for each person, not for each visit. Some visits have no person.
    let q = format!(
        "{tables}visits | group {{ who: person, age: person?.age, size: person?.town?.size }} as k | select {{ who: k.who?.id, age: k.age, size: k.size, n: rows | count, paid: rows | sum(paid) }}"
    );
    let mut totals = std::collections::BTreeMap::new();
    for v in 0..VISITS {
        let t = totals.entry(person(v)).or_insert((0, 0));
        (t.0, t.1) = (t.0 + 1, t.1 + v % 70);
    }
    let text = |x: Option<i64>| x.map_or("null".into(), |x| x.to_string());
    let one = |(p, (n, paid)): (Option<i64>, (i64, i64))| {
        let (who, age, size) = (text(p), text(p.map(|p| p % 90)), text(p.map(home)));
        format!("{{\"who\":{who},\"age\":{age},\"size\":{size},\"n\":{n},\"paid\":{paid}}}")
    };
    let mut want: Vec<String> = totals.into_iter().map(one).collect();
    want.sort();
    let (plan, got) = explained(&dir, &q).await;
    assert_eq!(got, want);
    assert!(!plan.contains("AggregateExec"), "{plan}");
    assert_eq!(run(&dir, true, &q).await.unwrap(), want);
}

/// A test that no row passes, and then one that would overflow.
#[tokio::test]
async fn rows_that_a_test_drops_are_not_looked_up() {
    let dir = std::env::temp_dir().join(format!("rustle-{}-dropped", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    write(&dir.join("sales.parquet"), rows(0, 5000, &DataType::Decimal128(15, 2), &DataType::Decimal128(4, 2)));
    let q = "sales as o | flatten (sales | where note == \"nothing\" && (sales as x | where x.id * 9223372036854775807 > 1 | empty)) as s | select { id, s: s.id }";
    for eager in [false, true] {
        assert_eq!(run(&dir, eager, q).await, Ok(vec![]), "{eager}");
    }
}
