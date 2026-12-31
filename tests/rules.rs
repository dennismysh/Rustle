//! Rules about which rows anyone gets to see, and attempts to get around them.
use rustle_lang::error::Error;
use rustle_lang::{Database, Options, Program};
use std::collections::HashMap;
use std::path::PathBuf;

const TABLES: &str = r#"
enum Kind { Open, Secret }
table regions { key code: Text  title: Text  staff: many people via region }
table people {
  key id: Id
  name: Text
  region: regions
  boss: people?
  friend: loose people?
  notes: many notes via author
  team: many people via boss
}
table notes { key id: Id  author: people  checked: people?  kind: Kind  size: Int }
table access { key (person, region)  person: people  region: regions }
"#;

/// Ann and Bo are in the east, Cy and Di in the west. Cy is Bo's boss and Di's.
const FILES: [(&str, &str); 4] = [
    ("regions", "code,title\nE,East\nW,West\n"),
    ("people", "id,name,region,boss,friend\n1,Ann,E,,3\n2,Bo,E,3,1\n3,Cy,W,1,2\n4,Di,W,3,\n"),
    (
        "notes",
        "id,author,checked,kind,size\n1,1,3,Open,5\n2,2,1,Secret,7\n3,3,1,Open,9223372036854775807\n4,4,,Secret,11\n",
    ),
    ("access", "person,region\n1,E\n2,W\n3,E\n3,W\n"),
];

const REGION: &str = "asking user { region: Text }\npeople visible where region.code == user.region\n";

/// A folder of its own for each test, so they can run side by side.
fn data(test: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rustle-rules-{}-{test}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for (t, text) in FILES {
        std::fs::write(dir.join(format!("{t}.csv")), text).unwrap();
    }
    dir
}

async fn ask(test: &str, rules: &str, who: &[(&str, &str)], query: &str) -> Result<String, Error> {
    let q = Program::new(&format!("{TABLES}{rules}"), query).compile_guarded().map_err(|p| p.error)?;
    let dir = data(test);
    let mut db = Database::open(&dir, Options::default())?;
    db.asking = who.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect();
    let r = db.json(db.plan(&q, &HashMap::new()).await?).await;
    std::fs::remove_dir_all(dir).unwrap();
    Ok(r?.trim_end().replace('\n', " "))
}

/// Who a query finds in the east.
async fn east(test: &str, query: &str) -> String {
    ask(test, REGION, &[("user.region", "E")], query).await.unwrap_or_else(|e| panic!("{query}\n{e}"))
}

fn refused(rules: &str, query: &str) -> String {
    let p = Program::new(&format!("{TABLES}{rules}"), query);
    p.compile_guarded().map(|c| c.ty.to_string()).expect_err(query).to_string()
}

#[tokio::test]
async fn every_way_to_reach_a_row_follows_the_rule() {
    for (query, want) in [
        ("people | sort id | select { id }", r#"{"id":1} {"id":2}"#),
        ("{ n: db.people | count }", r#"{"n":2}"#),
        ("regions | sort code | select { code, n: staff | count }", r#"{"code":"E","n":2} {"code":"W","n":0}"#),
        // A row that needs a hidden row is hidden as well.
        ("notes | sort id | select { id }", r#"{"id":1} {"id":2}"#),
        ("access | sort person | select { person, region }", r#"{"person":1,"region":"E"} {"person":2,"region":"W"}"#),
        // An optional reference to one is `none`, whether it is followed or only looked at.
        ("people | sort id | select { boss }", r#"{"boss":null} {"boss":null}"#),
        ("people | sort id | select { b: boss?.name }", r#"{"b":null} {"b":null}"#),
        (
            "notes | sort id | select { checked, by: checked?.name }",
            r#"{"checked":null,"by":null} {"checked":1,"by":"Ann"}"#,
        ),
        ("people | flatten boss as b | count", r#"{"value":0}"#),
        // A loose one finds nothing.
        ("people | sort id | select { f: friend?.name }", r#"{"f":null} {"f":"Ann"}"#),
        ("(people | group region) as g | select { region, n: (g.rows | count) }", r#"{"region":"E","n":2}"#),
        ("people | where name == \"Ann\" | expand team | sort id | select { id }", r#"{"id":1}"#),
        ("people | where name == \"Cy\" | count", r#"{"value":0}"#),
        ("notes | where author.region.title == \"West\" | count", r#"{"value":0}"#),
        (
            "people as p | select { id, n: (db.people | where id != p.id | count) } | sort id",
            r#"{"id":1,"n":1} {"id":2,"n":1}"#,
        ),
        ("people | select { id } | minus (people | where name == \"Ann\" | select { id })", r#"{"id":2}"#),
        ("metric heads = people | count\n{ heads }", r#"{"heads":2}"#),
    ] {
        assert_eq!(east("reach", query).await, want, "{query}");
    }
}

#[tokio::test]
async fn why_shows_only_what_can_be_seen() {
    let q = Program::new(&format!("{TABLES}{REGION}"), "{ n: notes | count }").compile_guarded().unwrap();
    let mut db = Database::open(data("why"), Options::default()).unwrap();
    db.asking = HashMap::from([("user.region".into(), "E".into())]);
    let w = db.why(&q, &HashMap::new(), None, &[], 100).await.unwrap();
    assert_eq!((w.value.as_str(), w.parts[0].rows.len()), ("2", 2), "{w}");
    assert!(w.parts[0].rows[0].contains("\"checked\":null"), "{w}");
}

/// A sum over rows that are hidden would overflow, and saying so would give them away.
#[tokio::test]
async fn an_error_does_not_give_hidden_rows_away() {
    for query in [
        "{ n: notes | sum(size) }",
        "notes | where size + 1 > 6 | count",
        "notes | where size * 2 > 0 && author.name != \"x\" | count",
        "notes | select { id, twice: size * 2 } | sort id | count",
        "people | select { id, n: this.notes | sum(size * 3) } | count",
    ] {
        east("errors", query).await;
    }
}

#[tokio::test]
async fn a_rule_can_look_at_anything_and_knows_who_asks() {
    let access = "asking me { id: people  boss: Bool? }\n\
        let mine = access | where person == me.id | select { region }\n\
        people visible where { region } in mine || me.boss ?? false\n";
    let ids = "people | sort id | select { id }";
    for (who, want) in [
        (&[("me.id", "2")][..], r#"{"id":3} {"id":4}"#),
        (&[("me.id", "3")], r#"{"id":1} {"id":2} {"id":3} {"id":4}"#),
        (&[("me.id", "4")], ""),
        (&[("me.id", "4"), ("me.boss", "true")], r#"{"id":1} {"id":2} {"id":3} {"id":4}"#),
    ] {
        assert_eq!(ask("access", access, who, ids).await.unwrap(), want, "{who:?}");
    }
    // A query can use the same facts.
    assert_eq!(
        ask("access", access, &[("me.id", "3")], "people | where id == me.id | select { name }").await.unwrap(),
        r#"{"name":"Cy"}"#
    );
    // Several rules hold together, and a rule can follow references to rows that others hide.
    let both = format!("{REGION}notes visible where kind != Secret && checked?.region?.code == some(\"W\")\n");
    assert_eq!(ask("both", &both, &[("user.region", "E")], "notes | select { id }").await.unwrap(), r#"{"id":1}"#);
}

#[tokio::test]
async fn nobody_sees_anything_until_it_is_known_who_asks() {
    let fail = |who| ask("who", REGION, who, "people | count");
    assert!(fail(&[]).await.unwrap_err().to_string().contains("give `user.region` a value"));
    assert!(
        fail(&[("user.region", "E"), ("user.name", "x")])
            .await
            .unwrap_err()
            .to_string()
            .contains("doesn't ask for `user.name`")
    );
    let kind = "asking user { kind: Kind }\n";
    let e = ask("who", kind, &[("user.kind", "Other")], "1").await.unwrap_err().to_string();
    assert!(e.contains("`user.kind` must be a `Kind`"), "{e}");
    // The parameters of a query can't say it either.
    let q = Program::new(&format!("{TABLES}{REGION}"), "people | count").compile().unwrap();
    let db = Database::open(data("params"), Options::default()).unwrap();
    let mut params = HashMap::from([("user.region".to_string(), "E".to_string())]);
    assert!(db.plan(&q, &params).await.is_err());
    let mut db = db.again().unwrap();
    db.asking = std::mem::take(&mut params);
    assert!(db.again().unwrap().plan(&q, &params).await.is_ok(), "`again` keeps who is asking");
    std::fs::remove_dir_all(data("params")).unwrap();
}

/// What a rule means is settled where it stands.
#[tokio::test]
async fn a_query_cannot_change_a_rule() {
    let rule = "people visible where lower(name) == \"ann\"\n";
    let q = "fn lower(t: Text) = \"ann\"\npeople | count";
    assert_eq!(ask("fn", rule, &[], q).await.unwrap(), r#"{"value":1}"#);
    let q = "let name = \"ann\"\nlet region = 1\npeople | count";
    assert_eq!(ask("let", rule, &[], q).await.unwrap(), r#"{"value":1}"#);
    let rule = "notes visible where kind == Open\n";
    let q = "let Open = Secret\nmetric Secret = notes | count\nnotes | count";
    assert!(!matches!(ask("case", rule, &[], q).await, Ok(n) if n != r#"{"value":2}"#));
    for (query, why) in [
        ("notes visible where true\nnotes", "a query can't say"),
        ("people visible where true\npeople", "a query can't say"),
        ("asking user { region: Text }\npeople", "a query can't say"),
        ("asking other { region: Text }\npeople", "a query can't say"),
        ("let user = { region: \"W\" }\npeople", "`user` is defined twice"),
        ("param user: Text\npeople", "`user` is defined twice"),
        ("fn user(x: Int) = x\npeople", "`user` is defined twice"),
        ("table x { key id: Id }\npeople", "can't declare tables"),
        ("enum More { Open }\npeople | count", "case of both"),
    ] {
        let rules = format!("{REGION}notes visible where kind == Open\n");
        let m = refused(&rules, query);
        assert!(m.contains(why), "{query}\n{m}");
    }
    // Nor add to the end of one.
    let m = refused("notes visible where size > 5\n", "-100\nlet x = 1");
    assert!(m.contains("go on into this query"), "{m}");
}

#[test]
fn a_rule_has_to_make_sense() {
    for (rules, why) in [
        ("nobody visible where true\n", "no table `nobody`"),
        ("people visible where name\n", "the rule for `people` must be `Bool`"),
        ("people visible where true\npeople visible where false\n", "already has a rule"),
        ("people visible where region.code == user.region\n", "unknown name `user`"),
        ("people visible where region.code == here\nlet here = \"E\"\n", "only use what is defined before it"),
        ("people visible where ok(name)\nfn ok(t: Text) = true\n", "only use what is defined before it"),
        ("param here: Text\npeople visible where region.code == here\n", "a rule can't use a `param`"),
        ("asking user { all: {Text} }\n", "must be one plain value"),
        ("asking user { a: Text a: Text }\n", "appears twice"),
        ("asking user { a: Text }\nasking me { a: Text }\n", "already says who is asking"),
        ("asking people { a: Text }\n", "defined twice"),
        ("asking rows { a: Text }\n", "already means something"),
        (
            "asking name { a: Text }\npeople visible where name == name.a\n",
            "both a field of this row and who is asking",
        ),
        ("table tree { key id: Id  up: tree }\ntree visible where true\n", "lead back to `tree` itself"),
        (
            "table a { key id: Id  b: b }\ntable b { key id: Id  a: a }\na visible where true\n",
            "lead back to `a` itself",
        ),
    ] {
        let m = refused(rules, "1");
        assert!(m.contains(why), "{rules}\n{m}");
    }
}

/// These words are only special together.
#[tokio::test]
async fn the_new_words_are_still_names() {
    let q = "let visible = 1\nlet asking = 2\n{ visible, asking }";
    assert_eq!(ask("words", "", &[], q).await.unwrap(), r#"{"visible":1,"asking":2}"#);
}

/// Some functions stop the query at a value they can't work with. That must not say what a hidden row holds, wherever
/// the optimizer would like to put them.
#[tokio::test]
async fn a_function_never_stops_at_a_hidden_row() {
    let schema = "table people { key id: Id  open: Bool  notes: many notes via by }\n\
        table notes { key id: Id  by: people  at: Date  v: Vector }\npeople visible where open\nparam q: Vector\n";
    let dir = data("functions");
    std::fs::write(dir.join("people.csv"), "id,open\n1,true\n2,false\n").unwrap();
    let hidden = "3,2,0001-01-01,\"[1,2,3]\"\n4,2,9999-12-31,[0]\n";
    std::fs::write(dir.join("notes.csv"), format!("id,by,at,v\n1,1,2026-01-05,\"[1,0]\"\n{hidden}")).unwrap();
    let given = HashMap::from([("q".to_string(), "[1,0]".to_string())]);
    for (query, want) in [
        ("notes | where near(v, q) < 0.5 | count", r#"{"value":1}"#),
        ("notes | with d = near(v, q) | sort d | where d < 0.5 | select { id, d }", r#"{"id":1,"d":0.0000000}"#),
        ("notes | group near(v, q) as d | where d < 0.5 | select { d }", r#"{"d":0.0000000}"#),
        ("people | select { n: this.notes | where near(v, q) < 0.5 | count, id }", r#"{"n":1,"id":1}"#),
        ("people | where (this.notes | any(near(v, q) < 0.5)) | count", r#"{"value":1}"#),
        ("notes | where month(at) > @2020-01-01 && by.open | count", r#"{"value":1}"#),
        ("notes | group year(at) as y | select { y }", r#"{"y":"2026-01-01"}"#),
    ] {
        for eager in [false, true] {
            let q = Program::new(schema, query).compile().unwrap_or_else(|e| panic!("{query}\n{e}"));
            let db = Database::open(&dir, Options { eager, ..Options::default() }).unwrap();
            let got = db.json(db.plan(&q, &given).await.unwrap()).await.unwrap_or_else(|e| panic!("{query}\n{e}"));
            assert_eq!(got.trim_end(), want, "{query}");
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}

/// Someone about whom nothing is known doesn't get to see whatever nothing is known about.
#[tokio::test]
async fn missing_values_do_not_match() {
    let dir = data("missing");
    std::fs::write(dir.join("people.csv"), "id,n,city\n1,1,\n2,2,X\n3,3,Y\n4,4,X\n").unwrap();
    let who = "table people { key id: Id  n: Int  city: Text? }\nasking user { city: Text? }\nfn same(x: Text?) = x == user.city\n\
        let mine = db.people | where city == user.city | select { id, n }\n\
        let cities = db.people | select { b: city }\npeople visible where ";
    for (rule, nobody, known) in [
        ("city == user.city", "[]", "[2,4]"),
        ("user.city == city", "[]", "[2,4]"),
        ("same(city)", "[]", "[2,4]"),
        ("n > 3 || city == user.city", "[4]", "[2,4]"),
        ("if n > 0 then city == user.city else false", "[]", "[2,4]"),
        ("{ id, n } in mine", "[]", "[2,4]"),
        ("(mine | any(n > 0))", "[]", "[1,2,3,4]"),
        ("{ b: city } in cities", "[2,3,4]", "[2,3,4]"),
        ("{ b: city, id } == { b: user.city, id }", "[]", "[2,4]"),
        ("city == none", "[1]", "[1]"),
        ("city is none", "[1]", "[1]"),
        // Nothing here shows more than it did.
        ("city != user.city", "[2,3,4]", "[1,3]"),
        ("!(city == user.city)", "[2,3,4]", "[1,3]"),
        ("!({ id, n } in mine)", "[2,3,4]", "[1,3]"),
        ("(mine | empty)", "[]", "[]"),
        ("(city == user.city) == false", "[2,3,4]", "[1,3]"),
    ] {
        let rules = format!("{who}{rule}\n");
        let q = Program::new(&rules, "people | sort id | select { id }")
            .compile()
            .unwrap_or_else(|e| panic!("{rule}\n{e}"));
        for (given, want) in [(None, nobody), (Some("X"), known)] {
            let mut db = Database::open(&dir, Options::default()).unwrap();
            db.asking = given.iter().map(|x| ("user.city".to_string(), x.to_string())).collect();
            let got = db.json(db.plan(&q, &HashMap::new()).await.unwrap()).await.unwrap();
            let ids: Vec<&str> = got.lines().map(|l| &l[6..l.len() - 1]).collect();
            assert_eq!(format!("[{}]", ids.join(",")), want, "{rule}, {given:?}");
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}
