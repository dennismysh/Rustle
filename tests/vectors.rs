//! Search by meaning.
use rustle_lang::{Database, Options, Program};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

const SCHEMA: &str = r#"
table docs { key id: Id  title: Text  kind: Text  embedding: Vector  other: Vector? }
"#;
const DOCS: &str = r#"id,title,kind,embedding,other
1,How to return a mug,help,"[1, 0, 0]","[0, 1, 0]"
2,Coffee beans and mugs,shop,"[0.6, 0.8, 0]",
3,Return policy: every mug,help,"[0, 1, 0]","[0, 2, 0]"
4,Opening hours,shop,"[-1, 0, 0]","[1, 1, 0]"
"#;

fn folder(name: &str, docs: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rustle-vectors-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("docs.csv"), docs).unwrap();
    dir
}

async fn run_with(dir: &Path, query: &str, given: &[(&str, &str)], embed: Option<&str>) -> Result<String, String> {
    let q = Program::new(SCHEMA, query).compile().map_err(|p| p.to_string())?;
    let mut db = Database::open(dir, Options::default()).unwrap();
    db.embed = embed.map(String::from);
    let given: HashMap<_, _> = given.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect();
    let plan = db.plan(&q, &given).await.map_err(|e| e.to_string())?;
    db.json(plan).await.map_err(|e| e.to_string())
}

const Q: &str = "param q: Vector\n";

#[tokio::test]
async fn the_nearest_come_first() {
    let dir = folder("near", DOCS);
    let here = [("q", "[2, 0, 0]")];
    for (query, want) in [
        (
            "docs | select { id, far: near(embedding, q) } | sort far | take 3",
            "{\"id\":1,\"far\":0.0000000}\n{\"id\":2,\"far\":0.4000000}\n{\"id\":3,\"far\":1.0000000}\n",
        ),
        (
            "docs | where kind == \"shop\" | sort near(embedding, q) | first",
            "{\"value\":{\"id\":2,\"title\":\"Coffee beans and mugs\",\"kind\":\"shop\",\"embedding\":[0.6,0.8,0.0],\"other\":null}}\n",
        ),
        // Rows without a vector are left out first.
        ("docs | flatten other as o | sort near(o, q) | select { id }", "{\"id\":4}\n{\"id\":1}\n{\"id\":3}\n"),
        // Words count too.
        (
            "docs | sort near(embedding, q) - mentions(title, \"return MUG policy\") * 0.4 | select { id }",
            "{\"id\":1}\n{\"id\":3}\n{\"id\":2}\n{\"id\":4}\n",
        ),
        // The best of each kind.
        (
            "(docs | group kind) as k | select { kind, best: k.rows | sort near(embedding, q) | take 1 | select { id } } | sort kind",
            "{\"kind\":\"help\",\"best\":[{\"id\":1}]}\n{\"kind\":\"shop\",\"best\":[{\"id\":2}]}\n",
        ),
        // What is most like each one.
        (
            "docs as a | select { id, like: db.docs | where id != a.id | sort near(embedding, a.embedding) | first } | select { id, like: like?.id } | sort id",
            "{\"id\":1,\"like\":2}\n{\"id\":2,\"like\":3}\n{\"id\":3,\"like\":2}\n{\"id\":4,\"like\":3}\n",
        ),
        ("docs | select { embedding } | count", ""),
        ("docs | select { embedding } | distinct | count", "{\"value\":4}\n"),
    ] {
        let got = run_with(&dir, &format!("{Q}{query}"), &here, None).await;
        if want.is_empty() {
            assert!(got.unwrap_err().contains("key was lost"), "{query}");
        } else {
            assert_eq!(got.unwrap_or_else(|e| panic!("{query}\n{e}")), want, "{query}");
        }
    }
}

#[tokio::test]
async fn mistakes_say_what_to_do() {
    let dir = folder("mistakes", DOCS);
    let here = [("q", "[2, 0, 0]")];
    for (query, want) in [
        ("docs | sort embedding", "`near(a, b)`"),
        ("docs | where embedding == q", "`near(a, b)`"),
        ("docs | group embedding as e", "`near(a, b)`"),
        ("docs | sort near(other, q)", "`flatten embedding as e"),
        ("docs | sort near(title, q)", "no function `near`"),
        ("docs | sum(embedding)", "needs a number"),
    ] {
        let e = run_with(&dir, &format!("{Q}{query}"), &here, None).await.expect_err(query);
        assert!(e.contains(want), "{query}\n{e}");
    }
    let near = format!("{Q}docs | sort near(embedding, q)");
    for (q, want) in [("[1, 2]", "vectors of 3 and 2 numbers"), ("mugs", "`--embed`"), ("[1, x]", "a list of numbers")]
    {
        let e = run_with(&dir, &near, &[("q", q)], None).await.expect_err(q);
        assert!(e.contains(want), "{q}\n{e}");
    }
    for bad in ["[]", "hello", "[1, null]", "[1e99]"] {
        let dir = folder("bad", &format!("id,title,kind,embedding,other\n1,a,b,\"{bad}\",\n"));
        let e = run_with(&dir, "docs | count", &[], None).await.expect_err(bad);
        assert!(e.contains("`docs.embedding`: 1 row has a value that isn't a list of numbers"), "{e}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_command_can_turn_text_into_a_vector() {
    let dir = folder("embed", DOCS);
    let near = format!("{Q}docs | sort near(embedding, q) | take 1 | select {{ id }}");
    // A model that knows two words.
    let model = "read q; case \"$q\" in *closed*) echo '[-1, 0, 0]';; *) echo '[0, 1, 0]';; esac";
    for (q, id) in [("are you closed; $(exit 1)", 4), ("mugs", 3), ("[1, 0, 0]", 1)] {
        let got = run_with(&dir, &near, &[("q", q)], Some(model)).await.unwrap();
        assert_eq!(got, format!("{{\"id\":{id}}}\n"), "{q}");
    }
    let long = "x".repeat(1 << 20);
    for (command, want) in [("echo no key >&2; exit 3", "failed: no key"), ("echo hi", "not `hi`"), ("true", "not ``")]
    {
        let e = run_with(&dir, &near, &[("q", &long)], Some(command)).await.unwrap_err();
        assert!(e.contains(want), "{command}\n{e}");
    }
}

#[tokio::test]
async fn plans_leave_out_the_numbers_and_drafts_find_vectors() {
    let list = |x: usize| format!("[{}]", (0..20).map(|i| (i * x).to_string()).collect::<Vec<_>>().join(", "));
    let rows: String = (1..4).map(|i| format!("{i},a,b,\"{}\",\n", list(i))).collect();
    let dir = folder("plan", &format!("id,title,kind,embedding,other\n{rows}"));
    let db = Database::open(&dir, Options::default()).unwrap();
    let q = Program::new(SCHEMA, "param q: Vector\ndocs | sort near(embedding, q)").compile().unwrap();
    let plan = db.plan(&q, &[("q".to_string(), list(1))].into()).await.unwrap();
    let text = db.explain(plan).await.unwrap();
    assert!(text.contains("[20 numbers]") && !text.contains("16, 17") && !text.contains("16.0, 17.0"), "{text}");
    let d = db.draft().await.unwrap();
    assert!(d.contains("embedding: Vector\n"), "{d}");
}

/// What the guide and the README show.
#[tokio::test]
async fn the_examples_run() {
    let dir = folder("examples", DOCS);
    for text in [rustle_lang::GUIDE, include_str!("../README.md")] {
        let block = text.split("```\n").find(|b| b.contains("param question: Vector")).unwrap();
        let query = &block[block.find("param").unwrap()..];
        let got = run_with(&dir, query, &[("question", "[1, 1, 0]")], None).await;
        assert!(got.unwrap_or_else(|e| panic!("{query}\n{e}")).starts_with("{\"id\":2"), "{query}");
    }
}
