//! Tests that stand beside a query, and `rustle test`.
use rustle_lang::{Options, Program};

const SCHEMA: &str = r#"
enum Mood { Good, Bad }
asking user { team: Text }
table teams { key id: Id  name: Text  notes: many notes via team }
table notes {
  key id: Int  team: teams  text: Text  extra: Text?  mood: Mood?  at: Instant
  data: Json  more: Json?  place: Vector  cost: Decimal
}
table logs { key row: Auto  line: Text }
notes visible where team.name == user.team
metric spent = notes | sum(cost)
given teams = [{ id: "a", name: "A" }, { id: "b", name: "B" }]
given user.team = "A"
"#;

/// What is wrong with each test: nothing, a difference or an error.
async fn run(program: &str) -> Result<Vec<Option<String>>, String> {
    let q = Program::new(SCHEMA, program).compile().map_err(|p| p.to_string())?;
    let mut out = vec![];
    for t in &q.tests {
        out.push(t.run(&q, Options::default()).await.unwrap_or_else(|e| Some(e.to_string())));
    }
    Ok(out)
}

async fn passes(program: &str) {
    let got = run(program).await.unwrap();
    assert!(!got.is_empty() && got.iter().all(|g| g.is_none()), "{program}\n{got:?}");
}

#[tokio::test]
async fn every_kind_of_value() {
    passes(
        r#"notes | select { id, team, text, extra, mood, at, data, more, place, cost }
        test "all" {
          given notes = [
            { id: 1, team: "a", text: "", extra: "", mood: Bad, at: @2026-01-01T10:00:00.250Z, cost: -1.50,
              data: { b: [1, 2.50, none, true], "odd name": "x" }, more: 3, place: [1, -0.5] },
            { id: 2, team: "a", text: "x", at: @2026-01-01T10:00Z, cost: 12345678901234567890.123, data: none, place: [0.1] },
          ]
          expect [
            { id: 2, team: "a", text: "x", extra: none, mood: none, at: @2026-01-01T10:00:00Z, data: none, more: none,
              place: [0.10], cost: 12345678901234567890.123 },
            { id: 1, team: "a", text: "", extra: "", mood: Bad, at: @2026-01-01T10:00:00.25Z, cost: -1.5,
              data: { "odd name": "x", b: [1.0, 2.5, none, true] }, more: 3.0, place: [1, -0.5] },
          ]
        }"#,
    )
    .await;
}

#[tokio::test]
async fn results_that_are_not_rows() {
    passes("notes | count test \"none\" { expect 0 }").await;
    passes("teams | sort name desc | first test \"last\" { expect { id: \"b\", name: \"B\" } }").await;
    passes("teams | sort name | first test \"none\" { given teams = [] expect none }").await;
    passes("teams | sort name desc | select { name } test \"in order\" { expect [{ name: \"B\" }, { name: \"A\" }] }")
        .await;
    passes("logs | sort row | select { row, line } test \"numbered\" { given logs = [{ line: \"x\" }] expect [{ row: 1, line: \"x\" }] }").await;
}

#[tokio::test]
async fn who_is_asking_and_parameters() {
    let notes = r#"given notes = [
        { id: 1, team: "a", cost: 2 }, { id: 2, team: "b", cost: 3 }, { id: 3, team: "b", cost: 0.5 } ]"#;
    // A test's own values come before those for all.
    passes(&format!(
        r#"param least: Decimal = 1
        {{ all: spent, big: notes | where cost >= least | count }}
        {notes}
        test "A" {{ expect {{ all: 2, big: 1 }} }}
        test "B" {{ given user.team = "B" expect {{ all: 3.5, big: 1 }} }}
        test "B, all" {{ given least = 0 given user.team = "B" expect {{ all: 3.5, big: 2 }} }}"#
    ))
    .await;
}

#[tokio::test]
async fn what_is_different() {
    let q = "teams | select { name }";
    let sorted = "teams | sort name | select { name }";
    for (program, want) in [
        (
            format!("{q} test \"t\" {{ expect [{{ name: \"A\" }}, {{ name: \"C\" }}] }}"),
            "expected, but not in the result\n  { name: \"C\" }\nin the result, but not expected\n  { name: \"B\" }\n",
        ),
        (
            format!("{q} test \"t\" {{ expect [{{ name: \"A\" }}, {{ name: \"B\" }}, {{ name: \"B\" }}] }}"),
            "expected, but not in the result\n  { name: \"B\" }\n",
        ),
        (
            format!("{sorted} test \"t\" {{ expect [{{ name: \"B\" }}, {{ name: \"A\" }}] }}"),
            "the rows are right, but they should come in this order\n  { name: \"B\" }\n  { name: \"A\" }\nand come in this one\n  \
             { name: \"A\" }\n  { name: \"B\" }\n",
        ),
        ("teams | count test \"t\" { expect 3 }".into(), "expected\n  3\nbut got\n  2\n"),
    ] {
        assert_eq!(run(&program).await.unwrap()[0].as_deref(), Some(want), "{program}");
    }
}

#[tokio::test]
async fn what_the_rows_lack() {
    for (rows, want) in [
        ("{ id: 1, team: \"a\" }", "the query uses `notes.cost`, so every row given has to have it"),
        ("{ id: 1, team: \"z\", cost: 1 }", "refers to z, which isn't in `teams`; give that row too"),
        ("{ id: 1, team: \"a\", cost: 1 }, { id: 1, team: \"a\", cost: 1 }", "more than one row has the key 1"),
    ] {
        let program = format!("notes | sum(cost) test \"t\" {{ given notes = [{rows}] expect 0 }}");
        let got = run(&program).await.unwrap()[0].clone().unwrap();
        assert!(got.contains(want), "{rows}: {got}");
    }
}

#[tokio::test]
async fn tests_that_do_not_fit() {
    for (test, want) in [
        ("test \"t\" { expect 3 }", "write its rows in `[ … ]`"),
        ("test \"t\" { expect [{ nam: \"A\" }] }", "has no field `nam`; it has `name`, `mood`"),
        ("test \"t\" { expect [{ name: \"A\" }] }", "also has `mood`"),
        ("test \"t\" { expect [{ name: \"A\", mood: Fine }] }", "its cases are `Good`, `Bad`"),
        ("test \"t\" { given nots = [] expect [] }", "no table and no parameter `nots`"),
        ("test \"t\" { given teams = [{ name: \"x\" }] expect [] }", "needs its key, `id`"),
        ("test \"t\" { given teams = [{ id: 1, notes: [] }] expect [] }", "follows from the rows of `notes`"),
        ("test \"t\" { given teams = [{ id: 1 }, { id: \"a\" }] expect [] }", "are numbers in one place"),
        ("test \"t\" { given logs = [{ row: 1 }] expect [] }", "numbers the rows by itself"),
        ("test \"t\" { given teams = [] given teams = [] expect [] }", "`teams` is given twice"),
        ("test \"t\" { }", "expects nothing"),
        ("test \"t\" { expect [] } test \"t\" { expect [] }", "two tests called \"t\""),
    ] {
        let program = format!("teams | select {{ name, mood: this.notes | flatten mood as m | min(m) }} {test}");
        let e = run(&program).await.unwrap_err();
        assert!(e.contains(want), "{test}: {e}");
    }
    let e = run("param p: Int\np test \"t\" { expect 1 }").await.unwrap_err();
    assert!(e.contains("add `given p = …`"), "{e}");
}

#[test]
fn the_command() {
    let dir = std::env::temp_dir().join(format!("rustle-beside-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for (f, t) in [
        ("schema.rustle", SCHEMA),
        ("good.rustle", "teams | count test \"two teams\" { expect 2 }"),
        ("bad.rustle", "teams | count test \"no teams\" { given teams = [] expect 0 } test \"three\" { expect 3 }"),
        ("plain.rustle", "teams"),
    ] {
        std::fs::write(dir.join(f), t).unwrap();
    }
    let run = |args: &str| {
        let mut c = std::process::Command::new(env!("CARGO_BIN_EXE_rustle"));
        let out = c.current_dir(&dir).args(args.split(' ')).args(["--schema", "schema.rustle"]).output().unwrap();
        (out.status.success(), String::from_utf8([out.stdout, out.stderr].concat()).unwrap())
    };
    let good = "good.rustle\n  passed  two teams\n";
    assert_eq!(run("test good.rustle plain.rustle schema.rustle"), (true, format!("{good}1 test passed\n")));
    let bad = "bad.rustle\n  passed  no teams\n  FAILED  three\n    expected\n      3\n    but got\n      2\n";
    assert_eq!(run("test good.rustle bad.rustle"), (false, format!("{good}{bad}1 of 3 tests failed\n")));
    let (ok, out) = run("test plain.rustle");
    assert!(!ok && out.contains("there are no tests here"), "{out}");
}
