//! Asking a model about rows, with shell commands standing in for the model.
#![cfg(unix)]
use rustle_lang::{Asked, Database, Model, Options, Program};
use std::path::{Path, PathBuf};

const SCHEMA: &str = r#"
enum Mood { happy, angry }
table reviews { key id: Id  text: Text  lines: many lines via review }
table lines { key id: Id  review: reviews  amount: Decimal }
table moods { key review: reviews  mood: Mood  score: Int?  why: Text? } from "moods.csv"
ask moods "How does the writer feel?" = reviews | select { review: id, text }
"#;
const HAPPY: &str = r#"printf %s '{"mood":"happy","score":3.0,"why":" so\n\"good\", really "}'"#;

fn folder(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rustle-ask-{name}-{}", std::process::id()));
    _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("reviews.csv"), "id,text\n1,Lovely\n2,Broken\n3,Lovely\n10,Fine\n").unwrap();
    std::fs::write(dir.join("lines.csv"), "id,review,amount\n1,1,12.50\n2,1,3.00\n3,2,7.00\n").unwrap();
    dir
}
fn model(command: &str) -> Model {
    Model { command: command.into(), at_most: None, at_once: 1 }
}
async fn ask_with(dir: &Path, schema: &str, model: Option<Model>) -> Result<Asked, String> {
    let q = Program::new(schema, "1").compile().map_err(|p| p.to_string())?;
    let db = Database::open(dir, Options::default()).unwrap();
    db.ask(&q, &q.asks[0], model.as_ref()).await.map_err(|e| e.to_string())
}
async fn ask(dir: &Path, command: &str) -> Asked {
    ask_with(dir, SCHEMA, Some(model(command))).await.unwrap()
}
async fn run(dir: &Path, schema: &str, query: &str) -> Result<String, String> {
    let q = Program::new(schema, query).compile().map_err(|p| p.to_string())?;
    let db = Database::open(dir, Options::default()).unwrap();
    let plan = db.plan(&q, &Default::default()).await.map_err(|e| e.to_string())?;
    db.json(plan).await.map_err(|e| e.to_string())
}
fn read(dir: &Path, file: &str) -> String {
    std::fs::read_to_string(dir.join(file)).unwrap()
}

#[tokio::test]
async fn answers_become_a_table() {
    let dir = folder("table");
    let e = run(&dir, SCHEMA, "moods").await.unwrap_err();
    assert!(e.contains("`rustle ask` makes it"), "{e}");

    // Counting asks nothing. Two rows look the same, so there are three questions.
    let seen = ask_with(&dir, SCHEMA, None).await.unwrap();
    assert_eq!((seen.rows, seen.answered, seen.open, seen.saved), (4, 0, 3, false));
    let question: serde_json::Value = serde_json::from_str(&seen.example.unwrap()).unwrap();
    assert_eq!(question["question"], "How does the writer feel?");
    assert_eq!(question["row"], serde_json::json!({ "text": "Lovely" }));
    assert_eq!(question["answer"]["properties"]["mood"]["enum"], serde_json::json!(["happy", "angry"]));
    assert!(!dir.join("moods.csv").exists());

    let done = ask(&dir, HAPPY).await;
    assert_eq!((done.asked, done.failed, done.answered, done.open), (3, 0, 4, 0));
    let got =
        run(&dir, SCHEMA, "moods | where mood == happy | select { review.text, score, why } | sort text | take 1");
    let want = "{\"text\":\"Broken\",\"score\":3,\"why\":\"so \\\"good\\\", really\"}\n";
    assert_eq!(got.await.unwrap(), want);

    // Nothing is asked twice, so a command that fails is never run.
    let again = ask(&dir, "false").await;
    assert_eq!((again.asked, again.answered), (0, 4));
}

#[tokio::test]
async fn only_what_changed_is_asked_again() {
    let dir = folder("changed");
    ask(&dir, HAPPY).await;
    // One is gone, one has other words, and one is new but says what another says.
    std::fs::write(dir.join("reviews.csv"), "id,text\n1,Lovely\n2,Repaired\n4,Fine\n").unwrap();
    std::fs::write(dir.join("lines.csv"), "id,review,amount\n").unwrap();
    let done = ask(&dir, r#"echo '{"mood":"angry","score":null,"why":null}'"#).await;
    assert_eq!((done.asked, done.answered), (1, 3));
    let moods = read(&dir, "moods.csv");
    assert!(moods.contains("\n2,angry,,\n") && moods.contains("\n4,happy,3,"), "{moods}");
    assert_eq!(moods.lines().count(), 4);

    // Another question needs other answers. Going back to the first one costs nothing.
    let other = SCHEMA.replace("How does", "In a word, how does");
    let few = Model { at_most: Some(1), ..model(HAPPY) };
    let done = ask_with(&dir, &other, Some(few)).await.unwrap();
    assert_eq!((done.asked, done.answered, done.open), (1, 1, 2));
    ask(&dir, "false").await;
    assert_eq!(read(&dir, "moods.csv"), moods);
}

#[tokio::test]
async fn answers_that_do_not_fit_are_refused() {
    let dir = folder("wrong");
    for (says, want) in [
        (r#"{"mood":"sad","score":1,"why":null}"#, "answered `mood` with `\"sad\"`, not a `Mood`"),
        (r#"{"mood":null,"score":1,"why":null}"#, "answered `mood` with `null`"),
        (r#"{"mood":"happy","score":1.5,"why":null}"#, "answered `score` with `1.5`, not a `Int?`"),
        (r#"{"mood":"happy","score":"1","why":null}"#, "not a `Int?`"),
        (r#"{"mood":"happy","score":1}"#, "left out `why`"),
        (r#"{"mood":"happy","score":1,"why":null,"more":1}"#, "answered `more`, which isn't a field"),
        ("[1]", "has to print a JSON object"),
        ("I think happy", "has to print JSON, not `I think happy`"),
    ] {
        let done = ask(&dir, &format!("echo '{says}'")).await;
        let m = done.failure.unwrap();
        assert!(m.contains(want), "{m}");
        assert_eq!((done.asked, done.failed, done.answered, done.saved), (3, 3, 0, false));
    }
    let done = ask(&dir, "echo no key >&2; exit 3").await;
    assert!(done.failure.unwrap().contains("the `--model` command failed: no key"));
    assert!(!dir.join("moods.csv").exists());
}

#[tokio::test]
async fn a_run_that_fails_halfway_keeps_its_answers() {
    let dir = folder("halfway");
    // One question fails both times. The others are kept, and only that one is asked next time.
    let done = ask(&dir, &format!("if grep -q Broken; then exit 1; else {HAPPY}; fi")).await;
    assert_eq!((done.asked, done.failed, done.answered, done.open), (3, 1, 3, 1));
    assert_eq!(read(&dir, "moods.csv").lines().count(), 4);

    // A line that was cut off is no answer, and doesn't spoil the one after it.
    let log = dir.join("moods.asked.jsonl");
    let text = read(&dir, "moods.asked.jsonl");
    std::fs::write(&log, &text[..text.len() - 20]).unwrap();
    let done = ask(&dir, HAPPY).await;
    assert_eq!((done.asked, done.answered), (2, 4));
    assert_eq!(ask(&dir, "false").await.asked, 0);

    // A second try can help.
    let dir = folder("retry");
    let mark = dir.join("mark");
    let once = format!("if mkdir {}; then exit 1; fi; {HAPPY}", mark.display());
    assert_eq!(ask(&dir, &once).await.failed, 0);
}

#[tokio::test]
async fn a_command_that_never_works_is_given_up() {
    let dir = folder("hopeless");
    let many: String = (0..1200).map(|i| format!("{i},text {i}\n")).collect();
    std::fs::write(dir.join("reviews.csv"), format!("id,text\n{many}")).unwrap();
    let e = ask_with(&dir, SCHEMA, Some(model("false"))).await.unwrap_err();
    assert!(e.contains("1200 questions") && e.contains("--at-most 1200"), "{e}");
    let done = ask_with(&dir, SCHEMA, Some(Model { at_most: Some(1200), ..model("false") })).await.unwrap();
    assert!((10..20).contains(&done.asked), "{}", done.asked);

    // Those that failed go to the end of the line, so they don't keep the others from being asked.
    let some = format!("if grep -qE 'text .\"'; then exit 1; else {HAPPY}; fi");
    let done = ask_with(&dir, SCHEMA, Some(Model { at_most: Some(40), ..model(&some) })).await.unwrap();
    assert!(done.answered >= 30, "{}", done.answered);
}

#[tokio::test]
async fn a_set_shown_to_the_model_has_no_order() {
    let dir = folder("sets");
    let schema = SCHEMA.replace("review: id, text", "review: id, text, paid: this.lines | select { amount }");
    ask_with(&dir, &schema, Some(model(HAPPY))).await.unwrap();
    std::fs::write(dir.join("lines.csv"), "id,review,amount\n3,2,7.00\n9,1,3.00\n8,1,12.50\n").unwrap();
    let seen = ask_with(&dir, &schema, None).await.unwrap();
    assert_eq!((seen.rows, seen.answered), (4, 4));
}

#[tokio::test]
async fn files_from_elsewhere_are_left_alone() {
    let dir = folder("theirs");
    std::fs::write(dir.join("moods.csv"), "review,mood,score,why\n1,happy,,by hand\n").unwrap();
    let e = ask_with(&dir, SCHEMA, Some(model(HAPPY))).await.unwrap_err();
    assert!(e.contains("wasn't made by `rustle ask`"), "{e}");
    assert!(read(&dir, "moods.csv").contains("by hand"));
}

#[tokio::test]
async fn no_rows_give_an_empty_table() {
    let dir = folder("empty");
    let schema = SCHEMA.replace("= reviews |", "= reviews | where text == \"?\" |");
    assert!(ask_with(&dir, &schema, Some(model("false"))).await.unwrap().saved);
    assert_eq!(run(&dir, SCHEMA, "moods | count").await.unwrap().trim(), "{\"value\":0}");
}

#[tokio::test]
async fn questions_are_checked() {
    let dir = folder("checked");
    let line = "= reviews | select { review: id, text }";
    for (from, to, want) in [
        ("ask moods", "ask feelings", "no table `feelings` to hold the answers"),
        (line, "= reviews | select { text }", "each row needs `review`, the key of `moods`"),
        (line, "= lines | select { review: id, amount }", "`review` must be"),
        (line, "= reviews | select { review: id }", "nothing to show the model"),
        (line, "= reviews | select { review: id, why: text }", "`why` is what the model should answer"),
        (line, "= reviews | count", "rows with named fields"),
        (line, "= reviews | where text == only | select { review: id, text }\nparam only: Text", "who runs it, or how"),
        ("why: Text?", "why: Instant?", "answer of type `Instant?`"),
        (line, "= reviews | select { review: id, text }\nask moods \"?\" = reviews", "already has a question"),
    ] {
        let e = ask_with(&dir, &SCHEMA.replace(from, to), None).await.unwrap_err();
        assert!(e.contains(want), "{e}");
    }
    // Questions that lead back to their own answers never settle.
    let round = SCHEMA.replace("= reviews |", "= moods | select { id: review, text: why ?? \"\" } |");
    let e = ask_with(&dir, &round, None).await.unwrap_err();
    assert!(e.contains("depends on `moods` itself"), "{e}");
}

#[tokio::test]
async fn answers_are_as_hidden_as_their_rows() {
    let dir = folder("rules");
    let rule = "asking user { word: Text }\nreviews visible where text == user.word\n";
    // Everything is asked about, whoever runs it.
    let schema = format!("{SCHEMA}{rule}");
    let done = ask_with(&dir, &schema, Some(model(HAPPY))).await.unwrap();
    assert_eq!(done.answered, 4);
    let q = Program::new(&schema, "moods | count").compile().unwrap();
    let mut db = Database::open(&dir, Options::default()).unwrap();
    db.asking = [("user.word".to_string(), "Fine".to_string())].into();
    let plan = db.plan(&q, &Default::default()).await.unwrap();
    assert_eq!(db.json(plan).await.unwrap().trim(), "{\"value\":1}");

    // A key that is no reference would tell everyone.
    let loose = schema.replace("key review: reviews", "key review: loose reviews");
    let e = ask_with(&dir, &loose, None).await.unwrap_err();
    assert!(e.contains("a rule hides rows of `lines`") || e.contains("a rule hides rows of `reviews`"), "{e}");
}

#[test]
fn a_query_from_an_assistant_cannot_ask() {
    let ask = "ask moods \"?\" = reviews | select { review: id, text }\nmoods";
    let schema = SCHEMA.split("ask ").next().unwrap();
    let e = Program::new(schema, ask).compile_guarded().map(|_| ()).unwrap_err().to_string();
    assert!(e.contains("can't have a model asked"), "{e}");
}

#[tokio::test]
async fn small_decimals_are_answers_too() {
    let dir = folder("small");
    let schema = "table reviews { key id: Id  text: Text }\n\
        table scores { key review: reviews  n: Decimal } from \"scores.csv\"\n\
        ask scores \"How good?\" = reviews | select { review: id, text }\n";
    for (says, want) in [("0.0000001", "0.0000001"), ("-2.5e-7", "-0.00000025"), ("1.5e3", "1500")] {
        std::fs::remove_file(dir.join("scores.asked.jsonl")).ok();
        std::fs::remove_file(dir.join("scores.csv")).ok();
        let done = ask_with(&dir, schema, Some(model(&format!("echo '{{\"n\":{says}}}'")))).await.unwrap();
        assert!(done.failure.is_none(), "{:?}", done.failure);
        let got = run(&dir, schema, "scores | group n | select { n }").await.unwrap();
        assert!(got.trim_end().starts_with(&format!("{{\"n\":{want}")), "{got}");
    }
}
