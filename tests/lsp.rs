//! `rustle lsp` as an editor sees it: which schema a file goes with, and how it counts places.
use serde_json::{Value, json};
use std::fs;
use std::io::{Cursor, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

const TABLE: &str = "table notes { key id: Id  text: Text }";

#[derive(Clone, Default)]
struct Out(Arc<Mutex<Vec<u8>>>);

impl Write for Out {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Sends all messages at once, and returns what came back.
fn talk(messages: &[Value]) -> (Vec<Value>, bool) {
    let framed = messages.iter().map(|m| m.to_string()).map(|m| format!("Content-Length: {}\r\n\r\n{m}", m.len()));
    let out = Out::default();
    let well = rustle_lang::lsp::serve(Cursor::new(framed.collect::<String>()), out.clone(), None);
    let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    let parts = text.split("Content-Length: ").skip(1);
    (parts.map(|p| serde_json::from_str(p.split_once("\r\n\r\n").unwrap().1).unwrap()).collect(), well)
}

fn ask(id: u32, method: &str, params: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params })
}

fn folder(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rustle-lsp-{}-{name}", std::process::id()));
    _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(dir.join("a b")).unwrap();
    dir
}

/// What is offered for `notes | where …` in `a b/q.rustle`, with these files around it.
fn offered(name: &str, files: &[(&str, &str)], options: Value) -> Vec<String> {
    let dir = folder(name);
    for (f, text) in files {
        fs::write(dir.join(f), text).unwrap();
    }
    let root = format!("file://{}", dir.display());
    let uri = format!("{root}/a%20b/q.rustle");
    let (said, _) = talk(&[
        ask(
            1,
            "initialize",
            json!({ "workspaceFolders": [{ "uri": root, "name": "x" }], "initializationOptions": options }),
        ),
        json!({ "method": "textDocument/didOpen", "params": { "textDocument": { "uri": uri, "text": "notes | where " } } }),
        ask(
            2,
            "textDocument/completion",
            json!({ "textDocument": { "uri": uri }, "position": { "line": 0, "character": 14 } }),
        ),
    ]);
    fs::remove_dir_all(&dir).unwrap();
    let r = said.iter().find(|m| m["id"] == 2).unwrap();
    r["result"]["items"].as_array().unwrap().iter().map(|i| i["label"].as_str().unwrap().to_string()).collect()
}

#[test]
fn finds_the_schema() {
    let has = |name, files: &[(&str, &str)], options| offered(name, files, options).contains(&"text".to_string());
    let other = TABLE.replace("text", "other");
    let none = json!({});
    assert!(has("beside", &[("a b/schema.rustle", TABLE), ("schema.rustle", &other)], none.clone()));
    assert!(has("above", &[("schema.rustle", TABLE), ("a b/p.rustle", "notes | count")], none.clone()));
    assert!(has("only", &[("a b/notes.rustle", TABLE), ("a b/p.rustle", "notes | count")], none.clone()));
    assert!(!has("two", &[("a b/notes.rustle", TABLE), ("a b/more.rustle", &other)], none.clone()));
    assert!(!has("none", &[], none));
    let named = json!({ "schema": "x.rustle" });
    assert!(has("named", &[("x.rustle", TABLE), ("a b/schema.rustle", &other)], named));
}

#[test]
fn places_count_as_the_editor_counts() {
    let text = format!("{TABLE}\n\"é😀\" + nope");
    for (encodings, col, len) in [(json!(["utf-16"]), 8, 5), (json!(["utf-8", "utf-16"]), 11, 8)] {
        let doc = json!({ "uri": "untitled:1", "version": 7, "text": text });
        let (said, well) = talk(&[
            ask(1, "initialize", json!({ "capabilities": { "general": { "positionEncodings": encodings } } })),
            json!({ "method": "textDocument/didOpen", "params": { "textDocument": doc } }),
            ask(2, "textDocument/semanticTokens/full", json!({ "textDocument": { "uri": "untitled:1" } })),
            ask(
                3,
                "textDocument/codeAction",
                json!({ "textDocument": { "uri": "untitled:1" }, "range": {
                "start": { "line": 1, "character": col }, "end": { "line": 1, "character": col } } }),
            ),
            ask(4, "made/up", json!({})),
            ask(5, "shutdown", json!(null)),
            json!({ "method": "exit" }),
        ]);
        assert!(well);
        let get = |id| said.iter().find(|m| m["id"] == id).unwrap();
        let data = get(2)["result"]["data"].as_array().unwrap();
        let k = data.len() - 10;
        assert_eq!((&data[k + 2], &data[k + 6]), (&json!(len), &json!(col)));
        assert_eq!(get(4)["error"]["code"], -32601);
    }
}
