//! `rustle lsp`: help in code editors, over the Language Server Protocol on standard input and output.
//!
//! What there is to say comes from `editor`. This finds the schema a file goes with, and speaks the protocol: messages
//! with a length in front, and places as a line and a number of UTF-16 units or bytes, whichever the editor counts.
use crate::editor::{Colour, Draft, Edit, Sort, stands_alone};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, TryRecvError, channel};

const COLOURS: [(Colour, &str); 11] = [
    (Colour::Word, "keyword"),
    (Colour::Type, "type"),
    (Colour::Text, "string"),
    (Colour::Number, "number"),
    (Colour::Comment, "comment"),
    (Colour::Function, "function"),
    (Colour::Field, "property"),
    (Colour::Param, "parameter"),
    (Colour::Name, "variable"),
    (Colour::Case, "enumMember"),
    (Colour::Table, "class"),
];

/// Larger than any message about a query. A length beyond it is a mistake.
const LONGEST: usize = 64 << 20;

struct Server<W> {
    out: W,
    /// The schema for every file, if one was named.
    schema: Option<PathBuf>,
    /// The folders that are open in the editor. The search for a schema stops there.
    folders: Vec<PathBuf>,
    /// Files that are open, by address.
    files: BTreeMap<String, String>,
    /// The editor's number for the text of each file, to tell which one an answer is about.
    versions: BTreeMap<String, Value>,
    /// The editor counts bytes, not UTF-16 units.
    bytes: bool,
    /// The editor can place the cursor inside what it inserts.
    snippets: bool,
    /// Something changed since the mistakes were last sent.
    changed: bool,
    ended: bool,
}

/// Serves one editor until it says to stop. Returns whether it ended as it should.
pub fn serve(input: impl BufRead + Send + 'static, out: impl Write, schema: Option<PathBuf>) -> bool {
    let (to, messages) = channel();
    std::thread::spawn(move || {
        let mut input = input;
        while let Some(m) = read(&mut input) {
            if to.send(m).is_err() {
                break;
            }
        }
    });
    let mut s = Server {
        out,
        schema,
        folders: vec![],
        files: BTreeMap::new(),
        versions: BTreeMap::new(),
        bytes: false,
        snippets: false,
        changed: false,
        ended: false,
    };
    while let Some(m) = s.next(&messages) {
        if m["method"] == "exit" {
            return s.ended;
        }
        s.answer(&m);
    }
    false
}

/// The next message, if there is one that can be read.
fn read(input: &mut impl BufRead) -> Option<Value> {
    loop {
        let mut len = None;
        loop {
            let mut line = String::new();
            if input.read_line(&mut line).ok()? == 0 {
                return None;
            }
            let line = line.trim_end();
            if line.is_empty() {
                break;
            }
            if let Some((name, v)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                len = v.trim().parse::<usize>().ok().filter(|n| *n <= LONGEST);
            }
        }
        let mut body = vec![0; len?];
        input.read_exact(&mut body).ok()?;
        if let Ok(v) = serde_json::from_slice(&body) {
            return Some(v);
        }
    }
}

impl<W: Write> Server<W> {
    /// Waits for a message. Mistakes are looked for when there is nothing else to do, not after every key.
    fn next(&mut self, messages: &Receiver<Value>) -> Option<Value> {
        match messages.try_recv() {
            Ok(m) => return Some(m),
            Err(TryRecvError::Disconnected) => return None,
            Err(TryRecvError::Empty) => {}
        }
        if std::mem::take(&mut self.changed) {
            for uri in self.files.keys().cloned().collect::<Vec<_>>() {
                let mistakes = self.mistakes(&uri);
                let mut said = json!({ "uri": uri, "diagnostics": mistakes });
                if let Some(v) = self.versions.get(&uri).filter(|v| v.is_number()) {
                    said["version"] = v.clone();
                }
                self.tell("textDocument/publishDiagnostics", said);
            }
        }
        messages.recv().ok()
    }

    fn send(&mut self, m: Value) {
        let m = m.to_string();
        // An editor that is gone needs no answer.
        _ = write!(self.out, "Content-Length: {}\r\n\r\n{m}", m.len()).and_then(|_| self.out.flush());
    }

    fn tell(&mut self, method: &str, params: Value) {
        self.send(json!({ "jsonrpc": "2.0", "method": method, "params": params }));
    }

    fn answer(&mut self, m: &Value) {
        let Some(method) = m["method"].as_str() else { return };
        let p = &m["params"];
        let Some(id) = m.get("id") else { return self.note(method, p) };
        let uri = p["textDocument"]["uri"].as_str().unwrap_or_default();
        let result = match method {
            "initialize" => self.start(p),
            "shutdown" => {
                self.ended = true;
                Value::Null
            }
            "textDocument/completion" => self.about(uri, |s, d, text| s.complete(d, text, p)),
            "textDocument/hover" => self.about(uri, |s, d, text| {
                let Some((r, about)) = d.hover(s.offset(text, &p["position"])) else { return Value::Null };
                json!({ "contents": { "kind": "markdown", "value": about }, "range": s.range(text, &r) })
            }),
            "textDocument/codeAction" => self.about(uri, |s, d, text| s.repairs(uri, d, text, &p["range"])),
            "textDocument/semanticTokens/full" => self.about(uri, |s, d, text| s.colours(d, text)),
            _ => {
                let error = json!({ "code": -32601, "message": format!("`{method}` isn't supported") });
                return self.send(json!({ "jsonrpc": "2.0", "id": id, "error": error }));
            }
        };
        self.send(json!({ "jsonrpc": "2.0", "id": id, "result": result }));
    }

    fn note(&mut self, method: &str, p: &Value) {
        let uri = || p["textDocument"]["uri"].as_str().unwrap_or_default().to_string();
        if ["textDocument/didOpen", "textDocument/didChange"].contains(&method) {
            self.versions.insert(uri(), p["textDocument"]["version"].clone());
        }
        match method {
            "textDocument/didOpen" => {
                let text = p["textDocument"]["text"].as_str().unwrap_or_default();
                self.files.insert(uri(), text.into());
            }
            "textDocument/didChange" => {
                // The whole text each time, as asked for at the start.
                let last = p["contentChanges"].as_array().and_then(|c| c.last());
                if let Some(text) = last.and_then(|c| c["text"].as_str()) {
                    self.files.insert(uri(), text.into());
                }
            }
            "textDocument/didClose" => {
                self.files.remove(&uri());
                self.versions.remove(&uri());
                self.tell("textDocument/publishDiagnostics", json!({ "uri": uri(), "diagnostics": [] }));
            }
            "textDocument/didSave" | "workspace/didChangeWatchedFiles" => {}
            _ => return,
        }
        self.changed = true;
    }

    fn start(&mut self, p: &Value) -> Value {
        let can = &p["capabilities"];
        self.bytes = can["general"]["positionEncodings"].as_array().is_some_and(|a| a.iter().any(|v| v == "utf-8"));
        self.snippets = can["textDocument"]["completion"]["completionItem"]["snippetSupport"] == true;
        let folders = p["workspaceFolders"].as_array().map(|a| a.iter().map(|f| &f["uri"]).collect());
        let folders = folders.unwrap_or(vec![&p["rootUri"]]);
        self.folders = folders.into_iter().filter_map(|u| path(u.as_str()?)).collect();
        if let Some(s) = p["initializationOptions"]["schema"].as_str().filter(|s| !s.is_empty()) {
            let near = self.folders.first().map_or(PathBuf::from(s), |f| f.join(s));
            self.schema = Some(near);
        }
        json!({
            "serverInfo": { "name": "rustle", "version": env!("CARGO_PKG_VERSION") },
            "capabilities": {
                "positionEncoding": if self.bytes { "utf-8" } else { "utf-16" },
                "textDocumentSync": { "openClose": true, "change": 1, "save": true },
                "completionProvider": { "triggerCharacters": [".", "|", " "] },
                "hoverProvider": true,
                "codeActionProvider": { "codeActionKinds": ["quickfix"] },
                "semanticTokensProvider": {
                    "legend": { "tokenTypes": COLOURS.map(|c| c.1), "tokenModifiers": [] },
                    "full": true
                }
            }
        })
    }

    /// Asks about a file that is open.
    fn about(&self, uri: &str, ask: impl FnOnce(&Self, &Draft, &str) -> Value) -> Value {
        let Some(text) = self.files.get(uri) else { return Value::Null };
        let schema = self.schema_for(uri, text).map_or(String::new(), |s| s.1);
        // A bug in here shouldn't take the editor's help away for good. The message is in the editor's log.
        let answer = std::panic::AssertUnwindSafe(|| ask(self, &Draft::new(&schema, text), text));
        std::panic::catch_unwind(answer).unwrap_or(Value::Null)
    }

    /// The text of a file, as it is in the editor if it's open there.
    fn text(&self, p: &Path) -> Option<String> {
        let open = self.files.iter().find(|(u, _)| path(u).is_some_and(|u| u == p));
        open.map(|f| f.1.clone()).or_else(|| std::fs::read_to_string(p).ok())
    }

    /// The schema for a file: the one that was named, or the nearest `schema.rustle`, or else the only other file there
    /// that declares tables. A file with tables of its own needs none.
    fn schema_for(&self, uri: &str, text: &str) -> Option<(PathBuf, String)> {
        let own = path(uri);
        if stands_alone(text) {
            return None;
        }
        if let Some(p) = &self.schema {
            return self.text(p).filter(|_| own.as_ref() != Some(p)).map(|t| (p.clone(), t));
        }
        let own = own?;
        let top = self.folders.iter().find(|f| own.starts_with(f)).cloned().or(own.parent().map(Path::to_path_buf))?;
        for dir in own.ancestors().skip(1).take_while(|d| d.starts_with(&top)) {
            let named = dir.join("schema.rustle");
            if named != own
                && let Some(t) = self.text(&named)
            {
                return Some((named, t));
            }
            let Ok(all) = std::fs::read_dir(dir) else { continue };
            let files = all.flatten().map(|f| f.path());
            let files = files.filter(|p| *p != own && p.extension().is_some_and(|e| e == "rustle"));
            let mut schemas = files.filter_map(|p| self.text(&p).filter(|t| stands_alone(t)).map(|t| (p, t)));
            if let Some(one) = schemas.next() {
                return schemas.next().is_none().then_some(one);
            }
        }
        None
    }

    fn mistakes(&self, uri: &str) -> Value {
        let found = self.about(uri, |s, d, text| match d.mistake() {
            None => json!([]),
            Some(m) => {
                json!([{ "range": s.range(text, &m.range), "severity": 1, "source": "rustle", "message": m.message }])
            }
        });
        if found.is_null() { json!([]) } else { found }
    }

    fn repairs(&self, uri: &str, d: &Draft, text: &str, at: &Value) -> Value {
        let (from, to) = (self.offset(text, &at["start"]), self.offset(text, &at["end"]));
        let Some(m) = d.mistake().filter(|m| m.range.start <= to && from <= m.range.end) else { return json!([]) };
        let mistake =
            json!({ "range": self.range(text, &m.range), "severity": 1, "source": "rustle", "message": m.message });
        let action = |(title, e): &(String, Edit)| {
            json!({
                "title": title, "kind": "quickfix", "diagnostics": [mistake],
                "edit": { "changes": { uri: [{ "range": self.range(text, &e.range), "newText": e.new }] } }
            })
        };
        m.repairs.iter().map(action).collect()
    }

    fn complete(&self, d: &Draft, text: &str, p: &Value) -> Value {
        let at = self.offset(text, &p["position"]);
        let mut items = d.complete(at);
        // After a space, a list nobody asked for is only welcome where something has to come.
        if p["context"]["triggerCharacter"] == " " && items.iter().all(|i| i.sort == Sort::Word) {
            items.clear();
        }
        let items = items.into_iter().enumerate().map(|(n, i)| {
            // The numbers are the protocol's.
            let kind = match i.sort {
                Sort::Function | Sort::Metric => 3,
                Sort::Field => 5,
                Sort::Name | Sort::Param => 6,
                Sort::Type | Sort::Table => 7,
                Sort::Stage | Sort::Word => 14,
                Sort::Case => 20,
            };
            let (snippet, new) = match i.edit.new.contains("$0") {
                true if self.snippets => (true, i.edit.new.replace('}', "\\}")),
                _ => (false, i.edit.new.replace("$0", "").trim_end().to_string()),
            };
            // An editor compares what is there now, such as `.` for a `?.`, with this.
            let there = &text[i.edit.range.start..at];
            let link = &there[..there.len() - there.trim_start_matches(['?', '.']).len()];
            let mut item = json!({
                "label": i.name, "kind": kind, "sortText": format!("{n:04}"), "filterText": format!("{link}{}", i.name),
                "insertTextFormat": if snippet { 2 } else { 1 },
                "textEdit": { "range": self.range(text, &i.edit.range), "newText": new }
            });
            if let Some(t) = i.ty {
                item["detail"] = t.into();
            }
            if let Some(a) = i.about {
                item["documentation"] = json!({ "kind": "markdown", "value": a });
            }
            item
        });
        json!({ "isIncomplete": false, "items": items.collect::<Vec<_>>() })
    }

    fn colours(&self, d: &Draft, text: &str) -> Value {
        let (mut data, mut line, mut col) = (vec![], 0, 0);
        for (r, c) in d.colours() {
            let (l, k) = self.place(text, r.start);
            let len = self.units(&text[r]);
            let kind = COLOURS.iter().position(|x| x.0 == c).unwrap();
            data.extend([l - line, if l == line { k - col } else { k }, len, kind, 0]);
            (line, col) = (l, k);
        }
        json!({ "data": data })
    }

    fn units(&self, s: &str) -> usize {
        if self.bytes { s.len() } else { s.encode_utf16().count() }
    }

    /// The line and column of a place, both from 0.
    fn place(&self, text: &str, at: usize) -> (usize, usize) {
        let start = text[..at].rfind('\n').map_or(0, |i| i + 1);
        (text[..at].matches('\n').count(), self.units(&text[start..at]))
    }

    fn range(&self, text: &str, r: &std::ops::Range<usize>) -> Value {
        let at = |at| {
            let (line, col) = self.place(text, at);
            json!({ "line": line, "character": col })
        };
        json!({ "start": at(r.start), "end": at(r.end) })
    }

    fn offset(&self, text: &str, p: &Value) -> usize {
        let (line, col) = (p["line"].as_u64().unwrap_or(0) as usize, p["character"].as_u64().unwrap_or(0) as usize);
        let Some(start) = std::iter::once(0).chain(text.match_indices('\n').map(|m| m.0 + 1)).nth(line) else {
            return text.len();
        };
        let line = text[start..].lines().next().unwrap_or("");
        let mut units = 0;
        for (i, c) in line.char_indices() {
            if units >= col {
                return start + i;
            }
            units += if self.bytes { c.len_utf8() } else { c.len_utf16() };
        }
        start + line.len()
    }
}

/// The path in a `file:` address.
fn path(uri: &str) -> Option<PathBuf> {
    let rest = uri.strip_prefix("file://")?;
    let (mut bytes, mut out) = (rest.bytes(), vec![]);
    while let Some(b) = bytes.next() {
        out.push(if b == b'%' {
            let digit = |b: Option<u8>| (b? as char).to_digit(16);
            (digit(bytes.next())? * 16 + digit(bytes.next())?) as u8
        } else {
            b
        });
    }
    let p = String::from_utf8(out).ok()?;
    // `/c:/work` on Windows.
    let drive = p.as_bytes().get(2) == Some(&b':') && p.starts_with('/');
    Some(PathBuf::from(if drive { &p[1..] } else { &p }))
}
