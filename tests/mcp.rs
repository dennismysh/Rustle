//! The server as an assistant sees it: a program that answers JSON on standard output.
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdout, Command, Stdio};

struct Client {
    server: Child,
    lines: BufReader<ChildStdout>,
    id: u64,
    hello: Value,
}

impl Client {
    fn new(args: &[&str]) -> Client {
        let mut server = Command::new(env!("CARGO_BIN_EXE_rustle"))
            .arg("mcp")
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let lines = BufReader::new(server.stdout.take().unwrap());
        let mut c = Client { server, lines, id: 0, hello: Value::Null };
        let hello = json!({
            "protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": { "name": "test", "version": "1" }
        });
        let r = c.ask("initialize", hello);
        assert_eq!(r["serverInfo"]["name"], "rustle");
        c.hello = r;
        c.send(json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }));
        c
    }

    fn send(&mut self, m: Value) {
        writeln!(self.server.stdin.as_mut().unwrap(), "{m}").unwrap();
    }

    fn ask(&mut self, method: &str, params: Value) -> Value {
        self.id += 1;
        self.send(json!({ "jsonrpc": "2.0", "id": self.id, "method": method, "params": params }));
        let mut line = String::new();
        self.lines.read_line(&mut line).unwrap();
        let mut r: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(r["id"], self.id);
        r["result"].take()
    }

    /// Whether a tool worked, and what it said.
    fn call(&mut self, tool: &str, args: Value) -> (bool, String) {
        let r = self.ask("tools/call", json!({ "name": tool, "arguments": args }));
        (r["isError"] != true, r["content"][0]["text"].as_str().unwrap().to_string())
    }

    fn run(&mut self, args: Value) -> Value {
        serde_json::from_str(&self.call("run", args).1).unwrap()
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        drop(self.server.stdin.take());
        assert!(self.server.wait().unwrap().success(), "the server ends when the client hangs up");
    }
}

const SHOP: [&str; 4] = ["--schema", "examples/shop/schema.rustle", "--data", "examples/shop"];

#[test]
fn an_assistant_can_explore_and_query() {
    let mut c = Client::new(&SHOP);
    let tools = c.ask("tools/list", json!({}));
    let names: Vec<_> = tools["tools"].as_array().unwrap().iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(names, ["guide", "schema", "check", "explain", "run", "why"]);
    assert_eq!(c.call("guide", json!({})).1, rustle_lang::GUIDE);
    assert!(c.call("schema", json!({})).1.contains("table order_items"));
    assert!(c.call("explain", json!({ "query": "orders" })).1.contains("Exec"));

    let all = "orders | sort id | select { id }";
    let r = c.run(json!({ "query": all, "limit": 2 }));
    assert_eq!((&r["more"], &r["type"]), (&json!(true), &json!("[ { id: Id<orders> } ]")));
    assert_eq!(r["rows"], json!([{ "id": 1 }, { "id": 2 }]));
    assert_eq!(c.run(json!({ "query": format!("{all} | take 2"), "limit": 2 }))["more"], false);

    let q = "param wanted: orders\nparam note: Text?\norders | where id == wanted | select { id }";
    assert_eq!(c.run(json!({ "query": q, "params": { "wanted": 3, "note": null } }))["rows"], json!([{ "id": 3 }]));
    assert_eq!(c.run(json!({ "query": q }))["error"]["message"], "the parameter `wanted` needs a value");
}

#[test]
fn an_assistant_is_told_about_metrics() {
    let path = std::env::temp_dir().join(format!("rustle-{}-metrics.rustle", std::process::id()));
    let schema = std::fs::read_to_string("examples/shop/schema.rustle").unwrap();
    std::fs::write(&path, schema + "\nmetric order_count \"All orders\" = orders | count").unwrap();
    let mut c = Client::new(&["--schema", path.to_str().unwrap(), "--data", "examples/shop"]);
    assert!(c.hello["instructions"].as_str().unwrap().contains("defines metrics: `order_count`"));
    assert!(c.call("schema", json!({})).1.contains("All orders"));
    let q = "customers | where id == id | select { id, n: this.orders | order_count } | sort id | take 1";
    assert_eq!(c.run(json!({ "query": q }))["rows"][0]["n"], 2);
    let out = Command::new(env!("CARGO_BIN_EXE_rustle")).args(["metrics", "--schema"]).arg(&path).output().unwrap();
    let m: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(m, json!({ "name": "order_count", "about": "All orders", "measures": "orders", "type": "Int" }));
}

#[test]
fn an_assistant_can_ask_where_a_number_comes_from() {
    let mut c = Client::new(&SHOP);
    let q = "customers | select { id, city, n: this.orders | count }";
    let mut why = |more: Value| -> Value {
        let mut args = json!({ "query": q });
        args.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        serde_json::from_str(&c.call("why", args).1).unwrap()
    };
    let r = why(json!({ "at": { "id": 6, "city": null }, "limit": 2 }));
    assert_eq!((&r["field"], &r["row"]), (&json!("n"), &json!({ "id": 6, "city": null })), "{r}");
    let p = &r["parts"][0];
    assert_eq!((&p["total"], &p["value"], &p["more"]), (&json!("count"), &r["value"], &json!(true)), "{r}");
    assert_eq!(p["rows"].as_array().unwrap().len(), 2);
    assert!(p["rows"][0]["customer"] == 6);
    assert_eq!(why(json!({}))["error"]["kind"], "usage");
}

#[test]
fn an_assistant_sees_what_the_rules_allow() {
    let path = std::env::temp_dir().join(format!("rustle-{}-rules.rustle", std::process::id()));
    let schema = std::fs::read_to_string("examples/shop/schema.rustle").unwrap();
    let rule = "asking user { city: Text }\ncustomers visible where city == some(user.city)\n";
    std::fs::write(&path, schema + rule).unwrap();
    let args = ["--schema", path.to_str().unwrap(), "--data", "examples/shop"];
    let mut c = Client::new(&[&args[..], &["--user.city", "Boone"]].concat());
    assert!(c.hello["instructions"].as_str().unwrap().contains("hide some rows, by `customers`"));
    let q = "customers | sort id | select { id, city }";
    let r = c.run(json!({ "query": q, "params": {} }));
    assert_eq!(r["rows"][0], json!({ "id": 4, "city": "Boone" }), "{r}");
    assert_eq!(r["rows"].as_array().unwrap().len(), 3);
    // Whoever writes the query can't say who is asking.
    let r = c.run(json!({ "query": q, "params": { "user.city": "Durham" } }));
    assert!(r["error"]["message"].as_str().unwrap().contains("no parameter `user.city`"), "{r}");
    // Without knowing who asks, it doesn't start.
    let out = Command::new(env!("CARGO_BIN_EXE_rustle")).arg("mcp").args(args).output().unwrap();
    assert!(String::from_utf8_lossy(&out.stderr).contains("--user.city VALUE"));
}

#[test]
fn a_run_has_limits() {
    let c = |more: &[&str]| Client::new(&[&SHOP, more].concat());
    let r = c(&["--max-read", "1KB"]).run(json!({ "query": "orders | count" }));
    assert_eq!(r["error"]["kind"], "limit", "{r}");
    // Each query starts with its limits unused.
    let mut c = c(&["--max-read", "20KB"]);
    for _ in 0..20 {
        let r = c.run(json!({ "query": "customers | count" }));
        assert!(r["rows"].is_array(), "{r}");
    }
}

#[test]
fn a_refused_query_comes_back_repaired() {
    let mut c = Client::new(&SHOP);
    let (ok, text) = c.call("check", json!({ "query": "orders | where status = 'paid'" }));
    let r: Value = serde_json::from_str(&text).unwrap();
    assert!(!ok);
    assert_eq!(r["error"]["corrected"], "orders | where status == Paid");
    let r: Value = serde_json::from_str(&c.call("check", json!({ "query": r["error"]["corrected"] })).1).unwrap();
    assert_eq!(r["ok"], true);
}

#[test]
fn a_query_only_reaches_the_tables_it_was_given() {
    let mut c = Client::new(&SHOP);
    for query in [
        "table mine { root: Text } from \"/etc/passwd\"\nmine",
        "table mine { key id: Id } from \"../people/employees.csv\"\nmine | count",
        // The end of the last table in the schema, if the two were only put together.
        "from \"/etc/passwd\"\norders",
        "from \"/etc/passwd\" orders | count",
    ] {
        let r = c.run(json!({ "query": query }));
        assert!(r["error"]["message"].is_string(), "{query}: {r}");
    }
}

#[test]
fn odd_requests_leave_the_server_running() {
    let mut c = Client::new(&SHOP);
    let deep = |a: &str, b: &str, n| a.repeat(n) + "1" + &b.repeat(n);
    for args in [
        json!({}),
        json!({ "query": 7 }),
        json!({ "query": "" }),
        json!({ "query": "orders", "limit": 0 }),
        json!({ "query": "orders", "params": [1] }),
        json!({ "query": "orders", "params": { "x": 1 } }),
        json!({ "query": "x".repeat(30_000) }),
        json!({ "query": deep("(", ")", 9_000) + " +" }),
        json!({ "query": deep("!", "", 18_000) }),
        json!({ "query": deep("1+", "", 9_000) }),
    ] {
        assert!(
            c.run(args.clone())["error"]["kind"].is_string(),
            "{}",
            &args.to_string()[..40.min(args.to_string().len())]
        );
    }
    assert_eq!(c.run(json!({ "query": deep("(", ")", 5_000) }))["rows"], json!([{ "value": 1 }]));
    // The text "null" is a text, and JSON's null is no value.
    for (query, value, want) in [
        ("param t: Text\nt", json!("null"), json!("null")),
        ("param t: Text? = \"x\"\nt", json!("null"), json!("null")),
        ("param t: Text?\nt", json!(null), json!(null)),
    ] {
        let r = c.run(json!({ "query": query, "params": { "t": value } }));
        assert_eq!(r["rows"], json!([{ "value": want }]), "{query} {r}");
    }
    assert!(c.ask("tools/call", json!({ "name": "drop" })).is_null());
    assert_eq!(c.run(json!({ "query": "orders | count" }))["more"], false);
}

#[test]
fn without_a_schema_it_drafts_one() {
    let mut c = Client::new(&["--data", "examples/shop"]);
    assert!(c.call("schema", json!({})).1.contains("table customers"));
    assert_eq!(c.run(json!({ "query": "customers | take 0" }))["error"]["kind"], "type");
}
