//! A server for AI assistants, over the Model Context Protocol on standard input and output.
//!
//! An assistant can read the guide and the schema, and check, explain and run queries. Nothing here writes, and a query
//! can only use the tables of the schema the server was started with.
use crate::error::{Error, Result};
use crate::{Database, GUIDE, Problem, Program};
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Implementation, JsonObject, ListToolsResult,
    PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool, ToolAnnotations,
};
use rmcp::service::RequestContext;
use rmcp::{ErrorData, RoleServer, ServerHandler, ServiceExt};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

const ROWS: usize = 100;
const MOST_ROWS: usize = 1000;
/// About 25,000 tokens, more than an assistant wants to read at once.
const BYTES: usize = 100_000;
const LONGEST_QUERY: usize = 20_000;

const INSTRUCTIONS: &str = "Rustle is a typed, read-only query language. It isn't SQL, so call `guide` once before \
writing a query, then `schema` for the tables. `run` checks a query before it reads any data. When a query is refused, \
the answer says where and why, often with a `corrected` query; see that it still means what you want before running it.";

struct Shared {
    db: Database,
    schema: String,
    instructions: String,
}

#[derive(Clone)]
struct Server(Arc<Shared>);

/// Answers requests until the client hangs up.
pub async fn serve(db: Database, schema: String) -> Result<()> {
    // The query is fine, so what can be wrong is the schema.
    let checked = Program::new(&schema, "1").compile().map_err(|p| p.error)?;
    let mut instructions = INSTRUCTIONS.to_string();
    if !checked.metrics.is_empty() {
        let names: Vec<_> = checked.metrics.iter().map(|m| format!("`{}`", m.name)).collect();
        instructions += &format!(
            " The schema defines metrics: {}. When a question asks for one of these, use it instead of working out a \
             formula, and say which one you used.",
            names.join(", ")
        );
    }
    db.who(&checked)?;
    if !checked.rules.tests.is_empty() {
        let names: Vec<_> = checked.rules.tests.iter().map(|t| format!("`{}`", t.0)).collect();
        instructions += &format!(
            " Rules in the schema hide some rows, by {}. Totals count only the rows that can be seen, so say that they \
             may be partial.",
            names.join(", ")
        );
    }
    let broken = |e: String| Error::Engine(format!("the MCP connection failed: {e}"));
    let server = Server(Arc::new(Shared { db, schema, instructions }));
    let running = server.serve(rmcp::transport::stdio()).await.map_err(|e| broken(e.to_string()))?;
    running.waiting().await.map(|_| ()).map_err(|e| broken(e.to_string()))
}

fn tools() -> Vec<Tool> {
    let query = json!({ "type": "string", "description": "A query in Rustle, without the schema" });
    let params = json!({
        "type": "object",
        "description": "Values for the query's `param`s, by name. Dates are text such as \"2026-01-31\". \
                        A `Vector` can be given as text to search for, if the server has an `--embed` command.",
        "additionalProperties": { "type": ["string", "number", "boolean", "null"] }
    });
    let limit = json!({
        "type": "integer", "minimum": 1, "maximum": MOST_ROWS, "default": ROWS,
        "description": "The most rows to return"
    });
    let tool = |name: &'static str, about: &'static str, fields: Value| {
        let required: Vec<&str> = fields.get("query").map(|_| "query").into_iter().collect();
        let schema = json!({
            "type": "object", "properties": fields, "required": required, "additionalProperties": false
        });
        let Value::Object(schema) = schema else { unreachable!() };
        let hints = ToolAnnotations::new().read_only(true).destructive(false).idempotent(true).open_world(false);
        Tool::new(name, about, schema).with_annotations(hints)
    };
    vec![
        tool("guide", "How to write Rustle, in about 2,200 words. Read it once before writing a query.", json!({})),
        tool(
            "schema",
            "The tables, with their fields, keys and references, and the metrics with what they mean.",
            json!({}),
        ),
        tool(
            "check",
            "Checks a query without reading data. Gives the type of its result, or what is wrong and how to fix it.",
            json!({ "query": query }),
        ),
        tool(
            "explain",
            "Shows how a query would run, including any SQL sent to a database.",
            json!({ "query": query, "params": params }),
        ),
        tool(
            "run",
            "Checks and runs a query. Gives the first rows as JSON; `more` says whether there are others.",
            json!({ "query": query, "params": params, "limit": limit }),
        ),
        tool(
            "why",
            "Shows the rows behind one number in a query's result: each total it is made of, how many rows that looked \
             at, and the rows that gave it most. Use it to check a surprising number or to say where one comes from.",
            json!({
                "query": query, "params": params, "limit": limit,
                "field": {
                    "type": "string",
                    "description": "The field with the number, such as \"sales\", or \"months.sales\" inside a nested \
                                    result. Can be left out if only one field is worked out from other rows."
                },
                "at": {
                    "type": "object",
                    "description": "Which row of the result, as values of its fields, such as {\"month\": \"2026-01-01\"}. \
                                    Can be left out if the result has one row.",
                    "additionalProperties": { "type": ["string", "number", "boolean", "null"] }
                }
            }),
        ),
    ]
}

/// The values in an object, by name, as text. `null` is no value, while "null" is a text like any other.
fn values(args: &JsonObject, name: &str) -> Result<Vec<(String, Option<String>)>> {
    let text = |v: &Value| match v {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        v => Some(v.to_string()),
    };
    match args.get(name) {
        None | Some(Value::Null) => Ok(vec![]),
        Some(Value::Object(given)) => Ok(given.iter().map(|(n, v)| (n.clone(), text(v))).collect()),
        Some(_) => Err(Error::Usage(format!("`{name}` must be an object"))),
    }
}

impl Shared {
    async fn answer(&self, tool: &str, args: &JsonObject) -> std::result::Result<String, Box<Problem>> {
        match tool {
            "guide" => return Ok(GUIDE.into()),
            "schema" => return Ok(self.schema.clone()),
            _ => {}
        }
        let wrong = |m: &str| Box::<Problem>::from(Error::Usage(m.into()));
        let query = args.get("query").and_then(Value::as_str).ok_or_else(|| wrong("`query` must be text"))?;
        if query.len() > LONGEST_QUERY {
            return Err(wrong("this query is too long"));
        }
        let checked = Program::new(&self.schema, query).compile_guarded()?;
        let ty = checked.shown.to_string();
        if tool == "check" {
            return Ok(json!({ "ok": true, "type": ty }).to_string());
        }
        let params: HashMap<_, _> = values(args, "params")?.into_iter().filter_map(|(n, v)| Some((n, v?))).collect();
        let limit = match args.get("limit") {
            None | Some(Value::Null) => ROWS,
            Some(n) => match n.as_u64() {
                Some(n) if (1..=MOST_ROWS as u64).contains(&n) => n as usize,
                _ => return Err(wrong(&format!("`limit` must be a whole number from 1 to {MOST_ROWS}"))),
            },
        };
        // The limits start again for each query.
        let db = self.db.again()?;
        if tool == "why" {
            let field = args.get("field").filter(|f| !f.is_null());
            let field = field.map(|f| f.as_str().ok_or_else(|| wrong("`field` must be text"))).transpose()?;
            // In a result, a value that is missing is `null`.
            let none = |(n, v): (String, Option<String>)| (n, v.unwrap_or("none".into()));
            let at: Vec<_> = values(args, "at")?.into_iter().map(none).collect();
            let mut why = db.why(&checked, &params, field, &at, limit).await?;
            why.shorten(BYTES);
            return Ok(why.json());
        }
        let plan = db.plan(&checked, &params).await?;
        if tool == "explain" {
            return Ok(db.explain(plan).await?);
        }
        let (rows, more) = db.first(plan, limit, BYTES).await?;
        // Rows stay text, because reading them back would round long decimals.
        let mut out = format!("{{\"type\":{},\"more\":{more},", json!(ty));
        if more && rows.len() < limit {
            let note = "cut short because the answer is long; select fewer fields, or fewer rows inside each row";
            out += &format!("\"note\":{},", json!(note));
        }
        Ok(out + "\"rows\":[" + &rows.join(",\n") + "]}")
    }
}

impl ServerHandler for Server {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("rustle", env!("CARGO_PKG_VERSION")))
            .with_instructions(self.0.instructions.clone())
    }

    async fn list_tools(
        &self,
        _: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> std::result::Result<ListToolsResult, ErrorData> {
        Ok(ListToolsResult::with_all_items(tools()))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> std::result::Result<CallToolResponse, ErrorData> {
        if !tools().iter().any(|t| t.name == request.name) {
            return Err(ErrorData::invalid_params(format!("there is no tool `{}`", request.name), None));
        }
        let shared = self.0.clone();
        // A task of its own, so that a fault in one query ends neither the server nor the wait for an answer.
        let mut work = tokio::spawn(async move {
            let args = request.arguments.unwrap_or_default();
            shared.answer(&request.name, &args).await
        });
        // A query notices that its time is up when it waits for something. This is for the ones that don't.
        let late = self.0.db.limits().time.map(|t| t + Duration::from_secs(1));
        let late = async {
            match late {
                Some(t) => tokio::time::sleep(t).await,
                None => std::future::pending().await,
            }
        };
        let done = tokio::select! {
            r = &mut work => r,
            _ = late => {
                work.abort();
                let e = Error::Limit("this query ran for longer than it may".into());
                Ok(Err(e.into()))
            }
            _ = context.ct.cancelled() => {
                work.abort();
                return Err(ErrorData::internal_error("cancelled", None));
            }
        };
        let r = done.unwrap_or_else(|_| Err(Error::Engine("Rustle failed on this query; that is a bug".into()).into()));
        let result = match r {
            Ok(text) => CallToolResult::success(vec![ContentBlock::text(text)]),
            Err(p) => {
                CallToolResult::error(vec![ContentBlock::text(json!({ "ok": false, "error": p.json() }).to_string())])
            }
        };
        Ok(result.into())
    }
}
