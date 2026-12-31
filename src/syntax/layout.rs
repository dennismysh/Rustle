//! Optional indentation. Rewrites indented blocks into the brackets they stand for.
//!
//! The rule: whatever follows an indented block it could also have belonged to
//! must be preceded by `end <name>`.
use super::lexer::{Kind, Token};
use crate::error::{Error, Pos, Result};

#[derive(Clone, Copy, PartialEq, Debug)]
enum Block {
    Select,
    Match,
    Paren,
}

struct Open {
    indent: u32,
    close: &'static str,
    kind: Block,
    parent: u32,
    name: Option<String>,
}

fn mark(kind: Kind, text: &str, pos: Pos) -> Token {
    Token { kind, text: text.into(), pos, tab: false }
}

fn balance(line: &[Token]) -> i32 {
    line.iter()
        .filter(|t| t.kind == Kind::Op)
        .map(|t| match t.text.as_str() {
            "(" | "{" | "[" => 1,
            ")" | "}" | "]" => -1,
            _ => 0,
        })
        .sum()
}

/// The newest field of a `select`, whose name an `end` must repeat.
fn note(st: &mut [Open], line: &[Token]) {
    if let Some(b) = st.last_mut().filter(|b| b.kind == Block::Select) {
        let named = line.len() > 1 && line[1].is(":");
        b.name = Some(if named { &line[0] } else { &line[line.len() - 1] }.text.clone());
    }
}

pub fn apply(toks: Vec<Token>) -> Result<Vec<Token>> {
    let mut out: Vec<Token> = Vec::with_capacity(toks.len() + 16);
    let mut st: Vec<Open> = vec![];
    let mut opener: Option<(&'static str, Block, u32, Option<String>)> = None;
    let mut prev = 0;
    let mut after: Option<(u32, bool)> = None; // indentation, and whether a stage must follow
    let mut depth = 0;
    let mut last = Pos::default();
    for line in toks.chunk_by(|a, b| a.pos.line == b.pos.line) {
        let pos = line[0].pos;
        last = pos;
        let err = |m: String| Err(Error::Parse(pos, m));
        if depth > 0 {
            out.extend_from_slice(line);
            depth += balance(line);
            continue;
        }
        if line[0].tab {
            return err("indent with spaces, not tabs".into());
        }
        let i = pos.col - 1;
        let stage = line[0].is("|");
        if let Some((close, kind, parent, name)) = opener.take() {
            if i <= prev {
                return err("expected an indented block".into());
            }
            if stage {
                return err("expected a value, found a stage".into());
            }
            st.push(Open { indent: i, close, kind, parent, name });
            note(&mut st, line);
        } else {
            let mut shut = vec![];
            while st.last().is_some_and(|b| i < b.indent) {
                shut.push(st.pop().unwrap());
            }
            let infields = st.last().is_some_and(|b| i == b.indent && matches!(b.kind, Block::Select | Block::Match));
            if line.len() == 2 && line[0].is("end") {
                if after.is_some() {
                    return err("two `end`s in a row".into());
                }
                let want = if infields {
                    st.last().unwrap().name.clone()
                } else {
                    shut.last().filter(|b| b.parent == i).and_then(|b| b.name.clone())
                };
                if shut.is_empty() {
                    return err("no block ends here, so this `end` isn't needed".into());
                }
                if want.as_ref() != Some(&line[1].text) {
                    let hint = want.map_or(String::new(), |w| format!(", which is `{w}`"));
                    return err(format!("this `end` does not match the block above{hint}"));
                }
                let (inner, outer) =
                    if infields { (&shut[..], &st[..st.len() - 1]) } else { (&shut[..shut.len() - 1], &st[..]) };
                if inner.iter().chain(outer).any(|b| b.kind != Block::Match && b.name == want) {
                    return err(format!("two nested blocks are called `{}`; rename one", line[1].text));
                }
                out.extend(shut.iter().map(|b| mark(Kind::Op, b.close, pos)));
                after = Some((i, !infields));
                prev = i;
                continue;
            }
            if let Some((at, want_stage)) = after {
                if i != at || stage != want_stage {
                    return err("what follows `end` must line up with it".into());
                }
            } else {
                if infields && st.last().unwrap().kind == Block::Select && shut.iter().any(|b| b.kind == Block::Select)
                {
                    let n = st.last().unwrap().name.clone().unwrap_or_default();
                    return err(format!(
                        "this field could belong to the block above; indent it, or write `end {n}` first"
                    ));
                }
                if stage && shut.last().is_some_and(|b| b.kind == Block::Match) {
                    return err("write `end match` before a stage that applies to the whole match".into());
                }
            }
            for b in &shut {
                out.push(mark(Kind::Op, b.close, pos));
                if stage && b.kind != Block::Match {
                    out.push(mark(Kind::Dedent, b.name.as_deref().unwrap_or(""), pos));
                }
            }
            if stage && shut.last().is_some_and(|b| b.parent != i) {
                return err("this does not line up with the stage that opened the block".into());
            }
            if infields {
                if stage {
                    return err("this stage lines up with the fields".into());
                }
                out.push(mark(Kind::Op, ",", pos));
                note(&mut st, line);
            }
        }
        after = None;
        out.extend_from_slice(line);
        prev = i;
        depth = balance(line);
        if depth != 0 {
            continue;
        }
        let end = line.last().unwrap();
        // A field can have any name, as in `match: 1`, `with match = 1` and `game.match`.
        let word = |k: usize| {
            let named = k > 0 && (line[k - 1].is(".") || line[k - 1].is("?."));
            !named && !line.get(k + 1).is_some_and(|t| t.is(":") || t.is("="))
        };
        let open_match = (0..line.len()).rfind(|k| line[*k].is("match") && word(*k));
        let open_match = open_match.is_some_and(|k| !line[k..].iter().any(|t| t.is("{")));
        let (open, next) = if !end.is("=") && !word(line.len() - 1) && !open_match {
            continue;
        } else if end.is("select") {
            ("{", ("}", Block::Select, i, None))
        } else if open_match {
            ("{", ("}", Block::Match, i, Some("match".to_string())))
        } else if end.is("where") || end.is("flatten") || end.is("=") {
            // `metric name "what it means" =` has a text before the sign.
            let named = line[..line.len() - 1].iter().rfind(|t| t.kind != Kind::Str);
            let name = named.filter(|_| end.is("=")).map(|t| t.text.clone());
            ("(", (")", Block::Paren, i, name))
        } else {
            continue;
        };
        out.push(mark(Kind::Op, open, end.pos));
        opener = Some(next);
    }
    if after.is_some() {
        return Err(Error::Parse(last, "nothing after `end`".into()));
    }
    if opener.is_some() {
        return Err(Error::Parse(last, "this opens a block with nothing in it".into()));
    }
    out.extend(st.iter().rev().map(|b| mark(Kind::Op, b.close, last)));
    out.push(mark(Kind::End, "", last));
    Ok(out)
}
