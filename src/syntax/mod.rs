//! Text to syntax tree: lexer, optional indentation layout, parser.
pub mod ast;
mod layout;
mod lexer;
pub mod literal;
mod parser;

use crate::error::{Error, Pos, Result};
pub(crate) use lexer::{Kind, Token, lex_most};
pub(crate) use parser::{Names, STAGES, Wanted};

/// Parses a program written with braces, with indentation, or with both.
pub fn parse(src: &str) -> Result<ast::Program> {
    parser::program(layout::apply(lexer::lex(src)?)?)
}

/// Parses what comes before a place in a program, where something is still to be written, if that is a place for more
/// than a comment or a text.
pub(crate) fn before(src: &str) -> Option<(ast::Program, Wanted)> {
    // A name no one can write, to find it again.
    let mark = "_".repeat(40);
    let mut toks = lexer::lex(&format!("{src}{mark}")).ok()?;
    let last = toks.last_mut().filter(|t| t.text == mark)?;
    last.text.clear();
    // `match` with nothing after its value needs a block, so give it one.
    let pos = Pos { line: last.pos.line + 1, col: u32::MAX };
    let block = Token { kind: Kind::Ident, text: "_".into(), pos, tab: false };
    let laid = layout::apply(toks.clone()).or_else(|_| layout::apply([toks, vec![block]].concat()));
    let (d, wanted, _) = parser::beginning(laid.ok()?);
    Some((d, wanted))
}

/// As much of a program as makes sense: all of it, or what comes before its first mistake.
pub(crate) fn most(src: &str) -> ast::Program {
    let toks = lexer::lex_most(src);
    let laid = layout::apply(toks.clone());
    match laid.clone().and_then(parser::program) {
        Err(Error::Parse(pos, _)) => {
            // It may only have ended too early.
            if let Ok((d, _, true)) = laid.map(parser::beginning) {
                return d;
            }
            let before = |t: &Token| (t.pos.line, t.pos.col) < (pos.line, pos.col);
            layout::apply(toks.into_iter().filter(before).collect()).map(|t| parser::beginning(t).0).unwrap_or_default()
        }
        r => r.unwrap_or_default(),
    }
}

/// The definitions in the rest of a program, each on lines of its own. Those that make no sense are left out.
pub(crate) fn definitions(src: &str) -> Vec<ast::Program> {
    let toks = lexer::lex_most(src);
    const STARTS: [&str; 8] = ["enum", "table", "param", "fn", "let", "metric", "asking", "test"];
    let starts = |i: usize| {
        toks[i].pos.col == 1
            && STARTS.iter().any(|w| toks[i].is(w))
            && toks.get(i + 1).is_some_and(|t| matches!(t.kind, Kind::Ident | Kind::Str))
    };
    let at: Vec<_> = (0..toks.len()).filter(|i| starts(*i)).chain([toks.len()]).collect();
    at.windows(2).filter_map(|w| parser::program(layout::apply(toks[w[0]..w[1]].to_vec()).ok()?).ok()).collect()
}

/// How far a program gets: its characters, its layout, its grammar, or past all of them.
pub(crate) fn reach(src: &str) -> u8 {
    let Ok(toks) = lexer::lex(src) else { return 0 };
    let Ok(toks) = layout::apply(toks) else { return 1 };
    if parser::program(toks).is_err() { 2 } else { 3 }
}
