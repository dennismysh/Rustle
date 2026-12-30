//! Text to syntax tree: lexer, optional indentation layout, parser.
pub mod ast;
mod layout;
mod lexer;
pub mod literal;
mod parser;

use crate::error::Result;
pub(crate) use parser::STAGES;

/// Parses a program written with braces, with indentation, or with both.
pub fn parse(src: &str) -> Result<ast::Program> {
    parser::program(layout::apply(lexer::lex(src)?)?)
}

/// How far a program gets: its characters, its layout, its grammar, or past all of them.
pub(crate) fn reach(src: &str) -> u8 {
    let Ok(toks) = lexer::lex(src) else { return 0 };
    let Ok(toks) = layout::apply(toks) else { return 1 };
    if parser::program(toks).is_err() { 2 } else { 3 }
}
