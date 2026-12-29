//! Text to syntax tree: lexer, optional indentation layout, parser.
pub mod ast;
mod layout;
mod lexer;
pub mod literal;
mod parser;

use crate::error::Result;

/// Parses a program written with braces, with indentation, or with both.
pub fn parse(src: &str) -> Result<ast::Program> {
    parser::program(layout::apply(lexer::lex(src)?)?)
}
