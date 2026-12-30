use crate::error::{Error, Pos, Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Ident,
    Num,
    Str,
    Date,
    Instant,
    Op,
    /// Marks a stage that follows an indented block, so `end` can be demanded where it is ambiguous.
    Dedent,
    End,
}

#[derive(Clone, Debug)]
pub struct Token {
    pub kind: Kind,
    pub text: String,
    pub pos: Pos,
    /// The line's indentation used a tab.
    pub tab: bool,
}

impl Token {
    pub fn is(&self, s: &str) -> bool {
        matches!(self.kind, Kind::Ident | Kind::Op) && self.text == s
    }
}

const OPS: [&str; 11] = ["??", "?.", "=>", "==", "!=", "<=", ">=", "&&", "||", "..", "|"];

pub fn lex(src: &str) -> Result<Vec<Token>> {
    let mut out = vec![];
    for (n, line) in src.lines().enumerate() {
        lex_line(n, line, &mut out)?;
    }
    Ok(out)
}

/// The tokens of a text that may have lines nobody can read. Such a line gives those before the trouble.
pub fn lex_most(src: &str) -> Vec<Token> {
    let mut out = vec![];
    for (n, line) in src.lines().enumerate() {
        _ = lex_line(n, line, &mut out);
    }
    out
}

fn lex_line(n: usize, line: &str, out: &mut Vec<Token>) -> Result<()> {
    let b = line.as_bytes();
    let tab = line[..line.len() - line.trim_start().len()].contains('\t');
    let mut i = 0;
    while i < b.len() {
        let pos = Pos { line: n as u32 + 1, col: i as u32 + 1 };
        let rest = &line[i..];
        let c = rest.chars().next().unwrap();
        if c.is_whitespace() {
            i += c.len_utf8();
            continue;
        }
        if rest.starts_with("//") {
            break;
        }
        let run =
            |from: usize, ok: &dyn Fn(char) -> bool| rest[from..].find(|c| !ok(c)).map_or(rest.len(), |k| k + from);
        let (kind, len) = if c == '"' {
            match rest[1..].find('"') {
                Some(k) => (Kind::Str, k + 2),
                None => return Err(Error::Parse(pos, "this text has no closing quote".into())),
            }
        } else if c == '@' {
            let len = run(1, &|c| c.is_ascii_alphanumeric() || "-:.".contains(c));
            (if rest[..len].contains('T') { Kind::Instant } else { Kind::Date }, len)
        } else if c.is_ascii_digit() {
            let mut len = run(0, &|c| c.is_ascii_digit());
            if rest[len..].starts_with('.') && rest[len + 1..].starts_with(|c: char| c.is_ascii_digit()) {
                len = run(len + 1, &|c| c.is_ascii_digit());
            }
            (Kind::Num, len)
        } else if c.is_ascii_alphabetic() || c == '_' {
            (Kind::Ident, run(0, &|c| c.is_ascii_alphanumeric() || c == '_'))
        } else if let Some(op) = OPS.iter().find(|o| rest.starts_with(**o)) {
            (Kind::Op, op.len())
        } else if "{}()[],:.=<>!+-*/?".contains(c) {
            (Kind::Op, 1)
        } else {
            return Err(Error::Parse(pos, format!("unexpected `{c}`")));
        };
        out.push(Token { kind, text: rest[..len].to_string(), pos, tab });
        i += len;
    }
    Ok(())
}
