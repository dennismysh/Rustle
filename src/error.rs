//! Errors a person can act on: what went wrong, and where in the query.
use std::fmt;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Pos {
    pub line: u32,
    pub col: u32,
}

#[derive(Debug, Clone)]
pub enum Error {
    /// The text isn't a Rustle program.
    Parse(Pos, String),
    /// The program doesn't fit the schema or the rules.
    Type(Pos, String),
    /// Valid Rustle that this version can't run yet.
    Unsupported(String),
    /// The data doesn't match the schema.
    Data(String),
    /// What was asked for beside the query, such as a parameter or an option, is missing or wrong.
    Usage(String),
    /// A whole number or decimal left its range.
    Overflow(String),
    /// A limit on the run was passed.
    Limit(String),
    /// Reported by DataFusion or the operating system.
    Engine(String),
}

pub type Result<T> = std::result::Result<T, Error>;

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Error::Type(p, m) if p.line == 0 => write!(f, "type error: {m}"),
            Error::Parse(p, m) => write!(f, "syntax error at {}:{}: {m}", p.line, p.col),
            Error::Type(p, m) => write!(f, "type error at {}:{}: {m}", p.line, p.col),
            Error::Unsupported(m) => write!(f, "not supported yet: {m}"),
            Error::Data(m) => write!(f, "bad data: {m}"),
            Error::Usage(m) => write!(f, "{m}"),
            Error::Overflow(m) => write!(f, "overflow: {m}"),
            Error::Limit(m) => write!(f, "stopped: {m}"),
            Error::Engine(m) => write!(f, "engine error: {m}"),
        }
    }
}

impl std::error::Error for Error {}

/// Text of the errors raised while a plan runs, so they can be told apart from engine faults.
pub const REPEATED: &str = "a table has more than one row with the same key";
pub const OVERFLOW: &str = "rustle-overflow";

impl From<datafusion::error::DataFusionError> for Error {
    fn from(e: datafusion::error::DataFusionError) -> Self {
        if let datafusion::error::DataFusionError::External(x) = e.find_root()
            && let Some(e) = x.downcast_ref::<Error>()
        {
            return e.clone();
        }
        let text = e.to_string();
        if text.contains(OVERFLOW) {
            return Error::Overflow("a number in this query is too large to represent".into());
        }
        if text.contains(REPEATED) {
            return Error::Data(REPEATED.into());
        }
        Error::Engine(text)
    }
}
