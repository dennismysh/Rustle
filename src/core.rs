//! What a checked query means, with every name resolved to a slot.
//!
//! Nothing here knows about the surface syntax or about DataFusion.
use crate::syntax::ast::{Agg, Lit, Op, SetOp, Unit};

/// A variable. Each stage and each binding gets its own.
pub type Slot = usize;
pub type Fields = Vec<(String, Core)>;

#[derive(Clone, Debug)]
pub enum Core {
    Lit(Lit),
    /// An enum's name, and the case's position in it.
    Case(String, u32),
    None,
    Some(Box<Core>),
    Var(Slot),
    Param(String),
    Table(String),
    Get(Box<Core>, String),
    /// The row a reference points at.
    Deref(Box<Core>, String),
    /// The same for a loose reference: an option, since the row may be missing.
    DerefLoose(Box<Core>, String),
    Let(Slot, Box<Core>, Box<Core>),
    Record(Fields),
    If(Box<Core>, Box<Core>, Box<Core>),
    /// Value, result when `none`, variable and result when `some`.
    CaseOption(Box<Core>, Box<Core>, Slot, Box<Core>),
    CaseEnum(Box<Core>, Vec<(Vec<u32>, Core)>),
    Not(Box<Core>),
    Neg(Box<Core>),
    Bin(Op, Box<Core>, Box<Core>),
    /// A whole number of this many microseconds each, as a duration.
    Duration(Box<Core>, i64),
    Func(Func, Vec<Core>),
    /// A part of a JSON value, read as some type. The value may be an option.
    Json(Box<Core>, Vec<Step>, Read),
    /// The parts of a JSON list, or of an object if the flag is set. The value may be an option.
    Parts(Box<Core>, bool),
    /// The steps in time between two ends, each with its `start` and the `next` one. No steps if an end is `none`.
    Every(u32, Unit, Box<Core>, Box<Core>),

    Where(Box<Core>, Slot, Box<Core>),
    With(Box<Core>, Slot, String, Box<Core>),
    Select(Box<Core>, Slot, Fields),
    Group(Box<Core>, Slot, Box<Core>, String),
    /// The flag is set when the flattened value is an option.
    Flatten(Box<Core>, Slot, Box<Core>, String, bool),
    Distinct(Box<Core>),
    Set(SetOp, Box<Core>, Box<Core>),
    Sort(Box<Core>, Slot, Vec<(Core, bool)>),
    Take(Box<Core>, Box<Core>),
    Skip(Box<Core>, Box<Core>),
    /// Adds each row's place in the list. The flag is set if rows that sort alike share one.
    Number(Box<Core>, String, bool),
    First(Box<Core>),
    /// List, row, accumulator, field name, start, step.
    Scan(Box<Core>, Slot, Slot, String, Box<Core>, Box<Core>),
    Lag(Box<Core>, String),
    Expand(Box<Expand>),
    Fold(Agg, Box<Core>, Slot, Option<Box<Core>>),
}

#[derive(Clone, Debug)]
pub struct Expand {
    pub table: String,
    pub start: Core,
    pub row: Slot,
    pub step: Core,
    pub depth: Option<String>,
    pub limit: Option<Core>,
}

/// One step into a JSON value.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Step {
    Field(String),
    /// Counting from zero.
    At(u32),
}

/// What to make of a JSON value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Read {
    /// JSON still, and `null` if nothing is there.
    Json,
    Text,
    Int,
    /// With this many digits after the point.
    Decimal(u8),
    Bool,
    Date,
    Instant,
    /// The kind of value it is, as a word.
    Kind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Func {
    Month,
    Year,
    Lower,
    Upper,
    Trim,
    /// The day of a moment, in UTC.
    Date,
    /// Characters in a text.
    Length,
    /// Part of a text, from a character on, counting from 1.
    Substring,
    /// Whether a text has a form such as `a%b_`.
    Like,
    /// What a text says, `none` if it says something else.
    Read(Read),
    Text,
    Contains,
    StartsWith,
    EndsWith,
    /// The value itself, from someone who knows that a total counts it more than once.
    Repeated,
    /// How far apart two vectors are.
    Near,
    /// How many words of a text stand in another.
    Mentions,
    /// Division with this many digits after the point.
    Divide(u8),
}
