use crate::error::Pos;

#[derive(Clone, Debug, PartialEq)]
pub enum Lit {
    Bool(bool),
    Int(i64),
    /// Unscaled digits and how many of them follow the point.
    Decimal(i128, u8),
    Text(String),
    /// Days since 1970-01-01.
    Date(i32),
    /// Microseconds since 1970-01-01T00:00:00Z.
    Instant(i64),
    /// Only as a parameter.
    Vector(Vec<f32>),
}

#[derive(Clone, Debug)]
pub struct Expr {
    pub pos: Pos,
    pub kind: ExprKind,
}

#[derive(Clone, Debug)]
pub enum ExprKind {
    Lit(Lit),
    Name(String),
    None,
    Some(Box<Expr>),
    /// `e.field`, or `e?.field` when the flag is set, and where the field's name is.
    Get(Box<Expr>, String, bool, Pos),
    Method(Box<Expr>, String, Vec<Expr>, Pos),
    Record(Vec<(String, Expr)>),
    Not(Box<Expr>),
    Neg(Box<Expr>),
    /// `e is some` when the flag is set, otherwise `e is none`.
    Is(Box<Expr>, bool),
    In(Box<Expr>, Box<Expr>),
    Bin(Op, Box<Expr>, Box<Expr>),
    If(Box<Expr>, Box<Expr>, Box<Expr>),
    Match(Box<Expr>, Vec<Arm>),
    Call(String, Vec<Expr>),
    /// `every 1.day from a to b`: how many of which unit, then the two ends.
    Every(u32, Unit, Box<Expr>, Box<Expr>),
    Pipe(Box<Expr>, Option<String>, Vec<Stage>),
}

/// The length of one step in time. The last two go by the calendar.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Unit {
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Year,
}

#[derive(Clone, Debug)]
pub struct Arm {
    /// Case names, each with the variable it binds.
    pub cases: Vec<(String, Option<String>)>,
    pub body: Expr,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Or,
    And,
    Eq,
    Ne,
    Lt,
    Gt,
    Le,
    Ge,
    Default,
    Add,
    Sub,
    Mul,
    Div,
}

impl Op {
    pub fn text(self) -> &'static str {
        use Op::*;
        match self {
            Or => "||",
            And => "&&",
            Eq => "==",
            Ne => "!=",
            Lt => "<",
            Gt => ">",
            Le => "<=",
            Ge => ">=",
            Default => "??",
            Add => "+",
            Sub => "-",
            Mul => "*",
            Div => "/",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetOp {
    Union,
    Minus,
    Intersect,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Agg {
    Count,
    Sum,
    Min,
    Max,
    Avg,
    Any,
    All,
    Empty,
}

#[derive(Clone, Debug)]
pub struct Stage {
    pub pos: Pos,
    pub kind: StageKind,
    /// Set when a stage follows this one's indented block without an `end`.
    pub dedent: bool,
}

#[derive(Clone, Debug)]
pub enum StageKind {
    Where(Expr),
    With(String, Expr),
    Select(Vec<(String, Expr)>),
    Group(Expr, String),
    Flatten(Expr, String),
    Distinct,
    Set(SetOp, Expr),
    Sort(Vec<(Expr, bool)>),
    Take(Expr),
    Skip(Expr),
    /// The name of the place, and whether rows that sort alike share one.
    Number(String, bool),
    First,
    Scan(String, Expr, Expr),
    Lag(String),
    Expand(Expr, Option<String>, Option<Expr>),
    Agg(Agg, Option<Expr>),
    Call(String, Vec<Expr>),
}

#[derive(Clone, Debug)]
pub enum TypeExpr {
    Name(Pos, String),
    Loose(Pos, String),
    Option(Box<TypeExpr>),
    Set(Box<TypeExpr>),
    List(Box<TypeExpr>),
    /// Fields, and whether `..` allows others.
    Record(Vec<(String, TypeExpr)>, bool),
}

#[derive(Clone, Debug)]
pub struct Table {
    pub pos: Pos,
    pub name: String,
    pub fields: Vec<(String, TypeExpr)>,
    pub key: Vec<String>,
    /// Field, the table it lists, and that table's reference back.
    pub many: Vec<(String, String, String)>,
    pub from: Option<String>,
    /// Fields whose stored column has another name, and that name.
    pub columns: Vec<(String, String)>,
}

#[derive(Clone, Debug)]
pub struct Param {
    pub name: String,
    pub ty: TypeExpr,
    pub default: Option<Expr>,
}

#[derive(Clone, Debug)]
pub struct Function {
    pub name: String,
    pub params: Vec<(String, TypeExpr)>,
    pub body: Expr,
}

/// A number with one agreed meaning, worked out from the rows of one table.
#[derive(Clone, Debug)]
pub struct Metric {
    pub pos: Pos,
    pub name: String,
    /// What it means, in the author's words.
    pub about: Option<String>,
    pub body: Expr,
}

/// Which rows of a table anyone gets to see.
#[derive(Clone, Debug)]
pub struct Rule {
    pub pos: Pos,
    pub table: String,
    pub test: Expr,
    /// How many functions, lets and metrics come before it. Those are all it can use, so that nothing written
    /// later, such as a query, can change what it means.
    pub after: [usize; 3],
}

/// What is known about whoever runs a query, such as `asking user { region: Text }`.
#[derive(Clone, Debug)]
pub struct Asking {
    pub pos: Pos,
    pub name: String,
    pub fields: Vec<(String, TypeExpr)>,
}

/// Something to ask a model about each row, such as `ask moods "How does the writer feel?" = reviews | select { … }`.
#[derive(Clone, Debug)]
pub struct Ask {
    pub pos: Pos,
    /// The table that holds the answers.
    pub table: String,
    pub question: String,
    /// What the model is shown, with the key of the answer beside it.
    pub rows: Expr,
}

/// `given orders = [ … ]`: the rows of a table, or the value of a parameter.
#[derive(Clone, Debug)]
pub struct Given {
    pub pos: Pos,
    pub name: String,
    pub value: Value,
}

/// `test "guests count too" { given …  expect … }`
#[derive(Clone, Debug)]
pub struct Test {
    pub pos: Pos,
    pub name: String,
    pub given: Vec<Given>,
    pub expect: Value,
}

/// A value written out in a test, where nothing is worked out.
#[derive(Clone, Debug)]
pub struct Value {
    pub pos: Pos,
    pub kind: ValueKind,
}

#[derive(Clone, Debug)]
pub enum ValueKind {
    None,
    Lit(Lit),
    /// The case of an enum.
    Word(String),
    Record(Vec<(Pos, String, Value)>),
    List(Vec<Value>),
}

#[derive(Clone, Debug, Default)]
pub struct Program {
    pub enums: Vec<(String, Vec<String>)>,
    /// `type Weight = Decimal`: its name, what it is made of, and where that stands.
    pub types: Vec<(String, String, Pos)>,
    pub tables: Vec<Table>,
    pub params: Vec<Param>,
    pub functions: Vec<Function>,
    pub lets: Vec<(String, Expr)>,
    pub metrics: Vec<Metric>,
    pub asking: Option<Asking>,
    pub rules: Vec<Rule>,
    pub asks: Vec<Ask>,
    /// What every test is given.
    pub given: Vec<Given>,
    pub tests: Vec<Test>,
    pub main: Option<Expr>,
}

impl Expr {
    /// How deep expressions stand inside each other here. In `a + b + c`, `a` is two deep.
    pub fn depth(&self) -> usize {
        use ExprKind::*;
        let most = |v: &[Expr]| v.iter().map(Expr::depth).max().unwrap_or(0);
        1 + match &self.kind {
            Lit(_) | Name(_) | None => 0,
            Some(a) | Get(a, ..) | Not(a) | Neg(a) | Is(a, _) => a.depth(),
            Method(a, _, v, _) => a.depth().max(most(v)),
            Record(v) => v.iter().map(|f| f.1.depth()).max().unwrap_or(0),
            In(a, b) | Bin(_, a, b) | Every(_, _, a, b) => a.depth().max(b.depth()),
            If(a, b, c) => a.depth().max(b.depth()).max(c.depth()),
            Match(a, arms) => arms.iter().map(|x| x.body.depth()).fold(a.depth(), usize::max),
            Call(_, v) => most(v),
            // Each stage holds the ones before it.
            Pipe(a, _, stages) => stages.iter().fold(a.depth(), |d, s| 1 + d.max(s.kind.depth())),
        }
    }
}

impl StageKind {
    fn depth(&self) -> usize {
        use StageKind::*;
        match self {
            Where(a) | With(_, a) | Group(a, _) | Flatten(a, _) | Set(_, a) | Take(a) | Skip(a) | Agg(_, Some(a)) => {
                a.depth()
            }
            Select(v) => v.iter().map(|f| f.1.depth()).max().unwrap_or(0),
            Sort(v) => v.iter().map(|k| k.0.depth()).max().unwrap_or(0),
            Scan(_, a, b) | Expand(a, _, Some(b)) => a.depth().max(b.depth()),
            Expand(a, _, None) => a.depth(),
            Call(_, v) => v.iter().map(Expr::depth).max().unwrap_or(0),
            Distinct | First | Lag(_) | Number(..) | Agg(_, None) => 0,
        }
    }
}
