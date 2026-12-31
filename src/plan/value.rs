//! Values while a query is being planned: trees whose leaves are DataFusion expressions.
//!
//! Records, options and nested sets never reach the engine until something needs them as data, so
//! adding a field or following a reference costs nothing by itself.
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::logical_expr::{Expr, LogicalPlan, lit};
use std::collections::HashMap;
use std::rc::Rc;

#[derive(Clone, Debug, PartialEq)]
pub enum Tag {
    Plain,
    /// Stored as the case's position, so cases sort in the order they were declared.
    Enum(String),
    /// Microseconds.
    Duration,
    /// Text that stands for itself in the result.
    Json,
}

#[derive(Clone, Debug)]
pub struct Scalar {
    pub e: Expr,
    pub dt: DataType,
    pub tag: Tag,
    /// The value may be NULL because arithmetic overflowed.
    pub risky: bool,
}

#[derive(Clone, Debug)]
pub enum Val {
    S(Scalar),
    /// The value inside a literal `none`, which nothing can read.
    Never,
    /// Whether there is a value, and the value. When there isn't, the value is meaningless.
    Opt(Expr, Box<Val>),
    Rec(Vec<Field>),
    /// A collection that hasn't been computed: rows, and which of them belong here.
    Nested(Nested),
    /// Rows of a table whose column equals this row's key.
    Many {
        table: String,
        via: String,
        key: Expr,
    },
    /// A collection that has been computed into an array.
    Array(Expr),
}

#[derive(Clone, Debug)]
pub struct Field {
    pub name: String,
    pub val: Val,
    /// A `many` field, left out when rows are compared or printed.
    pub virt: bool,
}

#[derive(Clone, Debug)]
pub struct Nested {
    pub rel: Rc<Rel>,
    /// Matched with `rel.link`; expressions over the enclosing row.
    pub out: Vec<Expr>,
}

/// A planned collection. Its rows are always distinct: no two agree on both `link` and `ident`.
#[derive(Clone, Debug)]
pub struct Rel {
    pub plan: LogicalPlan,
    pub row: Val,
    /// Columns saying which enclosing row each row belongs to. Empty for a collection of its own.
    pub link: Vec<Expr>,
    pub ident: Vec<Expr>,
    /// Set for lists. True means descending.
    pub order: Option<Vec<(Expr, bool)>>,
    /// How many of those were asked for. The others settle ties.
    pub asked: usize,
    /// References already followed, so each is joined once.
    pub followed: HashMap<(String, Expr), Val>,
    /// What rows were joined by, which is the same on both sides.
    pub equal: Vec<(Expr, Expr)>,
}

impl Rel {
    /// Whether no two rows can be the same in all of these columns.
    pub fn is_told_apart(&self, by: &[Expr]) -> bool {
        let mut known = by.to_vec();
        loop {
            let new = self.equal.iter().flat_map(|(a, b)| [(a, b), (b, a)]);
            let new = new.filter(|(a, b)| known.contains(a) && !known.contains(b)).map(|x| x.1.clone()).next();
            let Some(e) = new else { break };
            known.push(e);
        }
        self.ident.iter().all(|k| known.contains(k))
    }
}

impl Scalar {
    pub fn new(e: Expr, dt: DataType) -> Scalar {
        Scalar { e, dt, tag: Tag::Plain, risky: false }
    }
    pub fn bool(e: Expr, risky: bool) -> Scalar {
        Scalar { e, dt: DataType::Boolean, tag: Tag::Plain, risky }
    }
    pub fn with(&self, e: Expr) -> Scalar {
        Scalar { e, ..self.clone() }
    }
}

impl From<Scalar> for Val {
    fn from(s: Scalar) -> Val {
        Val::S(s)
    }
}

/// `is` says no more than that the value isn't NULL, so one column can hold both.
pub fn simple(is: &Expr, v: &Scalar) -> bool {
    !v.risky && matches!(is, Expr::IsNotNull(e) if **e == v.e)
}

pub fn yes(e: &Expr) -> bool {
    *e == lit(true)
}
pub fn no(e: &Expr) -> bool {
    *e == lit(false)
}

impl Val {
    pub fn none() -> Val {
        Val::Opt(lit(false), Val::Never.into())
    }
    /// An option held in one column that is NULL for `none`.
    pub fn nullable(s: Scalar) -> Val {
        Val::Opt(s.e.clone().is_not_null(), Val::S(s).into())
    }

    /// Rewrites every expression.
    pub fn map(&self, f: &mut impl FnMut(&Expr) -> Expr) -> Val {
        match self {
            Val::S(s) => Val::S(s.with(f(&s.e))),
            Val::Never => Val::Never,
            Val::Opt(is, v) => Val::Opt(f(is), v.map(f).into()),
            Val::Rec(fs) => Val::Rec(fs.iter().map(|x| Field { val: x.val.map(f), ..x.clone() }).collect()),
            Val::Nested(n) => Val::Nested(Nested { rel: n.rel.clone(), out: n.out.iter().map(f).collect() }),
            Val::Many { table, via, key } => Val::Many { table: table.clone(), via: via.clone(), key: f(key) },
            Val::Array(e) => Val::Array(f(e)),
        }
    }

    /// Gives a field that is always `none` the columns that it has in another record.
    pub fn fill(&mut self, other: &Val) {
        let (Val::Rec(fs), Val::Rec(others)) = (self, other) else { return };
        for f in fs {
            if let (Val::Opt(_, v), Some(Val::Opt(_, o))) =
                (&mut f.val, others.iter().find(|x| x.name == f.name).map(|x| &x.val))
                && matches!(**v, Val::Never)
            {
                **v = o.empty();
            }
        }
    }

    /// The same columns with nothing in them.
    fn empty(&self) -> Val {
        match self {
            Val::S(s) => match ScalarValue::try_from(&s.dt) {
                Ok(null) => Val::S(s.with(lit(null))),
                Err(_) => Val::Never,
            },
            Val::Opt(_, v) => Val::Opt(lit(false), v.empty().into()),
            Val::Rec(fs) => Val::Rec(fs.iter().map(|x| Field { val: x.val.empty(), ..x.clone() }).collect()),
            _ => Val::Never,
        }
    }

    /// Every expression, in a fixed order.
    pub fn leaves(&self) -> Vec<Expr> {
        let mut out = vec![];
        self.map(&mut |e| {
            out.push(e.clone());
            e.clone()
        });
        out
    }

    /// Values that can be read back from the row as they are, which decides whether its key survived.
    pub fn visible(&self, out: &mut Vec<Expr>) {
        match self {
            Val::S(s) => out.push(s.e.clone()),
            Val::Opt(is, v) => {
                if let Val::S(s) = &**v
                    && (simple(is, s) || yes(is))
                {
                    out.push(s.e.clone());
                }
            }
            Val::Rec(fs) => fs.iter().filter(|f| !f.virt).for_each(|f| f.val.visible(out)),
            _ => {}
        }
    }

    pub fn field(&self, n: &str) -> Option<&Val> {
        match self {
            Val::Rec(fs) => fs.iter().find(|f| f.name == n).map(|f| &f.val),
            _ => None,
        }
    }
}

pub fn has_columns(e: &Expr) -> bool {
    e.any_column_refs()
}

pub fn rename(e: &Expr, m: &HashMap<Expr, Expr>) -> Expr {
    e.clone()
        .transform_down(|x| {
            Ok(match m.get(&x) {
                Some(y) => Transformed::new(y.clone(), true, datafusion::common::tree_node::TreeNodeRecursion::Jump),
                None => Transformed::no(x),
            })
        })
        .expect("renaming can't fail")
        .data
}
