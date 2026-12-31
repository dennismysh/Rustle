use super::repeat::Repeats;
use std::collections::BTreeSet;
use std::fmt;

pub type Fields = BTreeSet<String>;

#[derive(Clone, Debug, PartialEq)]
pub enum Ty {
    Bool,
    Int,
    Decimal,
    Text,
    Date,
    Instant,
    Duration,
    Auto,
    /// Data whose shape isn't known.
    Json,
    /// Numbers that stand for the meaning of something.
    Vector,
    /// The type of the value inside `none`, which joins with anything.
    Never,
    Enum(String),
    /// A type that the program named, and the plain one it is made of.
    Named(String, Box<Ty>),
    Id(String),
    Loose(String),
    Option(Box<Ty>),
    /// A stored row, whose fields are looked up in the schema.
    Row(String),
    Record(Record),
    Coll(Box<Coll>),
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct Record {
    pub fields: Vec<(String, Ty)>,
    /// `many` fields, which are stored nowhere and ignored when rows are compared.
    pub virt: Fields,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Coll {
    pub list: bool,
    pub elem: Ty,
    /// Each entry is a set of field paths that no two elements share.
    pub keys: BTreeSet<Fields>,
    /// Paths in the enclosing row that decide which collection an element belongs to.
    pub det: Option<Fields>,
    /// A path in the element, and the path in the enclosing row it always equals.
    pub via: Option<(String, String)>,
    /// Fields whose value can stand in several elements, so a total would count it more than once.
    pub repeats: Repeats,
    /// What repeats once several collections like this one are put together, each from another row. Set where rows were
    /// merged by `group` or `distinct`: a product that stands once in each order can still stand in many orders, so the
    /// keys don't hold there either.
    pub apart: Option<Repeats>,
}

impl Ty {
    pub fn opt(self) -> Ty {
        Ty::Option(Box::new(self))
    }
    pub fn set(elem: Ty, keys: impl IntoIterator<Item = Fields>) -> Ty {
        Coll {
            list: false,
            elem,
            keys: keys.into_iter().collect(),
            det: None,
            via: None,
            repeats: Repeats::new(),
            apart: None,
        }
        .into()
    }
    pub fn is_num(&self) -> bool {
        matches!(self, Ty::Int | Ty::Decimal) || matches!(self, Ty::Named(_, t) if t.is_num())
    }
    /// The same type without names for plain types, which only matter while a program is checked.
    pub fn base(&self) -> Ty {
        match self {
            Ty::Named(_, t) => (**t).clone(),
            Ty::Option(t) => t.base().opt(),
            Ty::Record(r) => {
                let fields = r.fields.iter().map(|(n, t)| (n.clone(), t.base())).collect();
                Ty::Record(Record { fields, virt: r.virt.clone() })
            }
            Ty::Coll(c) => Coll { elem: c.elem.base(), ..(**c).clone() }.into(),
            t => t.clone(),
        }
    }
}

impl From<Coll> for Ty {
    fn from(c: Coll) -> Ty {
        Ty::Coll(Box::new(c))
    }
}

impl fmt::Display for Ty {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Ty::Enum(n) | Ty::Row(n) | Ty::Named(n, _) => write!(f, "{n}"),
            Ty::Id(t) => write!(f, "Id<{t}>"),
            Ty::Loose(t) => write!(f, "loose {t}"),
            Ty::Option(t) => write!(f, "{t}?"),
            Ty::Record(r) => {
                write!(f, "{{ ")?;
                let shown = r.fields.iter().filter(|x| !r.virt.contains(&x.0));
                for (i, (n, t)) in shown.enumerate() {
                    write!(f, "{}{n}: {t}", if i > 0 { ", " } else { "" })?;
                }
                write!(f, " }}")
            }
            Ty::Coll(c) if c.list => write!(f, "[ {} ]", c.elem),
            Ty::Coll(c) => write!(f, "{{ {} }}", c.elem),
            t => write!(f, "{t:?}"),
        }
    }
}
