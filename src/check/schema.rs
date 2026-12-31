use super::types::*;
use crate::error::{Error, Pos, Result};
use crate::syntax::ast::{self, TypeExpr};

#[derive(Clone, Debug)]
pub struct Table {
    pub name: String,
    pub fields: Vec<(String, Ty)>,
    pub key: Vec<String>,
    pub many: Vec<(String, String, String)>,
    pub from: Option<String>,
    /// Fields whose stored column has another name, and that name.
    pub columns: Vec<(String, String)>,
    /// Its rows are a model's answers, which `rustle ask` saves.
    pub asked: bool,
}

#[derive(Clone, Debug, Default)]
pub struct Schema {
    pub enums: Vec<(String, Vec<String>)>,
    /// Names for plain types, and what each is made of.
    pub types: Vec<(String, Ty)>,
    pub tables: Vec<Table>,
}

/// The types that a program can give a name of its own.
pub const NAMEABLE: [&str; 5] = ["Int", "Decimal", "Text", "Date", "Instant"];

fn err<T>(pos: Pos, m: String) -> Result<T> {
    Err(Error::Type(pos, m))
}

impl Table {
    pub fn key_set(&self) -> Fields {
        self.key.iter().cloned().collect()
    }

    /// The name a field has where it's stored.
    pub fn column<'a>(&'a self, field: &'a str) -> &'a str {
        self.columns.iter().find(|c| c.0 == field).map_or(field, |c| &c.1)
    }
}

impl Schema {
    pub fn new(d: &ast::Program) -> Result<Schema> {
        let mut s = Schema { enums: d.enums.clone(), ..Schema::default() };
        for (n, of, pos) in &d.types {
            if NAMEABLE.iter().chain(&["Bool", "Duration", "Auto", "Json", "Vector", "Id"]).any(|t| t == n) {
                return err(*pos, format!("`{n}` is a type of Rustle's own; pick another name"));
            }
            if !NAMEABLE.contains(&of.as_str()) {
                let m = format!("a named type is made of `Int`, `Decimal`, `Text`, `Date` or `Instant`, not `{of}`");
                return err(*pos, m);
            }
            let of = s.ty(&TypeExpr::Name(*pos, of.clone()))?;
            s.types.push((n.clone(), of));
        }
        // Names first, so tables can refer to each other in any order.
        for t in &d.tables {
            s.tables.push(Table {
                name: t.name.clone(),
                fields: vec![],
                key: t.key.clone(),
                many: t.many.clone(),
                from: t.from.clone(),
                columns: t.columns.clone(),
                asked: d.asks.iter().any(|a| a.table == t.name),
            });
        }
        for (i, t) in d.tables.iter().enumerate() {
            if t.key.is_empty() {
                let m = format!("table `{}` needs a key; use `key row: Auto` if the data has none", t.name);
                return err(t.pos, m);
            }
            for (n, ty) in &t.fields {
                let ty = match ty {
                    TypeExpr::Name(_, id) if id == "Id" => Ty::Id(t.name.clone()),
                    ty => s.ty(ty)?,
                };
                let plain = if let Ty::Option(t) = &ty { t } else { &ty };
                if matches!(plain, Ty::Coll(_) | Ty::Record(_) | Ty::Option(_)) {
                    return Err(Error::Unsupported(format!("nested data in a stored column, as in `{}.{n}`", t.name)));
                }
                s.tables[i].fields.push((n.clone(), ty));
            }
            for k in &t.key {
                match s.tables[i].fields.iter().find(|f| f.0 == *k) {
                    None => return err(t.pos, format!("the key of `{}` names `{k}`, which isn't a field", t.name)),
                    Some((_, Ty::Option(_))) => return err(t.pos, format!("key field `{k}` can't be optional")),
                    Some((_, ty @ (Ty::Json | Ty::Vector))) => {
                        return err(t.pos, format!("key field `{k}` can't be `{ty}`"));
                    }
                    _ => {}
                }
            }
        }
        for t in &d.tables {
            for (n, of, via) in &t.many {
                let Some(ct) = s.table(of) else { return err(t.pos, format!("unknown table `{of}`")) };
                let vt = ct.fields.iter().find(|f| f.0 == *via).map(|f| match &f.1 {
                    Ty::Option(t) => (**t).clone(),
                    t => t.clone(),
                });
                if vt != Some(Ty::Id(t.name.clone())) && vt != Some(Ty::Loose(t.name.clone())) {
                    return err(t.pos, format!("`{of}.{via}` is not a reference to `{}`, as `{n}` needs", t.name));
                }
                if t.key.len() > 1 {
                    return Err(Error::Unsupported(format!(
                        "references to `{}`, whose key has several fields",
                        t.name
                    )));
                }
            }
        }
        // An id is what its table's key says it is. Keys that lead round in a circle never say it.
        for t in &s.tables {
            let next = |t: &Table| match &t.fields.iter().find(|f| f.0 == t.key[0]).unwrap().1 {
                Ty::Id(n) | Ty::Loose(n) if t.key.len() == 1 && *n != t.name => s.table(n),
                _ => None,
            };
            let mut at = next(t);
            for _ in &s.tables {
                if at.is_some_and(|a| a.name == t.name) {
                    let to = &next(t).unwrap().name;
                    let m = format!(
                        "the key of `{}` refers to `{to}`, whose key leads back to it, so nothing says what their ids \
                         are; make one of them an `Id`",
                        t.name
                    );
                    return err(d.tables.iter().find(|x| x.name == t.name).unwrap().pos, m);
                }
                at = at.and_then(next);
            }
        }
        for t in &s.tables {
            for (n, ty) in &t.fields {
                let plain = if let Ty::Option(t) = ty { t } else { ty };
                if let Ty::Id(r) | Ty::Loose(r) = plain
                    && s.table(r).unwrap().key.len() > 1
                {
                    let m = format!("`{}.{n}`: references to `{r}`, whose key has several fields", t.name);
                    return Err(Error::Unsupported(m));
                }
            }
        }
        Ok(s)
    }

    pub fn table(&self, n: &str) -> Option<&Table> {
        self.tables.iter().find(|t| t.name == n)
    }
    pub fn named(&self, n: &str) -> Option<Ty> {
        self.types.iter().find(|t| t.0 == n).map(|(n, t)| Ty::Named(n.clone(), t.clone().into()))
    }
    /// The schema as the data is stored, where names for plain types don't matter.
    pub fn base(&self) -> Schema {
        let mut s = self.clone();
        s.types.clear();
        for f in s.tables.iter_mut().flat_map(|t| &mut t.fields) {
            f.1 = f.1.base();
        }
        s
    }
    pub fn cases(&self, n: &str) -> &[String] {
        self.enums.iter().find(|e| e.0 == n).map_or(&[], |e| &e.1)
    }

    pub fn ty(&self, t: &TypeExpr) -> Result<Ty> {
        Ok(match t {
            TypeExpr::Option(t) => self.ty(t)?.opt(),
            TypeExpr::Set(t) => Ty::set(self.ty(t)?, []),
            TypeExpr::List(t) => Coll {
                list: true,
                elem: self.ty(t)?,
                keys: Default::default(),
                det: None,
                via: None,
                repeats: Default::default(),
                apart: None,
            }
            .into(),
            TypeExpr::Record(fs, _) => Ty::Record(Record {
                fields: fs.iter().map(|(n, t)| Ok((n.clone(), self.ty(t)?))).collect::<Result<_>>()?,
                virt: Fields::new(),
            }),
            TypeExpr::Loose(pos, n) => match self.table(n) {
                Some(_) => Ty::Loose(n.clone()),
                None => return err(*pos, format!("unknown table `{n}`")),
            },
            TypeExpr::Name(pos, n) => match n.as_str() {
                "Bool" => Ty::Bool,
                "Int" => Ty::Int,
                "Decimal" => Ty::Decimal,
                "Text" => Ty::Text,
                "Date" => Ty::Date,
                "Instant" => Ty::Instant,
                "Duration" => Ty::Duration,
                "Auto" => Ty::Auto,
                "Json" => Ty::Json,
                "Vector" => Ty::Vector,
                _ if self.enums.iter().any(|e| e.0 == *n) => Ty::Enum(n.clone()),
                _ if self.types.iter().any(|t| t.0 == *n) => self.named(n).unwrap(),
                _ if self.table(n).is_some() => Ty::Id(n.clone()),
                _ => return err(*pos, format!("unknown type `{n}`")),
            },
        })
    }

    /// The fields of a row, with `many` fields last. `None` when the type isn't a record.
    pub fn record(&self, t: &Ty) -> Option<Record> {
        match t {
            Ty::Record(r) => Some(r.clone()),
            Ty::Row(n) => {
                let t = self.table(n)?;
                let mut r = Record { fields: t.fields.clone(), virt: Fields::new() };
                for (f, of, via) in &t.many {
                    let many = Coll {
                        list: false,
                        elem: Ty::Row(of.clone()),
                        keys: [self.table(of)?.key_set()].into(),
                        det: Some(t.key_set()),
                        via: Some((via.clone(), t.key[0].clone())),
                        repeats: Default::default(),
                        apart: None,
                    };
                    r.fields.push((f.clone(), many.into()));
                    r.virt.insert(f.clone());
                }
                Some(r)
            }
            _ => None,
        }
    }

    /// The part of a type that can't be compared, if it has one: JSON can write one value in many ways, and vectors
    /// are only ever more or less alike.
    pub fn incomparable(&self, t: &Ty) -> Option<Ty> {
        match t {
            Ty::Json | Ty::Vector => Some(t.clone()),
            Ty::Option(t) => self.incomparable(t),
            Ty::Row(_) | Ty::Record(_) => self.record(t).unwrap().fields.iter().find_map(|f| self.incomparable(&f.1)),
            _ => None,
        }
    }

    /// The type both sides have, if they can stand in for each other.
    pub fn join(&self, a: &Ty, b: &Ty) -> Option<Ty> {
        match (a, b) {
            (Ty::Never, t) | (t, Ty::Never) => Some(t.clone()),
            (Ty::Int, Ty::Decimal) | (Ty::Decimal, Ty::Int) => Some(Ty::Decimal),
            (Ty::Id(x), Ty::Loose(y)) | (Ty::Loose(x), Ty::Id(y)) if x == y => Some(Ty::Loose(x.clone())),
            (Ty::Option(x), Ty::Option(y)) => Some(self.join(x, y)?.opt()),
            _ => self.same(a, b).then(|| a.clone()),
        }
    }

    /// The type of both records together, where a field that is always `none` in one takes its type from the other.
    pub fn filled(&self, a: &Ty, b: &Ty) -> Option<Ty> {
        let (Ty::Record(x), Ty::Record(y)) = (a, b) else { return None };
        let mut out = x.clone();
        for (n, t) in &mut out.fields {
            let u = &y.fields.iter().find(|f| f.0 == *n)?.1;
            match (&*t, u) {
                (Ty::Option(o), Ty::Option(_)) if **o == Ty::Never => *t = u.clone(),
                (Ty::Option(_), Ty::Option(o)) if **o == Ty::Never => {}
                _ if self.same(t, u) => {}
                _ => return None,
            }
        }
        (x.fields.len() == y.fields.len()).then_some(Ty::Record(out))
    }

    pub fn same(&self, a: &Ty, b: &Ty) -> bool {
        match (a, b) {
            (Ty::Row(x), Ty::Row(y)) if x == y => true,
            (Ty::Option(x), Ty::Option(y)) => self.same(x, y),
            (Ty::Coll(x), Ty::Coll(y)) => x.list == y.list && self.same(&x.elem, &y.elem),
            (Ty::Row(_) | Ty::Record(_), Ty::Row(_) | Ty::Record(_)) => {
                let real = |t| {
                    let r = self.record(t).unwrap();
                    let mut f: Vec<_> = r.fields.into_iter().filter(|f| !r.virt.contains(&f.0)).collect();
                    f.sort_by(|a, b| a.0.cmp(&b.0));
                    f
                };
                let (x, y) = (real(a), real(b));
                x.len() == y.len() && x.iter().zip(&y).all(|(p, q)| p.0 == q.0 && self.same(&p.1, &q.1))
            }
            _ => a == b,
        }
    }
}
