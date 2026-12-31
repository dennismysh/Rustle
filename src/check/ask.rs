//! What to ask a model about each row: `ask moods "How does the writer feel?" = reviews | select { … }`.
//!
//! A model can answer the same question in two ways, so no query asks one. The answers are a table like any other, which
//! `rustle ask` fills. Here the question is checked against that table: its key says which row an answer is about, and
//! its other fields are what to answer.
use super::{Checker, Rules, Schema, Ty, err};
use crate::core::Core;
use crate::error::{Error, Result};
use crate::syntax::ast::Program;
use std::collections::BTreeSet;

#[derive(Clone, Debug)]
pub struct Ask {
    pub table: String,
    pub question: String,
    /// The rows to ask about. Fields in the key of `table` name the row, and the model gets the others.
    pub rows: Core,
    pub ty: Ty,
    /// The fields of a row that the model gets.
    pub shown: Vec<(String, Ty)>,
    /// The fields to answer.
    pub answers: Vec<(String, Ty)>,
}

pub fn check(d: &Program, schema: &Schema, rules: &Rules, used: &mut BTreeSet<String>) -> Result<Vec<Ask>> {
    let mut asks = vec![];
    for a in &d.asks {
        let name = &a.table;
        let Some(t) = schema.table(name) else {
            return err(a.pos, format!("no table `{name}` to hold the answers; declare one"));
        };
        // The answers are for everyone, so they can't depend on parameters or on who is asking.
        let all = Program { main: None, params: vec![], ..d.clone() };
        let mut c = Checker::new(&all, schema.clone(), None);
        let (ty, rows, _) = c.expr(&a.rows, &[]).map_err(|e| open(d, e))?;
        used.append(&mut c.used);
        let row = if let Ty::Coll(k) = &ty { schema.record(&k.elem) } else { None };
        let Some(row) = row else {
            return err(a.rows.pos, format!("a model is asked about rows with named fields, and this is `{ty}`"));
        };
        let fields = row.fields.into_iter().filter(|f| !row.virt.contains(&f.0));
        let (key, shown): (Vec<_>, Vec<_>) = fields.partition(|f| t.key.contains(&f.0));
        for k in &t.key {
            let want = &t.fields.iter().find(|f| f.0 == *k).unwrap().1;
            let Some((_, have)) = key.iter().find(|f| f.0 == *k) else {
                let m = format!("each row needs `{k}`, the key of `{name}`, to say which row an answer is about");
                return err(a.rows.pos, m);
            };
            if !matches!(want.base(), Ty::Id(_) | Ty::Loose(_) | Ty::Int | Ty::Text | Ty::Date | Ty::Enum(_)) {
                return Err(Error::Unsupported(format!("answers with a key of type `{want}`")));
            }
            c.assignable(have, want, a.rows.pos, &format!("`{k}`"))?;
        }
        if let Some((n, _)) = shown.iter().find(|f| t.fields.iter().any(|g| g.0 == f.0)) {
            return err(a.rows.pos, format!("`{n}` is what the model should answer, so it can't be shown; rename one"));
        }
        if shown.is_empty() {
            return err(a.rows.pos, "there is nothing to show the model beside the key");
        }
        let answers: Vec<_> = t.fields.iter().filter(|f| !t.key.contains(&f.0)).cloned().collect();
        if answers.is_empty() {
            return err(a.pos, format!("`{name}` has no field to answer beside its key"));
        }
        for (n, ty) in &answers {
            let plain = if let Ty::Option(t) = ty { t } else { ty };
            if !matches!(plain.base(), Ty::Bool | Ty::Int | Ty::Decimal | Ty::Text | Ty::Date | Ty::Enum(_)) {
                let m = format!("a model's answer of type `{ty}`, as in `{name}.{n}`");
                return Err(Error::Unsupported(m));
            }
        }
        // All rows are asked about. An answer tells something of its row, so whoever can't see one can't see the other.
        if let Some(hidden) = rules.narrowed.first()
            && !rules.narrowed.contains(name)
        {
            let m = format!(
                "a rule hides rows of `{hidden}`, but anyone could read what a model said about them in `{name}`; give \
                 `{name}` a rule, or a required reference to the row that each answer is about"
            );
            return err(a.pos, m);
        }
        let base = |all: Vec<(String, Ty)>| all.into_iter().map(|(n, t)| (n, t.base())).collect();
        let (ty, shown, answers) = (ty.base(), base(shown), base(answers));
        asks.push(Ask { table: name.clone(), question: a.question.clone(), rows, ty, shown, answers });
    }
    Ok(asks)
}

/// Says why a name that the program does define is unknown here.
fn open(d: &Program, e: Error) -> Error {
    let Error::Type(pos, m) = e else { return e };
    let named = |n: &String| m.contains(&format!("unknown name `{n}`"));
    if d.params.iter().any(|p| named(&p.name)) || d.asking.iter().any(|a| named(&a.name)) {
        let m = format!("{m}; the answers are saved for everyone, so what to ask can't depend on who runs it, or how");
        return Error::Type(pos, m);
    }
    Error::Type(pos, m)
}
