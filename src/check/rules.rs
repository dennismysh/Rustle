//! Rules in the schema about which rows anyone gets to see: `orders visible where region == user.region`.
//!
//! A rule changes what a table is, before a query sees it. What is left is a world of its own, where every required
//! reference still finds its row, so a row that needs a hidden row is hidden too.
use super::{Checker, Schema, Scope, Ty, err};
use crate::core::{Core, Slot};
use crate::error::{Error, Result};
use crate::syntax::ast::Program;
use std::collections::BTreeSet;

#[derive(Clone, Debug, Default)]
pub struct Rules {
    /// The table, the variable for its row, and the test a row has to pass.
    pub tests: Vec<(String, Slot, Core)>,
    /// Tables that can lose rows, by a rule of their own or because they need rows of such a table.
    pub narrowed: BTreeSet<String>,
}

impl Rules {
    pub fn of(&self, table: &str) -> Option<&(String, Slot, Core)> {
        self.tests.iter().find(|t| t.0 == table)
    }
}

type Asking = Option<(String, Vec<(String, Ty)>)>;

/// The parameter that holds a fact about whoever is asking. No parameter of a query can have a dot in its name.
pub fn hidden_name(asking: &str, field: &str) -> String {
    format!("{asking}.{field}")
}

pub fn hidden(asking: &Asking) -> Vec<(String, Ty)> {
    let Some((name, fields)) = asking else { return vec![] };
    fields.iter().map(|(f, t)| (hidden_name(name, f), t.clone())).collect()
}

pub fn asking(d: &Program, schema: &Schema) -> Result<Asking> {
    let Some(a) = &d.asking else { return Ok(None) };
    let mut fields = vec![];
    for (n, t) in &a.fields {
        let t = schema.ty(t)?;
        use Ty::*;
        let plain = if let Option(t) = &t { t } else { &t };
        if !matches!(plain, Bool | Int | Decimal | Text | Date | Instant | Enum(_) | Id(_) | Loose(_)) {
            return err(a.pos, format!("`{}.{n}` must be one plain value, not `{t}`", a.name));
        }
        fields.push((n.clone(), t));
    }
    Ok(Some((a.name.clone(), fields)))
}

pub fn check(d: &Program, schema: &Schema, asking: &Asking, used: &mut BTreeSet<String>) -> Result<Rules> {
    let mut rules = Rules::default();
    for r in &d.rules {
        if schema.table(&r.table).is_none() {
            return err(r.pos, format!("no table `{}`", r.table));
        }
        // Only what came before, and no parameters: whoever writes the query chooses those.
        let mut before = Program { main: None, rules: vec![], params: vec![], ..d.clone() };
        before.functions.truncate(r.after[0]);
        before.lets.truncate(r.after[1]);
        before.metrics.truncate(r.after[2]);
        let mut c = Checker::new(&before, schema.clone(), asking.clone());
        c.rule = true;
        c.shows = true;
        let slot = c.slot();
        let row = Ty::Row(r.table.clone());
        let (t, test, _) = c.expr(&r.test, &[Scope::Row(row, slot)]).map_err(|e| late(d, e))?;
        c.want(&t, &Ty::Bool, r.test.pos, &format!("the rule for `{}`", r.table))?;
        used.append(&mut c.used);
        rules.tests.push((r.table.clone(), slot, test));
    }
    rules.narrowed = narrowed(schema, &rules)?;
    Ok(rules)
}

/// Says why a name that the program does define is unknown to a rule.
fn late(d: &Program, e: Error) -> Error {
    let Error::Type(pos, m) = e else { return e };
    let named = |n: &String| m.contains(&format!("unknown name `{n}`")) || m.contains(&format!("no function `{n}`"));
    if d.params.iter().any(|p| named(&p.name)) {
        let m = format!("{m}; a rule can't use a `param`, since the query's author picks its value; use `asking`");
        return Error::Type(pos, m);
    }
    let mut later = d.lets.iter().map(|l| &l.0).chain(d.functions.iter().map(|f| &f.name));
    if later.any(named) {
        return Error::Type(pos, format!("{m}; a rule can only use what is defined before it"));
    }
    Error::Type(pos, m)
}

/// The tables that a table's rows can't do without, each with the field that refers there.
pub fn needs<'a>(schema: &'a Schema, table: &'a str) -> impl Iterator<Item = (&'a String, &'a String)> {
    let t = schema.table(table).unwrap();
    // `key id: Id` is the row's own name.
    let own = move |n: &String, to: &str| to == table && t.key == [n.clone()];
    t.fields.iter().filter_map(move |(n, ty)| match ty {
        Ty::Id(to) if !own(n, to) => Some((n, to)),
        _ => None,
    })
}

fn narrowed(schema: &Schema, rules: &Rules) -> Result<BTreeSet<String>> {
    let mut found: BTreeSet<String> = rules.tests.iter().map(|t| t.0.clone()).collect();
    loop {
        let more = schema.tables.iter().filter(|t| !found.contains(&t.name));
        let more: Vec<_> = more.filter(|t| needs(schema, &t.name).any(|(_, to)| found.contains(to))).collect();
        if more.is_empty() {
            break;
        }
        found.extend(more.iter().map(|t| t.name.clone()));
    }
    // Take away tables that need no other one of these, until none are left or the rest go round in a circle.
    let mut left = found.clone();
    loop {
        let free = |t: &String| !needs(schema, t).any(|(_, to)| left.contains(to));
        let Some(t) = left.iter().find(|t| free(t)).cloned() else { break };
        left.remove(&t);
    }
    if let Some(t) = left.iter().find(|t| needs(schema, t).any(|(_, to)| to == *t)).or(left.first()) {
        return Err(Error::Unsupported(format!(
            "a rule that hides rows of `{t}`, whose required references lead back to `{t}` itself; make one of them \
             optional with `?`"
        )));
    }
    Ok(found)
}
