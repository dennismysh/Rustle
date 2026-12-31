//! Testing a text once for all rows that have it.
//!
//! Files store each distinct text once and a small number for each row, see `codes.rs`. A test that looks at nothing but
//! such a text has the same answer wherever the text comes up, so its answers are worked out for the distinct texts, and
//! rows look theirs up by number.
use super::group::Phys;
use datafusion::arrow::array::*;
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::{cast, concat};
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema};
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{Result, internal_err};
use datafusion::logical_expr::{ColumnarValue, Operator};
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, LikeExpr, Literal, NotExpr,
};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};

/// The distinct texts of so many parts of files are remembered, with their answers. Each thread reads one at a time.
const REMEMBER: usize = 64;

/// A test of one column of codes.
#[derive(Debug)]
pub struct Once {
    /// The codes.
    column: Phys,
    /// The test for the texts themselves, which are the only column it sees.
    test: Phys,
    /// The type of text that `test` expects.
    text: DataType,
    /// Texts, and whether each of them passes. The last answer is for a missing text.
    known: Mutex<Vec<(ArrayRef, Arc<Vec<bool>>)>>,
}

/// The column that a test is about, if there is only one and nothing can go wrong for a text that no row has.
pub fn only_column(test: &Phys) -> Option<usize> {
    use Operator::*;
    let fine = |e: &Phys| {
        let sure = |op: &Operator| matches!(op, Eq | NotEq | Lt | LtEq | Gt | GtEq | And | Or);
        e.is::<Column>()
            || e.is::<Literal>()
            || e.is::<LikeExpr>()
            || e.is::<InListExpr>()
            || e.is::<IsNullExpr>()
            || e.is::<IsNotNullExpr>()
            || e.is::<NotExpr>()
            || e.downcast_ref::<BinaryExpr>().is_some_and(|b| sure(b.op()))
            || e.downcast_ref::<ScalarFunctionExpr>()
                .is_some_and(|f| matches!(f.name(), "contains" | "starts_with" | "ends_with"))
    };
    let columns = collect_columns(test);
    let odd = test.exists(|e| Ok(!fine(e))).unwrap_or(true);
    if odd || columns.len() != 1 { None } else { columns.iter().next().map(|c| c.index()) }
}

impl Once {
    /// `test` may only read this column.
    pub fn new(column: Phys, test: Phys, text: DataType) -> Once {
        Once { column, test, text, known: Default::default() }
    }

    fn answers(&self, texts: &ArrayRef) -> Result<Arc<Vec<bool>>> {
        let mut known = self.known.lock().unwrap();
        if let Some((_, a)) = known.iter().find(|(t, _)| Arc::ptr_eq(t, texts)) {
            return Ok(a.clone());
        }
        let missing = new_null_array(&self.text, 1);
        let all = concat(&[cast(texts, &self.text)?.as_ref(), missing.as_ref()])?;
        let schema = Schema::new(vec![Field::new("text", self.text.clone(), true)]);
        let n = all.len();
        let passes = self.test.evaluate(&RecordBatch::try_new(Arc::new(schema), vec![all])?)?.into_array(n)?;
        // A test that can't tell doesn't let a row pass either.
        let passes = Arc::new(passes.as_boolean().iter().map(|p| p == Some(true)).collect::<Vec<_>>());
        if known.len() == REMEMBER {
            known.remove(0);
        }
        known.push((texts.clone(), passes.clone()));
        Ok(passes)
    }
}

impl PartialEq for Once {
    fn eq(&self, other: &Self) -> bool {
        self.column.eq(&other.column) && self.test.eq(&other.test) && self.text == other.text
    }
}
impl Eq for Once {}
impl Hash for Once {
    fn hash<H: Hasher>(&self, h: &mut H) {
        self.column.hash(h);
        self.test.hash(h);
    }
}
impl fmt::Display for Once {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "once({})", self.test)
    }
}

impl PhysicalExpr for Once {
    fn data_type(&self, _: &Schema) -> Result<DataType> {
        Ok(DataType::Boolean)
    }
    fn nullable(&self, _: &Schema) -> Result<bool> {
        Ok(false)
    }
    fn evaluate(&self, b: &RecordBatch) -> Result<ColumnarValue> {
        let column = self.column.evaluate(b)?.into_array(b.num_rows())?;
        let Some(column) = column.as_dictionary_opt::<Int32Type>() else {
            return internal_err!("a column of texts where codes were expected");
        };
        let passes = self.answers(column.values())?;
        let missing = passes.len() - 1;
        let codes = column.keys().values();
        let has = match column.keys().nulls() {
            None => BooleanBuffer::collect_bool(codes.len(), |i| passes[codes[i] as usize]),
            Some(n) => BooleanBuffer::collect_bool(codes.len(), |i| {
                passes[if n.is_valid(i) { codes[i] as usize } else { missing }]
            }),
        };
        Ok(ColumnarValue::Array(Arc::new(BooleanArray::new(has, None))))
    }
    fn children(&self) -> Vec<&Phys> {
        vec![&self.column]
    }
    fn with_new_children(self: Arc<Self>, mut c: Vec<Phys>) -> Result<Phys> {
        Ok(Arc::new(Once::new(c.pop().unwrap(), self.test.clone(), self.text.clone())))
    }
    fn fmt_sql(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{self}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::physical_expr::expressions::lit;

    #[test]
    fn rows_get_the_answer_for_their_text() {
        let col = Arc::new(Column::new("text", 0)) as Phys;
        let is_a = Arc::new(BinaryExpr::new(col.clone(), Operator::Eq, lit("a"))) as Phys;
        let none = Arc::new(IsNullExpr::new(col.clone())) as Phys;
        let either = Arc::new(BinaryExpr::new(is_a.clone(), Operator::Or, none)) as Phys;
        let not_a = Arc::new(NotExpr::new(is_a.clone())) as Phys;
        let rows: Int32DictionaryArray = [Some("a"), None, Some("b"), Some("a"), None, Some("c")].into_iter().collect();
        let schema = Arc::new(Schema::new(vec![Field::new("text", rows.data_type().clone(), true)]));
        let b = RecordBatch::try_new(schema, vec![Arc::new(rows)]).unwrap();
        for (test, want) in [
            (is_a, [true, false, false, true, false, false]),
            (either, [true, true, false, true, true, false]),
            (not_a, [false, false, true, false, false, true]),
        ] {
            assert_eq!(only_column(&test), Some(0));
            let once = Once::new(col.clone(), test, DataType::Utf8);
            for _ in 0..2 {
                let got = once.evaluate(&b).unwrap().into_array(6).unwrap();
                assert_eq!(got.as_boolean().iter().collect::<Vec<_>>(), want.map(Some));
            }
        }
    }
}
