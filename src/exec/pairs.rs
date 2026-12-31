//! Grouping by several short texts at once.
//!
//! Files store such columns as codes, see `codes.rs`. Two codes make one, so rows find their group in one step, without
//! any of the texts being looked at. That one stands for all texts written one after the other, which is what the
//! groups know as their key, and [`Piece`] takes them apart again in the end.
use super::group::{GroupExec, Phys, Plan, column, down, uses};
use super::odds;
use datafusion::arrow::array::*;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Int32Type, Schema};
use datafusion::common::{Result, internal_datafusion_err};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::cache::cache_manager::FileMetadataCache;
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use std::fmt::{self, Write};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};

/// Codes for this many texts are made ahead of time, whether they come up or not.
const MOST: usize = 1 << 12;
/// So many codes are remembered, one for each thread that reads a different part of a file.
const REMEMBER: usize = 64;

/// All texts of a row in one.
#[derive(Debug)]
pub struct Together {
    texts: Vec<Phys>,
    /// The texts of each column that the last codes stood for, and all of them put together.
    known: Mutex<Vec<(Vec<ArrayRef>, ArrayRef)>>,
}

impl Together {
    pub fn new(texts: Vec<Phys>) -> Together {
        Together { texts, known: Default::default() }
    }
    pub fn texts(&self) -> &[Phys] {
        &self.texts
    }

    /// One code for each row, where there are few texts.
    fn codes(&self, columns: &[ArrayRef]) -> Result<Option<ArrayRef>> {
        let coded: Option<Vec<_>> = columns.iter().map(|c| c.as_dictionary_opt::<Int32Type>()).collect();
        let Some(coded) = coded else { return Ok(None) };
        // One more in each column stands for a missing text.
        let sizes: Vec<usize> = coded.iter().map(|c| c.values().len() + 1).collect();
        if sizes.iter().try_fold(1, |a: usize, b| a.checked_mul(*b)).is_none_or(|n| n > MOST) {
            return Ok(None);
        }
        let mut codes = vec![0i32; columns[0].len()];
        for (c, size) in coded.iter().zip(&sizes) {
            let (size, none) = (*size as i32, *size as i32 - 1);
            let new = c.keys().values();
            match c.keys().nulls() {
                None => codes.iter_mut().zip(new).for_each(|(a, b)| *a = *a * size + b),
                Some(n) => {
                    codes.iter_mut().enumerate().for_each(|(i, a)| {
                        *a = *a * size + if n.is_valid(i) { new[i] } else { none };
                    });
                }
            }
        }
        let texts: Vec<ArrayRef> = coded.iter().map(|c| c.values().clone()).collect();
        let same = |k: &[ArrayRef]| k.iter().zip(&texts).all(|(a, b)| Arc::ptr_eq(a, b));
        let known = self.known.lock().unwrap().iter().find(|k| same(&k.0)).map(|k| k.1.clone());
        let all = match known {
            Some(all) => all,
            None => {
                let views = texts.iter().map(|t| cast(t, &DataType::Utf8View)).collect::<Result<Vec<_>, _>>()?;
                let views: Vec<_> = views.iter().map(|v| v.as_string_view()).collect();
                let mut all = StringBuilder::new();
                for code in 0..sizes.iter().product() {
                    let mut above: usize = sizes.iter().product();
                    for (v, size) in views.iter().zip(&sizes) {
                        above /= size;
                        let at = code / above % size;
                        write(&mut all, (at < v.len() && v.is_valid(at)).then(|| v.value(at)));
                    }
                    all.append_value("");
                }
                let all: ArrayRef = Arc::new(all.finish());
                let mut known = self.known.lock().unwrap();
                if known.len() == REMEMBER {
                    known.remove(0);
                }
                known.push((texts, all.clone()));
                all
            }
        };
        Ok(Some(Arc::new(Int32DictionaryArray::try_new(codes.into(), all)?)))
    }
}

/// Adds a text to those of its row. Its length comes first, so that no two rows look alike by accident.
fn write(to: &mut StringBuilder, text: Option<&str>) {
    let done = match text {
        Some(t) => write!(to, "{} {t}", t.len()),
        None => to.write_str("- "),
    };
    done.expect("there is always room for more text");
}

/// The `i`-th of the texts in one.
fn read(mut all: &str, i: usize) -> Option<Option<&str>> {
    for at in 0.. {
        let (size, rest) = all.split_once(' ')?;
        let size = if size == "-" { None } else { Some(size.parse().ok()?) };
        let (text, rest) = rest.split_at_checked(size.unwrap_or(0))?;
        if at == i {
            return Some(size.map(|_| text));
        }
        all = rest;
    }
    None
}

impl PartialEq for Together {
    fn eq(&self, other: &Self) -> bool {
        self.texts == other.texts
    }
}
impl Eq for Together {}
impl Hash for Together {
    fn hash<H: Hasher>(&self, h: &mut H) {
        self.texts.hash(h);
    }
}
impl fmt::Display for Together {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let texts: Vec<_> = self.texts.iter().map(|t| t.to_string()).collect();
        write!(f, "together({})", texts.join(", "))
    }
}

impl PhysicalExpr for Together {
    /// It's codes where that can be had. Groups take either.
    fn data_type(&self, _: &Schema) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn nullable(&self, _: &Schema) -> Result<bool> {
        Ok(false)
    }
    fn evaluate(&self, b: &RecordBatch) -> Result<ColumnarValue> {
        let columns = self.texts.iter().map(|t| t.evaluate(b)?.into_array(b.num_rows())).collect::<Result<Vec<_>>>()?;
        if let Some(codes) = self.codes(&columns)? {
            return Ok(ColumnarValue::Array(codes));
        }
        let views = columns.iter().map(|c| cast(c, &DataType::Utf8View)).collect::<Result<Vec<_>, _>>()?;
        let views: Vec<_> = views.iter().map(|v| v.as_string_view()).collect();
        let mut all = StringBuilder::new();
        for i in 0..b.num_rows() {
            views.iter().for_each(|v| write(&mut all, v.is_valid(i).then(|| v.value(i))));
            all.append_value("");
        }
        Ok(ColumnarValue::Array(Arc::new(all.finish())))
    }
    fn children(&self) -> Vec<&Phys> {
        self.texts.iter().collect()
    }
    fn with_new_children(self: Arc<Self>, c: Vec<Phys>) -> Result<Phys> {
        Ok(Arc::new(Together::new(c)))
    }
    fn fmt_sql(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{self}")
    }
}

/// One of the texts that [`Together`] made one of.
#[derive(Debug)]
pub struct Piece {
    pub all: Phys,
    pub at: usize,
    pub data_type: DataType,
}

impl PartialEq for Piece {
    fn eq(&self, other: &Self) -> bool {
        self.all.eq(&other.all) && self.at == other.at && self.data_type == other.data_type
    }
}
impl Eq for Piece {}
impl Hash for Piece {
    fn hash<H: Hasher>(&self, h: &mut H) {
        self.all.hash(h);
        self.at.hash(h);
    }
}
impl fmt::Display for Piece {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "piece({}, {})", self.all, self.at)
    }
}

impl PhysicalExpr for Piece {
    fn data_type(&self, _: &Schema) -> Result<DataType> {
        Ok(self.data_type.clone())
    }
    fn nullable(&self, _: &Schema) -> Result<bool> {
        Ok(true)
    }
    fn evaluate(&self, b: &RecordBatch) -> Result<ColumnarValue> {
        let all = cast(&self.all.evaluate(b)?.into_array(b.num_rows())?, &DataType::Utf8View)?;
        let mut texts = StringViewBuilder::with_capacity(all.len());
        for all in all.as_string_view() {
            let text = all.and_then(|t| read(t, self.at));
            texts.append_option(text.ok_or_else(|| internal_datafusion_err!("a key without its texts"))?);
        }
        let texts: ArrayRef = Arc::new(texts.finish());
        Ok(ColumnarValue::Array(cast(&texts, &self.data_type)?))
    }
    fn children(&self) -> Vec<&Phys> {
        vec![&self.all]
    }
    fn with_new_children(self: Arc<Self>, mut c: Vec<Phys>) -> Result<Phys> {
        Ok(Arc::new(Piece { all: c.pop().unwrap(), at: self.at, data_type: self.data_type.clone() }))
    }
    fn fmt_sql(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{self}")
    }
}

/// Whether some columns come straight from a file that has codes for them, with few texts between them.
pub fn are_short(rows: &Plan, columns: &[usize], files: &FileMetadataCache) -> bool {
    fn untouched(p: &Plan, i: usize) -> bool {
        if let Some(x) = down::<ProjectionExec>(p) {
            return column(&x.expr()[i].expr).is_some_and(|from| untouched(x.input(), from));
        }
        if let Some(f) = down::<FilterExec>(p) {
            let from = f.projection().as_ref().map_or(i, |p| p[i]);
            return !uses(f.predicate(), from) && untouched(f.input(), from);
        }
        down::<DataSourceExec>(p).is_some()
    }
    columns.iter().all(|i| untouched(rows, *i))
        && odds::distinct(rows, columns, files).is_some_and(|d| d.iter().product::<f64>() < MOST as f64 / 4.0)
}

/// The texts that groups go by, if there are several.
pub fn together(g: &GroupExec) -> Option<&Together> {
    g.what.key.downcast_ref::<Together>()
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::Field;
    use datafusion::physical_expr::expressions::Column;

    #[test]
    fn texts_come_apart_as_they_were() {
        let a = [Some("a"), None, Some(""), Some("1 a"), Some("é"), Some("a"), Some("- ")];
        let b = [Some("1 b"), Some(""), None, Some("a"), Some("1"), Some("1 b"), None];
        let col = |n: &str, i| Arc::new(Column::new(n, i)) as Phys;
        let many: Vec<String> = (0..MOST).map(|i| format!("{i}")).collect();
        for kind in ["plain", "few", "many"] {
            let array = |v: &[Option<&str>]| -> ArrayRef {
                let n = v.len();
                let codes: Int32DictionaryArray = v.iter().copied().collect();
                match kind {
                    "plain" => Arc::new(StringViewArray::from_iter(v.iter())),
                    "few" => Arc::new(codes),
                    _ => {
                        // The same after a great many others.
                        let v: Vec<_> = many.iter().map(|x| Some(x.as_str())).chain(v.iter().copied()).collect();
                        let codes: Int32DictionaryArray = v.into_iter().collect();
                        Arc::new(codes.slice(codes.len() - n, n))
                    }
                }
            };
            let columns = [array(&a), array(&b)];
            let field = |n: &str, i: usize| Field::new(n, columns[i].data_type().clone(), true);
            let schema = Arc::new(Schema::new(vec![field("a", 0), field("b", 1)]));
            let rows = RecordBatch::try_new(schema, columns.to_vec()).unwrap();
            let all = Together::new(vec![col("a", 0), col("b", 1)]).evaluate(&rows).unwrap().into_array(7).unwrap();
            assert_eq!(all.as_dictionary_opt::<Int32Type>().is_some(), kind == "few");
            let schema = Arc::new(Schema::new(vec![Field::new("k", all.data_type().clone(), false)]));
            let keys = RecordBatch::try_new(schema, vec![all]).unwrap();
            for (at, want) in [a, b].iter().enumerate() {
                let piece = Piece { all: col("k", 0), at, data_type: DataType::Utf8View };
                let got = piece.evaluate(&keys).unwrap().into_array(7).unwrap();
                assert_eq!(got.as_string_view().iter().collect::<Vec<_>>(), want, "{kind}");
            }
        }
    }
}
