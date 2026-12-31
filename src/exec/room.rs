//! How much one function may put into memory at once.
//!
//! A few functions give far more than they get: a short query can double a text thirty times, or name every minute of a
//! century in each row. The engine only counts the memory of joins, sorts and groups, so these look at the size of an
//! answer before they make it.
use super::Options;
use crate::error::Error;
use datafusion::arrow::array::{Array, AsArray, OffsetSizeTrait, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::{ConfigEntry, ConfigExtension, ConfigOptions, ExtensionOptions};
use datafusion::common::{Result, ScalarValue, plan_err, resources_err};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::*;
use std::any::Any;
use std::fmt::Write;
use std::sync::{Arc, LazyLock};

/// The most that a column of texts can hold.
const MOST: usize = i32::MAX as usize;
/// A text that is the same in every row is written out for each of them later on.
const LONGEST: usize = 64 << 10;

/// The memory for the whole run, if there is a limit. Functions find it among the settings of the engine.
#[derive(Clone, Debug, Default)]
pub struct Room {
    memory: Option<usize>,
}

impl Room {
    pub fn new(o: &Options) -> Room {
        Room { memory: o.memory }
    }

    /// An error if one answer would take so many bytes. Every thread can be making one, and use the last one for it.
    pub fn check(settings: &ConfigOptions, bytes: usize) -> Result<()> {
        let Some(memory) = settings.extensions.get::<Room>().and_then(|r| r.memory) else { return Ok(()) };
        if bytes <= memory / 4 {
            return Ok(());
        }
        // The engine then tries again with fewer rows in each step.
        resources_err!("one step of it makes {} MB", bytes >> 20)
    }
}

impl ConfigExtension for Room {
    const PREFIX: &'static str = "rustle";
}

impl ExtensionOptions for Room {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        Box::new(self.clone())
    }
    fn set(&mut self, key: &str, _: &str) -> Result<()> {
        plan_err!("no setting `{key}`")
    }
    fn entries(&self) -> Vec<ConfigEntry> {
        vec![]
    }
}

/// Two texts, one after the other.
#[derive(Debug, PartialEq, Eq, Hash)]
struct JoinFn {
    sig: Signature,
}

fn too_long(m: String) -> DataFusionError {
    DataFusionError::External(Box::new(Error::Limit(m)))
}

/// Bytes in the texts of a column.
fn size(v: &ColumnarValue, rows: usize) -> usize {
    fn used<O: OffsetSizeTrait>(offsets: &[O]) -> usize {
        offsets[offsets.len() - 1].as_usize() - offsets[0].as_usize()
    }
    match v {
        ColumnarValue::Scalar(s) => s.try_as_str().flatten().map_or(0, str::len).saturating_mul(rows),
        ColumnarValue::Array(a) => match a.data_type() {
            DataType::Utf8 => used(a.as_string::<i32>().value_offsets()),
            DataType::LargeUtf8 => used(a.as_string::<i64>().value_offsets()),
            DataType::Utf8View => a.as_string_view().iter().flatten().map(str::len).sum(),
            _ => 0,
        },
    }
}

impl ScalarUDFImpl for JoinFn {
    fn name(&self) -> &str {
        "join_texts"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let v = &args.args;
        let fixed = v.iter().all(|v| matches!(v, ColumnarValue::Scalar(_)));
        let rows = if fixed { 1 } else { args.number_rows };
        let bytes = size(&v[0], rows).saturating_add(size(&v[1], rows));
        if fixed && bytes > LONGEST {
            return Err(too_long(format!("this query makes a text of {} KB, which is too long", bytes >> 10)));
        }
        Room::check(&args.config_options, bytes)?;
        if bytes > MOST {
            return Err(too_long("this query makes texts that are too long to handle".into()));
        }
        let text = |v: &ColumnarValue| cast(&v.to_array(rows)?, &DataType::Utf8).map_err(DataFusionError::from);
        let (a, b) = (text(&v[0])?, text(&v[1])?);
        let mut out = StringBuilder::with_capacity(rows, bytes);
        for (a, b) in a.as_string::<i32>().iter().zip(b.as_string::<i32>()) {
            match (a, b) {
                (Some(a), Some(b)) => {
                    // What is written becomes the start of the text that is added next.
                    _ = out.write_str(a);
                    out.append_value(b);
                }
                _ => out.append_null(),
            }
        }
        let out = out.finish();
        if fixed {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?));
        }
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

static JOIN: LazyLock<ScalarUDF> = LazyLock::new(|| JoinFn { sig: Signature::any(2, Volatility::Immutable) }.into());

pub fn join_texts(a: Expr, b: Expr) -> Expr {
    JOIN.call(vec![a, b])
}
