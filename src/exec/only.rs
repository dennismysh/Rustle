//! The one value a column has in each group, for joining to a table by its key.
use datafusion::arrow::array::*;
use datafusion::arrow::compute::interleave;
use datafusion::arrow::datatypes::*;
use datafusion::common::{Result, exec_err, internal_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::*;
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::expressions::Column;
use std::sync::{Arc, LazyLock};

/// Marks a column that has no value twice. What it holds is the column's own name, because a column computed from
/// it inherits the mark but not the promise.
pub const UNIQUE: &str = "rustle.unique";

pub fn is_unique(f: &Field) -> bool {
    f.metadata().get(UNIQUE) == Some(f.name())
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct OnlyFn {
    sig: Signature,
}

static ONLY: LazyLock<Arc<AggregateUDF>> =
    LazyLock::new(|| Arc::new(AggregateUDF::from(OnlyFn { sig: Signature::any(1, Volatility::Immutable) })));

/// The value of column `i`.
pub fn only(schema: &SchemaRef, i: usize) -> Result<Arc<AggregateFunctionExpr>> {
    let name = schema.field(i).name();
    let args = vec![Arc::new(Column::new(name, i)) as _];
    Ok(Arc::new(AggregateExprBuilder::new(ONLY.clone(), args).schema(schema.clone()).alias(name).build()?))
}

impl AggregateUDFImpl for OnlyFn {
    fn name(&self) -> &str {
        "only"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, t: &[DataType]) -> Result<DataType> {
        Ok(t[0].clone())
    }
    fn state_fields(&self, a: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(a.name, a.return_field.data_type().clone(), true))])
    }
    fn accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        internal_err!("`only` needs groups")
    }
    fn groups_accumulator_supported(&self, _: AccumulatorArgs) -> bool {
        true
    }
    fn create_groups_accumulator(&self, a: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(Only { none: new_null_array(a.return_field.data_type(), 0), from: vec![], at: vec![], bytes: 0 }))
    }
}

struct Only {
    /// An array of the right type, for when there are no groups.
    none: ArrayRef,
    from: Vec<ArrayRef>,
    /// For each group, which of `from` its value is in and where.
    at: Vec<(usize, usize)>,
    bytes: usize,
}

const NOWHERE: (usize, usize) = (usize::MAX, 0);

impl GroupsAccumulator for Only {
    fn update_batch(&mut self, v: &[ArrayRef], g: &[usize], _: Option<&BooleanArray>, n: usize) -> Result<()> {
        self.at.resize(n, NOWHERE);
        for (i, g) in g.iter().enumerate() {
            if std::mem::replace(&mut self.at[*g], (self.from.len(), i)) != NOWHERE {
                return exec_err!("{}", crate::error::REPEATED);
            }
        }
        self.bytes += match v[0].as_string_view_opt() {
            // Slices share the texts behind them, so count only the parts this one uses.
            Some(a) => a.len() * 16 + a.total_buffer_bytes_used(),
            None => v[0].to_data().get_slice_memory_size()?,
        };
        self.from.push(v[0].clone());
        Ok(())
    }
    fn evaluate(&mut self, to: EmitTo) -> Result<ArrayRef> {
        let at = to.take_needed(&mut self.at);
        if at.is_empty() {
            return Ok(self.none.clone());
        }
        let from: Vec<&dyn Array> = self.from.iter().map(|a| a.as_ref()).collect();
        Ok(interleave(&from, &at)?)
    }
    fn state(&mut self, to: EmitTo) -> Result<Vec<ArrayRef>> {
        Ok(vec![self.evaluate(to)?])
    }
    fn merge_batch(&mut self, v: &[ArrayRef], g: &[usize], n: usize) -> Result<()> {
        self.update_batch(v, g, None, n)
    }
    fn convert_to_state(&self, v: &[ArrayRef], _: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        Ok(v.to_vec())
    }
    fn size(&self) -> usize {
        self.at.capacity() * 16 + self.from.capacity() * 16 + self.bytes
    }
}
