//! Puts the fields of nested rows in the order of the query's type. Sets that have been compared or stored hold theirs
//! by name, so that equal rows are equal data.
use crate::check::{Schema, Ty};
use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::*;
use datafusion::common::{Result, plan_err};
use datafusion::logical_expr::*;
use std::sync::Arc;

/// The place of each field in the type of a row. One that isn't there goes last.
pub fn place(schema: &Schema, row: &Ty, field: &str) -> usize {
    let Some(r) = schema.record(row) else { return 0 };
    r.fields.iter().position(|f| f.0 == field).unwrap_or(usize::MAX)
}

/// The type of a field of a row.
pub fn field(schema: &Schema, row: &Ty, field: &str) -> Option<Ty> {
    schema.record(row)?.fields.into_iter().find(|f| f.0 == field).map(|f| f.1)
}

/// How this data has to look for its fields to stand in the order of the type.
fn ordered(schema: &Schema, dt: &DataType, ty: &Ty) -> DataType {
    let ty = match ty {
        Ty::Option(t) => t,
        t => t,
    };
    match (dt, ty) {
        (DataType::Struct(fs), _) => {
            let mut fs: Vec<FieldRef> = fs.iter().cloned().collect();
            fs.sort_by_key(|f| place(schema, ty, f.name()));
            let one = |f: &FieldRef| match field(schema, ty, f.name()) {
                Some(t) => Arc::new(f.as_ref().clone().with_data_type(ordered(schema, f.data_type(), &t))),
                None => f.clone(),
            };
            DataType::Struct(fs.iter().map(one).collect())
        }
        (DataType::List(f), Ty::Coll(c)) => {
            DataType::List(Arc::new(f.as_ref().clone().with_data_type(ordered(schema, f.data_type(), &c.elem))))
        }
        _ => dt.clone(),
    }
}

/// This value, with its fields in the order of the type.
pub fn arrange(schema: &Schema, e: Expr, dt: &DataType, ty: &Ty) -> Expr {
    let to = ordered(schema, dt, ty);
    if to == *dt {
        return e;
    }
    ScalarUDF::from(Arrange { to, sig: Signature::any(1, Volatility::Immutable) }).call(vec![e])
}

fn moved(a: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    Ok(match to {
        _ if a.data_type() == to => a.clone(),
        DataType::Struct(fs) => {
            let s = a.as_struct();
            let cols = fs.iter().map(|f| match s.column_by_name(f.name()) {
                Some(c) => moved(c, f.data_type()),
                None => plan_err!("no field {} to arrange", f.name()),
            });
            Arc::new(StructArray::try_new(fs.clone(), cols.collect::<Result<_>>()?, s.nulls().cloned())?)
        }
        DataType::List(f) => {
            let l = a.as_list::<i32>();
            let values = moved(l.values(), f.data_type())?;
            Arc::new(ListArray::try_new(f.clone(), l.offsets().clone(), values, l.nulls().cloned())?)
        }
        _ => return plan_err!("can't arrange {} as {to}", a.data_type()),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Arrange {
    to: DataType,
    sig: Signature,
}

impl ScalarUDFImpl for Arrange {
    fn name(&self) -> &str {
        "arrange"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.to.clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let a = args.args[0].to_array(args.number_rows)?;
        Ok(ColumnarValue::Array(moved(&a, &self.to)?))
    }
}
