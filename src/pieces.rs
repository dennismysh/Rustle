//! Large rows as JSON, a piece at a time.
//!
//! Arrow puts the text of a whole row together before any of it is written. A row can hold all of a large table, and
//! its text takes more memory than the row, so such rows are taken apart here.
use crate::exec::json::Raw;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch, StructArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::json::writer::{EncoderOptions, make_encoder};
use std::io::Write;
use std::sync::Arc;

type Result<T> = std::result::Result<T, ArrowError>;

/// The most bytes to turn into text at once. Sets of plain values are always done whole.
const PIECE: usize = 4 << 20;

fn bytes(a: &dyn Array) -> usize {
    a.to_data().get_slice_memory_size().unwrap_or(0)
}

/// Whether some row of these could be too large to be written whole.
pub fn large(b: &RecordBatch) -> bool {
    let nested = b.columns().iter().any(|a| a.data_type().is_nested());
    nested && b.columns().iter().map(|a| bytes(a)).sum::<usize>() > PIECE
}

/// One JSON object per line.
pub fn write(b: &RecordBatch, out: &mut impl Write) -> Result<()> {
    let rows: ArrayRef = Arc::new(StructArray::from(b.clone()));
    let field = Arc::new(Field::new("row", rows.data_type().clone(), false));
    let how = EncoderOptions::default().with_explicit_nulls(true).with_encoder_factory(Arc::new(Raw));
    items(&field, &rows, b'\n', &how, out)?;
    Ok(out.write_all(b"\n")?)
}

/// Values with this between them.
fn items(f: &FieldRef, a: &ArrayRef, between: u8, how: &EncoderOptions, out: &mut impl Write) -> Result<()> {
    if a.is_empty() {
        return Ok(());
    }
    if bytes(a) <= PIECE {
        let mut text = vec![];
        let mut one = make_encoder(f, a, how)?;
        for i in 0..a.len() {
            if i > 0 {
                text.push(between);
            }
            if one.is_null(i) { text.extend_from_slice(b"null") } else { one.encode(i, &mut text) }
        }
        return Ok(out.write_all(&text)?);
    }
    if a.len() > 1 {
        let half = a.len() / 2;
        items(f, &a.slice(0, half), between, how, out)?;
        out.write_all(&[between])?;
        return items(f, &a.slice(half, a.len() - half), between, how, out);
    }
    match a.data_type() {
        _ if a.is_null(0) => out.write_all(b"null")?,
        DataType::Struct(fields) => {
            for (i, (f, a)) in fields.iter().zip(a.as_struct().columns()).enumerate() {
                out.write_all(if i == 0 { b"{" } else { b"," })?;
                serde_json::to_writer(&mut *out, f.name()).map_err(|e| ArrowError::JsonError(e.to_string()))?;
                out.write_all(b":")?;
                items(f, a, b',', how, out)?;
            }
            out.write_all(b"}")?;
        }
        DataType::List(f) => {
            out.write_all(b"[")?;
            items(f, &a.as_list::<i32>().value(0), b',', how, out)?;
            out.write_all(b"]")?;
        }
        _ => {
            let mut text = vec![];
            make_encoder(f, a, how)?.encode(0, &mut text);
            out.write_all(&text)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, ListArray, StringArray};
    use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};

    #[test]
    fn pieces_make_the_same_text() {
        let n = 400_000;
        let names: StringArray = (0..n).map(|i| (i % 5 != 0).then(|| format!("a \"name\" é {i}"))).collect();
        let field = |name: &str, a: &ArrayRef| Arc::new(Field::new(name, a.data_type().clone(), true));
        let (ids, names): (ArrayRef, ArrayRef) = (Arc::new(Int64Array::from_iter(0..n as i64)), Arc::new(names));
        let some = NullBuffer::from_iter((0..n).map(|i| i % 7 != 3));
        let fields = vec![field("id", &ids), field("na\"me", &names)];
        let rows: ArrayRef = Arc::new(StructArray::new(fields.into(), vec![ids, names], Some(some)));
        // Sets of 0, few and nearly all rows, one of them missing.
        let ends = OffsetBuffer::from_lengths([0, 3, n - 10, 0, 7]);
        let there = Some(NullBuffer::from(vec![true, true, true, false, true]));
        let sets: ArrayRef = Arc::new(ListArray::new(field("item", &rows), ends, rows, there));
        let b = RecordBatch::try_from_iter_with_nullable([("z", sets, true)]).unwrap();
        assert!(large(&b));
        let (mut pieces, mut whole) = (vec![], vec![]);
        write(&b, &mut pieces).unwrap();
        let mut w = datafusion::arrow::json::WriterBuilder::new()
            .with_explicit_nulls(true)
            .build::<_, datafusion::arrow::json::writer::LineDelimited>(&mut whole);
        w.write(&b).unwrap();
        w.finish().unwrap();
        drop(w);
        assert!(pieces == whole, "{} and {} bytes", pieces.len(), whole.len());
    }
}
