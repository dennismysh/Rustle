//! Taking the rows of a query the way Postgres keeps them, straight into columns.
//!
//! Postgres can hand each row to a receiver as it finds it. That saves making a copy of the row, a text of each value and
//! a number of that text. And unlike a cursor, such a query may use the parallel workers of Postgres.
use pgrx::prelude::*;
use pgrx::{PgTupleDesc, pg_sys};
use rustle_lang::store::remote::{Builder, Cell, Kind};
use rustle_lang::store::{Piece, Told};
use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::{CStr, CString, c_int};

/// Takes the next piece, and says whether anyone wants more.
type Give<'a> = Box<dyn FnMut(Result<Piece, Told>) -> bool + 'a>;

/// What Postgres sees of this is the first field.
#[repr(C)]
struct Receiver<'a> {
    head: pg_sys::DestReceiver,
    /// What the columns hold. If nobody said, their types do.
    kinds: Option<Vec<Kind>>,
    columns: Vec<Builder>,
    rows: usize,
    size: usize,
    /// The texts of enum types seen so far.
    labels: Vec<(pg_sys::Oid, String)>,
    give: Give<'a>,
}

/// Runs a query for its rows, as a part of the statement that Rustle was called from. Each piece has `size` rows, but for
/// the last.
///
/// # Safety
/// Only for the thread of Postgres, while connected to SPI.
pub unsafe fn receive(sql: &CStr, binds: &[String], kinds: Option<Vec<Kind>>, size: usize, give: Give) {
    let head = pg_sys::DestReceiver {
        receiveSlot: Some(one),
        rStartup: Some(begin),
        rShutdown: Some(nothing),
        rDestroy: Some(nothing),
        mydest: pg_sys::CommandDest::DestTuplestore,
    };
    let keep = kinds.is_none();
    let mut to = Receiver { head, kinds, columns: vec![], rows: 0, size, labels: vec![], give };
    // SAFETY: the list has room for all of them, and their memory and that of `to` outlives the query.
    unsafe {
        let params = pg_sys::makeParamList(binds.len() as c_int);
        for (i, b) in binds.iter().enumerate() {
            let p = (*params).params.as_mut_ptr().add(i);
            (*p).value = b.as_str().into_datum().unwrap();
            (*p).isnull = false;
            (*p).pflags = pg_sys::PARAM_FLAG_CONST as u16;
            (*p).ptype = pg_sys::TEXTOID;
        }
        let options =
            pg_sys::SPIExecuteOptions { params, read_only: true, dest: (&raw mut to).cast(), ..Default::default() };
        let done = if keep {
            pg_sys::SPI_execute_plan_extended(kept(sql, binds.len()), &options)
        } else {
            pg_sys::SPI_execute_extended(sql.as_ptr(), &options)
        };
        if done < 0 {
            error!("{}", CStr::from_ptr(pg_sys::SPI_result_code_string(done)).to_string_lossy());
        }
    }
    if to.rows > 0 {
        to.close();
    }
}

/// The plan for a question about the tables themselves. Each query asks the same ones, and planning them takes most of
/// their time, so a connection keeps what it has planned. Postgres plans again when something changed.
///
/// # Safety
/// Only for the thread of Postgres, while connected to SPI.
unsafe fn kept(sql: &CStr, binds: usize) -> pg_sys::SPIPlanPtr {
    const MOST: usize = 100;
    thread_local!(static PLANS: RefCell<HashMap<CString, pg_sys::SPIPlanPtr>> = Default::default());
    if let Some(plan) = PLANS.with_borrow(|all| all.get(sql).copied()) {
        return plan;
    }
    let mut types = vec![pg_sys::TEXTOID; binds];
    // SAFETY: as above. A plan that is kept lives as long as the connection.
    unsafe {
        let plan = pg_sys::SPI_prepare(sql.as_ptr(), binds as c_int, types.as_mut_ptr());
        if plan.is_null() {
            error!("{}", CStr::from_ptr(pg_sys::SPI_result_code_string(pg_sys::SPI_result)).to_string_lossy());
        }
        PLANS.with_borrow_mut(|all| {
            if all.len() < MOST && pg_sys::SPI_keepplan(plan) == 0 {
                all.insert(sql.into(), plan);
            }
        });
        plan
    }
}

impl Receiver<'_> {
    fn close(&mut self) -> bool {
        let columns = self.columns.iter_mut().map(Builder::finish).collect();
        (self.give)(Ok((columns, std::mem::take(&mut self.rows))))
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn nothing(_to: *mut pg_sys::DestReceiver) {}

/// Makes sure that the values are what the kinds say, since nothing checks that later.
#[pg_guard]
unsafe extern "C-unwind" fn begin(to: *mut pg_sys::DestReceiver, _what: c_int, row: pg_sys::TupleDesc) {
    // SAFETY: Postgres hands back what `receive` gave it.
    let (to, row) = unsafe { (&mut *to.cast::<Receiver>(), PgTupleDesc::from_pg_unchecked(row)) };
    let kinds = to.kinds.get_or_insert_with(|| {
        row.iter().map(|a| if a.atttypid == pg_sys::INT8OID { Kind::Int } else { Kind::Text }).collect()
    });
    to.columns = kinds.iter().map(Builder::new).collect();
    for (i, kind) in kinds.iter().enumerate() {
        let Some(ty) = row.get(i).map(|a| a.atttypid) else {
            error!("Rustle misses a column; this is a bug in Rustle")
        };
        // SAFETY: both only look up a type.
        let (base, label) = unsafe { (pg_sys::getBaseType(ty), pg_sys::type_is_enum(ty)) };
        let fits = match kind {
            Kind::Int => base == pg_sys::INT8OID,
            Kind::Bool => base == pg_sys::BOOLOID,
            Kind::Decimal(..) => base == pg_sys::NUMERICOID,
            Kind::Text | Kind::Printed => base == pg_sys::TEXTOID || base == pg_sys::VARCHAROID,
            Kind::Uuid => base == pg_sys::UUIDOID,
            Kind::Label(_) => label,
            Kind::Date => base == pg_sys::DATEOID,
            Kind::Instant => base == pg_sys::TIMESTAMPOID || base == pg_sys::TIMESTAMPTZOID,
        };
        if !fits {
            error!("Rustle expected another type than {ty:?} for {kind:?}; this is a bug in Rustle");
        }
    }
}

/// Takes one row, and says whether to go on.
#[pg_guard]
unsafe extern "C-unwind" fn one(slot: *mut pg_sys::TupleTableSlot, to: *mut pg_sys::DestReceiver) -> bool {
    // SAFETY: Postgres hands back what `receive` gave it, with a row whose columns `begin` has seen.
    unsafe {
        let to = &mut *to.cast::<Receiver>();
        let Some(kinds) = &to.kinds else { return false };
        let count = kinds.len();
        if ((*slot).tts_nvalid as usize) < count {
            pg_sys::slot_getsomeattrs_int(slot, count as c_int);
        }
        let (values, missing) = ((*slot).tts_values, (*slot).tts_isnull);
        for i in 0..count {
            let v = if *missing.add(i) { None } else { Some(*values.add(i)) };
            if let Err(m) = push(&mut to.columns[i], &kinds[i], v, &mut to.labels) {
                (to.give)(Err(Told::Value(i, m)));
                // What's left would be handed over at the end.
                to.rows = 0;
                return false;
            }
        }
        to.rows += 1;
        to.rows < to.size || to.close()
    }
}

/// # Safety
/// The value has to be of this kind.
#[inline(always)]
unsafe fn push(
    to: &mut Builder,
    kind: &Kind,
    v: Option<pg_sys::Datum>,
    labels: &mut Vec<(pg_sys::Oid, String)>,
) -> Result<(), String> {
    /// Days from 1970 to 2000, where Postgres starts to count.
    const DAYS: i32 = 10957;
    let Some(v) = v else { return to.push(Cell::Null) };
    let mut slow = None;
    match (&mut *to, kind) {
        (Builder::Int(b), _) => b.append_value(v.value() as i64),
        (Builder::Bool(b), _) => b.append_value(v.value() as u8 != 0),
        (Builder::Date(b), _) => match v.value() as i32 {
            i32::MIN | i32::MAX => return Err("cannot read an infinite date".into()),
            days => b.append_value(days.checked_add(DAYS).ok_or("a date too far away")?),
        },
        (Builder::Instant(b), _) => match v.value() as i64 {
            i64::MIN | i64::MAX => return Err("cannot read an infinite timestamp".into()),
            us => b.append_value(us.checked_add(DAYS as i64 * 86_400_000_000).ok_or("a moment too far away")?),
        },
        (Builder::Text(b), Kind::Label(_)) => {
            let id = pg_sys::Oid::from(v.value() as u32);
            let at = labels.iter().position(|l| l.0 == id).unwrap_or_else(|| {
                labels.push((id, pgrx::enum_helper::lookup_enum_by_oid(id).0));
                labels.len() - 1
            });
            b.append_value(&labels[at].1);
        }
        (Builder::Text(b), Kind::Uuid) => {
            // SAFETY: a UUID is 16 bytes, here and there.
            let bytes = unsafe { &*v.cast_mut_ptr::<[u8; 16]>() };
            let mut text = [b'-'; 36];
            let mut at = 0;
            for (i, x) in bytes.iter().enumerate() {
                at += [4, 6, 8, 10].contains(&i) as usize;
                for digit in [x >> 4, x & 15] {
                    text[at] = b"0123456789abcdef"[digit as usize];
                    at += 1;
                }
            }
            b.append_value(str::from_utf8(&text).unwrap());
        }
        (Builder::Text(b), _) => {
            // SAFETY: a text, by its type.
            let text = unsafe { Bytes::new(v) };
            b.append_value(str::from_utf8(text.get()).map_err(|_| "a text that isn't UTF-8")?);
        }
        (Builder::Decimal(b, p, s), _) => {
            // SAFETY: a decimal, by its type.
            let number = unsafe { Bytes::new(v) };
            match decimal(number.get(), *p, *s) {
                Some(n) => b.append_value(n),
                None => {
                    // SAFETY: the same, and Postgres makes the text.
                    slow = Some(unsafe {
                        let text = pg_sys::OidOutputFunctionCall(pg_sys::Oid::from(pg_sys::F_NUMERIC_OUT), v);
                        let copy = CStr::from_ptr(text).to_string_lossy().into_owned();
                        pg_sys::pfree(text.cast());
                        copy
                    });
                }
            }
        }
    }
    slow.map_or(Ok(()), |text| to.push(Cell::Text(text)))
}

/// The bytes of a value of any length. Long ones may be packed or kept elsewhere, and are freed when this is dropped.
struct Bytes {
    at: *mut pg_sys::varlena,
    copied: bool,
}

impl Bytes {
    /// # Safety
    /// The value has to be of a type of any length.
    unsafe fn new(v: pg_sys::Datum) -> Bytes {
        let was = v.cast_mut_ptr::<pg_sys::varlena>();
        // SAFETY: it's what this function is for. The first byte says whether the value is here as it is, with a head of
        // one byte or of four.
        let at = unsafe {
            let first = *was.cast::<u8>();
            let here = if cfg!(target_endian = "little") {
                first & 3 == 0 || first & 1 == 1 && first != 1
            } else {
                first & 0xc0 == 0 || first & 0x80 != 0 && first != 0x80
            };
            if here { was } else { pg_sys::pg_detoast_datum_packed(was) }
        };
        Bytes { at, copied: at != was }
    }
    fn get(&self) -> &[u8] {
        // SAFETY: by now it's here in full, and lives as long as the row or this.
        unsafe { pgrx::varlena::varlena_to_byte_slice(self.at) }
    }
}
impl Drop for Bytes {
    fn drop(&mut self) {
        if self.copied {
            // SAFETY: the copy is ours.
            unsafe { pg_sys::pfree(self.at.cast()) };
        }
    }
}

/// A decimal the way Postgres keeps it, as a whole number of `10^-s`. `None` leaves it to the slower way, which also finds
/// the words for what doesn't fit.
///
/// After a head of two or four bytes come digits to the base of 10,000. The head says how many of them stand before the
/// point (less one), and how many decimal digits after the point the number is written with.
fn decimal(b: &[u8], p: u8, s: i8) -> Option<i128> {
    let two = |i: usize| b.get(i..i + 2).map(|x| u16::from_ne_bytes([x[0], x[1]]));
    let head = two(0)?;
    let (negative, scale, weight, from) = match head & 0xc000 {
        0xc000 => return None, // not a number, or infinite
        0x8000 => {
            let weight = (head & 0x3f) as i32 - if head & 0x40 != 0 { 64 } else { 0 };
            (head & 0x2000 != 0, (head >> 7) & 0x3f, weight, 2)
        }
        sign => (sign != 0, head & 0x3fff, two(2)? as i16 as i32, 4),
    };
    let (digits, _) = b[from..].as_chunks::<2>();
    // Nine of them are 36 digits, which always fit.
    if scale as i32 > s as i32 || digits.len() > 9 {
        return None;
    }
    let digit = |d: &[u8; 2]| u16::from_ne_bytes(*d) as u64;
    let n = match digits.len() {
        0..=4 => digits.iter().fold(0, |n, d| n * 10_000 + digit(d)) as u128,
        _ => digits.iter().fold(0, |n, d| n * 10_000 + digit(d) as u128),
    };
    let up = 4 * (weight + 1 - digits.len() as i32) + s as i32;
    let n = if n == 0 {
        0
    } else if let (Ok(n), -4..0) = (u64::try_from(n), up) {
        // The usual case, in numbers that the processor can divide by itself.
        let by = 10u64.pow(up.unsigned_abs());
        if n % by != 0 {
            return None;
        }
        (n / by) as u128
    } else if up >= 0 {
        n.checked_mul(10u128.checked_pow(up as u32)?)?
    } else {
        // What follows the last digit that counts can only be zeros.
        let by = 10u128.checked_pow(up.unsigned_abs())?;
        if n % by != 0 {
            return None;
        }
        n / by
    };
    (n < 10u128.pow(p as u32)).then_some(if negative { -(n as i128) } else { n as i128 })
}
