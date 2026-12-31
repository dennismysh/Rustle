//! Numbers for text keys, so that grouping only ever deals with whole numbers.
use super::group::mix;
use datafusion::arrow::array::*;
use datafusion::arrow::compute::{cast, take};
use datafusion::arrow::datatypes::{DataType, Int32Type};
use datafusion::common::Result;
use hashbrown::HashTable;
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// Parts of the shared list, each with its own lock. A number says which part a text is in and where.
const PARTS: usize = 64;
/// Texts a thread remembers the number of.
const LOCAL: usize = if cfg!(test) { 1 << 10 } else { 1 << 16 };
/// Places for the short texts a thread saw last.
const QUICK: usize = 1 << 15;
/// An empty one. No view is all ones.
const EMPTY: (u128, i64) = (u128::MAX, 0);
/// Texts up to this long are stored inside their view, which can then be compared as one number.
const SHORT: usize = 12;

/// Bytes for each text in a `List`, besides a long one's own.
const ENTRY: usize = 16 + 8 + 6;

/// Where a short text goes among the last ones.
#[inline]
fn place(view: u128, shift: u32) -> usize {
    let mixed = (view as u64 ^ ((view >> 64) as u64).rotate_left(29)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    (mixed >> shift) as usize
}

/// Each distinct text once, in the order they appear.
#[derive(Default)]
struct List {
    places: HashTable<u32>,
    /// The view of a short text, or the hash and length of a long one.
    views: Vec<u128>,
    /// Long texts end to end, and where each one starts.
    long: Vec<u8>,
    starts: Vec<usize>,
}

/// A text ready to be looked up.
#[derive(Clone, Copy)]
struct Text<'a> {
    view: u128,
    hash: u64,
    /// Empty for a short text.
    long: &'a [u8],
}

impl<'a> Text<'a> {
    #[inline]
    fn new(a: &'a StringViewArray, i: usize, state: &RandomState) -> Text<'a> {
        let view = a.views()[i];
        let len = view as u32 as usize;
        if len <= SHORT { Text::short(view) } else { Text::long(a.value(i).as_bytes(), state) }
    }

    #[inline]
    fn short(view: u128) -> Text<'a> {
        Text { view, hash: mix(view as i64 ^ mix((view >> 64) as i64) as i64), long: &[] }
    }

    fn long(long: &'a [u8], state: &RandomState) -> Text<'a> {
        let hash = state.hash_one(long);
        Text { view: (hash as u128) << 64 | long.len() as u128, hash, long }
    }
}

impl List {
    /// A long text.
    fn text(&self, i: usize) -> &[u8] {
        let len = self.views[i] as u32 as usize;
        &self.long[self.starts[i]..self.starts[i] + len]
    }

    #[inline]
    fn find(&self, t: Text) -> Option<u32> {
        let same = |i: &u32| {
            let i = *i as usize;
            self.views[i] == t.view && (t.long.is_empty() || self.text(i) == t.long)
        };
        self.places.find(t.hash, same).copied()
    }

    fn add(&mut self, t: Text) -> u32 {
        let i = self.views.len() as u32;
        self.views.push(t.view);
        self.starts.push(self.long.len());
        self.long.extend_from_slice(t.long);
        let views = &self.views;
        self.places.insert_unique(t.hash, i, |i| {
            let v = views[*i as usize];
            if v as u32 as usize <= SHORT { mix(v as i64 ^ mix((v >> 64) as i64) as i64) } else { (v >> 64) as u64 }
        });
        i
    }
}

#[derive(Default)]
pub struct Texts {
    parts: Vec<Mutex<List>>,
    state: RandomState,
    new: AtomicUsize,
}

/// What one thread remembers.
#[derive(Default)]
pub struct Seen {
    /// Short texts and their numbers, each in the one place its view points to. The last one there wins.
    quick: Vec<(u128, i64)>,
    shift: u32,
    list: List,
    numbers: Vec<i64>,
    /// The texts behind the last codes, and the numbers of those that came up.
    coded: Option<(ArrayRef, Vec<i64>)>,
}

impl Seen {
    /// Clearing all places takes longer than looking up a few texts, so that waits until there are many.
    fn make_room(&mut self, texts: usize) {
        let size = if texts < QUICK / 16 { QUICK / 64 } else { QUICK };
        if self.quick.len() < size {
            self.quick = vec![EMPTY; size];
            self.shift = 64 - size.ilog2();
        }
    }
}

/// Marks a code whose number isn't known yet, or that stands for nothing.
const UNKNOWN: i64 = i64::MIN;

impl Texts {
    pub fn new() -> Texts {
        Texts {
            parts: (0..PARTS).map(|_| Default::default()).collect(),
            state: RandomState::new(),
            new: AtomicUsize::new(0),
        }
    }

    fn part(t: &Text) -> usize {
        (t.hash >> 20) as usize % PARTS
    }

    /// The number of each text or code in a column, giving new ones a number if `add` is set.
    pub fn column(&self, a: &ArrayRef, seen: &mut Seen, add: bool) -> Result<Int64Array> {
        let one = if add { Self::number } else { Self::find };
        match a.as_dictionary_opt::<Int32Type>() {
            Some(a) => self.each_code(a, seen, one),
            None => Ok(one(self, cast(a, &DataType::Utf8View)?.as_string_view(), seen)),
        }
    }

    /// The number of each text, giving new ones a number.
    fn number(&self, a: &StringViewArray, seen: &mut Seen) -> Int64Array {
        self.each(a, seen, Self::number_one)
    }

    /// The same without giving new numbers. A text that has none gets one that nothing else has.
    fn find(&self, a: &StringViewArray, seen: &mut Seen) -> Int64Array {
        self.each(a, seen, |me, t, _| {
            let p = Self::part(&t);
            let at = me.parts[p].lock().unwrap().find(t);
            at.map_or(-1, |at| at as i64 * PARTS as i64 + p as i64)
        })
    }

    /// Numbers the texts behind codes, each one once.
    fn each_code(
        &self,
        a: &Int32DictionaryArray,
        seen: &mut Seen,
        one: impl Fn(&Self, &StringViewArray, &mut Seen) -> Int64Array,
    ) -> Result<Int64Array> {
        let texts = a.values();
        let mut known = match seen.coded.take() {
            Some((t, known)) if Arc::ptr_eq(&t, texts) => known,
            _ => vec![UNKNOWN; texts.len()],
        };
        let codes = a.keys();
        let find = |known: &[i64]| -> Vec<i64> {
            // A missing row may have any code at all.
            codes.values().iter().map(|c| known.get(*c as usize).copied().unwrap_or(0)).collect()
        };
        let mut out = find(&known);
        if out.contains(&UNKNOWN) {
            let mut new: Vec<i32> = vec![];
            for (c, n) in codes.iter().zip(&out) {
                if let Some(c) = c
                    && *n == UNKNOWN
                    && known[c as usize] == UNKNOWN
                    && texts.is_valid(c as usize)
                {
                    known[c as usize] = 0;
                    new.push(c);
                }
            }
            let new = Int32Array::from(new);
            for (c, n) in new.values().iter().zip(self.some_codes(texts, &new, seen, one)?.values()) {
                known[*c as usize] = *n;
            }
            out = find(&known);
        }
        seen.coded = Some((texts.clone(), known));
        Ok(Int64Array::new(out.into(), a.logical_nulls()))
    }

    /// The number of the text behind each of some codes, none of which may be missing.
    fn some_codes(
        &self,
        texts: &ArrayRef,
        codes: &Int32Array,
        seen: &mut Seen,
        one: impl Fn(&Self, &StringViewArray, &mut Seen) -> Int64Array,
    ) -> Result<Int64Array> {
        let views = cast(&take(texts, codes, None)?, &DataType::Utf8View)?;
        Ok(one(self, views.as_string_view(), seen))
    }

    /// The same, giving new texts a number. Every part of a file spells its texts out again, so this skips copying
    /// them.
    pub fn number_codes(&self, texts: &ArrayRef, codes: &Int32Array, seen: &mut Seen) -> Result<Int64Array> {
        let Some(texts) = texts.as_string_opt::<i32>() else {
            return self.some_codes(texts, codes, seen, Self::number);
        };
        seen.make_room(codes.len());
        let one = |c: &i32| {
            let text = texts.value(*c as usize).as_bytes();
            if text.len() > SHORT {
                return self.number_one(Text::long(text, &self.state), seen);
            }
            let view = make_view(text, 0, 0);
            let at = place(view, seen.shift);
            if seen.quick[at].0 != view {
                seen.quick[at] = (view, self.number_one(Text::short(view), seen));
            }
            seen.quick[at].1
        };
        Ok(codes.values().iter().map(one).collect())
    }

    #[inline]
    fn each(&self, a: &StringViewArray, seen: &mut Seen, one: impl Fn(&Self, Text, &mut Seen) -> i64) -> Int64Array {
        seen.make_room(a.len());
        let mut out = Vec::with_capacity(a.len());
        for (i, view) in a.views().iter().enumerate() {
            let at = place(*view, seen.shift);
            let (known, n) = seen.quick[at];
            if known == *view {
                out.push(n);
                continue;
            }
            if a.is_null(i) {
                out.push(0);
                continue;
            }
            let n = one(self, Text::new(a, i, &self.state), seen);
            if *view as u32 as usize <= SHORT {
                seen.quick[at] = (*view, n);
            }
            out.push(n);
        }
        Int64Array::new(out.into(), a.nulls().cloned())
    }

    fn number_one(&self, t: Text, seen: &mut Seen) -> i64 {
        if let Some(i) = seen.list.find(t) {
            return seen.numbers[i as usize];
        }
        let p = Self::part(&t);
        let mut list = self.parts[p].lock().unwrap();
        let at = list.find(t).unwrap_or_else(|| {
            // Lists grow by doubling, so on average a third of their room is spare.
            self.new.fetch_add((ENTRY + t.long.len()) * 3 / 2, Ordering::Relaxed);
            list.add(t)
        });
        let n = at as i64 * PARTS as i64 + p as i64;
        if seen.numbers.len() < LOCAL {
            seen.list.add(t);
            seen.numbers.push(n);
        }
        n
    }

    /// The texts behind some numbers.
    pub fn texts(&self, numbers: &Int64Array) -> StringViewArray {
        let mut out = StringViewBuilder::with_capacity(numbers.len());
        for n in numbers {
            let Some(n) = n else {
                out.append_null();
                continue;
            };
            let list = self.parts[n as usize % PARTS].lock().unwrap();
            let i = n as usize / PARTS;
            // A short view is its length in four bytes, and then the text itself.
            let view = list.views[i].to_le_bytes();
            let len = list.views[i] as u32 as usize;
            let text = if len <= SHORT { &view[4..4 + len] } else { list.text(i) };
            out.append_value(std::str::from_utf8(text).expect("it was text when it came in"));
        }
        out.finish()
    }

    /// Bytes taken since the last time this was asked.
    pub fn new_bytes(&self) -> usize {
        self.new.swap(0, Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn texts_come_back_as_they_were() {
        let words = (0..200_000).map(|i| match i % 5 {
            0 => None,
            1 => Some(String::new()),
            2 => Some(format!("k{}", i % 90_000)),
            3 => Some(format!("a longer text, number {}", i % 90_000)),
            // Around the length where texts stop being stored in their view.
            _ => Some("é".repeat(i % 8) + &"x".repeat(i % 3)),
        });
        let a: StringViewArray = words.collect();
        let (texts, mut seen) = (Texts::new(), Seen::default());
        let mut numbers = vec![];
        for at in (0..a.len()).step_by(1000) {
            let part = a.slice(at, 1000);
            let n = texts.number(&part, &mut seen);
            assert_eq!(texts.texts(&n), part);
            assert_eq!(texts.find(&part, &mut Seen::default()), n);
            numbers.extend(n.iter().flatten());
        }
        let distinct: std::collections::HashSet<_> = a.iter().flatten().collect();
        assert_eq!(numbers.iter().collect::<std::collections::HashSet<_>>().len(), distinct.len());
        assert_eq!(texts.find(&StringViewArray::from(vec!["nowhere"]), &mut Seen::default()).value(0), -1);
    }
}
