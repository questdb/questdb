//! A parser for the tests, which do not link simdjson: it reads arrays of objects and of plain
//! values by the contract of `extract_array`, and counts the documents that each thread parses.
//! Its objects have no object or array in them, and a text has no escape but that of a quote.

use super::api::{self, ByteSink, Cell, Field, JsonApi, Outcome, RawParser};
use crate::kernel::expr::types::tag;
use std::cell::Cell as Counter;
use std::ffi::c_void;
use std::slice;

thread_local! {
    static PARSES: Counter<usize> = const { Counter::new(0) };
}

/// The documents that this thread parsed since the last call.
pub fn take_parses() -> usize {
    PARSES.take()
}

/// Has the kernels read JSON through the stub.
pub fn link() {
    let api = JsonApi::with_arrays(create, destroy, extract_array);
    // SAFETY: the table is one of this library.
    unsafe { api::link(&api) }.unwrap();
}

unsafe extern "C" fn create(_: *mut c_void, _: *mut c_void) -> *mut RawParser {
    Box::into_raw(Box::new(0u64)).cast()
}

unsafe extern "C" fn destroy(_: *mut c_void, _: *mut c_void, parser: *mut RawParser) {
    // SAFETY: that of `create`.
    drop(unsafe { Box::from_raw(parser.cast::<u64>()) });
}

/// The rest of a document.
struct Text<'a>(&'a [u8]);

enum Value<'a> {
    Null,
    Number(&'a [u8]),
    Text(Vec<u8>),
}

type Fields<'a> = Vec<(Option<Vec<u8>>, Value<'a>)>;

impl<'a> Text<'a> {
    fn next(&self) -> Option<u8> {
        self.0.first().copied()
    }

    /// Skips `byte`, and whether it was there.
    fn skip(&mut self, byte: u8) -> bool {
        let is_there = self.next() == Some(byte);
        self.0 = &self.0[is_there as usize..];
        is_there
    }

    fn string(&mut self) -> Option<Vec<u8>> {
        let mut out = vec![];
        self.skip(b'"').then_some(())?;
        while !self.skip(b'"') {
            self.skip(b'\\');
            out.push(self.next()?);
            self.0 = &self.0[1..];
        }
        Some(out)
    }

    fn value(&mut self) -> Option<Value<'a>> {
        if self.next()? == b'"' {
            return self.string().map(Value::Text);
        }
        let end = self.0.iter().position(|byte| b",]}".contains(byte))?;
        let (token, rest) = self.0.split_at(end);
        self.0 = rest;
        match token {
            b"null" => Some(Value::Null),
            [b'-' | b'0'..=b'9', ..] => Some(Value::Number(token)),
            _ => None,
        }
    }

    /// The fields of an object, or a plain value without a name.
    fn element(&mut self) -> Option<Fields<'a>> {
        if !self.skip(b'{') {
            return Some(vec![(None, self.value()?)]);
        }
        let mut fields = vec![];
        while !self.skip(b'}') {
            self.skip(b',');
            let name = self.string()?;
            self.skip(b':').then_some(())?;
            fields.push((Some(name), self.value()?));
        }
        Some(fields)
    }

    /// None for a malformed document.
    fn elements(&mut self) -> Option<Vec<Fields<'a>>> {
        let mut elements = vec![];
        self.skip(b'[').then_some(())?;
        while !self.skip(b']') {
            (elements.is_empty() || self.skip(b',')).then_some(())?;
            elements.push(self.element()?);
        }
        self.0.is_empty().then_some(elements)
    }
}

#[allow(clippy::too_many_arguments)]
unsafe extern "C" fn extract_array(
    _: *mut c_void,
    _: *mut c_void,
    _: *mut RawParser,
    json: *const u8,
    len: usize,
    _: usize,
    _: u8,
    outcome: *mut Outcome,
    fields: *mut Field,
    cells: *mut Cell,
    field_count: i64,
    room: i64,
    sink: *mut ByteSink,
    _: *mut i64,
) -> i32 {
    PARSES.set(PARSES.get() + 1);
    // SAFETY: the reader describes its lists.
    let (json, fields) = unsafe {
        let fields = slice::from_raw_parts(fields, field_count as usize);
        (slice::from_raw_parts(json, len), fields)
    };
    let Some(elements) = Text(json).elements() else {
        // SAFETY: as above.
        unsafe { (*outcome).error = 3 };
        return 0;
    };
    let count = elements.len() as i32;
    if count as i64 > room {
        return -count;
    }
    // SAFETY: there is room for as many elements.
    let cells = unsafe { slice::from_raw_parts_mut(cells, elements.len() * fields.len()) };
    for (cells, element) in cells.chunks_mut(fields.len()).zip(&elements) {
        for (cell, field) in cells.iter_mut().zip(fields) {
            let is_named = |name: &Option<Vec<u8>>| match name {
                Some(name) => name == field.name(),
                None => fields.len() == 1,
            };
            *cell = match element.iter().find(|(name, _)| is_named(name)) {
                // SAFETY: the sink has room for the texts of the document.
                Some((_, Value::Text(text))) => unsafe { (*sink).cell_of_text(text, field) },
                Some((_, Value::Number(number))) => {
                    let number = str::from_utf8(number).unwrap();
                    Cell::of_number(match field.tag() {
                        tag::DOUBLE => number.parse::<f64>().unwrap().to_bits() as i64,
                        _ => number.parse().unwrap(),
                    })
                }
                Some((_, Value::Null)) | None => Cell::ABSENT,
            };
        }
    }
    count
}
