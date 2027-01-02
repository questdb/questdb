/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

//! The way to simdjson, the parser of Java's `SimdJsonParser`.
//!
//! The parser lives in `libquestdb`, which this library does not link: two
//! copies of a parser could disagree on a document. `json.cpp` exports a
//! table of the functions Java calls instead, and Java hands its address over
//! once, before it creates the first program with a JSON operation
//! ([`link`]).

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use alloc_checked::claim::Claim;
use std::ffi::c_void;
use std::mem;
use std::ptr::{null, null_mut, NonNull};
use std::slice;
use std::sync::OnceLock;

/// The version of the table this module reads.
const VERSION: i64 = 2;

/// A `simdjson::ondemand::parser`.
#[repr(C)]
pub struct RawParser {
    _opaque: [u8; 0],
}

/// The JNI environment or the class, which the functions do not read.
type Unread = *mut c_void;

type Create = unsafe extern "C" fn(Unread, Unread) -> *mut RawParser;
type Destroy = unsafe extern "C" fn(Unread, Unread, *mut RawParser);
type ConvertPath = unsafe extern "C" fn(Unread, Unread, *const u8, usize, *mut ByteSink);
/// Reads the value of type `R` at a pointer. The arguments after the parser
/// are the document, its length and the readable bytes after it, the pointer
/// and its length, and the outcome.
type Query<R> = unsafe extern "C" fn(
    Unread,
    Unread,
    *mut RawParser,
    *const u8,
    usize,
    usize,
    *const u8,
    usize,
    *mut Outcome,
) -> R;

/// Reads the elements of an array. The arguments after the outcome are the fields, the cells of
/// their values, the numbers of both, the texts, and the bytes that they would need.
type ExtractArray = unsafe extern "C" fn(
    Unread,
    Unread,
    *mut RawParser,
    *const u8,
    usize,
    usize,
    // whether the document is ASCII, a jboolean
    u8,
    *mut Outcome,
    *mut Field,
    *mut Cell,
    i64,
    i64,
    *mut ByteSink,
    *mut i64,
) -> i32;

/// `json_native_api_t` of `json.cpp`.
#[repr(C)]
#[derive(Copy, Clone)]
pub struct JsonApi {
    version: i64,
    /// The readable bytes a document needs after its end.
    padding: i64,
    create: Create,
    destroy: Destroy,
    convert_path: ConvertPath,
    query_boolean: Query<u8>,
    query_short: Query<i16>,
    query_int: Query<i32>,
    query_long: Query<i64>,
    query_double: Query<f64>,
    query_utf8: unsafe extern "C" fn(
        Unread,
        Unread,
        *mut RawParser,
        *const u8,
        usize,
        usize,
        // whether the document is ASCII, a jboolean
        u8,
        *const u8,
        usize,
        *mut Outcome,
        *mut ByteSink,
        i64,
    ),
    query_value: unsafe extern "C" fn(
        Unread,
        Unread,
        *mut RawParser,
        *const u8,
        usize,
        usize,
        *const u8,
        usize,
        *mut Outcome,
        *mut ByteSink,
        i64,
    ) -> i64,
    extract_array: ExtractArray,
}

/// `questdb_byte_sink_t`.
#[repr(C, packed)]
pub struct ByteSink {
    ptr: *mut u8,
    lo: *mut u8,
    hi: *mut u8,
    overflow: u8,
    _padding: [u8; 3],
    ascii: u8,
}

const _: () = assert!(size_of::<ByteSink>() == 29);

impl ByteSink {
    fn over(bytes: &mut [u8]) -> Self {
        let range = bytes.as_mut_ptr_range();
        Self {
            ptr: range.start,
            lo: range.start,
            hi: range.end,
            overflow: 0,
            _padding: [0; 3],
            ascii: 1,
        }
    }

    /// The bytes written.
    fn len(&self) -> usize {
        (self.ptr as usize).saturating_sub(self.lo as usize)
    }
}

/// `column_desc_t`: a field of the objects of an array, or its elements when they are none.
#[repr(C)]
pub struct Field {
    name: *const u8,
    name_size: i64,
    /// The tag of its type, one of those the parser reads.
    ty: i32,
    max_size: i32,
    /// The sink of the array takes the texts.
    sink: *const ByteSink,
}

/// `column_result_t`: the value of a field of an element.
#[repr(C)]
#[derive(Copy, Clone)]
pub struct Cell {
    /// The bits of the value. For a text, the high half is where it starts in the texts of the
    /// array, and the low half its size.
    pub value: i64,
    /// 0 is success.
    pub error: i32,
    /// A `SimdJsonType`.
    pub ty: i32,
    pub number_type: i32,
    pub truncated: i32,
}

/// The room that a [`Reader`] makes for documents at least, and by which it grows.
const LEAST_ROOM: usize = 1 << 12;

/// The elements that a [`Reader`] has room for from the first array on.
const LEAST_ELEMENTS: usize = 16;

/// The bytes that an element takes at least, with the comma behind it.
const LEAST_ELEMENT_BYTES: usize = 2;

/// Those of `SimdJsonError`.
const OUT_OF_MEMORY: i32 = 2;
const NO_SUCH_FIELD: i32 = 20;

/// Those of `SimdJsonType`.
const STRING: i32 = 4;
const NULL: i32 = 6;

impl Claim for Cell {}

impl Cell {
    /// The cell of a field that an element lacks.
    pub const ABSENT: Self = Self {
        value: 0,
        error: NO_SUCH_FIELD,
        ty: 0,
        number_type: 0,
        truncated: 0,
    };

    pub fn is_null(&self) -> bool {
        self.error != 0 || self.ty == NULL
    }

    pub fn is_string(&self) -> bool {
        self.error == 0 && self.ty == STRING
    }
}

impl Field {
    /// The field `name`, whose value the parser reads as one of the type with the tag `ty`.
    ///
    /// # Safety
    /// The name stays for as long as the field.
    pub unsafe fn new(name: &[u8], ty: i32) -> Self {
        Self {
            name: name.as_ptr(),
            name_size: name.len() as i64,
            ty,
            max_size: 0,
            sink: null(),
        }
    }

    pub fn name(&self) -> &[u8] {
        // SAFETY: the caller of `new` keeps the name.
        unsafe { slice::from_raw_parts(self.name, self.name_size as usize) }
    }
}

/// `json_result`: what a query found.
#[repr(C)]
#[derive(Copy, Clone, Default, Debug)]
pub struct Outcome {
    /// 0 is success.
    pub error: i32,
    /// A `SimdJsonType`.
    pub ty: i32,
    /// A `SimdJsonNumberType`.
    pub number_type: i32,
    pub truncated: i32,
}

/// The table of the process.
static API: OnceLock<JsonApi> = OnceLock::new();

/// Keeps the table at `api`, which `SimdJsonParser.getNativeApi` returned.
///
/// # Safety
/// `api` is null or the address of such a table.
pub unsafe fn link(api: *const JsonApi) -> KernelResult<()> {
    if api.is_null() || !api.is_aligned() {
        return Err(KernelError::invalid("the JSON parser has no entry points"));
    }
    // the version comes first in every layout, and says whether the rest is
    // the one this module reads
    // SAFETY: the table starts with its version.
    let version = unsafe { api.cast::<i64>().read() };
    if version != VERSION {
        return Err(KernelError::invalid(format!(
            "libquestdb and libquestdbr disagree on the JSON parser [version={version}, expected={VERSION}]"
        )));
    }
    // SAFETY: a table of this version is a `JsonApi`.
    API.get_or_init(|| unsafe { api.read() });
    Ok(())
}

/// The table, once Java linked it.
pub fn api() -> KernelResult<JsonApi> {
    API.get()
        .copied()
        .ok_or_else(|| KernelError::invalid("the JSON parser is not linked"))
}

impl JsonApi {
    /// `SimdJsonParser.convertJsonPathToPointer`: the JSON pointer of a path
    /// such as `$.a[0]`.
    pub fn pointer(&self, path: &[u8], allocator: &QdbAllocator) -> KernelResult<AcVec<u8>> {
        // an escaped character takes two bytes, and "-1" stands for a path
        // that is no path
        let mut pointer = AcVec::new_in(allocator.clone());
        pointer.resize(path.len() * 2 + 2, 0)?;
        let mut sink = ByteSink::over(&mut pointer);
        // SAFETY: the sink holds the longest pointer, so the function neither
        // moves nor frees its memory.
        unsafe {
            (self.convert_path)(null_mut(), null_mut(), path.as_ptr(), path.len(), &mut sink)
        };
        let len = sink.len();
        pointer.truncate(len);
        Ok(pointer)
    }
}

/// A parser and the buffer that holds its document.
pub struct Reader {
    api: JsonApi,
    /// None until there is a document.
    parser: Option<NonNull<RawParser>>,
    /// The document, and the bytes the parser reads after its end.
    document: AcVec<u8>,
    /// The bytes charged for the parser's own buffers.
    charged: usize,
    /// The most elements of the arrays so far, and the fewest bytes that one of them had for each.
    most_elements: usize,
    element_bytes: usize,
    allocator: QdbAllocator,
}

impl Reader {
    pub fn new(api: JsonApi, allocator: &QdbAllocator) -> Self {
        Self {
            api,
            parser: None,
            document: AcVec::new_in(allocator.clone()),
            charged: 0,
            most_elements: 0,
            element_bytes: usize::MAX,
            allocator: allocator.clone(),
        }
    }

    /// Reads the document `json` from now on.
    pub fn open<'a>(&'a mut self, json: &[u8], pointer: &'a [u8]) -> KernelResult<Lookup<'a>> {
        let parser = self.load(json)?;
        Ok(Lookup { reader: self, parser, len: json.len(), pointer })
    }

    /// Writes the document `json` with its padding, and returns the parser for it.
    fn load(&mut self, json: &[u8]) -> KernelResult<NonNull<RawParser>> {
        let parser = match self.parser {
            Some(parser) => parser,
            None => {
                // SAFETY: the table holds the functions of the parser.
                let parser = unsafe { (self.api.create)(null_mut(), null_mut()) };
                let missing = || KernelError::invalid("the JSON parser was not created");
                *self
                    .parser
                    .insert(NonNull::new(parser).ok_or_else(missing)?)
            }
        };
        let size = json.len() + self.api.padding as usize;
        if self.document.capacity() < size {
            self.grow(size)?;
        }
        // the parser looks at the byte after a document that ends with a brace:
        // a brace of an earlier document there would decide whether it takes a
        // malformed one
        self.document.clear();
        self.document.extend_from_slice(json)?;
        self.document.resize(size, 0)?;
        Ok(parser)
    }

    /// Reads the elements of the array `json`, and returns their number, 0 for a document that is
    /// no array. `cells` gets the values of `fields` of one element after the other. `texts` gets
    /// their texts, each of at most `max_size` bytes, which come back, too: `has_texts` tells
    /// whether a field is read as one.
    pub fn elements<'a>(
        &mut self,
        json: &[u8],
        fields: &mut [Field],
        has_texts: bool,
        max_size: usize,
        cells: &mut AcVec<Cell>,
        texts: &'a mut Arena,
    ) -> KernelResult<(usize, &'a [u8])> {
        let len = json.len();
        // The cells of elements that an array lacks cost time, too. So there is room for as many as
        // its size makes likely, but for no more than twice those of the longest one before it.
        let likely =
            (len / self.element_bytes.max(1)).min(2usize.saturating_mul(self.most_elements));
        let mut room = likely.max(LEAST_ELEMENTS).min(len / LEAST_ELEMENT_BYTES);
        let parser = self.load(json)?;
        let document = &self.document;
        // Texts are parts of the document, and an escaped character is shorter than its escape.
        // So there is always room for one more of the largest size: the parser neither moves the
        // memory of the sink nor frees it.
        let max_size = max_size.min(len).min(i32::MAX as usize);
        for field in &mut *fields {
            field.max_size = max_size as i32;
        }
        let text_bytes = if has_texts {
            len.checked_add(max_size)
                .ok_or_else(|| KernelError::invalid("json text buffer size overflow"))?
        } else {
            0
        };
        let mut sink = ByteSink::over(texts.reserve(text_bytes, 1)?);
        let first = cells.len();
        let count = loop {
            cells.truncate(first);
            // the parser writes no cell behind an element that it cannot read
            let needed = room
                .checked_mul(fields.len())
                .and_then(|n| first.checked_add(n))
                .ok_or_else(|| KernelError::invalid("json element cell count overflow"))?;
            cells.resize(needed, Cell::ABSENT)?;
            let mut outcome = Outcome::default();
            let mut missing = 0;
            // SAFETY: as for `Lookup::query`. There is room for `room` elements, and for the
            // texts.
            let count = unsafe {
                (self.api.extract_array)(
                    null_mut(),
                    null_mut(),
                    parser.as_ptr(),
                    document.as_ptr(),
                    len,
                    document.len() - len,
                    // as for `Lookup::text`
                    1,
                    &mut outcome,
                    fields.as_mut_ptr(),
                    cells.as_mut_ptr().add(first),
                    fields.len() as i64,
                    room as i64,
                    &mut sink,
                    &mut missing,
                )
            };
            if outcome.error == OUT_OF_MEMORY {
                return Err(KernelError::out_of_memory());
            }
            if missing != 0 {
                return Err(KernelError::invalid("the texts of an array outgrow it"));
            }
            match usize::try_from(count) {
                Ok(count) => break if outcome.error == 0 { count } else { 0 },
                Err(_) => {
                    room = usize::try_from(count.unsigned_abs()).map_err(|_| {
                        KernelError::invalid("json element count exceeds addressable memory")
                    })?;
                }
            }
        };
        let total = count
            .checked_mul(fields.len())
            .and_then(|n| first.checked_add(n))
            .ok_or_else(|| KernelError::invalid("json element cell count overflow"))?;
        cells.truncate(total);
        if count > 0 {
            self.most_elements = self.most_elements.max(count);
            self.element_bytes = self.element_bytes.min((len / count).max(1));
        }
        Ok((count, texts.commit(sink.len())?))
    }

    /// Frees the memory for documents. The next one takes it again.
    pub fn free(&mut self) {
        if let Some(parser) = self.parser.take() {
            // SAFETY: the reader owns the parser.
            unsafe { (self.api.destroy)(null_mut(), null_mut(), parser.as_ptr()) };
        }
        self.document = AcVec::new_in(self.allocator.clone());
        self.allocator.credit_tracked(mem::take(&mut self.charged));
    }

    /// The bytes that it has for documents.
    pub fn bytes(&self) -> usize {
        self.document.capacity() + self.charged
    }

    /// Makes room for a document of `size` bytes with its padding, and for no much larger one, as
    /// documents may take most of the memory of a query.
    #[cold]
    fn grow(&mut self, size: usize) -> KernelResult<()> {
        let size = size
            .checked_next_multiple_of(LEAST_ROOM)
            .ok_or_else(|| KernelError::invalid("json document size overflow"))?;
        self.document = AcVec::new_in(self.allocator.clone());
        // the parser keeps buffers for the largest document it read, an index
        // of four bytes and a text of one per byte, which nothing else counts
        let needed = size
            .checked_mul(5)
            .ok_or_else(|| KernelError::invalid("json parser memory charge overflow"))?;
        let document = AcVec::with_capacity_in(size, self.allocator.clone())?;
        if needed > self.charged {
            self.allocator.charge_tracked(needed - self.charged)?;
            self.charged = needed;
        }
        self.document = document;
        Ok(())
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.free();
    }
}

/// A document and a pointer into it. Every query parses the document as far as
/// it needs.
pub struct Lookup<'a> {
    reader: &'a mut Reader,
    parser: NonNull<RawParser>,
    len: usize,
    pointer: &'a [u8],
}

impl Lookup<'_> {
    fn query<R>(&mut self, query: Query<R>) -> (R, Outcome) {
        let mut outcome = Outcome::default();
        let document = &self.reader.document;
        // SAFETY: the buffer holds the document and, up to its end, at least
        // the padding; the parser is the reader's own, and `query` is one of
        // its functions.
        let value = unsafe {
            query(
                null_mut(),
                null_mut(),
                self.parser.as_ptr(),
                document.as_ptr(),
                self.len,
                document.len() - self.len,
                self.pointer.as_ptr(),
                self.pointer.len(),
                &mut outcome,
            )
        };
        (value, outcome)
    }

    pub fn boolean(&mut self) -> bool {
        self.query(self.reader.api.query_boolean).0 != 0
    }

    pub fn short(&mut self) -> i16 {
        self.query(self.reader.api.query_short).0
    }

    pub fn int(&mut self) -> i32 {
        self.query(self.reader.api.query_int).0
    }

    pub fn long(&mut self) -> i64 {
        self.query(self.reader.api.query_long).0
    }

    pub fn double(&mut self) -> (f64, Outcome) {
        self.query(self.reader.api.query_double)
    }

    /// Writes the first `out.len()` bytes of the value as text, up to a whole
    /// character, and returns their number.
    pub fn text(&mut self, out: &mut [u8]) -> (usize, Outcome) {
        let mut outcome = Outcome::default();
        let max_size = out.len() as i64;
        let mut sink = ByteSink::over(out);
        let document = &self.reader.document;
        // SAFETY: as for `query`; the sink takes `max_size` bytes, so the
        // function neither moves nor frees its memory. The flag that the
        // document is ASCII only spares a look at the bytes it copies.
        unsafe {
            (self.reader.api.query_utf8)(
                null_mut(),
                null_mut(),
                self.parser.as_ptr(),
                document.as_ptr(),
                self.len,
                document.len() - self.len,
                1,
                self.pointer.as_ptr(),
                self.pointer.len(),
                &mut outcome,
                &mut sink,
                max_size,
            )
        };
        (sink.len(), outcome)
    }

    /// Returns the number the value is, or writes the first `out.len()` bytes
    /// of the text it is and returns their number.
    pub fn value(&mut self, out: &mut [u8]) -> (i64, usize, Outcome) {
        let mut outcome = Outcome::default();
        let max_size = out.len() as i64;
        let mut sink = ByteSink::over(out);
        let document = &self.reader.document;
        // SAFETY: as for `text`.
        let value = unsafe {
            (self.reader.api.query_value)(
                null_mut(),
                null_mut(),
                self.parser.as_ptr(),
                document.as_ptr(),
                self.len,
                document.len() - self.len,
                self.pointer.as_ptr(),
                self.pointer.len(),
                &mut outcome,
                &mut sink,
                max_size,
            )
        };
        (value, sink.len(), outcome)
    }
}

#[cfg(test)]
mod for_stub {
    use super::*;

    impl JsonApi {
        /// A table that reads arrays, and nothing else.
        pub fn with_arrays(create: Create, destroy: Destroy, extract_array: ExtractArray) -> Self {
            unsafe extern "C" fn missing() {
                unreachable!("the stub reads arrays alone");
            }
            let mut words = [missing as *const () as usize; 13];
            words[0] = VERSION as usize;
            words[1] = 64;
            // SAFETY: the table holds two numbers and eleven functions, and nobody calls `missing`.
            let table = unsafe { mem::transmute::<[usize; 13], Self>(words) };
            Self { create, destroy, extract_array, ..table }
        }
    }

    impl ByteSink {
        /// Writes `text`, cut to the size that `field` allows, and returns its cell.
        ///
        /// # Safety
        /// There is room for it.
        pub unsafe fn cell_of_text(&mut self, text: &[u8], field: &Field) -> Cell {
            let size = text.len().min(field.max_size as usize);
            let start = self.len();
            // SAFETY: forwarded to the caller.
            unsafe {
                self.ptr.copy_from_nonoverlapping(text.as_ptr(), size);
                self.ptr = self.ptr.add(size);
            }
            Cell {
                value: ((start as i64) << 32) | size as i64,
                error: 0,
                ty: STRING,
                truncated: (size < text.len()) as i32,
                ..Cell::ABSENT
            }
        }
    }

    impl Cell {
        pub fn of_number(bits: i64) -> Self {
            Self { value: bits, error: 0, ty: 3, ..Self::ABSENT }
        }
    }

    impl Field {
        /// The tag of its type.
        pub fn tag(&self) -> u8 {
            self.ty as u8
        }
    }

    #[test]
    fn grow_does_not_leak_charge_on_oom() {
        use crate::allocator::TestAllocatorState;

        unsafe extern "C" fn create(_: Unread, _: Unread) -> *mut RawParser {
            null_mut()
        }
        unsafe extern "C" fn destroy(_: Unread, _: Unread, _: *mut RawParser) {}
        #[allow(clippy::too_many_arguments)]
        unsafe extern "C" fn extract_array(
            _: Unread,
            _: Unread,
            _: *mut RawParser,
            _: *const u8,
            _: usize,
            _: usize,
            _: u8,
            _: *mut Outcome,
            _: *mut Field,
            _: *mut Cell,
            _: i64,
            _: i64,
            _: *mut ByteSink,
            _: *mut i64,
        ) -> i32 {
            0
        }

        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();
        let api = JsonApi::with_arrays(create, destroy, extract_array);
        let mut reader = Reader::new(api, &alloc);

        // Allow allocating the document buffer (LEAST_ROOM) only, or fail on it; in either case
        // `self.charged` and `tracker_used` must remain consistent on OOM.
        tas.set_tracker_limit(LEAST_ROOM / 2);
        let err = reader.grow(LEAST_ROOM).unwrap_err();
        assert!(err.is_out_of_memory());
        assert_eq!(reader.charged, 0);
        assert_eq!(tas.tracker_used(), 0);

        // Allow document allocation (`LEAST_ROOM`) but fail `charge_tracked` (`5 * LEAST_ROOM`).
        tas.set_tracker_limit(LEAST_ROOM * 2);
        let err = reader.grow(LEAST_ROOM).unwrap_err();
        assert!(err.is_out_of_memory());
        assert_eq!(reader.charged, 0);
        assert_eq!(tas.tracker_used(), 0);

        drop((reader, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
