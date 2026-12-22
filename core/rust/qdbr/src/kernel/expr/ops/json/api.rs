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
use std::ffi::c_void;
use std::ptr::{null_mut, NonNull};
use std::sync::OnceLock;

/// The version of the table this module reads.
const VERSION: i64 = 1;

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
    parser: NonNull<RawParser>,
    /// The document, and the bytes the parser reads after its end.
    document: AcVec<u8>,
    /// The bytes charged for the parser's own buffers.
    charged: usize,
    allocator: QdbAllocator,
}

impl Reader {
    pub fn new(api: JsonApi, allocator: &QdbAllocator) -> KernelResult<Self> {
        // SAFETY: the table holds the functions of the parser.
        let parser = unsafe { (api.create)(null_mut(), null_mut()) };
        let parser = NonNull::new(parser)
            .ok_or_else(|| KernelError::invalid("the JSON parser was not created"))?;
        Ok(Self {
            api,
            parser,
            document: AcVec::new_in(allocator.clone()),
            charged: 0,
            allocator: allocator.clone(),
        })
    }

    /// Reads the document `json` from now on.
    pub fn open<'a>(&'a mut self, json: &[u8], pointer: &'a [u8]) -> KernelResult<Lookup<'a>> {
        let padding = self.api.padding as usize;
        if self.document.len() < json.len() + padding {
            self.grow(json.len() + padding)?;
        }
        // the parser looks at the byte after a document that ends with a brace:
        // a brace of an earlier document there would decide whether it takes a
        // malformed one
        if let Some((end, document)) = self
            .document
            .get_mut(..=json.len())
            .and_then(<[u8]>::split_last_mut)
        {
            document.copy_from_slice(json);
            *end = 0;
        }
        Ok(Lookup { reader: self, len: json.len(), pointer })
    }

    #[cold]
    fn grow(&mut self, size: usize) -> KernelResult<()> {
        let size = size.next_power_of_two();
        // the parser keeps buffers for the largest document it read, an index
        // of four bytes and a text of one per byte, which nothing else counts
        let needed = 5 * size;
        if needed > self.charged {
            self.allocator.charge_tracked(needed - self.charged)?;
            self.charged = needed;
        }
        self.document.clear();
        self.document.resize(size, 0)?;
        Ok(())
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        // SAFETY: the reader owns the parser.
        unsafe { (self.api.destroy)(null_mut(), null_mut(), self.parser.as_ptr()) };
        self.allocator.credit_tracked(self.charged);
    }
}

/// A document and a pointer into it. Every query parses the document as far as
/// it needs.
pub struct Lookup<'a> {
    reader: &'a mut Reader,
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
                self.reader.parser.as_ptr(),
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
                self.reader.parser.as_ptr(),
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
                self.reader.parser.as_ptr(),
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
