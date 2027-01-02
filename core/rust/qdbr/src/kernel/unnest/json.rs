/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

//! The elements of JSON arrays.

use super::{Field, Piece};
use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors, ErrorKind};
use crate::kernel::expr::ops::json::api::{api, Cell, Field as ParserField, Reader};
use crate::kernel::expr::ops::text::convert::to_utf16;
use crate::kernel::expr::ops::time::calendar::{Micros, Nanos};
use crate::kernel::expr::ops::time::literal::parse_literal;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::{OwnedVector, Value};
use crate::kernel::expr::view::{Utf8, View};
use crate::kernel::lists::pop;
use crate::kernel::row_store::{LeftTexts, RowBatch, SharedTexts};
use alloc_checked::claim::Claim;

/// The documents of a list, whose elements the rows of the current output have.
///
/// The parser writes the texts of the elements once, and the batches of output point at them.
pub struct Elements {
    reader: Reader,
    /// Their names lie in `names`, which nobody changes.
    fields: AcVec<ParserField>,
    #[allow(dead_code)]
    names: AcVec<u8>,
    types: AcVec<SqlType>,
    /// Whether the parser writes texts, which it does for a TIMESTAMP too.
    has_texts: bool,
    max_size: usize,
    /// The values of the fields of one element after the other.
    cells: AcVec<Cell>,
    /// Those of the rows from `first_row` on.
    documents: AcVec<Document>,
    first_row: usize,
    texts: SharedTexts,
    left: LeftTexts,
}

#[derive(Copy, Clone)]
struct Document {
    first_cell: usize,
    elements: usize,
    texts: *const [u8],
}

impl Claim for Document {}

/// A place of the output, and the element whose value it gets.
struct Place {
    row: usize,
    element: usize,
}

impl Elements {
    pub fn new(fields: &[Field], max_size: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut own = AcVec::with_capacity_in(fields.len(), allocator.clone())?;
        let mut types = AcVec::with_capacity_in(fields.len(), allocator.clone())?;
        let size = fields.iter().map(|field| field.name.len()).sum();
        let mut names = AcVec::with_capacity_in(size, allocator.clone())?;
        for field in fields {
            names.extend_from_slice(field.name)?;
            types.push(field.ty)?;
        }
        let mut rest: &[u8] = &names;
        for field in fields {
            let (name, others) = rest.split_at(field.name.len());
            rest = others;
            let read_as = match field.ty {
                SqlType::BOOLEAN
                | SqlType::SHORT
                | SqlType::INT
                | SqlType::LONG
                | SqlType::DOUBLE
                | SqlType::VARCHAR
                | SqlType::TIMESTAMP_MICRO
                | SqlType::TIMESTAMP_NANO => field.ty.tag(),
                SqlType::STRING => tag::VARCHAR,
                SqlType::DATE => tag::LONG,
                other => {
                    return Err(KernelError::invalid(format!(
                        "unsupported JSON UNNEST field type {other}"
                    )))
                }
            };
            // SAFETY: the names stay as they are and where they are.
            own.push(unsafe { ParserField::new(name, read_as as i32) })?;
        }
        let is_text =
            |ty: &SqlType| matches!(ty.tag(), tag::VARCHAR | tag::STRING | tag::TIMESTAMP);
        Ok(Self {
            reader: Reader::new(api()?, allocator),
            has_texts: types.iter().any(is_text),
            fields: own,
            names,
            types,
            max_size,
            cells: AcVec::new_in(allocator.clone()),
            documents: AcVec::new_in(allocator.clone()),
            first_row: 0,
            texts: SharedTexts::new(allocator)?,
            left: LeftTexts::new(allocator),
        })
    }

    /// Forgets the documents, but for the last one with `is_continued`, which is that of `row`.
    /// The next one is that of the row behind it, or of `row`: it returns whether the first is
    /// there.
    pub fn begin(&mut self, row: usize, is_continued: bool) -> KernelResult<bool> {
        self.first_row = row;
        let last = pop(&mut self.documents).filter(|_| is_continued);
        self.documents.clear();
        let Some(last) = last else {
            self.cells.clear();
            self.texts.clear(&mut self.left)?;
            return Ok(false);
        };
        let mut texts = last.texts;
        if last.first_cell > 0 {
            let cells = last.first_cell..self.cells.len();
            let count = cells.len();
            self.cells.copy_within(cells, 0);
            self.cells.truncate(count);
            self.texts.move_on(&mut self.left, |_, own| {
                // SAFETY: those before still have the texts.
                texts = own.store(unsafe { &*texts }, 1)?;
                Ok(())
            })?;
        }
        self.documents
            .push(Document { first_cell: 0, texts, ..last })?;
        Ok(true)
    }

    /// Forgets the documents.
    pub fn forget(&mut self) {
        self.documents.clear();
    }

    /// Forgets the documents, and frees their memory.
    pub fn free(&mut self) {
        let allocator = self.cells.allocator().clone();
        self.documents.clear();
        self.reader.free();
        self.texts.free();
        self.left = LeftTexts::new(&allocator);
        self.cells = AcVec::new_in(allocator);
    }

    /// The bytes that [`Elements::free`] frees.
    pub fn bytes(&self) -> usize {
        let cells = self.cells.capacity() * size_of::<Cell>();
        self.reader.bytes() + cells + self.texts.arena().allocated()
    }

    /// Reads the document of the next row, and returns the number of its elements.
    ///
    /// # Safety
    /// `json` is a VARCHAR that is readable for the call.
    pub unsafe fn read(&mut self, json: View) -> KernelResult<usize> {
        let json = if json.is_null() {
            &[]
        } else {
            // SAFETY: forwarded to the caller.
            unsafe { json.units::<Utf8>() }
        };
        let first_cell = self.cells.len();
        let (elements, texts): (_, &[u8]) = if lacks_elements(json) {
            (0, &[])
        } else {
            let (texts, cells) = (self.texts.arena_mut(), &mut self.cells);
            let (fields, has_texts) = (&mut self.fields, self.has_texts);
            self.reader
                .elements(json, fields, has_texts, self.max_size, cells, texts)?
        };
        self.documents
            .push(Document { first_cell, elements, texts })?;
        Ok(elements)
    }

    /// Adds a column for each field with the values of the `pieces`, which have `rows` rows.
    pub fn write(
        &mut self,
        pieces: &[Piece],
        rows: usize,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        let arena_bytes = self.texts.arena().allocated();
        // Under a memory limit, compact small extracted VARCHARs into the batch's own arena
        // rather than pinning a large document-sized `SharedTexts` reservation (`len + max_size`).
        let mut copies_texts = false;
        if self.cells.allocator().query_limit().is_some()
            && arena_bytes > 4_096
            && self.types.iter().any(|ty| ty.tag() == tag::VARCHAR)
        {
            let mut total_bytes = 0usize;
            for (field, &ty) in self.types.iter().enumerate() {
                if ty.tag() == tag::VARCHAR {
                    let source = Source { elements: self, pieces, field };
                    total_bytes = total_bytes.saturating_add(source.text_bytes());
                }
            }
            copies_texts = total_bytes.saturating_mul(8) < arena_bytes;
        }
        let mut held = None;
        for (field, &ty) in self.types.iter().enumerate() {
            batch.compute(ty, 0, |vector, errors| {
                let source = Source { elements: self, pieces, field };
                match ty.tag() {
                    tag::BOOLEAN => source.fixed(vector, rows, 0u8, |value| (value != 0) as u8),
                    tag::SHORT => source.fixed(vector, rows, 0i16, |value| value as i16),
                    tag::INT => source.fixed(vector, rows, i32::MIN, |value| value as i32),
                    tag::DOUBLE => {
                        let null = f64::from_bits(nulls::DOUBLE_BITS);
                        source.fixed(vector, rows, null, |value| f64::from_bits(value as u64))
                    }
                    tag::TIMESTAMP => source.timestamps(ty, vector, rows, errors),
                    tag::STRING => source.strings(vector, rows, errors),
                    tag::VARCHAR => {
                        let bytes = source.texts(vector, rows, copies_texts, errors)?;
                        if !copies_texts {
                            held = Some(held.unwrap_or(0) + bytes);
                        }
                        Ok(())
                    }
                    tag::LONG | tag::DATE => source.fixed(vector, rows, i64::MIN, |value| value),
                    _ => Err(KernelError::invalid(format!(
                        "unsupported JSON UNNEST field type {ty}"
                    ))),
                }
            })?;
        }
        let Some(written) = held else {
            return Ok(());
        };
        // the batch keeps the whole arena from going, which has room for all of each document
        let (texts, allocated) = self.texts.hold_counted();
        batch.hold_texts(texts, written, allocated)
    }
}

/// The values of one field.
struct Source<'a> {
    elements: &'a Elements,
    pieces: &'a [Piece],
    field: usize,
}

impl Source<'_> {
    /// Calls `each` with the cell of each row of the output, that of an absent field behind the
    /// elements of a document, and with where its text starts.
    #[inline(always)]
    fn for_each(
        &self,
        mut each: impl FnMut(Place, &Cell, &[u8]) -> KernelResult<()>,
    ) -> KernelResult<()> {
        let own = self.elements;
        let width = own.fields.len();
        for piece in self.pieces {
            let document = own.documents.get(piece.row - own.first_row);
            let (cells, texts) = document.map_or((&[][..], &[][..]), |document| {
                let cells = own.cells.get(document.first_cell..).unwrap_or_default();
                (
                    cells.get(..document.elements * width).unwrap_or_default(),
                    // SAFETY: the texts stay until `begin` forgets the document.
                    unsafe { &*document.texts },
                )
            });
            let cells = cells.get(piece.first * width..).unwrap_or_default();
            let mut cells = cells.iter().skip(self.field).step_by(width);
            for at in 0..piece.count {
                let place = Place { row: piece.at + at, element: piece.first + at };
                each(place, cells.next().unwrap_or(&Cell::ABSENT), texts)?;
            }
        }
        Ok(())
    }

    #[inline(always)]
    fn fixed<T: Value>(
        &self,
        vector: &mut OwnedVector,
        rows: usize,
        null: T,
        value_of: impl Fn(i64) -> T,
    ) -> KernelResult<()> {
        let values = vector.dense::<T>(rows)?;
        self.for_each(|place, cell, _| {
            if let Some(value) = values.get_mut(place.row) {
                *value = if cell.error == 0 {
                    value_of(cell.value)
                } else {
                    null
                };
            }
            Ok(())
        })
    }

    /// The text of `cell` among the `texts` of its document, or None for one that is too long,
    /// whose error `errors` gets then.
    #[inline(always)]
    fn text<'a>(
        &self,
        place: &Place,
        cell: &Cell,
        texts: &'a [u8],
        errors: &mut CellErrors,
    ) -> KernelResult<Option<&'a [u8]>> {
        if cell.truncated != 0 {
            self.fail(place, errors)?;
            return Ok(None);
        }
        let (start, size) = (cell.value as u64 >> 32, cell.value as u32);
        let text = texts.get(start as usize..).unwrap_or_default();
        Ok(text.get(..size as usize))
    }

    #[cold]
    fn fail(&self, place: &Place, errors: &mut CellErrors) -> KernelResult<()> {
        let field = self.elements.fields.get(self.field);
        let name = field.map_or(&[][..], ParserField::name);
        // SAFETY: the name lasts for the call.
        unsafe {
            errors.push(CellError {
                row: place.row as u32,
                kind: ErrorKind::JsonValueSize as u16,
                data: name.as_ptr() as u64,
                data_size: name.len() as u32,
                a: self.elements.max_size as i64,
                b: place.element as i64,
                ..CellError::default()
            })
        }
    }

    fn timestamps(
        &self,
        ty: SqlType,
        vector: &mut OwnedVector,
        rows: usize,
        errors: &mut CellErrors,
    ) -> KernelResult<()> {
        let values = vector.dense::<i64>(rows)?;
        let is_nanos = ty.is_timestamp_nano();
        self.for_each(|place, cell, texts| {
            let value = if cell.error != 0 {
                None
            } else if cell.is_string() {
                self.text(&place, cell, texts, errors)?.and_then(|bytes| {
                    if is_nanos {
                        parse_literal::<Nanos>(bytes)
                    } else {
                        parse_literal::<Micros>(bytes)
                    }
                })
            } else {
                Some(cell.value)
            };
            if let Some(slot) = values.get_mut(place.row) {
                *slot = value.unwrap_or(i64::MIN);
            }
            Ok(())
        })
    }

    /// Sums the byte lengths of non-NULL, non-truncated texts of this field across `pieces`.
    fn text_bytes(&self) -> usize {
        let mut bytes = 0usize;
        let _ = self.for_each(|_, cell, _| {
            if !cell.is_null() && cell.truncated == 0 {
                bytes = bytes.saturating_add(cell.value as u32 as usize);
            }
            Ok(())
        });
        bytes
    }

    /// Writes the texts, and returns the bytes that they take. When `copies` is true, copies each
    /// text into `vector`'s arena so the batch does not pin the parser's `SharedTexts` arena.
    fn texts(
        &self,
        vector: &mut OwnedVector,
        rows: usize,
        copies: bool,
        errors: &mut CellErrors,
    ) -> KernelResult<usize> {
        let mut bytes = 0;
        let (views, arena) = vector.views(rows)?;
        self.for_each(|place, cell, texts| {
            let mut view = View::NULL;
            if !cell.is_null() {
                if let Some(text) = self.text(&place, cell, texts, errors)? {
                    bytes += text.len();
                    let is_ascii = text.is_ascii();
                    let stored = if copies { arena.store(text, 1)? } else { text };
                    view = View::text::<Utf8>(stored, is_ascii)?;
                }
            }
            if let Some(slot) = views.get_mut(place.row) {
                *slot = view;
            }
            Ok(())
        })?;
        Ok(bytes)
    }

    fn strings(
        &self,
        vector: &mut OwnedVector,
        rows: usize,
        errors: &mut CellErrors,
    ) -> KernelResult<()> {
        let (views, arena) = vector.views(rows)?;
        self.for_each(|place, cell, texts| {
            let mut view = None;
            if !cell.is_null() {
                if let Some(text) = self.text(&place, cell, texts, errors)? {
                    view = to_utf16(text, text.is_ascii(), arena)?;
                }
            }
            if let Some(slot) = views.get_mut(place.row) {
                *slot = view.unwrap_or(View::NULL);
            }
            Ok(())
        })
    }
}

/// Whether `json` surely is no array with an element, so that nobody has to parse it: a mark of
/// the byte order and whitespace may stand before an array.
fn lacks_elements(json: &[u8]) -> bool {
    let json = json.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(json);
    let mut tokens = json.iter().filter(|byte| !b" \t\n\r".contains(byte));
    tokens.next() != Some(&b'[') || matches!(tokens.next(), None | Some(b']'))
}

#[cfg(test)]
mod tests {
    use super::lacks_elements;

    #[test]
    fn a_document_without_an_element_is_not_parsed() {
        for json in [
            "",
            " ",
            "[",
            "[]",
            "\u{feff}",
            "\u{feff} \t[ \r\n] x",
            "{}",
            "1",
            "x[1]",
            "[ ",
            " [\n",
        ] {
            assert!(lacks_elements(json.as_bytes()), "{json:?}");
        }
        for json in ["[1]", "\u{feff}[1]", " \n[ {", "[,", "[\u{feff}]", "[["] {
            assert!(!lacks_elements(json.as_bytes()), "{json:?}");
        }
    }
}
