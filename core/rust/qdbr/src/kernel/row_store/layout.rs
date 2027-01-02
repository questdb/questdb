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

//! Where the values of a row lie.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::types::{null_bytes, tag, SqlType};
use crate::kernel::expr::view::View;
use std::slice;

/// Maximum text payload length in bytes stored inline inside a 16-byte key-row slot
/// (4-byte prefix in word 0 + 8-byte tail in word 1, zero heap or arena allocation).
pub(crate) const MAX_INLINE_TEXT_BYTES: usize = 12;

/// Whether `ty` is a variable-width text type (`VARCHAR` or `STRING`) eligible for 12-byte
/// inline storage inside key rows. (`SYMBOL` is fixed-width 4B; `BINARY` and `ARRAY` are not.)
#[inline(always)]
pub(crate) const fn is_inline_text_type(ty: SqlType) -> bool {
    matches!(ty.tag(), tag::VARCHAR | tag::STRING)
}

/// Reads bytes `4..size` (`5 <= size <= 12`) at `address` into a zero-padded little-endian `u64`
/// with zero out-of-bounds reads.
///
/// # Safety
/// `address` points to at least `size` readable bytes and `5 <= size <= MAX_INLINE_TEXT_BYTES`.
#[inline(always)]
pub(crate) unsafe fn read_inline_tail(address: u64, size: usize) -> u64 {
    debug_assert!((5..=MAX_INLINE_TEXT_BYTES).contains(&size));
    let tail_len = size - 4;
    let ptr = (address as usize + 4) as *const u8;
    // SAFETY: `address` has `size` readable bytes, so `ptr` has `tail_len` (`1..=8`) bytes.
    unsafe {
        if tail_len >= 4 {
            let lo = (ptr as *const u32).read_unaligned() as u64;
            let hi = (ptr.add(tail_len - 4) as *const u32).read_unaligned() as u64;
            lo | (hi << ((tail_len - 4) * 8))
        } else {
            let b0 = *ptr as u64;
            let b1 = *ptr.add(tail_len >> 1) as u64;
            let b2 = *ptr.add(tail_len - 1) as u64;
            b0 | (b1 << ((tail_len >> 1) * 8)) | (b2 << ((tail_len - 1) * 8))
        }
    }
}

/// Packs an input text [`View`] (`size <= 12` bytes, including NULL and empty) into a canonical
/// 16-byte inline key-row slot whose word 1 holds zero-padded bytes `4..size` (or `0` when
/// `size <= 4`).
///
/// # Safety
/// `view` is a readable view of type `ty` with `view.size(ty) <= MAX_INLINE_TEXT_BYTES`.
#[inline(always)]
pub(crate) unsafe fn pack_inline_text(view: View, ty: SqlType) -> View {
    let size = view.size(ty);
    debug_assert!(size <= MAX_INLINE_TEXT_BYTES);
    let tail = if size <= 4 {
        0
    } else {
        // SAFETY: forwarded to the caller.
        unsafe { read_inline_tail(view.address(), size) }
    };
    View::of_head(view.head(), tail)
}

/// Returns the byte slice of a text stored in an inline-enabled key row, unpacking inline bytes
/// (`<= 12B`) into `scratch` without dereferencing word 1.
///
/// # Safety
/// `stored` came from an inline-enabled key row of type `ty`; if `size > 12`, word 1 points to
/// `size` readable bytes that outlive `'a`.
#[inline(always)]
pub(crate) unsafe fn inline_text_bytes(
    stored: View,
    ty: SqlType,
    scratch: &mut [u8; MAX_INLINE_TEXT_BYTES],
) -> &[u8] {
    let size = stored.size(ty);
    if size == 0 {
        return &[];
    }
    if size <= MAX_INLINE_TEXT_BYTES {
        scratch[..4].copy_from_slice(&((stored.head() >> 32) as u32).to_le_bytes());
        scratch[4..].copy_from_slice(&stored.address().to_le_bytes());
        return &scratch[..size];
    }
    // SAFETY: `size > 12`, so word 1 is a valid pointer to `size` readable bytes (caller).
    unsafe { slice::from_raw_parts(stored.address() as *const u8, size) }
}

/// The alignment of a row, and so the largest of a value.
const ROW_ALIGNMENT: usize = 8;
/// The size of a cache line.
const LINE: usize = 64;

/// One value of a row: a value of a fixed width, or the
/// [`View`](crate::kernel::expr::view::View) of one whose size varies.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Field {
    pub ty: SqlType,
    pub width: usize,
    pub offset: usize,
}

/// The layout of the rows of a table: `head` bytes that belong to the kernel, then
/// the values, each at a multiple of its width, up to 8.
pub struct RowLayout {
    fields: AcVec<Field>,
    stride: usize,
    /// Whether variable-width text fields (`VARCHAR`/`STRING`) of `<= 12` bytes are stored inline
    /// in their 16-byte row slot (word 0 = head + 4B prefix, word 1 = zero-padded tail bytes).
    has_inline_texts: bool,
}

impl RowLayout {
    /// The layout of rows of values of `types`, in the order that wastes the least
    /// space. A type with an offset lies at that offset of the head.
    pub fn new(
        head: usize,
        types: impl IntoIterator<Item = (SqlType, Option<usize>), IntoIter: Clone>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let types = types.into_iter();
        let mut fields = AcVec::with_capacity_in(types.clone().count(), allocator.clone())?;
        for (ty, offset) in types {
            let width = ty
                .vector_width()
                .ok_or_else(|| KernelError::invalid(format!("no row holds a {ty}")))?;
            fields.push(Field { ty, width, offset: offset.unwrap_or(usize::MAX) })?;
        }
        let mut end = head;
        while fields.iter().any(|field| field.offset == usize::MAX) {
            // the widest value that fits here without a gap, or else the narrowest
            let align = |field: &Field| field.width.min(ROW_ALIGNMENT);
            let open = |field: &&mut Field| field.offset == usize::MAX;
            let fitting = fields
                .iter_mut()
                .filter(open)
                .filter(|field| end.is_multiple_of(align(field)))
                .max_by_key(|field| align(field));
            match fitting {
                Some(field) => {
                    field.offset = end;
                    end += field.width;
                }
                None => {
                    let narrowest = fields.iter_mut().filter(open).map(|field| align(field));
                    end = end.next_multiple_of(narrowest.min().unwrap_or(1));
                }
            }
        }
        Ok(Self {
            fields,
            stride: stride(end),
            has_inline_texts: false,
        })
    }

    /// Creates a row layout with exact pre-computed `fields` and `stride` (used for G-3 hashless
    /// compact pair rows where key fields sit at their shifted `offset - 8` positions).
    pub(crate) fn from_fields_and_stride(
        fields: AcVec<Field>,
        stride: usize,
        has_inline_texts: bool,
    ) -> Self {
        Self { fields, stride, has_inline_texts }
    }

    /// Enables 12-byte inline short-text storage for `VARCHAR` and `STRING` fields in this layout.
    pub(crate) fn enable_inline_texts(&mut self) {
        self.has_inline_texts = true;
    }

    /// Whether this layout stores `<= 12`-byte `VARCHAR` and `STRING` values inline in the row.
    #[cfg(test)]
    #[inline(always)]
    pub(crate) fn has_inline_texts(&self) -> bool {
        self.has_inline_texts
    }

    /// Whether a field of type `ty` in this layout uses 12-byte inline short-text storage.
    #[inline(always)]
    pub(crate) fn uses_inline_text(&self, ty: SqlType) -> bool {
        self.has_inline_texts && is_inline_text_type(ty)
    }

    pub fn fields(&self) -> &[Field] {
        &self.fields
    }

    /// Whether a value of a row lies elsewhere.
    pub fn has_texts(&self) -> bool {
        self.fields.iter().any(|field| field.ty.is_variable())
    }

    /// Copies the texts of the row at `row` to `arena`, where its views point then.
    ///
    /// # Safety
    /// The row has this layout, its texts are readable, and no one else uses it.
    pub unsafe fn copy_texts(&self, row: u64, arena: &mut Arena) -> KernelResult<()> {
        for field in self.fields.iter().filter(|field| field.ty.is_variable()) {
            let cell = (row as usize + field.offset) as *mut View;
            // SAFETY: the field holds a view (or inline text slot); the rest is forwarded to caller.
            let view = unsafe { cell.read_unaligned() };
            if self.uses_inline_text(field.ty) && view.size(field.ty) <= MAX_INLINE_TEXT_BYTES {
                // Already stored inline in the 16-byte row slot (word 1 is payload bytes, not a ptr).
                continue;
            }
            unsafe { cell.write_unaligned(view.copy_to(field.ty, arena)?) };
        }
        Ok(())
    }

    pub fn field(&self, index: usize) -> KernelResult<&Field> {
        self.fields
            .get(index)
            .ok_or_else(|| KernelError::invalid(format!("a row has no value {index}")))
    }

    /// The distance between two rows, a multiple of 8.
    #[inline(always)]
    pub fn stride(&self) -> usize {
        self.stride
    }

    /// Writes the row whose values are all NULL, but for its head, which it zeroes.
    pub fn write_nulls(&self, row: &mut [u8]) -> KernelResult<()> {
        row.fill(0);
        for field in self.fields.iter() {
            let null = null_bytes(field.ty)
                .ok_or_else(|| KernelError::invalid(format!("{} has no NULL value", field.ty)))?;
            let target = row.get_mut(field.offset..field.offset + field.width);
            match (target, null.get(..field.width)) {
                (Some(target), Some(null)) => target.copy_from_slice(null),
                _ => return Err(KernelError::invalid("a value outside its row")),
            }
        }
        Ok(())
    }
}

/// The distance between rows of `size` bytes: a power of two up to a cache line
/// when that takes at most a third more memory, since no row then spans two lines.
fn stride(size: usize) -> usize {
    let size = size.next_multiple_of(ROW_ALIGNMENT).max(ROW_ALIGNMENT);
    let power = size.next_power_of_two();
    if power <= LINE && power * 3 <= size * 4 {
        power
    } else {
        size
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    fn layout(head: usize, types: &[(SqlType, Option<usize>)]) -> (Vec<usize>, usize) {
        let tas = TestAllocatorState::new();
        let types = types.iter().copied();
        let layout = RowLayout::new(head, types, &tas.allocator()).unwrap();
        let offsets = layout.fields().iter().map(|field| field.offset).collect();
        (offsets, layout.stride())
    }

    #[test]
    fn values_fill_the_gaps_of_a_row() {
        let own = |ty| (ty, None);
        assert_eq!(layout(8, &[]), (vec![], 8));
        assert_eq!(layout(4, &[own(SqlType::INT)]), (vec![4], 8));
        // the INT closes the gap after the head
        assert_eq!(
            layout(4, &[own(SqlType::LONG), own(SqlType::INT)]),
            (vec![8, 4], 16)
        );
        assert_eq!(
            layout(
                4,
                &[
                    own(SqlType::BYTE),
                    own(SqlType::VARCHAR),
                    own(SqlType::SHORT)
                ]
            ),
            (vec![6, 8, 4], 32)
        );
        // nothing fits after the head but at a multiple of 8
        assert_eq!(layout(4, &[own(SqlType::DOUBLE)]), (vec![8], 16));
        // a key in the head
        assert_eq!(
            layout(8, &[(SqlType::INT, Some(4)), own(SqlType::LONG)]),
            (vec![4, 8], 16)
        );
    }

    #[test]
    fn strides_keep_rows_in_a_line_for_little_memory() {
        for (size, expected) in [
            (0, 8),
            (3, 8),
            (8, 8),
            (12, 16),
            (17, 32),
            (24, 32),
            (33, 40),
            (40, 40),
            (48, 64),
            (56, 64),
            (64, 64),
            (72, 72),
            (100, 104),
        ] {
            assert_eq!(stride(size), expected, "size {size}");
        }
    }

    #[test]
    fn a_row_of_nulls_holds_the_null_of_each_type() {
        let tas = TestAllocatorState::new();
        let types = [SqlType::INT, SqlType::DOUBLE, SqlType::VARCHAR].map(|ty| (ty, None));
        let layout = RowLayout::new(4, types, &tas.allocator()).unwrap();
        let mut row = vec![0xAA; layout.stride()];
        layout.write_nulls(&mut row).unwrap();
        for field in layout.fields() {
            assert_eq!(
                row[field.offset..field.offset + field.width],
                null_bytes(field.ty).unwrap()[..field.width]
            );
        }
        assert_eq!(row[..4], [0; 4]);
        assert!(RowLayout::new(0, [(SqlType::UNDEFINED, None)], &tas.allocator()).is_err());
        assert!(layout.field(3).is_err());
    }
}
