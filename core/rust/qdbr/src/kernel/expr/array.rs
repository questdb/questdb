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

//! ARRAY values: how a kernel reads the array behind a view, and how it
//! writes one.
//!
//! An [`Array`] is what Java's `ArrayView` is: the lengths of the dimensions,
//! the strides, which are the distances between neighbours along each of
//! them, and the elements. A [`View`] stands for an array in one of two
//! forms:
//!
//! - **A data entry**, as `ArrayTypeDriver` stores one: the lengths, then the
//!   elements in row-major order. The entry ends with its last element, so a
//!   reader finds the elements from the end and needs no alignment.
//! - **An array derived from another one**: a header with lengths and strides
//!   of its own and the address of elements it does not own. A slice, a
//!   subscript that leaves dimensions, a transpose, a flattened array and one
//!   with more dimensions are such headers, so none of them copies an element.
//!
//! Only an operation that computes elements writes an entry. The views of the
//! elements a header names stay valid as long as the header does, since no
//! memory of an evaluation moves before the next one starts.
//!
//! An array is *contiguous* when its elements lie in row-major order without
//! gaps. The flag follows Java's `ArrayView.isVanilla` to the letter, which
//! calls some arrays strided that have no gaps: on some CPUs Java adds up the
//! elements of the two kinds in another order.

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::Fault;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::view::{copy_bytes, View};
use std::slice;

/// The most dimensions of an array: `ColumnType.ARRAY_NDIMS_LIMIT`.
pub const MAX_DIMS: usize = 32;

/// The type of a one-dimensional DOUBLE array.
pub const DOUBLE_1D: SqlType = SqlType::double_array(1);

/// The length of a dimension, or a stride: an int as Java stores it, at any
/// address.
pub type Int = [u8; 4];

/// A DOUBLE element, at any address.
pub type Element = [u8; 8];

/// One number per dimension of an array.
pub type Dims = [usize; MAX_DIMS];

#[inline(always)]
pub fn int(value: &Int) -> usize {
    u32::from_le_bytes(*value) as usize
}

#[inline(always)]
pub fn to_int(value: usize) -> Int {
    (value as u32).to_le_bytes()
}

#[inline(always)]
pub fn double(element: &Element) -> f64 {
    f64::from_le_bytes(*element)
}

/// The number of elements in an array of the lengths `shape`; one that no
/// memory holds is `usize::MAX`.
#[inline(always)]
pub fn count(shape: &[Int]) -> usize {
    match shape {
        [length] => int(length),
        _ => shape
            .iter()
            .fold(1usize, |count, length| count.saturating_mul(int(length))),
    }
}

/// The header of a derived array: the address of the elements it reads from,
/// how many of them there are, the elements of the array, and whether it is
/// contiguous. The lengths and the strides follow.
const HEADER_WORDS: usize = 4;
const HEADER_SIZE: usize = HEADER_WORDS * 8;

/// An array a kernel reads.
#[derive(Copy, Clone)]
pub struct Array<'a> {
    ty: SqlType,
    shape: &'a [Int],
    /// None for a data entry, whose strides follow from its lengths.
    strides: Option<&'a [Int]>,
    /// The elements from the first one of the array on: those of a contiguous
    /// array and no others, or as many as the strides may reach.
    elements: &'a [Element],
    len: usize,
    is_contiguous: bool,
}

/// The elements a derived array reads, from its first one on, and what its
/// lengths do not say.
pub struct Extent<'a> {
    pub elements: &'a [Element],
    pub is_contiguous: bool,
}

impl<'a> Array<'a> {
    /// Fast path for a 1D DOUBLE stored data entry (non-derived).
    ///
    /// Returns:
    /// - `Some(None)` if `view` is NULL
    /// - `Some(Some(elements))` if `view` is a valid non-derived 1D DOUBLE data entry
    /// - `None` if `view` is derived, has another embedded type, or is malformed
    ///   (caller falls back to [`Array::read`]).
    ///
    /// # Safety
    /// As for [`Array::read`]. Additionally, when `view.array_type() == 0`
    /// (no embedded per-row type), the caller must guarantee that the column's
    /// declared type is `DOUBLE_1D` (1-dimensional `DOUBLE[]`).
    #[inline(always)]
    pub unsafe fn read_1d_entry(view: View) -> Option<Option<&'a [Element]>> {
        if view.is_null() {
            return Some(None);
        }
        let code = view.array_type();
        if view.is_derived_array() || (code != 0 && code != DOUBLE_1D.code()) {
            return None;
        }
        let size = view.size(SqlType::ARRAY);
        if size < size_of::<Int>() {
            return None;
        }
        let ptr = view.address() as *const u8;
        // SAFETY: forwarded to the caller; non-null entry of `size >= 4` readable bytes.
        let len = unsafe { u32::from_le_bytes(*(ptr as *const [u8; 4])) } as usize;
        let elem_bytes = len.checked_mul(size_of::<Element>())?;
        let start = size.checked_sub(elem_bytes)?;
        if start < size_of::<Int>() {
            return None;
        }
        let elements = if len == 0 {
            &[]
        } else {
            // SAFETY: `start + elem_bytes == size` and `Element` has alignment 1.
            unsafe { slice::from_raw_parts(ptr.add(start) as *const Element, len) }
        };
        Some(Some(elements))
    }

    /// The array behind `view`, a value of an instruction of type `declared`,
    /// or `None` for NULL.
    ///
    /// # Safety
    /// As for [`View::units`]: an evaluation of the current batch wrote the
    /// view, and the caller drops the array before the next evaluation.
    #[inline(always)]
    pub unsafe fn read(view: View, declared: SqlType) -> KernelResult<Option<Self>> {
        if view.is_null() {
            return Ok(None);
        }
        let ty = match view.array_type() {
            0 => declared,
            code => SqlType::of(code),
        };
        // SAFETY: forwarded to the caller.
        let bytes = unsafe { view.bytes(SqlType::ARRAY) };
        let array =
            if !matches!(ty.array_element(), tag::DOUBLE | tag::UNDEFINED) || ty.has_weak_dims() {
                None
            } else if view.is_derived_array() {
                Self::of_header(ty, bytes)
            } else {
                Self::of_entry(ty, bytes)
            };
        array.map(Some).ok_or_else(|| malformed(ty, bytes.len()))
    }

    #[inline(always)]
    fn of_entry(ty: SqlType, entry: &'a [u8]) -> Option<Self> {
        let (shape, rest) = entry.split_at_checked(ty.array_dims() * size_of::<Int>())?;
        let shape = shape.as_chunks().0;
        let len = count(shape);
        let start = rest
            .len()
            .checked_sub(len.checked_mul(size_of::<Element>())?)?;
        Some(Self {
            ty,
            shape,
            strides: None,
            elements: rest.get(start..)?.as_chunks().0,
            len,
            is_contiguous: true,
        })
    }

    #[inline(always)]
    fn of_header(ty: SqlType, header: &'a [u8]) -> Option<Self> {
        let (words, ints) = header.split_first_chunk::<HEADER_SIZE>()?;
        let [address, count, len, is_contiguous] = {
            let mut out = [0u64; HEADER_WORDS];
            for (out, word) in out.iter_mut().zip(words.as_chunks::<8>().0) {
                *out = u64::from_ne_bytes(*word);
            }
            out
        };
        let (shape, strides) = ints
            .as_chunks()
            .0
            .split_at_checked(ty.array_dims())
            .filter(|(shape, strides)| shape.len() == strides.len())?;
        let elements = if count == 0 {
            &[]
        } else {
            // SAFETY: `derive`, which alone writes headers, took the address
            // and the count from a slice, whose memory lasts as long as the
            // header's.
            unsafe { slice::from_raw_parts(address as *const Element, count as usize) }
        };
        Some(Self {
            ty,
            shape,
            strides: Some(strides),
            elements,
            len: len as usize,
            is_contiguous: is_contiguous != 0,
        })
    }

    /// The type of the array, with its own dimensions.
    #[inline(always)]
    pub fn ty(&self) -> SqlType {
        self.ty
    }

    #[inline(always)]
    pub fn dims(&self) -> usize {
        self.shape.len()
    }

    #[inline(always)]
    pub fn shape(&self) -> &'a [Int] {
        self.shape
    }

    /// The length of dimension `dim`, or 0 for one the array does not have.
    #[inline(always)]
    pub fn length(&self, dim: usize) -> usize {
        self.shape.get(dim).map_or(0, int)
    }

    /// The number of elements.
    #[inline(always)]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The elements in row-major order, when the array is contiguous.
    #[inline(always)]
    pub fn contiguous(&self) -> Option<&'a [Element]> {
        if self.is_contiguous {
            self.elements.get(..self.len)
        } else {
            None
        }
    }

    /// The distance between neighbours along dimension `dim`.
    #[inline(always)]
    pub fn stride(&self, dim: usize) -> usize {
        match self.strides {
            Some(strides) => strides.get(dim).map_or(0, int),
            None => {
                self.shape
                    .get(dim + 1..)
                    .map_or(1, |inner| if inner.is_empty() { 1 } else { count(inner) })
            }
        }
    }

    /// The strides of the array read as one of `dims` dimensions, at least as
    /// many as it has, along which an only element repeats: the array lacks
    /// the first ones, and its own of length 1 stretch.
    #[inline(always)]
    pub fn broadcast_strides(&self, dims: usize) -> Dims {
        let mut out = [0; MAX_DIMS];
        let lead = dims - self.dims().min(dims);
        let mut stride = 1usize;
        for dim in (0..self.dims()).rev() {
            let length = self.length(dim);
            if let Some(slot) = out.get_mut(lead + dim).filter(|_| length != 1) {
                *slot = match self.strides {
                    Some(strides) => strides.get(dim).map_or(0, int),
                    None => stride,
                };
            }
            stride = stride.saturating_mul(length);
        }
        out
    }

    /// The element at `index`, the sum of the position times the stride over
    /// the dimensions.
    #[inline(always)]
    pub fn element(&self, index: usize) -> KernelResult<f64> {
        self.elements
            .get(index)
            .map(double)
            .ok_or_else(|| outside(index, self.elements.len()))
    }

    /// The elements `index` on, for an array derived from this one.
    #[inline(always)]
    pub fn elements_from(&self, index: usize) -> KernelResult<&'a [Element]> {
        self.elements
            .get(index..)
            .ok_or_else(|| outside(index, self.elements.len()))
    }

    /// Calls `f` with the runs of the array's innermost dimension, in
    /// row-major order; those of a contiguous array are one.
    #[inline(always)]
    pub fn for_each_run(&self, mut f: impl FnMut(Run<'a>) -> KernelResult<()>) -> KernelResult<()> {
        if let Some(elements) = self.contiguous() {
            return f(Run { elements, stride: 1, len: elements.len() });
        }
        let dims = self.dims();
        let strides = self.broadcast_strides(dims);
        let inner = dims.saturating_sub(1);
        let (stride, len) = (strides[inner % MAX_DIMS], self.length(inner));
        walk(
            self.shape,
            [&strides],
            #[inline(always)]
            |[at]| f(self.run(at, stride, len)?),
        )
    }

    /// Calls `f` with the elements along the last dimension, in row-major
    /// order. An array without elements has none, whatever its lengths.
    #[inline(always)]
    pub fn for_each_row(&self, mut f: impl FnMut(Run<'a>) -> KernelResult<()>) -> KernelResult<()> {
        let len = self.shape.last().map_or(0, int);
        match self.contiguous() {
            Some(elements) if len > 0 => elements
                .chunks_exact(len)
                .try_for_each(|elements| f(Run { elements, stride: 1, len })),
            Some(_) => Ok(()),
            None => self.for_each_run(f),
        }
    }

    /// The `len` elements at `at`, `stride` apart.
    #[inline(always)]
    pub fn run(&self, at: usize, stride: usize, len: usize) -> KernelResult<Run<'a>> {
        let end = match len {
            0 => at,
            _ => at + (len - 1) * stride + 1,
        };
        self.elements
            .get(at..end)
            .map(|elements| Run { elements, stride, len })
            .ok_or_else(|| outside(end, self.elements.len()))
    }

    /// Calls `f` with each element, in row-major order.
    #[inline(always)]
    pub fn for_each(&self, mut f: impl FnMut(f64)) -> KernelResult<()> {
        self.for_each_run(
            #[inline(always)]
            |run| {
                run.for_each_mut(&mut f);
                Ok(())
            },
        )
    }

    /// Writes the elements in row-major order to `out`, or as many of the first
    /// ones as it holds.
    #[inline(always)]
    pub fn copy_to(&self, out: &mut [f64]) -> KernelResult<()> {
        let mut rest = out;
        self.for_each_run(
            #[inline(always)]
            |run| {
                let len = run.len.min(rest.len());
                let (target, after) = std::mem::take(&mut rest).split_at_mut(len);
                run.copy_to(target);
                rest = after;
                Ok(())
            },
        )
    }

    /// A copy of the array in `arena`, as a data entry.
    pub fn store(&self, arena: &mut Arena) -> KernelResult<View> {
        write(arena, self.ty, self.shape, |out| self.copy_to(out))
    }

    /// The size of the array's data entry.
    pub fn entry_size(&self) -> usize {
        entry_size(self.dims(), self.len)
    }

    /// Writes the array's data entry to `target`, which has the entry's size
    /// and starts at a multiple of 8.
    pub fn write_entry(&self, target: &mut [u8]) -> KernelResult<()> {
        self.copy_to(split_entry(target, self.shape)?)
    }
}

/// The elements of one innermost dimension: `len` of them, `stride` apart in
/// `elements`, which starts with the first and ends with the last.
#[derive(Copy, Clone)]
pub struct Run<'a> {
    pub elements: &'a [Element],
    pub stride: usize,
    pub len: usize,
}

impl Run<'_> {
    /// Calls `f` with each element, in order: a loop of its own for the
    /// elements side by side, for one that repeats, and for the others.
    #[inline(always)]
    pub fn for_each(&self, mut f: impl FnMut(f64)) {
        self.for_each_mut(&mut f);
    }

    #[inline(always)]
    fn for_each_mut(&self, f: &mut impl FnMut(f64)) {
        match self.stride {
            1 => {
                for element in self.elements {
                    f(double(element));
                }
            }
            0 => {
                if let Some(element) = self.elements.first() {
                    let value = double(element);
                    for _ in 0..self.len {
                        f(value);
                    }
                }
            }
            stride => {
                let mut at = 0;
                while at < self.elements.len() {
                    f(double(&self.elements[at]));
                    at += stride;
                }
            }
        }
    }

    /// Writes the elements to `out`, or as many of the first ones as it holds.
    #[inline(always)]
    pub fn copy_to(&self, out: &mut [f64]) {
        if self.stride == 1 {
            for (out, element) in out.iter_mut().zip(self.elements) {
                *out = double(element);
            }
            return;
        }
        let mut out = out.iter_mut();
        self.for_each(
            #[inline(always)]
            |value| {
                if let Some(out) = out.next() {
                    *out = value;
                }
            },
        );
    }
}

/// Walks an array of the lengths `shape` in row-major order, and calls `f` at
/// the start of each run of its innermost dimension with the positions there
/// of the arrays that move by `strides`. An empty array has no runs.
#[inline(always)]
pub fn walk<const N: usize, E>(
    shape: &[Int],
    strides: [&Dims; N],
    mut f: impl FnMut([usize; N]) -> Result<(), E>,
) -> Result<(), E> {
    if count(shape) == 0 {
        return Ok(());
    }
    let mut index = [0usize; MAX_DIMS];
    let mut at = [0usize; N];
    loop {
        f(at)?;
        let mut dim = shape.len().saturating_sub(1);
        loop {
            if dim == 0 {
                return Ok(());
            }
            dim -= 1;
            let (length, slot) = (int(&shape[dim]), &mut index[dim % MAX_DIMS]);
            *slot += 1;
            for (at, strides) in at.iter_mut().zip(strides) {
                *at += strides[dim % MAX_DIMS];
            }
            if *slot < length {
                break;
            }
            *slot = 0;
            for (at, strides) in at.iter_mut().zip(strides) {
                *at -= strides[dim % MAX_DIMS] * length;
            }
        }
    }
}

/// The size of a data entry of `len` elements in `dims` dimensions.
#[inline(always)]
pub fn entry_size(dims: usize, len: usize) -> usize {
    (dims * size_of::<Int>())
        .next_multiple_of(size_of::<Element>())
        .saturating_add(len.saturating_mul(size_of::<Element>()))
}

/// Writes the lengths `shape` to the data entry `entry`, which starts at a
/// multiple of 8, and returns the room for its elements.
#[inline(always)]
fn split_entry<'a>(entry: &'a mut [u8], shape: &[Int]) -> KernelResult<&'a mut [f64]> {
    let (head, elements) = entry
        .split_at_mut_checked(entry_size(shape.len(), 0))
        .ok_or_else(|| KernelError::invalid("an array without room for its shape"))?;
    let (lengths, padding) = head.as_chunks_mut().0.split_at_mut(shape.len());
    lengths.copy_from_slice(shape);
    padding.fill([0; 4]);
    // SAFETY: every bit pattern is a DOUBLE.
    match unsafe { elements.align_to_mut::<f64>() } {
        ([], elements, []) => Ok(elements),
        _ => Err(KernelError::invalid("a misaligned array")),
    }
}

/// Writes a 1D DOUBLE array of `len` elements directly into `arena`, with
/// `scratch` trailing `f64`s for temporary per-element accumulators.
#[inline(always)]
pub fn write_1d_with(
    arena: &mut Arena,
    len: usize,
    scratch: usize,
    fill: impl FnOnce(&mut [f64], &mut [f64]) -> KernelResult<()>,
) -> KernelResult<View> {
    let total = len
        .checked_add(scratch)
        .ok_or_else(|| KernelError::invalid("an array past its size"))?;
    let size = 8usize
        .checked_add(
            len.checked_mul(size_of::<Element>())
                .ok_or_else(|| KernelError::invalid("an array past its size"))?,
        )
        .ok_or_else(|| KernelError::invalid("an array past its size"))?;
    let room = 8usize
        .checked_add(
            total
                .checked_mul(size_of::<Element>())
                .ok_or_else(|| KernelError::invalid("an array past its size"))?,
        )
        .ok_or_else(|| KernelError::invalid("an array past its size"))?;
    let buf = arena.reserve(room, align_of::<f64>())?;
    let ptr = buf.as_mut_ptr();
    // SAFETY: `arena.reserve(room, 8)` returns at least `room >= 8` bytes aligned to 8.
    // The 1D entry header is the 4-byte LE length followed by 4 zero padding bytes.
    unsafe {
        let len_bytes = to_int(len);
        (ptr as *mut [u8; 8]).write([
            len_bytes[0],
            len_bytes[1],
            len_bytes[2],
            len_bytes[3],
            0,
            0,
            0,
            0,
        ]);
        let elements = slice::from_raw_parts_mut(ptr.add(8) as *mut f64, len);
        let extra =
            slice::from_raw_parts_mut(ptr.add(8 + len * size_of::<Element>()) as *mut f64, scratch);
        fill(elements, extra)?;
    }
    View::array(arena.commit(size)?, DOUBLE_1D.code())
}

/// Writes a 1D DOUBLE array of `len` elements directly into `arena`.
#[inline(always)]
pub fn write_1d(
    arena: &mut Arena,
    len: usize,
    fill: impl FnOnce(&mut [f64]) -> KernelResult<()>,
) -> KernelResult<View> {
    write_1d_with(
        arena,
        len,
        0,
        #[inline(always)]
        |elements, _| fill(elements),
    )
}

/// Writes an array of type `ty` and the lengths `shape` into `arena`, whose
/// elements `fill` computes, in row-major order, into memory that holds
/// anything.
#[inline(always)]
pub fn write(
    arena: &mut Arena,
    ty: SqlType,
    shape: &[Int],
    fill: impl FnOnce(&mut [f64]) -> KernelResult<()>,
) -> KernelResult<View> {
    write_with(
        arena,
        ty,
        shape,
        0,
        #[inline(always)]
        |elements, _| fill(elements),
    )
}

/// [`write()`], with room for `scratch` more numbers that `fill` works with.
#[inline(always)]
pub fn write_with(
    arena: &mut Arena,
    ty: SqlType,
    shape: &[Int],
    scratch: usize,
    fill: impl FnOnce(&mut [f64], &mut [f64]) -> KernelResult<()>,
) -> KernelResult<View> {
    let len = count(shape);
    let size = entry_size(shape.len(), len);
    let room = entry_size(shape.len(), len.saturating_add(scratch));
    let elements = split_entry(arena.reserve(room, align_of::<f64>())?, shape)?;
    let (elements, scratch) = elements
        .split_at_mut_checked(len)
        .ok_or_else(|| KernelError::invalid("an array past its size"))?;
    fill(elements, scratch)?;
    View::array(arena.commit(size)?, ty.with_array_dims(shape.len()).code())
}

/// Writes into `arena` an array of type `ty` of at most `max` elements, whose
/// lengths, one per dimension, `fill` finds as it writes the elements. The
/// result is NULL when `fill` returns `false`.
pub fn write_found(
    arena: &mut Arena,
    ty: SqlType,
    max: usize,
    fill: impl FnOnce(&mut [Int], &mut [f64]) -> KernelResult<bool>,
) -> KernelResult<View> {
    let mut shape = [[0; 4]; MAX_DIMS];
    let shape = shape
        .get_mut(..ty.array_dims())
        .ok_or_else(|| malformed(ty, max))?;
    let size = entry_size(shape.len(), max);
    let elements = split_entry(arena.reserve(size, align_of::<f64>())?, shape)?;
    if !fill(shape, elements)? {
        return Ok(View::NULL);
    }
    let size = entry_size(shape.len(), count(shape));
    // the elements stay where `fill` wrote them
    split_entry(arena.reserve(size, align_of::<f64>())?, shape)?;
    View::array(arena.commit(size)?, ty.code())
}

/// Writes into `arena` an array of type `ty` that reads the elements of
/// another one: `fill` sets its lengths and its strides, one per dimension,
/// and returns the elements it reads, or `None` for NULL.
#[inline(always)]
pub fn derive<'e>(
    arena: &mut Arena,
    ty: SqlType,
    fill: impl FnOnce(&mut [Int], &mut [Int]) -> Result<Option<Extent<'e>>, Fault>,
) -> Result<View, Fault> {
    let dims = ty.array_dims();
    let size = HEADER_SIZE + 2 * dims * size_of::<Int>();
    let (words, ints) = arena
        .reserve(size, align_of::<u64>())?
        .split_at_mut_checked(HEADER_SIZE)
        .ok_or_else(|| KernelError::invalid("an array without room for its header"))?;
    let (shape, strides) = ints.as_chunks_mut().0.split_at_mut(dims);
    let Some(Extent { elements, is_contiguous }) = fill(shape, strides)? else {
        return Ok(View::NULL);
    };
    let len = count(shape);
    let header = [
        elements.as_ptr() as u64,
        elements.len() as u64,
        len as u64,
        is_contiguous as u64,
    ];
    for (target, word) in words.as_chunks_mut::<8>().0.iter_mut().zip(header) {
        *target = word.to_ne_bytes();
    }
    Ok(View::derived_array(arena.commit(size)?, ty)?)
}

/// The place of the data entry of `view`, not NULL, a value of an instruction
/// of type `declared`, in a buffer that holds `from` bytes: where it starts and
/// ends. Java aligns the elements of an entry by its offset, so an entry whose
/// elements lie at a multiple of 8 keeps that, and any other moves.
///
/// # Safety
/// As for [`Array::read`].
pub unsafe fn place(from: usize, view: View, declared: SqlType) -> KernelResult<(usize, usize)> {
    if is_entry(view, declared) {
        let at = from + (view.address() as usize).wrapping_sub(from) % 8;
        return Ok((at, at + view.size(SqlType::ARRAY)));
    }
    // SAFETY: forwarded to the caller.
    let array = unsafe { Array::read(view, declared) }?;
    let at = from.next_multiple_of(8);
    Ok((at, at + array.map_or(0, |array| array.entry_size())))
}

/// Writes the data entry of `view` to `target`, where [`place`] puts it.
///
/// # Safety
/// As for [`Array::read`].
pub unsafe fn write_entry(view: View, declared: SqlType, target: &mut [u8]) -> KernelResult<()> {
    if is_entry(view, declared) {
        // SAFETY: forwarded to the caller.
        copy_bytes(unsafe { view.bytes(SqlType::ARRAY) }, target);
        return Ok(());
    }
    // SAFETY: forwarded to the caller.
    match unsafe { Array::read(view, declared) }? {
        Some(array) => array.write_entry(target),
        None => Ok(()),
    }
}

/// Whether the bytes of `view` are a data entry whose elements are aligned:
/// those of an array of DOUBLE end the entry, and only those of a constant or
/// a bind variable may lie anywhere.
fn is_entry(view: View, declared: SqlType) -> bool {
    let ty = match view.array_type() {
        0 => declared,
        code => SqlType::of(code),
    };
    !view.is_derived_array()
        && (ty.array_element() != tag::DOUBLE
            || (view.address() as usize + view.size(SqlType::ARRAY)).is_multiple_of(8))
}

#[cold]
#[inline(never)]
fn malformed(ty: SqlType, size: usize) -> KernelError {
    KernelError::invalid(format!(
        "a malformed array [type={}, size={size}]",
        ty.code()
    ))
}

#[cold]
#[inline(never)]
fn outside(index: usize, count: usize) -> KernelError {
    KernelError::invalid(format!(
        "an array reads past its elements [index={index}, count={count}]"
    ))
}
