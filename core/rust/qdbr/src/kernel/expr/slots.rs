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

//! The values an execution gives a program: bind variables, and whatever else
//! Java computes once when the execution opens, such as the current time, a
//! table's symbol keys or the values of an uncorrelated subquery.
//!
//! A program reads them by slot: `BIND` one value of the instruction's type,
//! `BIND_LIST` a list of them. Java holds the values, once for all states of the
//! execution, as columns in the layouts of its storage. An instruction reads its
//! slot as others read a column of the batch, see [`input::load`], in place: a
//! state copies none of the values.

use crate::kernel::boundary::assert_layout;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::{self, layout, ColumnDesc};
use crate::kernel::expr::registry::Cx;
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::tag;
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use std::mem::{align_of, size_of};
use std::slice;

/// One chunk of a multi-chunk slot list, as Java describes it.
#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct SlotChunkDesc {
    /// The column of this chunk's values.
    pub values: ColumnDesc,
    /// The number of values in this chunk.
    pub count: u64,
}

// NativeExpressions.java writes or reads it at these places.
assert_layout!(SlotChunkDesc, 104, values = 0, count = 96);

/// The values of one slot, as Java describes them.
#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct SlotDesc {
    /// The column of the values. That of a single value is constant.
    /// Unused when `chunk_count > 0`.
    pub values: ColumnDesc,
    /// The total number of values (across all chunks when `chunk_count > 0`), or 0 for a slot of a
    /// single value that has none, as no instruction reads it.
    pub count: u64,
    /// Address of a contiguous array of `chunk_count` [`SlotChunkDesc`]s, or 0 when
    /// `chunk_count == 0`.
    pub chunks: u64,
    /// Number of chunks in `chunks`. When 0, `values` and `count` describe a single inline column.
    pub chunk_count: u64,
}

// NativeExpressions.java writes or reads it at these places.
assert_layout!(
    SlotDesc,
    120,
    values = 0,
    count = 96,
    chunks = 104,
    chunk_count = 112
);

/// The size Java writes for each [`SlotDesc`].
pub const SLOT_DESC_SIZE: usize = size_of::<SlotDesc>();

/// The slots of an execution, by number.
#[derive(Copy, Clone)]
pub struct Slots {
    descs: *const SlotDesc,
    count: usize,
}

impl Slots {
    /// No slots.
    pub const NONE: Self = Self { descs: std::ptr::null(), count: 0 };

    /// The slots that `descs` describes.
    ///
    /// # Safety
    /// The slots, and the values they describe as [`input::load`] needs it, stay
    /// valid and unchanged for as long as anything reads the result or a copy of it.
    pub unsafe fn new(descs: &[SlotDesc]) -> Self {
        Self { descs: descs.as_ptr(), count: descs.len() }
    }

    /// Reads the value of `slot`, which every row shares, into `out`.
    pub fn load_value(&self, slot: u32, cx: &mut Cx, out: &mut Vector) -> KernelResult<()> {
        match self.get(slot) {
            Some(desc) if desc.chunk_count != 0 || desc.chunks != 0 => {
                Err(KernelError::invalid(format!(
                    "scalar slot {slot} cannot have chunks [chunk_count={}]",
                    desc.chunk_count
                )))
            }
            Some(SlotDesc { values, count: 1.., .. }) => {
                let mut cx = context(values, slot, 1, cx)?;
                // SAFETY: the maker of the slots answers for the column.
                unsafe {
                    if !input::lend(values, slot, &mut cx, out)? {
                        input::read(values, slot, &mut cx, out)?;
                    }
                }
                Ok(())
            }
            _ => Err(KernelError::invalid(format!(
                "slot {slot} has received no value"
            ))),
        }
    }

    /// Reads the list of values of `slot` into `out`.
    pub fn load_list(&self, slot: u32, cx: &mut Cx, out: &mut OwnedVector) -> KernelResult<()> {
        let Some(desc) = self.get(slot) else {
            return Err(KernelError::invalid(format!(
                "slot {slot} has received no list"
            )));
        };
        if desc.chunk_count == 0 {
            if desc.chunks != 0 {
                return Err(KernelError::invalid(format!(
                    "slot {slot} has chunks pointer with zero chunk_count"
                )));
            }
            let count = usize::try_from(desc.count).map_err(|_| {
                KernelError::invalid(format!("slot {slot} count {} overflows usize", desc.count))
            })?;
            // SAFETY: the maker of the slots answers for the column.
            return unsafe {
                input::load(
                    &desc.values,
                    slot,
                    &mut context(&desc.values, slot, count, cx)?,
                    out,
                )
            };
        }
        if desc.values.error_count > 0 {
            return Err(KernelError::invalid(format!(
                "slot {slot} holds {} errors",
                desc.values.error_count
            )));
        }
        let chunk_count = usize::try_from(desc.chunk_count).map_err(|_| {
            KernelError::invalid(format!(
                "slot {slot} chunk_count {} overflows usize",
                desc.chunk_count
            ))
        })?;
        let chunks_bytes = chunk_count
            .checked_mul(size_of::<SlotChunkDesc>())
            .filter(|&bytes| bytes <= isize::MAX as usize)
            .ok_or_else(|| {
                KernelError::invalid(format!(
                    "slot {slot} chunk_count {chunk_count} exceeds address space"
                ))
            })?;
        let chunks_ptr = desc.chunks as *const SlotChunkDesc;
        if chunks_ptr.is_null()
            || !(chunks_ptr as usize).is_multiple_of(align_of::<SlotChunkDesc>())
            || (chunks_ptr as usize).checked_add(chunks_bytes).is_none()
        {
            return Err(KernelError::invalid(format!(
                "slot {slot} has invalid chunks pointer [address={chunks_ptr:p}, count={chunk_count}]"
            )));
        }
        // SAFETY: `chunks_ptr` is non-null, aligned to `SlotChunkDesc`,
        // `chunk_count * size_of::<SlotChunkDesc>() <= isize::MAX`, does not wrap, and the maker
        // of the slots answers for the chunk descriptors.
        let chunks = unsafe { slice::from_raw_parts(chunks_ptr, chunk_count) };
        let mut total: usize = 0;
        for chunk in chunks {
            if chunk.values.error_count > 0 {
                return Err(KernelError::invalid(format!(
                    "slot {slot} holds {} errors",
                    chunk.values.error_count
                )));
            }
            if chunk.values.ty != cx.ty.code() {
                return Err(KernelError::invalid(format!(
                    "slot {slot} chunk type {} does not match expected {}",
                    chunk.values.ty,
                    cx.ty.code()
                )));
            }
            let chunk_rows = usize::try_from(chunk.count).map_err(|_| {
                KernelError::invalid(format!(
                    "slot {slot} chunk count {} overflows usize",
                    chunk.count
                ))
            })?;
            total = total.checked_add(chunk_rows).ok_or_else(|| {
                KernelError::invalid(format!("slot {slot} total chunk rows overflow usize"))
            })?;
        }
        if total as u64 != desc.count {
            return Err(KernelError::invalid(format!(
                "slot {slot} count {} does not match chunk sum {total}",
                desc.count
            )));
        }
        if chunks.len() == 1 {
            let chunk = &chunks[0];
            // SAFETY: the maker of the slots answers for the column.
            return unsafe {
                input::load(
                    &chunk.values,
                    slot,
                    &mut context(&chunk.values, slot, total, cx)?,
                    out,
                )
            };
        }
        if total == 0 {
            out.vector_mut().clear_compact();
            out.dense_bytes(0)?;
            if cx.ty.tag() == tag::SYMBOL {
                out.vector_mut().set_symbols(None);
            }
            return Ok(());
        }
        out.vector_mut().clear_compact();
        let width = out.room_width();
        let room_ptr = out.dense_bytes(total)?.as_mut_ptr();
        let mut offset = 0usize;
        let mut symbols_ptr: Option<u64> = None;
        let mut resolved_symbols: Option<Symbols> = None;
        for chunk in chunks {
            let chunk_rows = chunk.count as usize;
            if chunk_rows == 0 {
                continue;
            }
            if cx.ty.tag() == tag::SYMBOL && chunk.values.layout != layout::ABSENT {
                if let Some(prev) = symbols_ptr {
                    if prev != chunk.values.symbols {
                        // SAFETY: the maker of the slots answers for the dictionary descriptors.
                        let cur = match unsafe { Symbols::at(chunk.values.symbols) } {
                            Ok(s) => s,
                            Err(err) => {
                                out.vector_mut().clear();
                                return Err(err);
                            }
                        };
                        let prev_sym = match resolved_symbols {
                            Some(s) => Some(s),
                            None => match unsafe { Symbols::at(prev) } {
                                Ok(s) => {
                                    resolved_symbols = s;
                                    s
                                }
                                Err(err) => {
                                    out.vector_mut().clear();
                                    return Err(err);
                                }
                            },
                        };
                        let compatible = match (prev_sym, cur) {
                            (Some(p), Some(c)) => p.has_name_of(&c),
                            (None, None) => true,
                            _ => false,
                        };
                        if !compatible {
                            out.vector_mut().clear();
                            return Err(KernelError::invalid(format!(
                                "slot {slot} has conflicting symbol dictionaries across chunks"
                            )));
                        }
                        if let (Some(p), Some(c)) = (prev_sym, cur) {
                            if c.count() > p.count() {
                                symbols_ptr = Some(chunk.values.symbols);
                                resolved_symbols = Some(c);
                            }
                        }
                    }
                } else {
                    symbols_ptr = Some(chunk.values.symbols);
                }
            }
            let mut chunk_cx = context(&chunk.values, slot, chunk_rows, cx)?;
            let mut tmp = Vector::new(width);
            // SAFETY: `room_ptr` holds `total * width` initialized bytes aligned to 8 bytes,
            // `offset + chunk_rows <= total`, and `offset * width` is aligned to `align_of::<T>()`
            // for every `Value` type of `width` bytes. `tmp` is dropped before the next iteration.
            let read_res = unsafe {
                tmp.lend(room_ptr.add(offset * width), chunk_rows);
                input::read(&chunk.values, slot, &mut chunk_cx, &mut tmp)
                    .and_then(|()| tmp.materialize(chunk_rows))
            };
            if let Err(err) = read_res {
                out.vector_mut().clear();
                return Err(err);
            }
            offset += chunk_rows;
        }
        if cx.ty.tag() == tag::SYMBOL {
            // SAFETY: the maker of the slots answers for the dictionary descriptor.
            let symbols = match resolved_symbols {
                Some(s) => Some(s),
                None => match symbols_ptr {
                    Some(ptr) => match unsafe { Symbols::at(ptr) } {
                        Ok(s) => s,
                        Err(err) => {
                            out.vector_mut().clear();
                            return Err(err);
                        }
                    },
                    None => None,
                },
            };
            out.vector_mut().set_symbols(symbols);
        }
        Ok(())
    }

    fn get(&self, slot: u32) -> Option<&SlotDesc> {
        if self.count == 0 {
            return None;
        }
        // SAFETY: the maker of the slots answers for the descriptors.
        unsafe { slice::from_raw_parts(self.descs, self.count) }.get(slot as usize)
    }
}

/// What reads the first `count` rows of `values`, the column of `slot`, in the type of `cx`.
fn context<'a>(
    values: &ColumnDesc,
    slot: u32,
    count: usize,
    cx: &'a mut Cx,
) -> KernelResult<Cx<'a>> {
    if values.error_count > 0 {
        // Java raises the error of a value itself, as it computes it
        return Err(KernelError::invalid(format!(
            "slot {slot} holds {} errors",
            values.error_count
        )));
    }
    Ok(Cx {
        tier: cx.tier,
        rows: count,
        sel: Sel::All(count),
        failures: &mut *cx.failures,
        ty: cx.ty,
        imms: cx.imms,
        services: cx.services,
        texts: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::errors::Failures;
    use crate::kernel::expr::services::Services;
    use crate::kernel::expr::symbols::SymbolsDesc;
    use crate::kernel::expr::types::{nulls, SqlType};
    use crate::kernel::expr::view::{Utf16, Utf8, View};
    use crate::kernel::simd::Tier;
    use crate::parquet_write::varchar::SLICE_NULL_HEADER;

    fn make_cx<'a>(ty: SqlType, failures: &'a mut Failures) -> Cx<'a> {
        Cx {
            tier: Tier::detect(),
            rows: 1,
            sel: Sel::All(1),
            failures,
            ty,
            imms: &[],
            services: Services::NONE,
            texts: None,
        }
    }

    fn fixed_desc<T>(ty: SqlType, data: &[T]) -> ColumnDesc {
        ColumnDesc {
            layout: layout::FIXED,
            ty: ty.code(),
            data: data.as_ptr() as u64,
            data_size: std::mem::size_of_val(data) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        }
    }

    fn build_string_buf(vals: &[Option<&str>]) -> (Vec<u8>, Vec<i64>) {
        let mut data = Vec::new();
        let mut aux = Vec::with_capacity(vals.len() + 1);
        aux.push(0i64);
        for val in vals {
            match val {
                None => {
                    data.extend_from_slice(&(-1i32).to_le_bytes());
                }
                Some(s) => {
                    let units: Vec<u16> = s.encode_utf16().collect();
                    data.extend_from_slice(&(units.len() as i32).to_le_bytes());
                    for u in units {
                        data.extend_from_slice(&u.to_le_bytes());
                    }
                }
            }
            aux.push(data.len() as i64);
        }
        (data, aux)
    }

    fn string_desc(data: &[u8], aux: &[i64]) -> ColumnDesc {
        ColumnDesc {
            layout: layout::STRING,
            ty: SqlType::STRING.code(),
            data: data.as_ptr() as u64,
            data_size: data.len() as u64,
            aux: aux.as_ptr() as u64,
            aux_size: std::mem::size_of_val(aux) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        }
    }

    fn build_varchar_slice_buf(vals: &[Option<&str>]) -> (Vec<u8>, Vec<[u64; 2]>) {
        let mut storage = Vec::new();
        let mut offsets = Vec::with_capacity(vals.len());
        for val in vals {
            match val {
                None => offsets.push(None),
                Some(s) => {
                    let start = storage.len();
                    storage.extend_from_slice(s.as_bytes());
                    offsets.push(Some((start, s.len(), s.is_ascii())));
                }
            }
        }
        let base = storage.as_ptr() as u64;
        let aux = offsets
            .into_iter()
            .map(|entry| match entry {
                None => [SLICE_NULL_HEADER as u64, 0u64],
                Some((start, len, ascii)) => {
                    let hdr = ((len as u32) << 4) | if ascii { 2 } else { 0 };
                    [hdr as u64, if len == 0 { 0 } else { base + start as u64 }]
                }
            })
            .collect();
        (storage, aux)
    }

    fn slice_desc(data: &[u8], aux: &[[u64; 2]]) -> ColumnDesc {
        ColumnDesc {
            layout: layout::VARCHAR_SLICE,
            ty: SqlType::VARCHAR.code(),
            data: data.as_ptr() as u64,
            data_size: data.len() as u64,
            aux: aux.as_ptr() as u64,
            aux_size: std::mem::size_of_val(aux) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        }
    }

    fn build_varchar_native_buf(vals: &[Option<&str>]) -> (Vec<u8>, Vec<[u64; 2]>) {
        let mut data = Vec::new();
        let mut aux = Vec::with_capacity(vals.len());
        for val in vals {
            match val {
                None => aux.push([4u64, 0u64]),
                Some(s) => {
                    let bytes = s.as_bytes();
                    let ascii_bit = if s.is_ascii() { 2u64 } else { 0u64 };
                    if bytes.len() <= 9 {
                        let mut raw = [0u8; 16];
                        raw[0] = ((bytes.len() as u8) << 4) | 1 | (ascii_bit as u8);
                        raw[1..1 + bytes.len()].copy_from_slice(bytes);
                        let lo = u64::from_le_bytes(raw[0..8].try_into().unwrap());
                        let hi = u64::from_le_bytes(raw[8..16].try_into().unwrap());
                        aux.push([lo, hi]);
                    } else {
                        let offset = data.len() as u64;
                        data.extend_from_slice(bytes);
                        let hdr = ((bytes.len() as u32) << 4) | (ascii_bit as u32);
                        let mut raw = [0u8; 16];
                        raw[0..4].copy_from_slice(&hdr.to_le_bytes());
                        raw[4..10].copy_from_slice(&bytes[0..6]);
                        raw[10..16].copy_from_slice(&offset.to_le_bytes()[0..6]);
                        let lo = u64::from_le_bytes(raw[0..8].try_into().unwrap());
                        let hi = u64::from_le_bytes(raw[8..16].try_into().unwrap());
                        aux.push([lo, hi]);
                    }
                }
            }
        }
        (data, aux)
    }

    fn varchar_desc(data: &[u8], aux: &[[u64; 2]]) -> ColumnDesc {
        ColumnDesc {
            layout: layout::VARCHAR,
            ty: SqlType::VARCHAR.code(),
            data: data.as_ptr() as u64,
            data_size: data.len() as u64,
            aux: aux.as_ptr() as u64,
            aux_size: std::mem::size_of_val(aux) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        }
    }

    #[test]
    fn multi_chunk_fixed_absent_constant_indexed_and_empty_chunks() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut failures = Failures::new(alloc.clone());

        // INT: chunk 0 = [10, 20, 30] (odd count=3 tests 4-byte offset alignment!),
        // chunk 1 = empty, chunk 2 = constant [99] x 2, chunk 3 = ABSENT x 2,
        // chunk 4 = indexed [30, 10] from chunk 0
        let c0 = [10i32, 20, 30];
        let c2 = [99i32];
        let idx = [2i32, 0];
        let chunks = [
            SlotChunkDesc { values: fixed_desc(SqlType::INT, &c0), count: 3 },
            SlotChunkDesc {
                values: ColumnDesc { ty: SqlType::INT.code(), ..ColumnDesc::default() },
                count: 0,
            },
            SlotChunkDesc {
                values: ColumnDesc { identity_step: 0, ..fixed_desc(SqlType::INT, &c2) },
                count: 2,
            },
            SlotChunkDesc {
                values: ColumnDesc {
                    layout: layout::ABSENT,
                    ty: SqlType::INT.code(),
                    ..ColumnDesc::default()
                },
                count: 2,
            },
            SlotChunkDesc {
                values: ColumnDesc {
                    index: idx.as_ptr() as u64,
                    ..fixed_desc(SqlType::INT, &c0)
                },
                count: 2,
            },
        ];
        let desc = SlotDesc {
            values: ColumnDesc::default(),
            count: 9,
            chunks: chunks.as_ptr() as u64,
            chunk_count: chunks.len() as u64,
        };
        let descs = [desc];
        let slots = unsafe { Slots::new(&descs) };
        let mut out = OwnedVector::new(4, alloc.clone());
        let mut cx = make_cx(SqlType::INT, &mut failures);
        slots.load_list(0, &mut cx, &mut out).unwrap();
        assert_eq!(
            out.values::<i32>().unwrap(),
            &[10, 20, 30, 99, 99, nulls::INT, nulls::INT, 30, 10]
        );

        // LONG & DOUBLE multi-chunk
        let l0 = [1i64, nulls::LONG];
        let l1 = [42i64];
        let l_chunks = [
            SlotChunkDesc { values: fixed_desc(SqlType::LONG, &l0), count: 2 },
            SlotChunkDesc { values: fixed_desc(SqlType::LONG, &l1), count: 1 },
        ];
        let l_desc = [SlotDesc {
            count: 3,
            chunks: l_chunks.as_ptr() as u64,
            chunk_count: 2,
            ..SlotDesc::default()
        }];
        let mut l_out = OwnedVector::new(8, alloc.clone());
        let mut l_cx = make_cx(SqlType::LONG, &mut failures);
        unsafe { Slots::new(&l_desc) }
            .load_list(0, &mut l_cx, &mut l_out)
            .unwrap();
        assert_eq!(l_out.values::<i64>().unwrap(), &[1, nulls::LONG, 42]);

        // All-empty multi-chunk returns 0 rows cleanly
        let empty_chunk = SlotChunkDesc {
            values: ColumnDesc { ty: SqlType::LONG.code(), ..ColumnDesc::default() },
            count: 0,
        };
        let empty_chunks = [empty_chunk, empty_chunk];
        let empty_desc = [SlotDesc {
            count: 0,
            chunks: empty_chunks.as_ptr() as u64,
            chunk_count: 2,
            ..SlotDesc::default()
        }];
        unsafe { Slots::new(&empty_desc) }
            .load_list(0, &mut l_cx, &mut l_out)
            .unwrap();
        assert_eq!(l_out.rows(), 0);
    }

    #[test]
    fn multi_chunk_string_varchar_slice_dict_and_symbol() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut failures = Failures::new(alloc.clone());

        // 1. STRING across multiple chunks + ABSENT + indexed
        let (s0_d, s0_a) = build_string_buf(&[Some("alpha"), None, Some("café")]);
        let (s1_d, s1_a) = build_string_buf(&[Some(""), Some("🚀rocket")]);
        let idx = [1i32, 0];
        let s_chunks = [
            SlotChunkDesc { values: string_desc(&s0_d, &s0_a), count: 3 },
            SlotChunkDesc {
                values: ColumnDesc {
                    layout: layout::ABSENT,
                    ty: SqlType::STRING.code(),
                    ..ColumnDesc::default()
                },
                count: 1,
            },
            SlotChunkDesc {
                values: ColumnDesc {
                    index: idx.as_ptr() as u64,
                    ..string_desc(&s1_d, &s1_a)
                },
                count: 2,
            },
        ];
        let s_descs = [SlotDesc {
            count: 6,
            chunks: s_chunks.as_ptr() as u64,
            chunk_count: s_chunks.len() as u64,
            ..SlotDesc::default()
        }];
        let mut s_out = OwnedVector::new(16, alloc.clone());
        let mut s_cx = make_cx(SqlType::STRING, &mut failures);
        unsafe { Slots::new(&s_descs) }
            .load_list(0, &mut s_cx, &mut s_out)
            .unwrap();
        let views = s_out.values::<View>().unwrap();
        let decoded: Vec<Option<String>> = views
            .iter()
            .map(|v| {
                if v.is_null() {
                    None
                } else {
                    let units = unsafe { v.units::<Utf16>() };
                    let u16s: Vec<u16> = units.iter().map(|b| u16::from_le_bytes(*b)).collect();
                    Some(String::from_utf16(&u16s).unwrap())
                }
            })
            .collect();
        assert_eq!(
            decoded,
            vec![
                Some("alpha".to_string()),
                None,
                Some("café".to_string()),
                None,
                Some("🚀rocket".to_string()),
                Some("".to_string()),
            ]
        );

        // 2. VARCHAR mixing native VARCHAR + VARCHAR_SLICE + LAYOUT_DICT + ABSENT!
        let (vn_d, vn_a) =
            build_varchar_native_buf(&[Some("short"), Some("long_native_varchar_value"), None]);
        let (vs_d, vs_a) = build_varchar_slice_buf(&[Some("sliced"), Some("café")]);
        let (vd_d, vd_a) = build_varchar_slice_buf(&[Some("d0"), Some("d1_long_dict_string")]);
        let dict_codes = [1i32, -1, 0];
        let dict_desc = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: dict_codes.as_ptr() as u64,
            data_size: std::mem::size_of_val(&dict_codes) as u64,
            aux: vd_a.as_ptr() as u64,
            aux_size: std::mem::size_of_val(vd_a.as_slice()) as u64,
            identity_step: 1,
            symbols: 777,
            ..ColumnDesc::default()
        };
        let v_chunks = [
            SlotChunkDesc { values: varchar_desc(&vn_d, &vn_a), count: 3 },
            SlotChunkDesc { values: slice_desc(&vs_d, &vs_a), count: 2 },
            SlotChunkDesc { values: dict_desc, count: 3 },
            SlotChunkDesc {
                values: ColumnDesc {
                    layout: layout::ABSENT,
                    ty: SqlType::VARCHAR.code(),
                    ..ColumnDesc::default()
                },
                count: 1,
            },
        ];
        let v_descs = [SlotDesc {
            count: 9,
            chunks: v_chunks.as_ptr() as u64,
            chunk_count: v_chunks.len() as u64,
            ..SlotDesc::default()
        }];
        let mut v_out = OwnedVector::new(16, alloc.clone());
        let mut v_cx = make_cx(SqlType::VARCHAR, &mut failures);
        unsafe { Slots::new(&v_descs) }
            .load_list(0, &mut v_cx, &mut v_out)
            .unwrap();
        let v_decoded: Vec<Option<String>> = v_out
            .values::<View>()
            .unwrap()
            .iter()
            .map(|v| {
                if v.is_null() {
                    None
                } else {
                    let bytes = unsafe { v.units::<Utf8>() };
                    Some(std::str::from_utf8(bytes).unwrap().to_string())
                }
            })
            .collect();
        assert_eq!(
            v_decoded,
            vec![
                Some("short".to_string()),
                Some("long_native_varchar_value".to_string()),
                None,
                Some("sliced".to_string()),
                Some("café".to_string()),
                Some("d1_long_dict_string".to_string()),
                None,
                Some("d0".to_string()),
                None,
            ]
        );
        let _ = vd_d;

        // 3. SYMBOL multi-chunk sharing one dictionary + ABSENT chunk, plus conflicting dict error
        let (sym_vals, sym_offs) = build_string_buf(&[Some("sym0"), Some("sym1")]);
        let sym_desc_a = SymbolsDesc {
            offsets: sym_offs.as_ptr() as u64,
            values: sym_vals.as_ptr() as u64,
            values_size: sym_vals.len() as u64,
            id: 1,
            generation: 1,
            count: 2,
            ..SymbolsDesc::default()
        };
        let sym_desc_b = SymbolsDesc { id: 2, ..sym_desc_a };
        let k0 = [0i32, 1];
        let k1 = [1i32, nulls::INT];
        let sym_chunks = [
            SlotChunkDesc {
                values: ColumnDesc {
                    symbols: &raw const sym_desc_a as u64,
                    ..fixed_desc(SqlType::SYMBOL, &k0)
                },
                count: 2,
            },
            SlotChunkDesc {
                values: ColumnDesc {
                    layout: layout::ABSENT,
                    ty: SqlType::SYMBOL.code(),
                    ..ColumnDesc::default()
                },
                count: 1,
            },
            SlotChunkDesc {
                values: ColumnDesc {
                    symbols: &raw const sym_desc_a as u64,
                    ..fixed_desc(SqlType::SYMBOL, &k1)
                },
                count: 2,
            },
        ];
        let sym_descs = [SlotDesc {
            count: 5,
            chunks: sym_chunks.as_ptr() as u64,
            chunk_count: 3,
            ..SlotDesc::default()
        }];
        let mut sym_out = OwnedVector::new(4, alloc.clone());
        let mut sym_cx = make_cx(SqlType::SYMBOL, &mut failures);
        unsafe { Slots::new(&sym_descs) }
            .load_list(0, &mut sym_cx, &mut sym_out)
            .unwrap();
        assert_eq!(
            sym_out.values::<i32>().unwrap(),
            &[0, 1, nulls::INT, 1, nulls::INT]
        );
        assert!(sym_out.symbols().is_some());

        let conflict_chunks = [
            sym_chunks[0],
            SlotChunkDesc {
                values: ColumnDesc {
                    symbols: &raw const sym_desc_b as u64,
                    ..fixed_desc(SqlType::SYMBOL, &k1)
                },
                count: 2,
            },
        ];
        let conflict_descs = [SlotDesc {
            count: 4,
            chunks: conflict_chunks.as_ptr() as u64,
            chunk_count: 2,
            ..SlotDesc::default()
        }];
        assert!(unsafe { Slots::new(&conflict_descs) }
            .load_list(0, &mut sym_cx, &mut sym_out)
            .is_err());
    }

    #[test]
    fn multi_chunk_hostile_ffi_args_and_oom_zero_leak() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut failures = Failures::new(alloc.clone());
        let mut out = OwnedVector::new(4, alloc.clone());
        let mut cx = make_cx(SqlType::INT, &mut failures);

        // 1. chunks != 0 with chunk_count == 0
        let d = [SlotDesc {
            count: 0,
            chunks: 16,
            chunk_count: 0,
            ..SlotDesc::default()
        }];
        assert!(unsafe { Slots::new(&d) }
            .load_list(0, &mut cx, &mut out)
            .is_err());

        // 2. null chunks with chunk_count > 0
        let d = [SlotDesc {
            count: 1,
            chunks: 0,
            chunk_count: 1,
            ..SlotDesc::default()
        }];
        assert!(unsafe { Slots::new(&d) }
            .load_list(0, &mut cx, &mut out)
            .is_err());

        // 3. misaligned chunks pointer
        let d = [SlotDesc {
            count: 1,
            chunks: 1,
            chunk_count: 1,
            ..SlotDesc::default()
        }];
        assert!(unsafe { Slots::new(&d) }
            .load_list(0, &mut cx, &mut out)
            .is_err());

        // 4. overflowing chunk_count * size_of::<SlotChunkDesc>()
        let d = [SlotDesc {
            count: 1,
            chunks: 64,
            chunk_count: u64::MAX / 8,
            ..SlotDesc::default()
        }];
        assert!(unsafe { Slots::new(&d) }
            .load_list(0, &mut cx, &mut out)
            .is_err());

        // 5. count mismatch vs sum(chunk.count)
        let data = [1i32, 2];
        let chunks = [
            SlotChunkDesc { values: fixed_desc(SqlType::INT, &data), count: 2 },
            SlotChunkDesc { values: fixed_desc(SqlType::INT, &data), count: 2 },
        ];
        let d = [SlotDesc {
            count: 3,
            chunks: chunks.as_ptr() as u64,
            chunk_count: 2,
            ..SlotDesc::default()
        }];
        assert!(unsafe { Slots::new(&d) }
            .load_list(0, &mut cx, &mut out)
            .is_err());

        // 6. chunk with error_count > 0
        let bad_chunks = [
            chunks[0],
            SlotChunkDesc {
                values: ColumnDesc { error_count: 1, ..fixed_desc(SqlType::INT, &data) },
                count: 2,
            },
        ];
        let d = [SlotDesc {
            count: 4,
            chunks: bad_chunks.as_ptr() as u64,
            chunk_count: 2,
            ..SlotDesc::default()
        }];
        assert!(unsafe { Slots::new(&d) }
            .load_list(0, &mut cx, &mut out)
            .is_err());

        // 7. load_value rejects chunk_count > 0
        let d = [SlotDesc {
            count: 4,
            chunks: chunks.as_ptr() as u64,
            chunk_count: 2,
            ..SlotDesc::default()
        }];
        let mut scalar_vec = Vector::new(4);
        assert!(unsafe { Slots::new(&d) }
            .load_value(0, &mut cx, &mut scalar_vec)
            .is_err());

        // 8. desc.values.error_count > 0 rejected even when chunk_count > 0
        let d = [SlotDesc {
            values: ColumnDesc { error_count: 2, ..ColumnDesc::default() },
            count: 4,
            chunks: chunks.as_ptr() as u64,
            chunk_count: 2,
        }];
        assert!(unsafe { Slots::new(&d) }
            .load_list(0, &mut cx, &mut out)
            .is_err());

        // 9. chunks_ptr + chunks_bytes address-wrap overflow
        let wrap_ptr = usize::MAX - (align_of::<SlotChunkDesc>() - 1);
        let d = [SlotDesc {
            count: 0,
            chunks: wrap_ptr as u64,
            chunk_count: 2,
            ..SlotDesc::default()
        }];
        assert!(unsafe { Slots::new(&d) }
            .load_list(0, &mut cx, &mut out)
            .is_err());

        // 10. total row-count usize::MAX overflow across chunks
        let overflow_chunks = [
            SlotChunkDesc {
                values: fixed_desc(SqlType::INT, &data),
                count: usize::MAX as u64,
            },
            SlotChunkDesc { values: fixed_desc(SqlType::INT, &data), count: 1 },
        ];
        let d = [SlotDesc {
            count: 0,
            chunks: overflow_chunks.as_ptr() as u64,
            chunk_count: 2,
            ..SlotDesc::default()
        }];
        assert!(unsafe { Slots::new(&d) }
            .load_list(0, &mut cx, &mut out)
            .is_err());

        // 11. mismatched chunk.values.ty across chunks (including 0-row chunks & total == 0)
        let mismatch_nonempty = [
            SlotChunkDesc { values: fixed_desc(SqlType::INT, &data), count: 2 },
            SlotChunkDesc {
                values: ColumnDesc { ty: SqlType::LONG.code(), ..ColumnDesc::default() },
                count: 0,
            },
        ];
        let d = [SlotDesc {
            count: 2,
            chunks: mismatch_nonempty.as_ptr() as u64,
            chunk_count: 2,
            ..SlotDesc::default()
        }];
        assert!(unsafe { Slots::new(&d) }
            .load_list(0, &mut cx, &mut out)
            .is_err());

        let mismatch_empty = [
            SlotChunkDesc {
                values: ColumnDesc { ty: SqlType::INT.code(), ..ColumnDesc::default() },
                count: 0,
            },
            SlotChunkDesc {
                values: ColumnDesc { ty: SqlType::LONG.code(), ..ColumnDesc::default() },
                count: 0,
            },
        ];
        let d = [SlotDesc {
            count: 0,
            chunks: mismatch_empty.as_ptr() as u64,
            chunk_count: 2,
            ..SlotDesc::default()
        }];
        assert!(unsafe { Slots::new(&d) }
            .load_list(0, &mut cx, &mut out)
            .is_err());

        // 12. OOB dict code in LAYOUT_DICT chunk triggers error and clears out cleanly
        {
            let (vn_d, vn_a) = build_varchar_native_buf(&[Some("ok0"), Some("ok1")]);
            let (vd_d, vd_a) = build_varchar_slice_buf(&[Some("d0"), Some("d1")]);
            let bad_codes = [0i32, 99]; // 99 >= dict_len (2)
            let bad_dict_desc = ColumnDesc {
                layout: layout::DICT,
                ty: SqlType::VARCHAR.code(),
                data: bad_codes.as_ptr() as u64,
                data_size: std::mem::size_of_val(&bad_codes) as u64,
                aux: vd_a.as_ptr() as u64,
                aux_size: std::mem::size_of_val(vd_a.as_slice()) as u64,
                identity_step: 1,
                symbols: 999,
                ..ColumnDesc::default()
            };
            let v_chunks = [
                SlotChunkDesc { values: varchar_desc(&vn_d, &vn_a), count: 2 },
                SlotChunkDesc { values: bad_dict_desc, count: 2 },
            ];
            let v_descs = [SlotDesc {
                count: 4,
                chunks: v_chunks.as_ptr() as u64,
                chunk_count: 2,
                ..SlotDesc::default()
            }];
            let mut v_out = OwnedVector::new(16, alloc.clone());
            let mut v_cx = make_cx(SqlType::VARCHAR, &mut failures);
            assert!(unsafe { Slots::new(&v_descs) }
                .load_list(0, &mut v_cx, &mut v_out)
                .is_err());
            assert_eq!(
                v_out.rows(),
                0,
                "failed multi-chunk load must clear output vector"
            );
            let _ = vd_d;
        }

        // 13. Invalid Symbols::at(ptr) clears out cleanly
        {
            let k = [0i32, 1];
            let bad_sym = SymbolsDesc {
                offsets: 1, // misaligned -> Symbols::at returns Err
                values: 0,
                values_size: 0,
                id: 1,
                generation: 1,
                count: 2,
                ..SymbolsDesc::default()
            };
            let s_chunks = [
                SlotChunkDesc {
                    values: ColumnDesc {
                        symbols: &raw const bad_sym as u64,
                        ..fixed_desc(SqlType::SYMBOL, &k)
                    },
                    count: 2,
                },
                SlotChunkDesc {
                    values: ColumnDesc {
                        symbols: &raw const bad_sym as u64,
                        ..fixed_desc(SqlType::SYMBOL, &k)
                    },
                    count: 2,
                },
            ];
            let s_descs = [SlotDesc {
                count: 4,
                chunks: s_chunks.as_ptr() as u64,
                chunk_count: 2,
                ..SlotDesc::default()
            }];
            let mut s_out = OwnedVector::new(4, alloc.clone());
            let mut s_cx = make_cx(SqlType::SYMBOL, &mut failures);
            assert!(unsafe { Slots::new(&s_descs) }
                .load_list(0, &mut s_cx, &mut s_out)
                .is_err());
            assert_eq!(
                s_out.rows(),
                0,
                "failed Symbols::at must clear output vector"
            );
        }

        // 14. OOM leaves zero leak
        drop(out);
        drop(failures);
        assert_eq!(tas.rss_mem_used(), 0);
        {
            let oom_tas = TestAllocatorState::new();
            let oom_alloc = oom_tas.allocator();
            let mut oom_failures = Failures::new(oom_alloc.clone());
            let mut oom_out = OwnedVector::new(4, oom_alloc.clone());
            let big = vec![7i32; 512];
            let big_chunks = [
                SlotChunkDesc { values: fixed_desc(SqlType::INT, &big), count: 512 },
                SlotChunkDesc { values: fixed_desc(SqlType::INT, &big), count: 512 },
            ];
            let big_d = [SlotDesc {
                count: 1024,
                chunks: big_chunks.as_ptr() as u64,
                chunk_count: 2,
                ..SlotDesc::default()
            }];
            oom_tas.set_mem_rss_limit(128);
            let mut oom_cx = make_cx(SqlType::INT, &mut oom_failures);
            let err = unsafe { Slots::new(&big_d) }
                .load_list(0, &mut oom_cx, &mut oom_out)
                .unwrap_err();
            assert!(err.is_out_of_memory());
            drop(oom_out);
            drop(oom_failures);
            assert_eq!(oom_tas.rss_mem_used(), 0);
        }
    }

    #[test]
    fn load_chunks_accepts_same_logical_symbol_dict_and_rejects_conflicting() {
        use crate::kernel::expr::symbols::{SymbolsDesc, FLAG_FILES};

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut failures = Failures::new(alloc.clone());

        // Build a file-backed symbol buffer with 3 entries ("a", "bb", "ccc").
        let mut values = Vec::new();
        let mut offsets = Vec::new();
        for text in ["a", "bb", "ccc"] {
            offsets.push(values.len() as u64);
            let units: Vec<u16> = text.encode_utf16().collect();
            values.extend_from_slice(&(units.len() as i32).to_le_bytes());
            for u in units {
                values.extend_from_slice(&u.to_le_bytes());
            }
        }
        // Two distinct SymbolsDesc structs pointing to the SAME logical dictionary (FLAG_FILES +
        // same offsets & generation), with chunk 1 having a larger count (3 > 2).
        let sym_desc_a = SymbolsDesc {
            offsets: offsets.as_ptr() as u64,
            values: values.as_ptr() as u64,
            values_size: values.len() as u64,
            id: 11,
            generation: 42,
            count: 2,
            flags: FLAG_FILES,
            ..SymbolsDesc::default()
        };
        let sym_desc_b = SymbolsDesc {
            id: 12, // different per-batch descriptor id, same logical file-backed dictionary!
            count: 3,
            ..sym_desc_a
        };
        let keys_a = [0i32, 1];
        let keys_b = [2i32, -1];
        let chunks = [
            SlotChunkDesc {
                values: ColumnDesc {
                    symbols: &raw const sym_desc_a as u64,
                    ..fixed_desc(SqlType::SYMBOL, &keys_a)
                },
                count: 2,
            },
            SlotChunkDesc {
                values: ColumnDesc {
                    symbols: &raw const sym_desc_b as u64,
                    ..fixed_desc(SqlType::SYMBOL, &keys_b)
                },
                count: 2,
            },
        ];
        let descs = [SlotDesc {
            count: 4,
            chunks: chunks.as_ptr() as u64,
            chunk_count: 2,
            ..SlotDesc::default()
        }];
        let mut out = OwnedVector::new(4, alloc.clone());
        let mut cx = make_cx(SqlType::SYMBOL, &mut failures);
        unsafe { Slots::new(&descs) }
            .load_list(0, &mut cx, &mut out)
            .unwrap();
        assert_eq!(out.rows(), 4);
        assert_eq!(out.values::<i32>().unwrap(), &[0, 1, 2, -1]);
        // Must have retained the wider dictionary (count == 3) so key 2 resolves cleanly.
        let syms = out.vector_mut().symbols().unwrap();
        assert_eq!(syms.count(), 3);
        let text2 = unsafe { syms.text(2) }.unwrap();
        assert!(!text2.is_null());

        // Conflicting dictionary (different offsets pointer / generation) must be rejected.
        let other_offsets = offsets.clone();
        let sym_desc_other = SymbolsDesc {
            offsets: other_offsets.as_ptr() as u64,
            generation: 99,
            ..sym_desc_b
        };
        let bad_chunks = [
            chunks[0],
            SlotChunkDesc {
                values: ColumnDesc {
                    symbols: &raw const sym_desc_other as u64,
                    ..fixed_desc(SqlType::SYMBOL, &keys_b)
                },
                count: 2,
            },
        ];
        let bad_descs = [SlotDesc {
            count: 4,
            chunks: bad_chunks.as_ptr() as u64,
            chunk_count: 2,
            ..SlotDesc::default()
        }];
        let mut bad_out = OwnedVector::new(4, alloc.clone());
        let mut bad_cx = make_cx(SqlType::SYMBOL, &mut failures);
        let err = unsafe { Slots::new(&bad_descs) }
            .load_list(0, &mut bad_cx, &mut bad_out)
            .unwrap_err();
        assert!(err.message().contains("conflicting symbol dictionaries"));
        assert_eq!(bad_out.rows(), 0);

        drop(out);
        drop(bad_out);
        drop(failures);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
