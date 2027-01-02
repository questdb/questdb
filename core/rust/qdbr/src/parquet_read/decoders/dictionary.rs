//! Dictionary page decoders used by dictionary-encoded value paths.
//!
//! The types in this module parse dictionary pages and provide typed dictionary
//! lookup traits consumed by `RleDictionaryDecoder`.

use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_read::decoders::{try_reserve_dict_values, Converter};
use crate::parquet_read::page::DictPage;
use std::mem::size_of;

use std::ptr;

/// Dictionary lookup abstraction for variable-width values (string/binary).
pub trait VarDictDecoder {
    fn get_dict_value(&self, index: u32) -> &[u8];
    fn avg_key_len(&self) -> f32;
    fn len(&self) -> u32;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Variable-width dictionary represented as slices into the dictionary page.
pub struct BaseVarDictDecoder<'a> {
    pub dict_values: Vec<&'a [u8]>,
    pub avg_key_len: f32,
}

impl VarDictDecoder for BaseVarDictDecoder<'_> {
    #[inline]
    fn get_dict_value(&self, index: u32) -> &[u8] {
        self.dict_values[index as usize]
    }

    #[inline]
    fn avg_key_len(&self) -> f32 {
        self.avg_key_len
    }

    #[inline]
    fn len(&self) -> u32 {
        self.dict_values.len() as u32
    }
}

impl<'a> BaseVarDictDecoder<'a> {
    pub fn try_new(dict_page: &'a DictPage<'a>) -> ParquetResult<Self> {
        let dict_data = &dict_page.buffer;

        // num_values comes from the dictionary page's Thrift header and is
        // attacker-controlled: slice_reader bounds the *compressed* page against
        // max_page_size and rejects a negative count, but never bounds num_values
        // itself (up to i32::MAX). For a compressed page the buffer here is the
        // *decompressed* one, sized only by uncompressed_page_size -- also up to
        // i32::MAX and NOT bounded by max_page_size. Each value needs at least a
        // 4-byte length prefix, so a page holding N values needs >= N * 4 bytes;
        // reject a header claiming more, up front, with a cheap precise error.
        if dict_page.num_values > dict_data.len() / size_of::<u32>() {
            return Err(fmt_err!(
                Layout,
                "dictionary data page is too short to hold {} values",
                dict_page.num_values
            ));
        }

        // The guard above still admits num_values up to buffer.len()/4, so on a
        // genuinely large (multi-GiB) decompressed dict page the reservation
        // below is ~4x the buffer (16 bytes per &[u8]); reserve fallibly so that
        // surfaces a recoverable OutOfMemory error instead of aborting the JVM.
        let mut dict_values: Vec<&[u8]> =
            try_reserve_dict_values(dict_page.num_values, "dictionary value slices")?;
        let mut offset = 0usize;

        let mut total_key_len = 0;
        for i in 0..dict_page.num_values {
            if offset + size_of::<u32>() > dict_data.len() {
                return Err(fmt_err!(
                    Layout,
                    "dictionary data page is too short to read value length {i}"
                ));
            }

            let str_len =
                unsafe { ptr::read_unaligned(dict_data.as_ptr().add(offset) as *const u32) }
                    as usize;
            offset += size_of::<u32>();

            if offset + str_len > dict_data.len() {
                return Err(fmt_err!(
                    Layout,
                    "dictionary data page is too short to read value {i}"
                ));
            }

            let str_slice = &dict_data[offset..offset + str_len];
            dict_values.push(str_slice);
            offset += str_len;
            total_key_len += str_len;
        }

        let avg_key_len = if dict_page.num_values == 0 {
            0.0
        } else {
            total_key_len as f32 / dict_page.num_values as f32
        };

        Ok(Self { dict_values, avg_key_len })
    }
}

/// Parses a variable-width dictionary page into compact `(offset, len)` byte spans
/// and returns the average key length.
pub(crate) fn parse_var_dict_spans(
    dict_page: &DictPage<'_>,
    out: &mut Vec<(u32, u32)>,
) -> ParquetResult<f32> {
    let dict_data = dict_page.buffer;
    if dict_page.num_values > dict_data.len() / size_of::<u32>() {
        return Err(fmt_err!(
            Layout,
            "dictionary data page is too short to hold {} values",
            dict_page.num_values
        ));
    }
    if dict_data.len() > u32::MAX as usize {
        return Err(fmt_err!(
            Layout,
            "dictionary data page length {} exceeds u32::MAX",
            dict_data.len()
        ));
    }
    out.clear();
    out.try_reserve_exact(dict_page.num_values).map_err(|_| {
        fmt_err!(
            OutOfMemory(None),
            "cannot allocate {} dictionary value spans",
            dict_page.num_values
        )
    })?;
    let mut offset = 0usize;
    let mut total_key_len = 0usize;
    for i in 0..dict_page.num_values {
        if offset + size_of::<u32>() > dict_data.len() {
            return Err(fmt_err!(
                Layout,
                "dictionary data page is too short to read value length {i}"
            ));
        }
        // SAFETY: checked `offset + 4 <= dict_data.len()`.
        let str_len =
            unsafe { ptr::read_unaligned(dict_data.as_ptr().add(offset) as *const u32) } as usize;
        offset += size_of::<u32>();
        if offset + str_len > dict_data.len() {
            return Err(fmt_err!(
                Layout,
                "dictionary data page is too short to read value {i}"
            ));
        }
        out.push((offset as u32, str_len as u32));
        offset += str_len;
        total_key_len += str_len;
    }
    let avg_key_len = if dict_page.num_values == 0 {
        0.0
    } else {
        total_key_len as f32 / dict_page.num_values as f32
    };
    Ok(avg_key_len)
}

/// Borrowed variable-width dictionary backed by pre-parsed `(offset, len)` spans.
pub(crate) struct CachedVarDict<'a> {
    pub(crate) buffer: &'a [u8],
    pub(crate) spans: &'a [(u32, u32)],
    pub(crate) avg_key_len: f32,
}

impl VarDictDecoder for CachedVarDict<'_> {
    #[inline]
    fn get_dict_value(&self, index: u32) -> &[u8] {
        let (off, len) = self.spans[index as usize];
        let start = off as usize;
        &self.buffer[start..start + len as usize]
    }

    #[inline]
    fn avg_key_len(&self) -> f32 {
        self.avg_key_len
    }

    #[inline]
    fn len(&self) -> u32 {
        self.spans.len() as u32
    }
}

/// Fixed-width dictionary view for values with constant byte size.
pub struct FixedDictDecoder<'a, const N: usize> {
    dict_page: &'a [u8],
}

impl<const N: usize> VarDictDecoder for FixedDictDecoder<'_, N> {
    #[inline]
    fn get_dict_value(&self, index: u32) -> &[u8] {
        self.dict_page[index as usize * N..(index as usize + 1) * N].as_ref()
    }

    #[inline]
    fn avg_key_len(&self) -> f32 {
        N as f32
    }

    #[inline]
    fn len(&self) -> u32 {
        (self.dict_page.len() / N) as u32
    }
}

impl<'a, const N: usize> FixedDictDecoder<'a, N> {
    pub fn try_new(dict_page: &'a DictPage<'a>) -> ParquetResult<Self> {
        if N * dict_page.num_values != dict_page.buffer.len() {
            return Err(fmt_err!(
                Layout,
                "dictionary data page size is not multiple of {N}"
            ));
        }

        Ok(Self { dict_page: dict_page.buffer })
    }
}

pub trait PrimitiveDictDecoder<T> {
    /// Decodes value at `index`. Caller guarantees index is in bounds.
    fn get_dict_value(&self, index: u32) -> T;

    /// Number of values in this dictionary.
    fn len(&self) -> u32;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A dictionary decoder for primitive types.
/// U is the physical type of the dictionary value.
/// T is the destination type of the dictionary value (e.g. short, etc.).
pub struct BasePrimitiveDictDecoder<'a, U, T> {
    dict_page: &'a [u8],
    _u: std::marker::PhantomData<U>,
    _t: std::marker::PhantomData<T>,
}

impl<U, T> PrimitiveDictDecoder<T> for BasePrimitiveDictDecoder<'_, U, T> {
    #[inline]
    #[cfg(target_endian = "little")]
    fn get_dict_value(&self, index: u32) -> T {
        const {
            assert!(
                size_of::<T>() <= size_of::<U>(),
                "destination type T must not be larger than physical type U"
            )
        };
        // SAFETY: Caller guarantees index is in bounds and dict_page is properly sized.
        // We also require little-endian platforms, so no byte swapping is necessary.
        unsafe {
            ptr::read_unaligned(
                self.dict_page.as_ptr().add(index as usize * size_of::<U>()) as *const T
            )
        }
    }

    #[cfg(not(target_endian = "little"))]
    fn get_dict_value(&self, index: u32) -> T {
        unimplemented!("Big-endian platforms are not supported");
    }

    #[inline]
    fn len(&self) -> u32 {
        (self.dict_page.len() / size_of::<U>()) as u32
    }
}

impl<'a, U, T> BasePrimitiveDictDecoder<'a, U, T> {
    pub fn try_new(dict_page: &'a DictPage<'a>) -> ParquetResult<Self> {
        assert!(size_of::<U>() >= size_of::<T>());

        if size_of::<U>() * dict_page.num_values != dict_page.buffer.len() {
            return Err(fmt_err!(
                Layout,
                "dictionary data page size is not a multiple of {}",
                size_of::<U>()
            ));
        }

        Ok(Self {
            dict_page: dict_page.buffer,
            _u: std::marker::PhantomData,
            _t: std::marker::PhantomData,
        })
    }
}

pub struct RleLocalIsGlobalSymbolDictDecoder {
    len: u32,
}

impl RleLocalIsGlobalSymbolDictDecoder {
    pub fn new(dict: &DictPage) -> Self {
        let len = dict.num_values as u32;
        Self { len }
    }
}

impl PrimitiveDictDecoder<i32> for RleLocalIsGlobalSymbolDictDecoder {
    #[inline]
    fn len(&self) -> u32 {
        self.len
    }

    #[inline]
    fn get_dict_value(&self, idx: u32) -> i32 {
        idx as i32
    }
}

/// Primitive dictionary whose entries are converted once at dictionary load time.
pub struct ConvertablePrimitiveDictDecoder<'a, U, T, V> {
    values: Vec<T>,
    _phantom: std::marker::PhantomData<(&'a U, V)>,
}

impl<U, T: Copy, V> PrimitiveDictDecoder<T> for ConvertablePrimitiveDictDecoder<'_, U, T, V>
where
    V: Converter<U, T>,
{
    #[inline(always)]
    fn get_dict_value(&self, index: u32) -> T {
        // SAFETY: `PrimitiveDictDecoder` contract guarantees `index < self.len()`.
        unsafe { *self.values.get_unchecked(index as usize) }
    }

    #[inline(always)]
    fn len(&self) -> u32 {
        self.values.len() as u32
    }
}

impl<'a, U, T, V> ConvertablePrimitiveDictDecoder<'a, U, T, V>
where
    T: Copy,
    V: Converter<U, T>,
{
    pub fn try_new(dict_page: &'a DictPage<'a>, converter: V) -> ParquetResult<Self> {
        let expected_bytes = size_of::<U>()
            .checked_mul(dict_page.num_values)
            .ok_or_else(|| fmt_err!(Layout, "dictionary data page size overflow"))?;
        if expected_bytes != dict_page.buffer.len() {
            return Err(fmt_err!(
                Layout,
                "dictionary data page size is not a multiple of {}",
                size_of::<U>()
            ));
        }

        let mut values: Vec<T> = try_reserve_dict_values(
            dict_page.num_values,
            "converted primitive dictionary values",
        )?;
        let ptr = dict_page.buffer.as_ptr();
        for i in 0..dict_page.num_values {
            // SAFETY: `i * size_of::<U>() + size_of::<U>() <= dict_page.buffer.len()`.
            let raw = unsafe { ptr::read_unaligned(ptr.add(i * size_of::<U>()) as *const U) };
            values.push(converter.convert(raw));
        }

        Ok(Self { values, _phantom: std::marker::PhantomData })
    }
}

#[cfg(test)]
mod tests {
    use super::BaseVarDictDecoder;
    use crate::parquet_read::page::DictPage;

    #[test]
    fn try_new_rejects_num_values_exceeding_buffer() {
        // A foreign dictionary page header can claim a huge num_values (up to
        // i32::MAX) while carrying a tiny buffer. Each value needs at least a
        // 4-byte length prefix, so try_new must reject the header up front with
        // its own "too short to hold" error -- distinct from the per-element
        // loop's "too short to read" -- before it reaches the dictionary-value
        // reservation (try_reserve_dict_values), whose tens-of-gigabytes request
        // would otherwise abort the process when the allocator refuses it. The
        // reservation allocates eagerly, but whether such a request actually
        // aborts is allocator/overcommit dependent, so this test pins the guard's
        // rejection and its distinct message, not the abort itself.
        let buffer = [0u8; 8]; // room for at most 2 zero-length values
        let dict_page = DictPage {
            buffer: &buffer,
            num_values: i32::MAX as usize,
            is_sorted: false,
        };
        let err = BaseVarDictDecoder::try_new(&dict_page)
            .err()
            .expect("oversized num_values must error, not abort");
        assert!(format!("{err}").contains("too short to hold"), "got: {err}");
    }

    #[test]
    fn try_new_accepts_values_filling_buffer() {
        // Boundary: num_values == buffer.len() / 4 (all zero-length values) is a
        // well-formed page and must pass the guard unchanged.
        let buffer = [0u8; 8]; // two consecutive zero-length prefixes
        let dict_page = DictPage { buffer: &buffer, num_values: 2, is_sorted: false };
        let dict = BaseVarDictDecoder::try_new(&dict_page).unwrap();
        assert_eq!(dict.dict_values.len(), 2);
        assert!(dict.dict_values.iter().all(|v| v.is_empty()));
    }

    #[test]
    fn try_new_rejects_num_values_one_over_buffer() {
        // Tight boundary: one more than the buffer can hold (len/4 + 1) must be
        // rejected. Sits right next to try_new_accepts_values_filling_buffer
        // (which accepts exactly len/4) to pin the comparison and catch a
        // `>`-to-`>=` or off-by-one regression in the bound.
        let buffer = [0u8; 8]; // holds at most 2 zero-length values (len/4 == 2)
        let dict_page = DictPage { buffer: &buffer, num_values: 3, is_sorted: false };
        let err = BaseVarDictDecoder::try_new(&dict_page)
            .err()
            .expect("num_values one over capacity must error");
        assert!(format!("{err}").contains("too short to hold"), "got: {err}");
    }

    #[test]
    fn convertable_primitive_dict_preconverts_once_and_validates_size() {
        use super::{ConvertablePrimitiveDictDecoder, PrimitiveDictDecoder};
        use crate::parquet_read::decoders::int32::DayToMillisConverter;

        let days = [0i32, 1, -1, 19_000];
        let mut buf = Vec::new();
        for d in days {
            buf.extend_from_slice(&d.to_le_bytes());
        }
        let dict_page = DictPage {
            buffer: &buf,
            num_values: days.len(),
            is_sorted: false,
        };
        let dec = ConvertablePrimitiveDictDecoder::try_new(&dict_page, DayToMillisConverter::new())
            .unwrap();
        assert_eq!(dec.len(), days.len() as u32);
        for (i, &d) in days.iter().enumerate() {
            assert_eq!(dec.get_dict_value(i as u32), d as i64 * 86_400_000);
        }

        // Size mismatch and overflow must return Err cleanly.
        let bad_page = DictPage { buffer: &buf[..7], num_values: 2, is_sorted: false };
        assert!(
            ConvertablePrimitiveDictDecoder::try_new(&bad_page, DayToMillisConverter::new())
                .is_err()
        );
        let overflow_page = DictPage {
            buffer: &buf,
            num_values: usize::MAX,
            is_sorted: false,
        };
        assert!(ConvertablePrimitiveDictDecoder::try_new(
            &overflow_page,
            DayToMillisConverter::new()
        )
        .is_err());
    }
}
