mod indexes;

#[cfg(any(feature = "lz4", feature = "lz4_flex"))]
mod lz4_legacy;

use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;

use parquet2::compression::{decompress, Compression};
use parquet2::deserialize::{HybridRleDecoderIter, HybridRleIter};
use parquet2::encoding::hybrid_rle::{self, HybridRleDecoder};
use parquet2::encoding::{get_length, Encoding};
use parquet2::error::{Error, Result};
use parquet2::page::{split_buffer, DataPage, DataPageHeader, DictPage, Page};
use parquet2::read::{read_metadata, SlicePageReader, SlicedPage};
use parquet2::schema::types::PhysicalType;
use parquet2::schema::Repetition;
use parquet2::statistics::Statistics;
use parquet2::types::{decode, NativeType};

use super::*;

enum DecodedDict {
    Int32(Vec<i32>),
    Int64(Vec<i64>),
    Int96(Vec<[u32; 3]>),
    Float(Vec<f32>),
    Double(Vec<f64>),
    ByteArray(Vec<Vec<u8>>),
}

fn decompress_page(page: SlicedPage<'_>) -> Result<Page> {
    match page {
        SlicedPage::Data(page) => {
            let buffer = if page.compression == Compression::Uncompressed {
                page.buffer.to_vec()
            } else {
                let mut buf = vec![0u8; page.uncompressed_size];
                match &page.header {
                    DataPageHeader::V1(_) => decompress(page.compression, page.buffer, &mut buf)?,
                    DataPageHeader::V2(v2) => {
                        let offset = (v2.definition_levels_byte_length
                            + v2.repetition_levels_byte_length)
                            as usize;
                        if v2.is_compressed.unwrap_or(true) {
                            buf[..offset].copy_from_slice(&page.buffer[..offset]);
                            decompress(
                                page.compression,
                                &page.buffer[offset..],
                                &mut buf[offset..],
                            )?;
                        } else {
                            buf.copy_from_slice(page.buffer);
                        }
                    }
                }
                buf
            };
            Ok(Page::Data(DataPage::new(
                page.header,
                buffer,
                page.descriptor,
                None,
            )))
        }
        SlicedPage::Dict(page) => {
            let buffer = if page.compression == Compression::Uncompressed {
                page.buffer.to_vec()
            } else {
                let mut buf = vec![0u8; page.uncompressed_size];
                decompress(page.compression, page.buffer, &mut buf)?;
                buf
            };
            Ok(Page::Dict(DictPage::new(
                buffer,
                page.num_values,
                page.is_sorted,
            )))
        }
    }
}

fn decode_plain_primitives<T: NativeType>(buf: &[u8], count: usize) -> Result<Vec<T>> {
    let size = std::mem::size_of::<T>();
    let total = count * size;
    let slice = buf
        .get(..total)
        .ok_or_else(|| Error::oos("truncated primitive buffer"))?;
    Ok(slice.chunks_exact(size).map(decode::<T>).collect())
}

fn decode_plain_binaries(mut buf: &[u8], count: usize) -> Result<Vec<Vec<u8>>> {
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let len = get_length(buf).ok_or_else(|| Error::oos("truncated binary length"))?;
        buf = &buf[4..];
        if len > buf.len() {
            return Err(Error::oos("truncated binary payload"));
        }
        out.push(buf[..len].to_vec());
        buf = &buf[len..];
    }
    Ok(out)
}

fn decode_dict(page: &DictPage, physical_type: PhysicalType) -> Result<DecodedDict> {
    match physical_type {
        PhysicalType::Int32 => Ok(DecodedDict::Int32(decode_plain_primitives(
            &page.buffer,
            page.num_values,
        )?)),
        PhysicalType::Int64 => Ok(DecodedDict::Int64(decode_plain_primitives(
            &page.buffer,
            page.num_values,
        )?)),
        PhysicalType::Int96 => Ok(DecodedDict::Int96(decode_plain_primitives(
            &page.buffer,
            page.num_values,
        )?)),
        PhysicalType::Float => Ok(DecodedDict::Float(decode_plain_primitives(
            &page.buffer,
            page.num_values,
        )?)),
        PhysicalType::Double => Ok(DecodedDict::Double(decode_plain_primitives(
            &page.buffer,
            page.num_values,
        )?)),
        PhysicalType::ByteArray => Ok(DecodedDict::ByteArray(decode_plain_binaries(
            &page.buffer,
            page.num_values,
        )?)),
        other => Err(Error::FeatureNotSupported(format!(
            "unsupported test dict type {other:?}"
        ))),
    }
}

fn decode_validity(def_levels: &[u8], num_values: usize, max_def: i16) -> Result<Vec<bool>> {
    if max_def == 0 {
        return Ok(vec![true; num_values]);
    }
    let iter = HybridRleDecoderIter::new(HybridRleIter::new(
        hybrid_rle::Decoder::new(def_levels, 1),
        num_values,
    ));
    iter.collect()
}

fn scatter_values<T>(validity: &[bool], mut values: impl Iterator<Item = T>) -> Vec<Option<T>> {
    validity
        .iter()
        .map(|&is_valid| if is_valid { values.next() } else { None })
        .collect()
}

fn decode_dict_indices(values_buf: &[u8], count: usize) -> Result<Vec<usize>> {
    if count == 0 {
        return Ok(Vec::new());
    }
    let bit_width = values_buf[0] as u32;
    let decoder = HybridRleDecoder::try_new(&values_buf[1..], bit_width, count)?;
    decoder
        .map(|r| r.map(|idx| idx as usize))
        .collect::<Result<Vec<_>>>()
}

fn decode_primitive_page<T: NativeType + Copy>(
    validity: &[bool],
    values_buf: &[u8],
    encoding: Encoding,
    dict: Option<&[T]>,
) -> Result<Vec<Option<T>>> {
    let non_null = validity.iter().filter(|&&v| v).count();
    match (encoding, dict) {
        (Encoding::Plain, _) => {
            let vals = decode_plain_primitives::<T>(values_buf, non_null)?;
            Ok(scatter_values(validity, vals.into_iter()))
        }
        (Encoding::PlainDictionary | Encoding::RleDictionary, Some(dict)) => {
            let indices = decode_dict_indices(values_buf, non_null)?;
            let vals = indices.into_iter().map(|i| dict[i]);
            Ok(scatter_values(validity, vals))
        }
        _ => Err(Error::FeatureNotSupported(format!(
            "unsupported test encoding {encoding:?}"
        ))),
    }
}

fn page_to_array(page: &DataPage, dict: Option<&DecodedDict>) -> Result<Array> {
    let (_rep, def, values_buf) = split_buffer(page)?;
    let validity = decode_validity(def, page.num_values(), page.descriptor.max_def_level)?;
    let encoding = page.encoding();
    match page.descriptor.primitive_type.physical_type {
        PhysicalType::Int32 => {
            let d = dict.map(|d| match d {
                DecodedDict::Int32(v) => v.as_slice(),
                _ => panic!("dict type mismatch"),
            });
            Ok(Array::Int32(decode_primitive_page(
                &validity, values_buf, encoding, d,
            )?))
        }
        PhysicalType::Int64 => {
            let d = dict.map(|d| match d {
                DecodedDict::Int64(v) => v.as_slice(),
                _ => panic!("dict type mismatch"),
            });
            Ok(Array::Int64(decode_primitive_page(
                &validity, values_buf, encoding, d,
            )?))
        }
        PhysicalType::Int96 => {
            let d = dict.map(|d| match d {
                DecodedDict::Int96(v) => v.as_slice(),
                _ => panic!("dict type mismatch"),
            });
            Ok(Array::Int96(decode_primitive_page(
                &validity, values_buf, encoding, d,
            )?))
        }
        PhysicalType::Float => {
            let d = dict.map(|d| match d {
                DecodedDict::Float(v) => v.as_slice(),
                _ => panic!("dict type mismatch"),
            });
            Ok(Array::Float(decode_primitive_page(
                &validity, values_buf, encoding, d,
            )?))
        }
        PhysicalType::Double => {
            let d = dict.map(|d| match d {
                DecodedDict::Double(v) => v.as_slice(),
                _ => panic!("dict type mismatch"),
            });
            Ok(Array::Double(decode_primitive_page(
                &validity, values_buf, encoding, d,
            )?))
        }
        PhysicalType::ByteArray => {
            let non_null = validity.iter().filter(|&&v| v).count();
            let values = match (encoding, dict) {
                (Encoding::Plain, _) => {
                    let vals = decode_plain_binaries(values_buf, non_null)?;
                    scatter_values(&validity, vals.into_iter())
                }
                (
                    Encoding::PlainDictionary | Encoding::RleDictionary,
                    Some(DecodedDict::ByteArray(dict)),
                ) => {
                    let indices = decode_dict_indices(values_buf, non_null)?;
                    let vals = indices.into_iter().map(|i| dict[i].clone());
                    scatter_values(&validity, vals)
                }
                _ => {
                    return Err(Error::FeatureNotSupported(format!(
                        "unsupported test binary encoding {encoding:?}"
                    )))
                }
            };
            Ok(Array::Binary(values))
        }
        other => Err(Error::FeatureNotSupported(format!(
            "unsupported test physical type {other:?}"
        ))),
    }
}

pub fn read_column<R: Read + Seek>(
    reader: &mut R,
    row_group: usize,
    field_name: &str,
) -> Result<(Array, Option<Arc<dyn Statistics>>)> {
    let metadata = read_metadata(reader)?;
    let column_meta = metadata.row_groups[row_group]
        .columns()
        .iter()
        .find(|c| c.descriptor().path_in_schema[0] == field_name)
        .ok_or_else(|| Error::OutOfSpec("column does not exist".to_string()))?;
    let statistics = column_meta.statistics().transpose()?;
    let physical_type = column_meta.physical_type();

    reader.seek(SeekFrom::Start(0))?;
    let mut raw = Vec::new();
    reader.read_to_end(&mut raw)?;
    let pages = SlicePageReader::new(&raw, column_meta, usize::MAX)?;
    let mut dict = None;
    let mut last_array = None;
    for page in pages {
        match decompress_page(page?)? {
            Page::Dict(d) => dict = Some(decode_dict(&d, physical_type)?),
            Page::Data(p) => last_array = Some(page_to_array(&p, dict.as_ref())?),
        }
    }
    let array = last_array.ok_or_else(|| Error::OutOfSpec("no data pages".to_string()))?;
    Ok((array, statistics))
}

#[cfg(any(feature = "lz4", feature = "lz4_flex"))]
pub fn get_column(path: &str, column: &str) -> Result<(Array, Option<Arc<dyn Statistics>>)> {
    let mut file = File::open(path).unwrap();
    read_column(&mut file, 0, column)
}

#[test]
fn test_metadata() -> Result<()> {
    let mut testdata = get_path();
    testdata.push("alltypes_plain.parquet");
    let mut file = File::open(testdata).unwrap();

    let metadata = read_metadata(&mut file)?;

    let columns = metadata.schema_descr.columns();

    let expected = vec![
        PhysicalType::Int32,
        PhysicalType::Boolean,
        PhysicalType::Int32,
        PhysicalType::Int32,
        PhysicalType::Int32,
        PhysicalType::Int64,
        PhysicalType::Float,
        PhysicalType::Double,
        PhysicalType::ByteArray,
        PhysicalType::ByteArray,
        PhysicalType::Int96,
    ];

    let result = columns
        .iter()
        .map(|column| {
            assert_eq!(
                column.descriptor.primitive_type.field_info.repetition,
                Repetition::Optional
            );
            column.descriptor.primitive_type.physical_type
        })
        .collect::<Vec<_>>();

    assert_eq!(expected, result);
    Ok(())
}
