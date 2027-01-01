use super::*;
use crate::allocator::TestAllocatorState;
use crate::parquet::error::ParquetErrorReason;
use crate::parquet::qdb_metadata::QdbMetaCol;
use crate::parquet_read::array_levels::LevelsIterator;
use crate::parquet_read::decode::{decode_page, decode_page_filtered};
use crate::parquet_read::page::DictPage;
use crate::parquet_read::slicer::DataPageFixedSlicer;
use parquet2::encoding::hybrid_rle::encode_u32;
use parquet2::encoding::Encoding;
use parquet2::metadata::Descriptor;
use parquet2::page::{DataPageHeader, DataPageHeaderV1};
use parquet2::read::levels::get_bit_width;
use parquet2::schema::types::{PhysicalType, PrimitiveType};
use qdb_core::col_type::{encode_array_type, ColumnTypeTag};

mod empty;

fn with_page<R>(
    dims: i16,
    count: i32,
    rep: &[u8],
    def: &[u8],
    values: &[u8],
    test: impl FnOnce(&DataPage, &mut DataPageFixedSlicer<8>) -> R,
) -> R {
    with_encoded_page(dims, count, rep, def, Encoding::Plain, values, |page| {
        test(
            page,
            &mut DataPageFixedSlicer::new(values, values.len() / 8),
        )
    })
}

fn with_encoded_page<R>(
    dims: i16,
    count: i32,
    rep: &[u8],
    def: &[u8],
    encoding: Encoding,
    values: &[u8],
    test: impl FnOnce(&DataPage) -> R,
) -> R {
    let header = DataPageHeader::V1(DataPageHeaderV1 {
        num_values: count,
        encoding: encoding.into(),
        definition_level_encoding: Encoding::Rle.into(),
        repetition_level_encoding: Encoding::Rle.into(),
        statistics: None,
    });
    let descriptor = Descriptor {
        primitive_type: PrimitiveType::from_physical("a".into(), PhysicalType::Double),
        max_rep_level: dims,
        max_def_level: dims + 2,
    };
    let mut bytes = vec![];
    for stream in [rep, def] {
        bytes.extend_from_slice(&(stream.len() as u32).to_le_bytes());
        bytes.extend_from_slice(stream);
    }
    bytes.extend_from_slice(values);
    let page = DataPage {
        header: &header,
        descriptor: &descriptor,
        buffer: &bytes,
        position: None,
        delta_resume: None,
    };
    test(&page)
}

fn double_array_column(dims: i32) -> QdbMetaCol {
    QdbMetaCol {
        column_type: encode_array_type(ColumnTypeTag::Double, dims).unwrap(),
        column_top: 0,
        format: None,
        ascii: None,
        id: None,
    }
}

fn decode_unfiltered(
    page: &DataPage,
    rows: Range<usize>,
    slicer: &mut DataPageFixedSlicer<8>,
    buffers: &mut ColumnChunkBuffers,
) -> ParquetResult<()> {
    let mode = DecodeModeContext::unfiltered(rows.start, rows.end);
    decode_array_page::<_, false>(page, mode, slicer, buffers)
}

fn filtered(
    page: Range<usize>,
    row_group_lo: usize,
    rows: Range<usize>,
    rows_filter: &[i64],
) -> DecodeModeContext<'_> {
    DecodeModeContext::filtered(
        rows.start,
        rows.end,
        FilterDecodeContext {
            page_row_start: page.start,
            page_row_count: page.len(),
            row_group_lo,
            rows_filter,
        },
    )
}

fn encoded(levels: &[u32], max: i16) -> Vec<u8> {
    let mut bytes = vec![];
    encode_u32(
        &mut bytes,
        levels.iter().copied(),
        levels.len(),
        get_bit_width(max),
    )
    .unwrap();
    bytes
}

type InvalidPage<'a> = (i16, i32, &'a [u8], &'a [u8], &'a str);

#[test]
fn array_3d_shape_across_repeated_levels() {
    let shapes = [
        [1, 1, 1],
        [1, 1, 37],
        [1, 35, 1],
        [35, 1, 1],
        [2, 1, 8],
        [2, 3, 1],
        [3, 3, 7],
        [2, 4, 17],
    ];
    let mut rep = vec![];
    for [planes, rows, cols] in shapes {
        for plane in 0..planes {
            for row in 0..rows {
                for col in 0..cols {
                    rep.push(if col > 0 {
                        3
                    } else if row > 0 {
                        2
                    } else if plane > 0 {
                        1
                    } else {
                        0
                    });
                }
            }
        }
    }
    let bytes = encoded(&rep, 3);
    let mut levels = ArrayLevels::try_new(rep.len(), 3, 5, &bytes, &[]).unwrap();
    for shape in shapes {
        let (actual, count) = read_shape_3d(&mut levels.reps).unwrap();
        assert_eq!(actual, shape);
        assert_eq!(count, shape.iter().product::<u32>() as usize);
    }
    assert_eq!(levels.reps.remaining(), 0);
}

#[test]
fn array_rejects_oversized_row_before_allocation() {
    let tas = TestAllocatorState::new();
    // One row of 2^28 doubles needs more than a signed Java int for its
    // byte size. The streams themselves consist of only three RLE runs.
    let n = 1 << 28;
    let rep = [2, 0, 0xfe, 0xff, 0xff, 0xff, 1, 1];
    let def = [0x80, 0x80, 0x80, 0x80, 2, 3];
    let mut buffers = ColumnChunkBuffers::new(tas.allocator());
    tas.set_mem_rss_limit(tas.rss_mem_used() + 256);
    with_page(1, n, &rep, &def, &[], |page, slicer| {
        let err = decode_unfiltered(page, 0..1, slicer, &mut buffers).unwrap_err();
        assert_eq!(err.to_string(), "array exceeds maximum entry size");
    });
    drop(buffers);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn array_level_iterator_skip_after_read() {
    let rep = encoded(&[0, 0, 1, 1, 0], 1);
    let def = encoded(&[0, 3, 2, 3, 3], 3);
    let mut levels = LevelsIterator::try_new(5, 1, 3, &rep, &def).unwrap();
    assert_eq!(levels.next_levels().unwrap().unwrap().def_levels, [0]);
    assert_eq!(levels.skip_rows(0, 3).unwrap(), 0);
    assert!(levels.has_lookahead());
    assert_eq!(levels.skip_rows(1, 3).unwrap(), 2);
    assert_eq!(levels.next_levels().unwrap().unwrap().def_levels, [3]);
    assert!(levels.next_levels().is_none());
    let err = levels.skip_rows(1, 3).unwrap_err();
    assert_eq!(err.to_string(), "array levels exhausted");

    let mut levels = LevelsIterator::try_new(1, 1, 256, &[2, 0], &[2, 1]).unwrap();
    let err = levels.next_levels().unwrap().err().unwrap();
    assert_eq!(err.to_string(), "truncated array level run");
}

#[test]
fn array_rejects_truncated_values_in_skipped_row() {
    let tas = TestAllocatorState::new();
    with_page(1, 2, &[4, 0], &[2, 3, 2, 0], &[], |page, slicer| {
        let mut buffers = ColumnChunkBuffers::new(tas.allocator());
        let err = decode_unfiltered(page, 1..2, slicer, &mut buffers).unwrap_err();
        assert_eq!(err.to_string(), "fixed value skip exceeds values buffer");
    });
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn array_rejects_bad_metadata_and_lengths() {
    let tas = TestAllocatorState::new();
    let cases: &[InvalidPage] = &[
        (2, 8, &[3, 0x00], &[16, 4], "truncated array level run"),
        (
            4,
            3,
            &[3, 0b01_100_000, 0, 0],
            &[6, 6],
            "incomplete array structure: expected 4 elements, present 3",
        ),
        (0, 1, &[], &[2, 2], "invalid array max repetition level 0"),
        (1, -1, &[2, 0], &[2, 3], "invalid array level metadata"),
        (
            33,
            1,
            &[2, 0],
            &[2, 35],
            "too large number of array dimensions 33",
        ),
        (1, 1, &[4, 0], &[2, 3], "invalid array level run length"),
        (1, 1, &[5, 0, 0], &[2, 3], "invalid array level run length"),
        (
            1,
            1,
            &[2, 0],
            &[2, 3],
            "fixed value slice exceeds values buffer",
        ),
        (
            3,
            3,
            &[3, 0b01_11_00, 0],
            &[6, 5],
            "incomplete array structure: expected 4 elements, present 3",
        ),
    ];
    for &(dims, count, rep, def, msg) in cases {
        with_page(dims, count, rep, def, &[], |page, slicer| {
            let mut buffers = ColumnChunkBuffers::new(tas.allocator());
            let err = decode_unfiltered(page, 0..1, slicer, &mut buffers).unwrap_err();
            assert_eq!(err.to_string(), msg);
        });
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn array_auxiliary_size_checks_before_writing() {
    let tas = TestAllocatorState::new();
    with_page(
        1,
        1,
        &[2, 0],
        &[2, 3],
        &1.0f64.to_le_bytes(),
        |page, slicer| {
            let mut buffers = ColumnChunkBuffers::new(tas.allocator());
            for (lo, hi) in [(1, 0), (0, usize::MAX / ARRAY_AUX_SIZE + 1)] {
                let err = decode_unfiltered(page, lo..hi, slicer, &mut buffers).unwrap_err();
                assert_eq!(err.to_string(), "invalid array row range");
                let err = decode_array_page::<_, true>(
                    page,
                    filtered(0..1, 0, lo..hi, &[0]),
                    slicer,
                    &mut buffers,
                )
                .unwrap_err();
                assert_eq!(err.to_string(), "invalid array row range");
                assert!(buffers.aux_vec.is_empty());
                assert!(buffers.data_vec.is_empty());
            }
            decode_unfiltered(page, 0..1, slicer, &mut buffers).unwrap();
            assert_eq!(
                buffers.aux_vec.as_slice(),
                [0u64, 16].map(u64::to_le_bytes).concat()
            );
            assert_eq!(
                buffers.data_vec.as_slice(),
                [1u64, 1.0f64.to_bits()].map(u64::to_le_bytes).concat()
            );
        },
    );
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn array_empty_page_and_filters() {
    let tas = TestAllocatorState::new();
    with_page(1, 0, &[], &[], &[], |page, slicer| {
        let mut buffers = ColumnChunkBuffers::new(tas.allocator());
        decode_unfiltered(page, 0..0, slicer, &mut buffers).unwrap();
        assert!(buffers.data_vec.is_empty());
        assert!(buffers.aux_vec.is_empty());
    });
    with_page(1, 4, &[8, 0], &[8, 0], &[], |page, slicer| {
        for is_fill in [false, true] {
            for filter in [&[][..], &[0, 3], &[0, 0], &[-1], &[4]] {
                let mut buffers = ColumnChunkBuffers::new(tas.allocator());
                let result = if is_fill {
                    decode_array_page::<_, true>(
                        page,
                        filtered(0..4, 0, 0..4, filter),
                        slicer,
                        &mut buffers,
                    )
                } else {
                    decode_array_page::<_, false>(
                        page,
                        filtered(0..4, 0, 0..0, filter),
                        slicer,
                        &mut buffers,
                    )
                };
                if filter.is_empty() || filter == [0, 3] {
                    result.unwrap();
                    assert!(buffers.data_vec.is_empty());
                    let expected = if is_fill { 4 } else { filter.len() };
                    assert_eq!(buffers.aux_vec.as_slice(), vec![0; expected * 16]);
                } else {
                    assert_eq!(result.unwrap_err().to_string(), "invalid array row filter");
                }
            }
        }
    });
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn array_2d_rectangular_and_filtered_page_offsets() {
    // Rows: NULL, [[-0.0, 2.0], [NaN, 3.0]], empty outer list, [[4.0]], NULL.
    let rep = encoded(&[0, 0, 2, 1, 2, 0, 0, 0], 2);
    let def = encoded(&[0, 4, 4, 3, 4, 1, 4, 0], 4);
    let values = [-0.0, 2.0, 3.0, 4.0].map(f64::to_le_bytes).concat();
    let tas = TestAllocatorState::new();
    let mut buffers = ColumnChunkBuffers::new(tas.allocator());
    let rect = [
        2u64 | (2 << 32),
        (-0.0f64).to_bits(),
        2.0f64.to_bits(),
        f64::NAN.to_bits(),
        3.0f64.to_bits(),
    ];
    let empty = [0u64];
    let single = [1u64 | (1 << 32), 4.0f64.to_bits()];
    let mut expected = Vec::new();
    let mut aux = Vec::new();
    for mode in 0..4 {
        with_page(2, 8, &rep, &def, &values, |page, slicer| {
            match mode {
                0 => decode_unfiltered(page, 0..5, slicer, &mut buffers),
                1 => decode_unfiltered(page, 1..4, slicer, &mut buffers),
                2 => decode_array_page::<_, false>(
                    page,
                    filtered(100..105, 98, 0..0, &[3, 5]),
                    slicer,
                    &mut buffers,
                ),
                _ => decode_array_page::<_, true>(
                    page,
                    filtered(100..105, 101, 1..5, &[0, 2]),
                    slicer,
                    &mut buffers,
                ),
            }
            .unwrap();
        });
        let rows: &[&[u64]] = match mode {
            0 => &[&[], &rect, &empty, &single, &[]],
            1 => &[&rect, &empty, &single],
            2 => &[&rect, &single],
            _ => &[&rect, &[], &single, &[]],
        };
        for row in rows {
            aux.extend_from_slice(&expected.len().to_le_bytes());
            aux.extend_from_slice(&std::mem::size_of_val(*row).to_le_bytes());
            expected.extend(row.iter().flat_map(|x| x.to_le_bytes()));
        }
        assert_eq!(buffers.aux_vec.as_slice(), aux);
        assert_eq!(buffers.data_vec.as_slice(), expected);
    }
    drop(buffers);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn array_rejects_ragged_2d_and_3d_rows() {
    let tas = TestAllocatorState::new();
    // 2D ragged: [[1.0, 2.0], [3.0]] -> shape [2, 2] expects 4 elements, present 3.
    let rep_2d_uneven = encoded(&[0, 2, 1], 2);
    let def_2d_uneven = encoded(&[4, 4, 4], 4);
    let vals_3 = [1.0f64, 2.0, 3.0].map(f64::to_le_bytes).concat();
    with_page(
        2,
        3,
        &rep_2d_uneven,
        &def_2d_uneven,
        &vals_3,
        |page, slicer| {
            let mut buffers = ColumnChunkBuffers::new(tas.allocator());
            let err = decode_unfiltered(page, 0..1, slicer, &mut buffers).unwrap_err();
            assert_eq!(
                err.to_string(),
                "incomplete array structure: expected 4 elements, present 3"
            );
        },
    );

    // 2D ragged with empty inner list: [[-0.0, 2.0], [], [3.0]] -> shape [3, 2] expects 6, present 4.
    let rep_2d_empty_mid = encoded(&[0, 2, 1, 1], 2);
    let def_2d_empty_mid = encoded(&[4, 4, 2, 4], 4);
    with_page(
        2,
        4,
        &rep_2d_empty_mid,
        &def_2d_empty_mid,
        &vals_3,
        |page, slicer| {
            let mut buffers = ColumnChunkBuffers::new(tas.allocator());
            let err = decode_unfiltered(page, 0..1, slicer, &mut buffers).unwrap_err();
            assert_eq!(
                err.to_string(),
                "incomplete array structure: expected 6 elements, present 4"
            );
        },
    );

    // 2D ragged with leading empty inner list: [[], [1.0, 2.0]] -> shape [2, 2] expects 4, present 3.
    let rep_2d_empty_lead = encoded(&[0, 1, 2], 2);
    let def_2d_empty_lead = encoded(&[2, 4, 4], 4);
    let vals_2 = [1.0f64, 2.0].map(f64::to_le_bytes).concat();
    with_page(
        2,
        3,
        &rep_2d_empty_lead,
        &def_2d_empty_lead,
        &vals_2,
        |page, slicer| {
            let mut buffers = ColumnChunkBuffers::new(tas.allocator());
            let err = decode_unfiltered(page, 0..1, slicer, &mut buffers).unwrap_err();
            assert_eq!(
                err.to_string(),
                "incomplete array structure: expected 4 elements, present 3"
            );
        },
    );

    // 2D ragged in filtered mode must also fail cleanly.
    with_page(
        2,
        3,
        &rep_2d_uneven,
        &def_2d_uneven,
        &vals_3,
        |page, slicer| {
            let mut buffers = ColumnChunkBuffers::new(tas.allocator());
            let err = decode_array_page::<_, false>(
                page,
                filtered(0..1, 0, 0..0, &[0]),
                slicer,
                &mut buffers,
            )
            .unwrap_err();
            assert_eq!(
                err.to_string(),
                "incomplete array structure: expected 4 elements, present 3"
            );
        },
    );

    // 3D rectangular: [[[1.0, 2.0], [3.0, 4.0]]] -> shape [1, 2, 2], 4 elements.
    let rep_3d_rect = encoded(&[0, 3, 2, 3], 3);
    let def_3d_rect = encoded(&[5, 5, 5, 5], 5);
    let vals_4 = [1.0f64, 2.0, 3.0, 4.0].map(f64::to_le_bytes).concat();
    with_page(3, 4, &rep_3d_rect, &def_3d_rect, &vals_4, |page, slicer| {
        let mut buffers = ColumnChunkBuffers::new(tas.allocator());
        decode_unfiltered(page, 0..1, slicer, &mut buffers).unwrap();
        assert_eq!(
            buffers.aux_vec.as_slice(),
            [0u64, 48].map(u64::to_le_bytes).concat()
        );
    });

    // 3D ragged: [[[1.0, 2.0], [3.0]]] -> shape [1, 2, 2] expects 4 elements, present 3.
    let rep_3d_ragged = encoded(&[0, 3, 2], 3);
    let def_3d_ragged = encoded(&[5, 5, 5], 5);
    with_page(
        3,
        3,
        &rep_3d_ragged,
        &def_3d_ragged,
        &vals_3,
        |page, slicer| {
            let mut buffers = ColumnChunkBuffers::new(tas.allocator());
            let err = decode_unfiltered(page, 0..1, slicer, &mut buffers).unwrap_err();
            assert_eq!(
                err.to_string(),
                "incomplete array structure: expected 4 elements, present 3"
            );
        },
    );

    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn array_mixed_runs_and_padded_tail() {
    let tas = TestAllocatorState::new();
    // One 1D row crosses packed -> RLE -> packed. The next starts in
    // the last packed group, whose unused high bits are deliberately set.
    let rep = [3, 0xfe, 18, 1, 3, 0xf9];
    let def = [36, 3, 2, 0, 2, 3];
    let values = (0..19)
        .flat_map(|i| (i as f64).to_le_bytes())
        .collect::<Vec<_>>();
    let mut buffers = ColumnChunkBuffers::new(tas.allocator());
    with_page(1, 20, &rep, &def, &values, |page, slicer| {
        decode_array_page::<_, false>(page, filtered(0..3, 0, 0..0, &[2]), slicer, &mut buffers)
            .unwrap();
    });
    assert_eq!(
        buffers.aux_vec.as_slice(),
        [0u64, 16].map(u64::to_le_bytes).concat()
    );
    assert_eq!(
        buffers.data_vec.as_slice(),
        [1u64, 18.0f64.to_bits()].map(u64::to_le_bytes).concat()
    );
    drop(buffers);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn array_v1_count_checks_runs_and_ignores_padding() {
    use crate::parquet_read::decode::page_row_count;
    use qdb_core::col_type::{encode_array_type, ColumnTypeTag};
    for dims in [1, 2, 3, 5, 32] {
        let ty = encode_array_type(ColumnTypeTag::Double, dims as i32).unwrap();
        let bad = with_page(dims, 11, &[2, 0], &[], &[], |page, _| {
            page_row_count(page, ty)
        });
        assert_eq!(bad.unwrap_err().to_string(), "missing array level run");
        for n in [0, 1, 7, 8, 9, 63, 64, 65, 1031] {
            let rep: Vec<_> = (0..n)
                .map(|i| if i % 17 < 3 { 0 } else { dims as u32 })
                .collect();
            let expected = rep.iter().filter(|&&r| r == 0).count();
            with_page(dims, n, &encoded(&rep, dims), &[], &[], |page, _| {
                assert_eq!(page_row_count(page, ty).unwrap(), expected);
            });
        }
    }
}

#[test]
fn array_legacy_unpadded_singleton() {
    let tas = TestAllocatorState::new();
    let value = 1.0_f64.to_le_bytes();
    // The last group holds one two-bit definition level and no padding byte.
    with_page(1, 1, &[2, 0], &[3, 3], &value, |page, slicer| {
        let mut buffers = ColumnChunkBuffers::new(tas.allocator());
        decode_unfiltered(page, 0..1, slicer, &mut buffers).unwrap();
        assert_eq!(
            buffers.data_vec.as_slice(),
            [1u64.to_le_bytes(), value].concat()
        );
        assert_eq!(
            buffers.aux_vec.as_slice(),
            [0u64, 16].map(u64::to_le_bytes).concat()
        );
    });
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn array_legacy_unpadded_v1_filtered() {
    use crate::parquet_read::decode::page_row_count;
    use qdb_core::col_type::{encode_array_type, ColumnTypeTag};

    // [[1]], [[null, 2]]: repetitions [0, 0, 2], definitions [4, 3, 4].
    // Both streams end one byte short of a full group.
    let tas = TestAllocatorState::new();
    let ty = encode_array_type(ColumnTypeTag::Double, 2).unwrap();
    let values = [1.0, 2.0].map(f64::to_le_bytes).concat();
    with_page(2, 3, &[3, 0x20], &[3, 0x1c, 1], &values, |page, slicer| {
        assert_eq!(page_row_count(page, ty).unwrap(), 2);
        let mut buffers = ColumnChunkBuffers::new(tas.allocator());
        decode_array_page::<_, false>(page, filtered(0..2, 0, 0..0, &[1]), slicer, &mut buffers)
            .unwrap();
        let expected = [1u64 | (2 << 32), f64::NAN.to_bits(), 2.0f64.to_bits()];
        assert_eq!(
            buffers.data_vec.as_slice(),
            expected.map(u64::to_le_bytes).concat()
        );
        assert_eq!(
            buffers.aux_vec.as_slice(),
            [0u64, 24].map(u64::to_le_bytes).concat()
        );
    });
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn array_rejects_malformed_levels() {
    let tas = TestAllocatorState::new();
    let cases: &[InvalidPage] = &[
        (1, 1, &[], &[2, 3], "missing array level run"),
        (1, 1, &[2, 0], &[], "missing array level run"),
        (1, 1, &[2], &[2, 3], "truncated array level run"),
        (1, 5, &[3, 0x1e], &[3, 0xff], "truncated array level run"),
        (1, 1, &[2, 0], &[0x80], "truncated array level run"),
        (1, 1, &[0, 0], &[2, 3], "invalid array level run length"),
        (1, 1, &[1, 0], &[2, 3], "invalid array level run length"),
        (1, 1, &[2, 1], &[2, 3], "expected array row start"),
        (1, 1, &[3, 1], &[2, 3], "expected array row start"),
        (2, 1, &[2, 3], &[2, 4], "array level exceeds maximum"),
        (2, 1, &[2, 0], &[3, 5, 0, 0], "array level exceeds maximum"),
        (1, 2, &[3, 2], &[2, 3], "missing array level run"),
        (
            1,
            2,
            &[3, 2],
            &[4, 3],
            "fixed value slice exceeds values buffer",
        ),
        (1, 2, &[3, 2], &[4, 0], "null array has repeated elements"),
        (
            1,
            1,
            &[2, 0],
            &[0xff, 0xff, 0xff, 0xff, 0x7f, 0],
            "invalid array level run length",
        ),
    ];
    for &(dims, count, rep, def, msg) in cases {
        let err = with_page(
            dims,
            count,
            rep,
            def,
            &1.0_f64.to_le_bytes(),
            |page, slicer| {
                let mut buffers = ColumnChunkBuffers::new(tas.allocator());
                decode_unfiltered(page, 0..1, slicer, &mut buffers).unwrap_err()
            },
        );
        assert_eq!(err.to_string(), msg);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn array_filtered_four_dimensions_mixed_definitions() {
    let tas = TestAllocatorState::new();
    // Three 2x2x2x2 arrays. Repetition and definition runs change at
    // every element. Selecting the last row skips 32 levels, 16 values.
    let rep = [0, 4, 3, 4, 2, 4, 3, 4, 1, 4, 3, 4, 2, 4, 3, 4].repeat(3);
    let def = [5, 6].repeat(24);
    let values = (0..24)
        .flat_map(|i| (i as f64).to_le_bytes())
        .collect::<Vec<_>>();
    let mut expected = [2u32.to_le_bytes(); 4].concat();
    for i in 16..24 {
        expected.extend_from_slice(&f64::NAN.to_le_bytes());
        expected.extend_from_slice(&(i as f64).to_le_bytes());
    }
    let rep = encoded(&rep, 4);
    let def = encoded(&def, 6);
    for size in [values.len() - 1, values.len()] {
        with_page(4, 48, &rep, &def, &values[..size], |page, slicer| {
            let mut buffers = ColumnChunkBuffers::new(tas.allocator());
            let result = decode_array_page::<_, false>(
                page,
                filtered(0..3, 0, 0..0, &[2]),
                slicer,
                &mut buffers,
            );
            if size == values.len() {
                result.unwrap();
                assert_eq!(buffers.data_vec.as_slice(), expected);
                assert_eq!(
                    buffers.aux_vec.as_slice(),
                    [0u64, 144].map(u64::to_le_bytes).concat()
                );
            } else {
                assert_eq!(
                    result.unwrap_err().to_string(),
                    "fixed value slice exceeds values buffer"
                );
            }
        });
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn array_single_null_after_packed_prefix() {
    let tas = TestAllocatorState::new();
    for n in [2, 8, 32] {
        let mut def = vec![3; n];
        def[1] = 2;
        let values = (-0.0f64).to_le_bytes().repeat(n - 1);
        let mut expected = (n as u64).to_le_bytes().to_vec();
        expected.extend_from_slice(&values[..8]);
        expected.extend_from_slice(&f64::NAN.to_le_bytes());
        expected.extend_from_slice(&values[8..]);
        with_page(
            1,
            n as i32,
            &[2, 0, 2 * (n as u8 - 1), 1],
            &encoded(&def, 3),
            &values,
            |page, slicer| {
                let mut buffers = ColumnChunkBuffers::new(tas.allocator());
                decode_unfiltered(page, 0..1, slicer, &mut buffers).unwrap();
                assert_eq!(buffers.data_vec.as_slice(), expected);
                assert_eq!(
                    buffers.aux_vec.as_slice(),
                    [0u64, 8 * (n as u64 + 1)].map(u64::to_le_bytes).concat()
                );
            },
        );
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn array_packed_null_word_without_values() {
    let tas = TestAllocatorState::new();
    // Force eight packed groups of level 2. The first span consumes
    // 32 nulls and leaves one complete word for the packed decoder.
    let mut def = vec![17];
    def.extend([0xaa; 16]);
    let mut expected = 64u64.to_le_bytes().to_vec();
    expected.extend_from_slice(&f64::NAN.to_le_bytes().repeat(64));
    let aux = [0u64, 520].map(u64::to_le_bytes).concat();
    with_page(1, 64, &[2, 0, 126, 1], &def, &[], |page, fixed| {
        let mut plain = ColumnChunkBuffers::new(tas.allocator());
        decode_unfiltered(page, 0..1, fixed, &mut plain).unwrap();
        assert_eq!(plain.data_vec.as_slice(), expected);
        assert_eq!(plain.aux_vec.as_slice(), aux);
    });
    // Only the bit-width byte, with no indices or dictionary entries.
    with_encoded_page(
        1,
        64,
        &[2, 0, 126, 1],
        &def,
        Encoding::RleDictionary,
        &[0],
        |page| {
            let dict = DictPage { buffer: &[], num_values: 0, is_sorted: false };
            let mut buffers = ColumnChunkBuffers::new(tas.allocator());
            decode_page(
                page,
                Some(&dict),
                &mut buffers,
                double_array_column(1),
                0,
                1,
                None,
            )
            .unwrap();
            assert_eq!(buffers.data_vec.as_slice(), expected);
            assert_eq!(buffers.aux_vec.as_slice(), aux);
        },
    );
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn array_packed_invalid_definition_at_row_boundary() {
    let tas = TestAllocatorState::new();
    // Level 5 exceeds the maximum of 4. Move just the row boundary
    // so the last lane either starts an unread row or ends this one.
    let def = encoded(&[4, 3, 3, 3, 3, 3, 3, 5], 4);
    let value = (-0.0f64).to_le_bytes();
    for last_rep in [0, 2] {
        let rep = encoded(&[0, 2, 2, 2, 2, 2, 2, last_rep], 2);
        with_page(2, 8, &rep, &def, &value, |page, slicer| {
            let mut buffers = ColumnChunkBuffers::new(tas.allocator());
            let result = decode_unfiltered(page, 0..1, slicer, &mut buffers);
            if last_rep == 0 {
                result.unwrap();
                let mut expected = [1u32, 7].map(u32::to_le_bytes).concat();
                expected.extend_from_slice(&value);
                expected.extend_from_slice(&f64::NAN.to_le_bytes().repeat(6));
                assert_eq!(buffers.data_vec.as_slice(), expected);
                assert_eq!(
                    buffers.aux_vec.as_slice(),
                    [0u64, 64].map(u64::to_le_bytes).concat()
                );
            } else {
                let err = result.unwrap_err();
                assert!(matches!(err.reason(), ParquetErrorReason::Layout));
                assert_eq!(err.to_string(), "array level exceeds maximum");
            }
        });
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn array_packed_definitions_with_dictionary() {
    let tas = TestAllocatorState::new();
    // Force one packed block with a full word of present values and
    // a mixed tail. A zero-bit dictionary supplies the same value each time.
    let mut def = vec![19, 0xfe];
    def.extend([0xff; 7]);
    def.extend([0xbb; 10]);
    // End the row with three present values in the next RLE run.
    def.extend([6, 3]);
    let value = (-0.0f64).to_le_bytes();
    let dict = DictPage { buffer: &value, num_values: 1, is_sorted: false };
    let mut expected = 75u64.to_le_bytes().to_vec();
    expected.extend_from_slice(&f64::NAN.to_le_bytes());
    expected.extend_from_slice(&value.repeat(31));
    expected.extend_from_slice(&[value, f64::NAN.to_le_bytes()].concat().repeat(20));
    expected.extend_from_slice(&value.repeat(3));
    with_encoded_page(
        1,
        75,
        &[2, 0, 148, 1, 1],
        &def,
        Encoding::RleDictionary,
        &[0],
        |page| {
            let mut buffers = ColumnChunkBuffers::new(tas.allocator());
            decode_page(
                page,
                Some(&dict),
                &mut buffers,
                double_array_column(1),
                0,
                1,
                None,
            )
            .unwrap();
            assert_eq!(buffers.data_vec.as_slice(), expected);
            assert_eq!(
                buffers.aux_vec.as_slice(),
                [0u64, 608].map(u64::to_le_bytes).concat()
            );
        },
    );
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn array_filtered_dictionary_skips_elements_in_previous_row() {
    let tas = TestAllocatorState::new();
    let value = (-0.0f64).to_le_bytes();
    let dict = DictPage { buffer: &value, num_values: 1, is_sorted: false };
    // The first row contains three values. The second contains a null and a value.
    with_encoded_page(
        1,
        5,
        &[2, 0, 4, 1, 2, 0, 2, 1],
        &[6, 3, 2, 2, 2, 3],
        Encoding::PlainDictionary,
        &[0],
        |page| {
            let mut buffers = ColumnChunkBuffers::new(tas.allocator());
            decode_page_filtered::<false>(
                page,
                Some(&dict),
                &mut buffers,
                double_array_column(1),
                0,
                2,
                0,
                0,
                0,
                &[1],
                None,
            )
            .unwrap();
            assert_eq!(
                buffers.data_vec.as_slice(),
                [2u64.to_le_bytes(), f64::NAN.to_le_bytes(), value].concat()
            );
            assert_eq!(
                buffers.aux_vec.as_slice(),
                [0u64, 24].map(u64::to_le_bytes).concat()
            );
        },
    );
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn array_mixed_definitions_need_no_scratch() {
    // Preallocate only the final output. No array length should require a second
    // allocation to materialize definitions or repetitions.
    let tas = TestAllocatorState::new();
    for dims in [1, 2, 3, 4, 5, 32] {
        for n in [1, 7, 8, 9, 31, 32, 63, 64, 65, 127, 128, 4097] {
            let mut buffers = ColumnChunkBuffers::new(tas.allocator());
            let mut rep = vec![dims as u32; n];
            rep[0] = 0;
            let mut def = vec![];
            let mut values = vec![];
            let mut expected = vec![];
            for i in 1..=dims {
                expected.extend_from_slice(&(if i == dims { n as u32 } else { 1 }).to_le_bytes());
            }
            expected.resize(align8b(expected.len()), 0);
            for i in 0..n {
                let is_null = i % 2 == 0;
                def.push((dims + 2) as u32 - u32::from(is_null));
                let value = match i % 8 {
                    1 => -0.0,
                    3 => f64::INFINITY,
                    5 => f64::from_bits(0x7ff8_0000_0000_0001),
                    _ => f64::from_bits(1),
                };
                if !is_null {
                    values.extend_from_slice(&value.to_le_bytes());
                }
                expected.extend_from_slice(&if is_null { f64::NAN } else { value }.to_le_bytes());
            }
            buffers.aux_vec.reserve(16).unwrap();
            buffers.data_vec.reserve(expected.len()).unwrap();
            tas.set_mem_rss_limit(tas.rss_mem_used() + 1);
            with_page(
                dims,
                n as i32,
                &encoded(&rep, dims),
                &encoded(&def, dims + 2),
                &values,
                |page, slicer| {
                    decode_unfiltered(page, 0..1, slicer, &mut buffers).unwrap();
                },
            );
            tas.set_mem_rss_limit(0);
            assert_eq!(&buffers.data_vec[..], expected);
            assert_eq!(
                &buffers.aux_vec[..],
                [0, expected.len()].map(usize::to_le_bytes).concat()
            );
        }
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

// The memory limit must still reject an oversized output row even though
// the reader no longer allocates scratch space for individual levels.
fn check_null_elements<const D: usize, const FILTERED: bool>(n: usize, has_limit: bool) {
    let tas = TestAllocatorState::new();
    let mut rep = vec![D as u32; n];
    rep[0] = 0;
    let rep = encoded(&rep, D as i16);
    let def = encoded(&vec![D as u32; n], D as i16 + 1);
    let mut levels = ArrayLevels::try_new(n, D as i16, D as i16 + 1, &rep, &def).unwrap();
    let mut buffers = ColumnChunkBuffers::new(tas.allocator());
    let mut slicer = DataPageFixedSlicer::<8>::new(&[], 0);
    if has_limit {
        tas.set_mem_rss_limit(tas.rss_mem_used() + 256);
    }
    let mode = if FILTERED {
        filtered(0..1, 0, 0..1, &[0])
    } else {
        DecodeModeContext::unfiltered(0, 1)
    };
    let result = decode_array_rows::<_, false, D>(&mut levels, mode, &mut slicer, &mut buffers);
    if has_limit {
        let err = result.expect_err("the oversized row must exceed the memory limit");
        assert!(
            matches!(err.reason(), ParquetErrorReason::OutOfMemory(_)),
            "{err:?}"
        );
    } else {
        result.unwrap();
        let shape = if D == 1 {
            n as u64
        } else {
            1 | (n as u64) << 32
        };
        let mut expected = shape.to_le_bytes().to_vec();
        expected.extend_from_slice(&f64::NAN.to_le_bytes().repeat(n));
        assert_eq!(
            buffers.aux_vec.as_slice(),
            [0, expected.len()].map(usize::to_le_bytes).concat()
        );
        assert_eq!(buffers.data_vec.as_slice(), expected);
    }
    drop(buffers);
    assert_eq!(tas.rss_mem_used(), 0, "decode leaked memory");
}

#[test]
fn array_null_elements_decode_without_values() {
    check_null_elements::<1, false>(256, false);
    check_null_elements::<2, false>(256, false);
    check_null_elements::<1, true>(256, false);
    check_null_elements::<2, true>(256, false);
}

#[test]
fn array_null_elements_allocation_failure_returns_error() {
    check_null_elements::<1, false>(4096, true);
    check_null_elements::<2, false>(4096, true);
    check_null_elements::<1, true>(4096, true);
    check_null_elements::<2, true>(4096, true);
}

#[test]
fn array_rejects_zero_max_rep_level_v2() {
    use parquet2::page::DataPageHeaderV2;
    let tas = TestAllocatorState::new();
    let header = DataPageHeader::V2(DataPageHeaderV2 {
        num_values: 1,
        encoding: Encoding::Plain.into(),
        num_nulls: 0,
        num_rows: 1,
        definition_levels_byte_length: 0,
        repetition_levels_byte_length: 0,
        is_compressed: Some(false),
        statistics: None,
    });
    let descriptor = Descriptor {
        primitive_type: PrimitiveType::from_physical("a".into(), PhysicalType::Double),
        max_def_level: 4,
        max_rep_level: 0,
    };
    let page = DataPage {
        header: &header,
        descriptor: &descriptor,
        buffer: &[],
        position: None,
        delta_resume: None,
    };
    for mode in [
        DecodeModeContext::unfiltered(0, 1),
        filtered(0..1, 0, 0..1, &[0]),
    ] {
        let mut buffers = ColumnChunkBuffers::new(tas.allocator());
        let mut slicer = DataPageFixedSlicer::<8>::new(&[], 0);
        let err =
            decode_array_page::<_, false>(&page, mode, &mut slicer, &mut buffers).unwrap_err();
        assert!(matches!(err.reason(), ParquetErrorReason::InvalidLayout));
        assert_eq!(err.to_string(), "invalid array max repetition level 0");
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn array_rejects_overflowing_shape() {
    let tas = TestAllocatorState::new();
    // 32D ragged array with shape [4; 32]: product 4^32 = 2^64 overflows usize.
    let mut rep = vec![0u32];
    for dim in 1..=32u32 {
        rep.extend([dim; 3]);
    }
    let count = rep.len();
    let rep = encoded(&rep, 32);
    let def = encoded(&vec![33u32; count], 34);
    with_page(32, count as i32, &rep, &def, &[], |page, slicer| {
        let mut buffers = ColumnChunkBuffers::new(tas.allocator());
        let err = decode_unfiltered(page, 0..1, slicer, &mut buffers).unwrap_err();
        assert!(matches!(err.reason(), ParquetErrorReason::InvalidLayout));
        assert_eq!(
            err.to_string(),
            "incomplete array structure: expected element count overflows, present 97"
        );
    });
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn array_rejects_packed_1d_continuation_at_page_start() {
    let tas = TestAllocatorState::new();
    // Repetition levels [1, 1, 0, 0, 0, 0, 0, 0]: page starts mid-row with
    // enough following levels to satisfy the 1D packed-row length check.
    let values = [0u8; 64];
    for mode in [
        DecodeModeContext::unfiltered(0, 1),
        filtered(0..6, 0, 0..6, &[1]),
    ] {
        with_page(1, 8, &[3, 0x03], &[16, 3], &values, |page, slicer| {
            let mut buffers = ColumnChunkBuffers::new(tas.allocator());
            let err = decode_array_page::<_, false>(page, mode, slicer, &mut buffers).unwrap_err();
            assert!(matches!(err.reason(), ParquetErrorReason::Layout));
            assert_eq!(err.to_string(), "expected array row start");
        });
    }
    assert_eq!(tas.rss_mem_used(), 0);
}
