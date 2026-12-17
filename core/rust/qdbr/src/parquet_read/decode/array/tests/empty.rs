use super::*;

// An empty shape denotes a NULL array. A zero in a shape denotes an empty list.
fn check_rows(
    dims: i16,
    max_def: i16,
    reps: &[u32],
    defs: &[u32],
    values: &[f64],
    expected: &[(&[u32], &[f64])],
    selection: &[i64],
) {
    let tas = TestAllocatorState::new();
    let values = values
        .iter()
        .flat_map(|x| x.to_le_bytes())
        .collect::<Vec<_>>();
    let reps = encoded(reps, dims);
    let count = defs.len() as i32;
    let defs = encoded(defs, max_def);
    with_page(dims, count, &reps, &defs, &values, |page, _| {
        let descriptor = Descriptor { max_def_level: max_def, ..page.descriptor.clone() };
        let page = DataPage { descriptor: &descriptor, ..*page };
        for mode in 0..3 {
            let mut buffers = ColumnChunkBuffers::new(tas.allocator());
            let col = double_array_column(i32::from(dims));
            let rows = expected.len();
            match mode {
                0 => decode_page(&page, None, &mut buffers, col, 0, rows, None),
                1 => decode_page_filtered::<false>(
                    &page,
                    None,
                    &mut buffers,
                    col,
                    0,
                    rows,
                    0,
                    0,
                    rows,
                    selection,
                    None,
                ),
                _ => decode_page_filtered::<true>(
                    &page,
                    None,
                    &mut buffers,
                    col,
                    0,
                    rows,
                    0,
                    0,
                    rows,
                    selection,
                    None,
                ),
            }
            .unwrap();

            let mut aux = Vec::new();
            let mut data = Vec::new();
            for (row, &(shape, elements)) in expected.iter().enumerate() {
                let is_selected = selection.contains(&(row as i64));
                if mode == 1 && !is_selected {
                    continue;
                }
                let offset = data.len();
                if mode == 0 || is_selected {
                    for dim in shape {
                        data.extend_from_slice(&dim.to_le_bytes());
                    }
                    if shape.len() % 2 == 1 {
                        data.extend_from_slice(&[0; 4]);
                    }
                    for value in elements {
                        data.extend_from_slice(&value.to_le_bytes());
                    }
                }
                aux.extend_from_slice(&offset.to_le_bytes());
                aux.extend_from_slice(&(data.len() - offset).to_le_bytes());
            }
            assert_eq!(buffers.aux_vec.as_slice(), aux, "mode {mode}");
            assert_eq!(buffers.data_vec.as_slice(), data, "mode {mode}");
        }
    });
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn array_empty_and_null_leaves() {
    check_rows(
        1,
        3,
        &[0, 1, 0, 0, 0, 0],
        &[3, 3, 0, 1, 2, 1],
        &[1.5, 2.5],
        &[
            (&[2], &[1.5, 2.5]),
            (&[], &[]),
            (&[0], &[]),
            (&[1], &[f64::NAN]),
            (&[0], &[]),
        ],
        &[1, 2, 4],
    );
}

#[test]
fn array_empty_nested_lists() {
    check_rows(
        2,
        4,
        &[0, 2, 0, 0, 0, 0, 1, 0],
        &[4, 4, 0, 1, 2, 2, 2, 3],
        &[1.0, 2.0],
        &[
            (&[1, 2], &[1.0, 2.0]),
            (&[], &[]),
            (&[0, 0], &[]),
            (&[1, 0], &[]),
            (&[2, 0], &[]),
            (&[1, 1], &[f64::NAN]),
        ],
        &[2, 3, 4, 5],
    );
}

#[test]
fn array_empty_3d_shapes() {
    check_rows(
        3,
        5,
        &[0, 0, 0, 1, 0, 2, 2, 1, 2, 2, 0],
        &[0, 1, 2, 2, 3, 3, 3, 3, 3, 3, 5],
        &[3.0],
        &[
            (&[], &[]),
            (&[0, 0, 0], &[]),
            (&[2, 0, 0], &[]),
            (&[2, 3, 0], &[]),
            (&[1, 1, 1], &[3.0]),
        ],
        &[1, 3, 4],
    );
}

#[test]
fn array_empty_foreign_lists() {
    // Fully optional DuckDB/Arrow lists add two definition levels per dimension.
    check_rows(
        3,
        7,
        &[0, 0, 0, 0, 2],
        &[1, 3, 5, 5, 5],
        &[],
        &[
            (&[0, 0, 0], &[]),
            (&[1, 0, 0], &[]),
            (&[1, 1, 0], &[]),
            (&[1, 2, 0], &[]),
        ],
        &[0, 2, 3],
    );
    // [[], [NULL]] has a leaf even though it has no physical DOUBLE values.
    check_rows(
        2,
        5,
        &[0, 1],
        &[3, 4],
        &[],
        &[(&[2, 1], &[f64::NAN; 2])],
        &[0],
    );
}

#[test]
fn array_empty_prefix_before_value() {
    // A required outer list can start with a null inner list at definition level 1.
    check_rows(
        2,
        4,
        &[0, 2, 0, 1, 0, 0, 1, 0],
        &[4, 4, 1, 4, 4, 4, 4, 4],
        &[1.0, 2.0, 1.0, 3.0, 4.0, 5.0, 6.0],
        &[
            (&[1, 2], &[1.0, 2.0]),
            (&[2, 1], &[f64::NAN, 1.0]),
            (&[1, 1], &[3.0]),
            (&[2, 1], &[4.0, 5.0]),
            (&[1, 1], &[6.0]),
        ],
        &[1, 3],
    );
}

#[test]
fn array_empty_trailing_dimensions() {
    check_rows(
        6,
        8,
        &[0, 6],
        &[1, 1],
        &[],
        &[(&[1, 1, 1, 1, 1, 0], &[])],
        &[0],
    );
}

#[test]
fn array_empty_mixed_prefix_depths() {
    // Irregular empty prefixes do not form a rectangular grid of elements.
    check_rows(
        3,
        5,
        &[0, 1, 2, 0, 1, 0],
        &[2, 3, 3, 1, 2, 5],
        &[-0.0],
        &[(&[2, 2, 0], &[]), (&[2, 0, 0], &[]), (&[1, 1, 1], &[-0.0])],
        &[0, 2],
    );
    // A foreign schema with only some levels optional.
    check_rows(4, 7, &[0, 2], &[2, 3], &[], &[(&[1, 2, 0, 0], &[])], &[0]);
}

#[test]
fn array_empty_markers_across_packed_words() {
    // One long empty row, then the same prefix followed by a null leaf.
    // The following present value belongs to a different row.
    for n in [7, 8, 9, 21, 64, 129] {
        let mut reps = vec![1; n * 2 + 2];
        reps[0] = 0;
        reps[n] = 0;
        reps[2 * n + 1] = 0;
        let mut defs = [1, 2].repeat(n);
        defs.extend([3, 4]);
        check_rows(
            2,
            4,
            &reps,
            &defs,
            &[-0.0],
            &[
                (&[n as u32, 0], &[]),
                (&[n as u32 + 1, 1], &vec![f64::NAN; n + 1]),
                (&[1, 1], &[-0.0]),
            ],
            &[0, 2],
        );
    }
}

#[test]
fn array_shallow_definition_levels_keep_null_slots() {
    // With only one optional node the levels cannot distinguish every
    // kind of missing list and leaf. Preserve the existing element slots.
    check_rows(
        2,
        3,
        &[0, 0, 0],
        &[1, 2, 3],
        &[1.0],
        &[
            (&[1, 1], &[f64::NAN]),
            (&[1, 1], &[f64::NAN]),
            (&[1, 1], &[1.0]),
        ],
        &[0, 2],
    );
}

#[test]
fn array_empty_prefix_uses_only_shape_space() {
    let tas = TestAllocatorState::new();
    let mut reps = vec![1; 1024];
    reps[0] = 0;
    let reps = encoded(&reps, 2);
    let defs = encoded(&[2; 1024], 4);
    with_page(2, 1024, &reps, &defs, &[], |page, slicer| {
        let mut buffers = ColumnChunkBuffers::new(tas.allocator());
        buffers.aux_vec.reserve(16).unwrap();
        buffers.data_vec.reserve(8).unwrap();
        tas.set_mem_rss_limit(tas.rss_mem_used() + 1);
        decode_unfiltered(page, 0..1, slicer, &mut buffers).unwrap();
        assert_eq!(buffers.data_vec.as_slice(), 1024u64.to_le_bytes());
        assert_eq!(
            buffers.aux_vec.as_slice(),
            [0u64, 8].map(u64::to_le_bytes).concat()
        );
    });
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn array_empty_prefix_rejects_truncated_definitions() {
    let tas = TestAllocatorState::new();
    with_page(2, 2, &[2, 0, 2, 1], &[2, 2], &[], |page, slicer| {
        let mut buffers = ColumnChunkBuffers::new(tas.allocator());
        let err = decode_unfiltered(page, 0..1, slicer, &mut buffers).unwrap_err();
        assert_eq!(err.to_string(), "missing array level run");
        assert!(buffers.data_vec.is_empty());
        assert!(buffers.aux_vec.is_empty());
    });
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn array_empty_and_null_in_padded_dictionary_page() {
    let tas = TestAllocatorState::new();
    let mut reps = [0; 33];
    reps[0] = 65;
    let mut defs = [0; 65];
    defs[0] = 65;
    defs[1] = 1 | (2 << 2) | (3 << 4);
    let value = (-0.0f64).to_le_bytes();
    let dict = DictPage { buffer: &value, num_values: 1, is_sorted: false };
    with_encoded_page(1, 3, &reps, &defs, Encoding::RleDictionary, &[0], |page| {
        let mut buffers = ColumnChunkBuffers::new(tas.allocator());
        decode_page(
            page,
            Some(&dict),
            &mut buffers,
            double_array_column(1),
            0,
            3,
            None,
        )
        .unwrap();
        assert_eq!(
            buffers.aux_vec.as_slice(),
            [0u64, 8, 8, 16, 24, 16].map(u64::to_le_bytes).concat()
        );
        assert_eq!(
            buffers.data_vec.as_slice(),
            [0u64, 1, f64::NAN.to_bits(), 1, (-0.0f64).to_bits()]
                .map(u64::to_le_bytes)
                .concat()
        );
    });
    assert_eq!(tas.rss_mem_used(), 0);
}
