//! UNNEST of JSON arrays, which a [stub](stub) of the parser reads, against a model.

use super::*;
use crate::kernel::expr::ops::json::stub;

/// An element of a document: a LONG and a text, of which it may lack either.
type Element = (Option<i64>, Option<String>);

/// The documents of a column. One without elements is malformed, or no array.
type Documents = Vec<Vec<Element>>;

const FIELDS: [Field; 2] = [
    Field { name: b"n", ty: SqlType::LONG },
    Field { name: b"s", ty: SqlType::VARCHAR },
];

fn json_of(document: &[Element], row: usize) -> Option<Vec<u8>> {
    if document.is_empty() {
        let none = [
            None,
            Some("[]"),
            Some("{\"n\":1}"),
            Some("[{\"n\":1},{\"n\":"),
        ];
        return none[row % none.len()].map(|json| json.as_bytes().to_vec());
    }
    let elements: Vec<String> = document
        .iter()
        .map(|(number, text)| {
            let number = number.map(|number| format!("\"n\":{number}"));
            let text = text
                .as_ref()
                .map(|text| format!("\"s\":\"{}\"", text.replace('"', "\\\"")));
            let fields: Vec<String> = [number, text].into_iter().flatten().collect();
            format!("{{{}}}", fields.join(","))
        })
        .collect();
    Some(format!("[{}]", elements.join(",")).into_bytes())
}

/// A document of `elements` elements that all have texts of `size` bytes.
fn uniform(elements: usize, size: usize) -> Vec<Element> {
    let element = |at| (Some(at as i64 % 10), Some("x".repeat(size)));
    (0..elements).map(element).collect()
}

fn random(rows: usize, longest: usize, rng: &mut StdRng) -> Documents {
    let element = |rng: &mut StdRng| {
        let number = rng.random_bool(0.8).then(|| rng.random_range(-500..500));
        let size = [0, 5, 12, 13, 60][rng.random_range(0..5)];
        let text: String = (0..size)
            .map(|_| ['a', '"', 'é'][rng.random_range(0..3)])
            .collect();
        (number, rng.random_bool(0.8).then_some(text))
    };
    let mut document = |_| {
        let elements = match rng.random_range(0..5) {
            0 => 0,
            1 => rng.random_range(0..=longest),
            _ => rng.random_range(0..4),
        };
        (0..elements).map(|_| element(rng)).collect()
    };
    (0..rows).map(&mut document).collect()
}

fn unnest_of(lists: usize, allocator: &QdbAllocator) -> KernelResult<Unnest> {
    stub::link();
    let list = |column| ListSpec::Json { column, fields: &FIELDS, max_size: 4_000 };
    let lists: Vec<ListSpec> = (1..=lists as u32).map(list).collect();
    Unnest::new(1, &lists, false, allocator)
}

fn expected(columns: &[Documents]) -> Vec<Row> {
    let mut out = vec![];
    for row in 0..columns[0].len() {
        let elements = columns.iter().map(|column| column[row].len()).max();
        for element in 0..elements.unwrap() {
            let mut cells = vec![long(row as i64)];
            for column in columns {
                let (number, text) = column[row].get(element).cloned().unwrap_or_default();
                cells.push(long(number.unwrap_or(i64::MIN)));
                cells.push(text.map(String::into_bytes));
            }
            out.push(cells);
        }
    }
    out
}

/// The output of the operator for a batch with the documents of `columns`. `next` makes each call.
fn run(
    unnest: &mut Unnest,
    outputs: &mut Outputs,
    columns: &[Documents],
    mut next: impl FnMut(&mut Unnest, &mut RowBatch) -> KernelResult<Progress>,
) -> KernelResult<Vec<Row>> {
    let rows = columns[0].len();
    let numbers: Vec<_> = (0..rows as i64).map(long).collect();
    let mut memory = vec![Column::fixed(SqlType::LONG, &numbers)];
    for column in columns {
        let texts = column.iter().enumerate();
        let texts: Vec<_> = texts
            .map(|(row, document)| json_of(document, row))
            .collect();
        memory.push(Column::varchar(&texts));
    }
    let descs: Vec<_> = memory.iter().map(Column::desc).collect();
    // SAFETY: the columns stay until the end of the call.
    unsafe { unnest.begin(&descs, rows, false) }?;
    let mut out = vec![];
    loop {
        let progress = next(unnest, outputs.batch())?;
        out.extend(outputs.take());
        if progress == Progress::NeedsInput {
            outputs.end();
            return Ok(out);
        }
    }
}

/// The batch before a call stays as it is, whatever the call does with the texts of the documents:
/// [`Outputs`] looks at it.
#[test]
fn a_document_goes_on_in_the_next_batch() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for case in 0..200 {
        let rows = [1, 2, 40][case % 3];
        let longest = [3, 30, 400][rng.random_range(0..3)];
        let columns: Vec<_> = (0..1 + case % 2)
            .map(|_| random(rows, longest, rng))
            .collect();
        let tas = TestAllocatorState::new();
        let mut unnest = unnest_of(columns.len(), &tas.allocator()).unwrap();
        let mut outputs = Outputs::new(&tas.allocator());
        // a batch after the other finds the memory of the last one
        for _ in 0..2 {
            let out = run(&mut unnest, &mut outputs, &columns, |unnest, batch| {
                if rng.random_range(0..4) == 0 {
                    unnest.free_documents(rng.random());
                }
                let limit = [1, 7, 100, BATCH_ROWS][rng.random_range(0..4)];
                unnest.next(batch, limit)
            });
            assert_eq!(out.unwrap(), expected(&columns));
        }
        drop((unnest, outputs));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn a_document_is_parsed_once_for_all_of_its_batches() {
    let columns = [vec![
        uniform(5_000, 20),
        uniform(4_000, 20),
        uniform(5_000, 20),
    ]];
    for has_limit in [false, true] {
        let mut tas = TestAllocatorState::new();
        if has_limit {
            tas = tas.with_memory_tracker();
            tas.set_tracker_limit(1 << 30);
        }
        let mut unnest = unnest_of(1, &tas.allocator()).unwrap();
        let mut outputs = Outputs::new(&tas.allocator());
        let mut calls = 0;
        stub::take_parses();
        let mut next = |unnest: &mut Unnest, batch: &mut RowBatch| {
            calls += 1;
            unnest.next(batch, 100)
        };
        let out = run(&mut unnest, &mut outputs, &columns, &mut next).unwrap();
        assert_eq!(out, expected(&columns));
        // nothing tells the number of the elements of the first one before it is parsed
        assert_eq!(stub::take_parses(), 4, "in {calls} calls");
        // another driver that takes the memory costs a parse
        let out = run(&mut unnest, &mut outputs, &columns, |unnest, batch| {
            let has_begun = unnest.element > 0;
            assert_eq!(unnest.free_documents(false), !has_begun);
            if unnest.element == 2_000 {
                assert!(unnest.free_documents(true));
                assert!(unnest.documents().all(|json| json.bytes() == 0));
            }
            unnest.next(batch, 100)
        });
        assert_eq!(out.unwrap(), expected(&columns));
        assert_eq!(stub::take_parses(), 6);
    }
}

#[test]
fn documents_of_changing_length_are_parsed_once() {
    let lengths = [20, 1_000, 0, 20, 0, 0, 0, 1_000, 20, 1_000, 5];
    let columns = [lengths.map(|elements| uniform(elements, 8)).to_vec()];
    // the parser sees the last kind of a document without elements, row 3 of each four
    let documents = lengths.iter().enumerate();
    let documents = documents.filter(|&(row, &elements)| elements > 0 || row % 4 == 3);
    let tas = TestAllocatorState::new();
    let mut unnest = unnest_of(1, &tas.allocator()).unwrap();
    let mut outputs = Outputs::new(&tas.allocator());
    stub::take_parses();
    let mut read = || {
        let next = |unnest: &mut Unnest, batch: &mut RowBatch| unnest.next(batch, BATCH_ROWS);
        let out = run(&mut unnest, &mut outputs, &columns, next);
        assert_eq!(out.unwrap(), expected(&columns));
        stub::take_parses()
    };
    // the first ones of 20 and of 1,000 elements are longer than any before
    assert_eq!(read(), documents.clone().count() + 2);
    assert_eq!(read(), documents.count());
}

#[test]
fn a_cut_ends_after_some_megabytes_of_documents() {
    let tas = TestAllocatorState::new();
    let mut unnest = unnest_of(1, &tas.allocator()).unwrap();
    let mut outputs = Outputs::new(&tas.allocator());
    let ignored = "x".repeat(1 << 20);
    let documents = [
        format!("[{{\"other\":\"{ignored}\",\"n\":1}}]"),
        // malformed, so a call may return no row and go on
        format!("[{{\"other\":\"{ignored}\",\"n\":1}}"),
    ];
    for (json, elements) in documents.iter().zip([1, 0]) {
        let texts = vec![Some(json.clone().into_bytes()); 20];
        let numbers: Vec<_> = (0..20).map(long).collect();
        let memory = [
            Column::fixed(SqlType::LONG, &numbers),
            Column::varchar(&texts),
        ];
        let descs: Vec<_> = memory.iter().map(Column::desc).collect();
        // SAFETY: the columns stay until the end of the loop.
        unsafe { unnest.begin(&descs, 20, false) }.unwrap();
        stub::take_parses();
        let mut rows = 0;
        for call in 1.. {
            let progress = unnest.next(outputs.batch(), BATCH_ROWS).unwrap();
            rows += outputs.take().len();
            assert_eq!(stub::take_parses(), 4, "call {call}");
            if progress == Progress::NeedsInput {
                assert_eq!(call, 5);
                break;
            }
        }
        outputs.end();
        assert_eq!(rows, 20 * elements);
    }
}

/// The batches of a document point at the texts that the parser wrote, which takes room for all of
/// the document.
#[test]
fn the_first_batch_of_a_document_counts_the_memory_of_its_texts() {
    let tas = TestAllocatorState::new();
    let mut unnest = unnest_of(1, &tas.allocator()).unwrap();
    let mut outputs = Outputs::new(&tas.allocator());
    let ignored = "x".repeat(1 << 20);
    let json = format!("[{{\"other\":\"{ignored}\",\"s\":\"a text\"}},{{\"s\":\"another\"}}]");
    let memory = [
        Column::fixed(SqlType::LONG, &[long(1)]),
        Column::varchar(&[Some(json.into_bytes())]),
    ];
    let descs: Vec<_> = memory.iter().map(Column::desc).collect();
    // SAFETY: the columns stay until the end of the test.
    unsafe { unnest.begin(&descs, 1, false) }.unwrap();
    for is_first in [true, false] {
        unnest.next(outputs.batch(), 1).unwrap();
        // SAFETY: the batch is live.
        let desc = unsafe { *outputs.batch().desc() };
        assert_eq!(desc.allocated > 1 << 20, is_first, "{}", desc.allocated);
        assert!(desc.written <= desc.allocated);
        assert_eq!(outputs.take().len(), 1);
    }
    outputs.end();
}

/// A call that runs out of memory leaves the operator as it was: once it freed the documents, and
/// there is more, the rows go on where they were.
#[test]
fn a_call_goes_on_after_it_ran_out_of_memory() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [random(12, 300, rng), random(12, 300, rng)];
    let mut failures = 0;
    for limit in (0..60).map(|step| 2_000 * step) {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let mut unnest = unnest_of(2, &tas.allocator()).unwrap();
        let mut outputs = Outputs::new(&tas.allocator());
        let out = run(&mut unnest, &mut outputs, &columns, |unnest, batch| {
            tas.set_tracker_limit(tas.rss_mem_used() + limit);
            let done = unnest.next(batch, 70);
            tas.set_tracker_limit(1 << 30);
            done.or_else(|error| {
                assert!(error.is_out_of_memory(), "{}", error.message());
                failures += 1;
                unnest.free_documents(rng.random());
                unnest.next(batch, 70)
            })
        });
        assert_eq!(out.unwrap(), expected(&columns), "limit {limit}");
        drop((unnest, outputs));
        assert_eq!(tas.rss_mem_used(), 0);
    }
    assert!(failures > 10, "{failures}");
}

#[test]
fn small_extracted_varchars_do_not_pin_large_document_arena_under_limit() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    tas.set_tracker_limit(64 << 20);
    let mut unnest = unnest_of(1, &tas.allocator()).unwrap();
    let mut outputs = Outputs::new(&tas.allocator());
    let ignored = "x".repeat(1 << 20);
    let json = format!("[{{\"other\":\"{ignored}\",\"s\":\"a text\"}},{{\"s\":\"another\"}}]");
    let memory = [
        Column::fixed(SqlType::LONG, &[long(1)]),
        Column::varchar(&[Some(json.into_bytes())]),
    ];
    let descs: Vec<_> = memory.iter().map(Column::desc).collect();
    // SAFETY: the columns stay until the end of the test.
    unsafe { unnest.begin(&descs, 1, false) }.unwrap();
    unnest.next(outputs.batch(), 2).unwrap();
    // SAFETY: the batch is live.
    let desc = unsafe { *outputs.batch().desc() };
    assert_eq!(desc.held, 0);
    assert!(desc.allocated < 64 << 10, "{}", desc.allocated);
    assert!(desc.written <= desc.allocated);
    unnest.free_documents(true);
    assert!(
        tas.rss_mem_used() < 64 << 10,
        "batch pinned large arena: {} bytes",
        tas.rss_mem_used()
    );
    let rows = outputs.take();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][2], Some(b"a text".to_vec()));
    assert_eq!(rows[1][2], Some(b"another".to_vec()));
    outputs.end();
    drop((unnest, outputs));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn documents_past_the_memory_limit_fail() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [random(6, 100, rng)];
    breach_everywhere(|tas| {
        let mut unnest = unnest_of(1, &tas.allocator())?;
        let mut outputs = Outputs::new(&tas.allocator());
        let next = |unnest: &mut Unnest, batch: &mut RowBatch| unnest.next(batch, 30);
        let out = run(&mut unnest, &mut outputs, &columns, next)?;
        assert_eq!(out, expected(&columns));
        Ok(())
    });
}

#[test]
fn timestamp_nano_fields_parse_with_nanosecond_precision() {
    stub::link();
    let tas = TestAllocatorState::new();
    let fields = [
        Field { name: b"us", ty: SqlType::TIMESTAMP_MICRO },
        Field { name: b"ns", ty: SqlType::TIMESTAMP_NANO },
    ];
    let lists = [ListSpec::Json { column: 1, fields: &fields, max_size: 4_000 }];
    let mut unnest = Unnest::new(1, &lists, false, &tas.allocator()).unwrap();
    let mut outputs = Outputs::new(&tas.allocator());

    // ISO string with nanosecond fractional digits, numeric epoch values, malformed string, null.
    let json = concat!(
        "[",
        "{\"us\":\"2024-01-01T00:00:00.123456789Z\",\"ns\":\"2024-01-01T00:00:00.123456789Z\"},",
        "{\"us\":1704067200123456,\"ns\":1704067200123456789},",
        "{\"us\":\"not-a-ts\",\"ns\":\"not-a-ts\"},",
        "{\"us\":null,\"ns\":null}",
        "]"
    );
    let memory = [
        Column::fixed(SqlType::LONG, &[long(1)]),
        Column::varchar(&[Some(json.as_bytes().to_vec())]),
    ];
    let descs: Vec<_> = memory.iter().map(Column::desc).collect();
    // SAFETY: memory stays alive across begin/next.
    unsafe { unnest.begin(&descs, 1, false) }.unwrap();
    let mut rows = vec![];
    loop {
        let progress = unnest.next(outputs.batch(), BATCH_ROWS).unwrap();
        rows.extend(outputs.take());
        if progress == Progress::NeedsInput {
            outputs.end();
            break;
        }
    }
    assert_eq!(rows.len(), 4);
    let expected_us = 1_704_067_200_123_456i64;
    let expected_ns = 1_704_067_200_123_456_789i64;
    assert_eq!(rows[0], vec![long(1), long(expected_us), long(expected_ns)]);
    assert_eq!(rows[1], vec![long(1), long(expected_us), long(expected_ns)]);
    assert_eq!(rows[2], vec![long(1), long(i64::MIN), long(i64::MIN)]);
    assert_eq!(rows[3], vec![long(1), long(i64::MIN), long(i64::MIN)]);
    drop((unnest, outputs));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn rejects_unsupported_json_field_types() {
    stub::link();
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    for unsupported in [
        SqlType::FLOAT,
        SqlType::BYTE,
        SqlType::CHAR,
        SqlType::UUID,
        SqlType::BINARY,
        SqlType::decimal(18, 2),
        SqlType::double_array(1),
    ] {
        let fields = [Field { name: b"x", ty: unsupported }];
        let lists = [ListSpec::Json { column: 0, fields: &fields, max_size: 1_000 }];
        assert!(
            Unnest::new(0, &lists, false, allocator).is_err(),
            "expected rejection for {unsupported:?}"
        );
    }

    // All 10 supported JSON field types succeed.
    let supported = [
        SqlType::BOOLEAN,
        SqlType::SHORT,
        SqlType::INT,
        SqlType::LONG,
        SqlType::DATE,
        SqlType::DOUBLE,
        SqlType::STRING,
        SqlType::VARCHAR,
        SqlType::TIMESTAMP_MICRO,
        SqlType::TIMESTAMP_NANO,
    ];
    let fields: Vec<_> = supported
        .iter()
        .map(|&ty| Field { name: b"x", ty })
        .collect();
    let lists = [ListSpec::Json { column: 0, fields: &fields, max_size: 1_000 }];
    let unnest = Unnest::new(0, &lists, false, allocator).unwrap();
    drop(unnest);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn multi_batch_json_unnest_neither_overcounts_nor_undercounts_arena() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let fields = [Field { name: b"s", ty: SqlType::VARCHAR }];
    let lists = [ListSpec::Json { column: 1, fields: &fields, max_size: 40_000 }];
    let mut unnest = Unnest::new(1, &lists, false, allocator).unwrap();

    let payload = "a".repeat(20_000);
    let json = format!(
        "[{{\"s\":\"{payload}\"}},{{\"s\":\"{payload}\"}},{{\"s\":\"{payload}\"}},{{\"s\":\"{payload}\"}}]"
    );
    let memory = [
        Column::fixed(SqlType::LONG, &[long(1)]),
        Column::varchar(&[Some(json.into_bytes())]),
    ];
    let descs: Vec<_> = memory.iter().map(Column::desc).collect();
    // SAFETY: `memory` lives until the end of the test.
    unsafe { unnest.begin(&descs, 1, false) }.unwrap();

    let mut b1 = RowBatch::new(allocator);
    let mut b2 = RowBatch::new(allocator);
    let mut b3 = RowBatch::new(allocator);
    let mut b4 = RowBatch::new(allocator);

    // Batch 1 accounts for the full shared parser arena.
    assert_eq!(unnest.next(&mut b1, 1).unwrap(), Progress::HasOutput);
    let d1 = unsafe { *b1.desc() };
    assert!(d1.allocated > 80_000, "d1.allocated={}", d1.allocated);
    assert!(d1.written >= 20_000, "d1.written={}", d1.written);

    // While batch 1 holds the arena, batch 2 adds 0 arena bytes (does not overcount `written`).
    assert_eq!(unnest.next(&mut b2, 1).unwrap(), Progress::HasOutput);
    let d2 = unsafe { *b2.desc() };
    assert!(
        d2.allocated < 2_000,
        "batch 2 overcounted shared arena: d2.allocated={}",
        d2.allocated
    );
    assert!(d2.written >= 20_000, "d2.written={}", d2.written);

    // Dropping batch 1 while batch 2 still pins the arena releases batch 1's counted share,
    // so batch 3 recounts the shared arena.
    drop(b1);
    assert_eq!(unnest.next(&mut b3, 1).unwrap(), Progress::HasOutput);
    let d3 = unsafe { *b3.desc() };
    assert!(
        d3.allocated > 80_000,
        "batch 3 undercounted shared arena after batch 1 dropped: d3.allocated={}",
        d3.allocated
    );

    // Batch 4 sees batch 3 already counting the arena and reports only its own buffers.
    assert_eq!(unnest.next(&mut b4, 1).unwrap(), Progress::NeedsInput);
    assert_eq!(b4.rows(), 1);
    let d4 = unsafe { *b4.desc() };
    assert!(
        d4.allocated < 2_000,
        "batch 4 overcounted shared arena: d4.allocated={}",
        d4.allocated
    );

    drop((b2, b3, b4, unnest));
    assert_eq!(tas.rss_mem_used(), 0);
}
