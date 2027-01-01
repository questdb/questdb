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

package io.questdb.test.griffin.batch;

import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeEncode;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeFills;
import io.questdb.griffin.batch.kernel.NativeGroups;
import io.questdb.griffin.batch.kernel.NativeJoins;
import io.questdb.griffin.batch.kernel.NativeKeyRows;
import io.questdb.griffin.batch.kernel.NativeLatestOn;
import io.questdb.griffin.batch.kernel.NativeOrderBy;
import io.questdb.griffin.batch.kernel.NativePipelines;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeRuntimeFilters;
import io.questdb.griffin.batch.kernel.NativeSampleBy;
import io.questdb.griffin.batch.kernel.NativeSort;
import io.questdb.griffin.batch.kernel.NativeSweepJoins;
import io.questdb.griffin.batch.kernel.NativeTablePages;
import io.questdb.griffin.batch.kernel.NativeTimeJoins;
import io.questdb.griffin.batch.kernel.NativeWindow;
import io.questdb.griffin.batch.kernel.NativeWindowJoins;
import io.questdb.griffin.batch.scan.ScanPrefilter;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Pure-Java Java<->Rust FFI layout, size, offset, enum, and contract parity verification (physical.md M5,
 * new-scan.md §6). Verifies:
 * <ol>
 *     <li>Every live JNI {@code *Size()} export matches its corresponding Java {@code *_SIZE} constant;</li>
 *     <li>Every Rust {@code assert_layout!(Struct, size, field = offset, ...)} across
 *         {@code core/rust/qdbr/src/kernel/} matches the corresponding Java FFI constants field-by-field;</li>
 *     <li>{@code BitmapSnapshot} layout matches Rust {@code BitmapIndex};</li>
 *     <li>{@code BatchSegmentPlanner} aux-only VARCHAR constants match Rust {@code sets.rs::MAX_FEW} and
 *         {@link VarcharTypeDriver#VARCHAR_MAX_BYTES_FULLY_INLINED};</li>
 *     <li>Key FFI progress, layout, status, format, fill, and order discriminants match Rust {@code pub const}s.</li>
 * </ol>
 */
public class NativeLayoutParityTest {
    private static final Pattern ASSERT_LAYOUT_PATTERN = Pattern.compile("assert_layout!\\s*\\((.*?)\\);", Pattern.DOTALL);
    private static final Pattern FIELD_OFFSET_PATTERN = Pattern.compile("(\\w+)\\s*=\\s*(\\d+)");
    private static final Pattern JAVA_CONST_INT_PATTERN = Pattern.compile("(?:public|private|protected)?\\s*static\\s+final\\s+(?:int|long)\\s+(\\w+)\\s*=\\s*(\\d+)[L]?;");
    private static final Pattern RUST_PUB_CONST_INT_PATTERN = Pattern.compile("pub(?:\\(crate\\))?\\s+const\\s+(\\w+)\\s*:\\s*(?:i32|u32|u64|usize|i64)\\s*=\\s*(-?0x[0-9a-fA-F_]+|-?\\d[0-9_]*)");

    @Test
    public void testAllJniSizeExportsMatchJavaConstants() {
        Assert.assertEquals("NativeRowBatch.DESC_SIZE", NativeRowBatch.DESC_SIZE, NativeRowBatch.descSize());
        Assert.assertEquals("NativePipelines.STEP_SIZE", NativePipelines.STEP_SIZE, NativePipelines.stepSize());
        Assert.assertEquals("NativeTablePages.DESC_SIZE", NativeTablePages.DESC_SIZE, NativeTablePages.descSize());
        Assert.assertEquals("NativeOrderBy.DESC_SIZE", NativeOrderBy.DESC_SIZE, NativeOrderBy.descSize());
        Assert.assertEquals("NativeSort.KEY_SIZE", NativeSort.KEY_SIZE, NativeSort.keySize());
        Assert.assertEquals("NativeSort.STRETCH_SIZE", NativeSort.STRETCH_SIZE, NativeSort.stretchSize());
        Assert.assertEquals("NativeExpressions.CELL_ERROR_SIZE", NativeExpressions.CELL_ERROR_SIZE, NativeExpressions.cellErrorSize());
        Assert.assertEquals("NativeExpressions.COLUMN_DESC_SIZE", NativeExpressions.COLUMN_DESC_SIZE, NativeExpressions.columnDescSize());
        Assert.assertEquals("NativeExpressions.LOOKUP_DESC_SIZE", NativeExpressions.LOOKUP_DESC_SIZE, NativeExpressions.lookupDescSize());
        Assert.assertEquals("NativeExpressions.OUTPUT_DESC_SIZE", NativeExpressions.OUTPUT_DESC_SIZE, NativeExpressions.outputDescSize());
        Assert.assertEquals("NativeExpressions.SLOT_DESC_SIZE", NativeExpressions.SLOT_DESC_SIZE, NativeExpressions.slotDescSize());
        Assert.assertEquals("NativeExpressions.SYMBOLS_DESC_SIZE", NativeExpressions.SYMBOLS_DESC_SIZE, NativeExpressions.symbolsDescSize());
        Assert.assertEquals("NativeExpressions.VALUES_DESC_SIZE", NativeExpressions.VALUES_DESC_SIZE, NativeExpressions.valuesDescSize());
        Assert.assertEquals("NativeColumns.columnsSize(5)", 5L * NativeColumns.COLUMN_SIZE, NativeColumns.columnsSize(5));
        Assert.assertEquals("NativeColumns.keysSize(5)", 5L * NativeColumns.KEY_SIZE, NativeColumns.keysSize(5));
    }

    @Test
    public void testAllRustAssertLayoutsMatchJavaConstants() throws IOException {
        final Path coreDir = locateCoreDir();
        final Map<String, RustLayout> rust = parseAllRustLayouts(coreDir.resolve("rust/qdbr/src/kernel"));
        Assert.assertTrue("expected >= 55 Rust assert_layout! structs, found " + rust.size(), rust.size() >= 55);

        // NativeColumns (kernel/held.rs)
        verify(rust, "held.rs:TypedColumn", NativeColumns.COLUMN_SIZE,
                f("column", NativeColumns.COLUMN_INDEX_OFFSET),
                f("ty", NativeColumns.COLUMN_TYPE_OFFSET));
        verify(rust, "held.rs:KeyDesc", NativeColumns.KEY_SIZE,
                f("ty", NativeColumns.KEY_TYPE_OFFSET),
                f("build", NativeColumns.KEY_BUILD_OFFSET),
                f("probe", NativeColumns.KEY_PROBE_OFFSET),
                f("is_null_equal", NativeColumns.KEY_IS_NULL_EQUAL_OFFSET));
        Assert.assertEquals("NativeColumns.KEY_RIGHT_OFFSET", NativeColumns.KEY_BUILD_OFFSET, NativeColumns.KEY_RIGHT_OFFSET);
        Assert.assertEquals("NativeColumns.KEY_LEFT_OFFSET", NativeColumns.KEY_PROBE_OFFSET, NativeColumns.KEY_LEFT_OFFSET);

        // NativeTablePages (kernel/held.rs)
        verify(rust, "held.rs:TablePagesDesc", NativeTablePages.DESC_SIZE,
                f("data", NativeTablePages.DATA_OFFSET),
                f("data_sizes", NativeTablePages.DATA_SIZES_OFFSET),
                f("aux", NativeTablePages.AUX_OFFSET),
                f("aux_sizes", NativeTablePages.AUX_SIZES_OFFSET),
                f("frames", NativeTablePages.FRAME_COUNT_OFFSET),
                f("stride", NativeTablePages.STRIDE_OFFSET),
                f("columns", NativeTablePages.COLUMNS_OFFSET),
                f("column_count", NativeTablePages.COLUMN_COUNT_OFFSET));

        // NativeEncode (kernel/encode/ffi.rs)
        verify(rust, "encode/ffi.rs:EncodeColSpec", NativeEncode.COL_SPEC_SIZE,
                f("col_index", NativeEncode.COL_SPEC_COL_INDEX_OFFSET),
                f("flags", NativeEncode.COL_SPEC_FLAGS_OFFSET));
        verify(rust, "encode/ffi.rs:EncodeResultDesc", NativeEncode.RESULT_DESC_SIZE,
                f("rows_written", NativeEncode.RESULT_ROWS_WRITTEN_OFFSET),
                f("status", NativeEncode.RESULT_STATUS_OFFSET),
                f("bytes_written", NativeEncode.RESULT_BYTES_WRITTEN_OFFSET));

        // NativeExpressions (kernel/expr/*.rs)
        verify(rust, "expr/errors.rs:CellError", NativeExpressions.CELL_ERROR_SIZE,
                f("row", NativeExpressions.CELL_ERROR_ROW_OFFSET),
                f("root", NativeExpressions.CELL_ERROR_ROOT_OFFSET),
                f("kind", NativeExpressions.CELL_ERROR_KIND_OFFSET),
                f("position", NativeExpressions.CELL_ERROR_POSITION_OFFSET),
                f("data_size", NativeExpressions.CELL_ERROR_DATA_SIZE_OFFSET),
                f("data", NativeExpressions.CELL_ERROR_DATA_OFFSET),
                f("a", NativeExpressions.CELL_ERROR_A_OFFSET),
                f("b", NativeExpressions.CELL_ERROR_B_OFFSET),
                f("c", NativeExpressions.CELL_ERROR_C_OFFSET),
                f("d", NativeExpressions.CELL_ERROR_D_OFFSET),
                f("e", NativeExpressions.CELL_ERROR_E_OFFSET));
        verify(rust, "expr/errors.rs:CellErrorsDesc", 16,
                f("records", NativeExpressions.CELL_ERRORS_DESC_RECORDS_OFFSET),
                f("count", NativeExpressions.CELL_ERRORS_DESC_COUNT_OFFSET));
        verify(rust, "expr/input.rs:ColumnDesc", NativeExpressions.COLUMN_DESC_SIZE,
                f("layout", NativeExpressions.COLUMN_DESC_LAYOUT_OFFSET),
                f("ty", NativeExpressions.COLUMN_DESC_TYPE_OFFSET),
                f("data", NativeExpressions.COLUMN_DESC_DATA_OFFSET),
                f("data_size", NativeExpressions.COLUMN_DESC_DATA_SIZE_OFFSET),
                f("aux", NativeExpressions.COLUMN_DESC_AUX_OFFSET),
                f("aux_size", NativeExpressions.COLUMN_DESC_AUX_SIZE_OFFSET),
                f("index", NativeExpressions.COLUMN_DESC_INDEX_OFFSET),
                f("identity_start", NativeExpressions.COLUMN_DESC_IDENTITY_START_OFFSET),
                f("identity_step", NativeExpressions.COLUMN_DESC_IDENTITY_STEP_OFFSET),
                f("errors", NativeExpressions.COLUMN_DESC_ERRORS_OFFSET),
                f("error_count", NativeExpressions.COLUMN_DESC_ERROR_COUNT_OFFSET),
                f("symbols", NativeExpressions.COLUMN_DESC_SYMBOLS_OFFSET),
                f("slice_pages", NativeExpressions.COLUMN_DESC_SLICE_PAGES_OFFSET),
                f("slice_pages_count", NativeExpressions.COLUMN_DESC_SLICE_PAGES_COUNT_OFFSET));
        verify(rust, "expr/output.rs:OutputDesc", NativeExpressions.OUTPUT_DESC_SIZE,
                f("layout", NativeExpressions.OUTPUT_DESC_LAYOUT_OFFSET),
                f("rows", NativeExpressions.OUTPUT_DESC_ROWS_OFFSET),
                f("data", NativeExpressions.OUTPUT_DESC_DATA_OFFSET),
                f("data_size", NativeExpressions.OUTPUT_DESC_DATA_SIZE_OFFSET),
                f("aux", NativeExpressions.OUTPUT_DESC_AUX_OFFSET),
                f("aux_size", NativeExpressions.OUTPUT_DESC_AUX_SIZE_OFFSET),
                f("symbols", NativeExpressions.OUTPUT_DESC_SYMBOLS_OFFSET),
                f("errors", NativeExpressions.OUTPUT_DESC_ERRORS_OFFSET),
                f("error_count", NativeExpressions.OUTPUT_DESC_ERROR_COUNT_OFFSET));
        verify(rust, "expr/output.rs:ValuesDesc", NativeExpressions.VALUES_DESC_SIZE,
                f("outputs", NativeExpressions.VALUES_DESC_OUTPUTS_OFFSET),
                f("written", NativeExpressions.VALUES_DESC_WRITTEN_OFFSET),
                f("capacity", NativeExpressions.VALUES_DESC_CAPACITY_OFFSET),
                f("errors", NativeExpressions.VALUES_DESC_ERRORS_OFFSET),
                f("error_count", NativeExpressions.VALUES_DESC_ERROR_COUNT_OFFSET),
                f("failure", NativeExpressions.VALUES_DESC_FAILURE_OFFSET));
        verify(rust, "expr/slots.rs:SlotChunkDesc", NativeExpressions.SLOT_CHUNK_DESC_SIZE,
                f("values", 0),
                f("count", NativeExpressions.SLOT_CHUNK_DESC_COUNT_OFFSET));
        verify(rust, "expr/slots.rs:SlotDesc", NativeExpressions.SLOT_DESC_SIZE,
                f("values", 0),
                f("count", NativeExpressions.SLOT_DESC_COUNT_OFFSET),
                f("chunks", NativeExpressions.SLOT_DESC_CHUNKS_OFFSET),
                f("chunk_count", NativeExpressions.SLOT_DESC_CHUNK_COUNT_OFFSET));
        verify(rust, "expr/symbols.rs:SymbolsDesc", NativeExpressions.SYMBOLS_DESC_SIZE,
                f("offsets", NativeExpressions.SYMBOLS_DESC_OFFSETS_OFFSET),
                f("values", NativeExpressions.SYMBOLS_DESC_VALUES_OFFSET),
                f("values_size", NativeExpressions.SYMBOLS_DESC_VALUES_SIZE_OFFSET),
                f("id", NativeExpressions.SYMBOLS_DESC_ID_OFFSET),
                f("generation", NativeExpressions.SYMBOLS_DESC_GENERATION_OFFSET),
                f("count", NativeExpressions.SYMBOLS_DESC_COUNT_OFFSET),
                f("flags", NativeExpressions.SYMBOLS_DESC_FLAGS_OFFSET),
                f("lookups", NativeExpressions.SYMBOLS_DESC_LOOKUPS_OFFSET),
                f("lookup_count", NativeExpressions.SYMBOLS_DESC_LOOKUP_COUNT_OFFSET),
                f("symbol_map", NativeExpressions.SYMBOLS_DESC_SYMBOL_MAP_OFFSET));
        verify(rust, "expr/symbols.rs:LookupDesc", NativeExpressions.LOOKUP_DESC_SIZE,
                f("id", NativeExpressions.LOOKUP_DESC_ID_OFFSET),
                f("keys", NativeExpressions.LOOKUP_DESC_KEYS_OFFSET),
                f("count", NativeExpressions.LOOKUP_DESC_COUNT_OFFSET));

        // NativeFills (kernel/fill/ffi.rs)
        verify(rust, "fill/ffi.rs:FillDesc", NativeFills.COLUMN_SIZE,
                f("ty", NativeFills.COLUMN_TYPE_OFFSET),
                f("fill", NativeFills.COLUMN_FILL_OFFSET),
                f("source", NativeFills.COLUMN_SOURCE_OFFSET));
        verify(rust, "fill/ffi.rs:InputDesc", NativeFills.INPUT_SIZE,
                f("columns", NativeFills.INPUT_COLUMNS_OFFSET),
                f("column_count", NativeFills.INPUT_COLUMN_COUNT_OFFSET),
                f("rows", NativeFills.INPUT_ROWS_OFFSET),
                f("first_token", NativeFills.INPUT_FIRST_TOKEN_OFFSET));

        // NativeGroups (kernel/group/ffi.rs)
        verify(rust, "group/ffi.rs:CallDesc", NativeGroups.CALL_SIZE,
                f("function", NativeGroups.CALL_FUNCTION_OFFSET),
                f("result", NativeGroups.CALL_RESULT_OFFSET),
                f("args", NativeGroups.CALL_ARGS_OFFSET),
                f("arg_count", NativeGroups.CALL_ARG_COUNT_OFFSET),
                f("params", NativeGroups.CALL_PARAMS_OFFSET),
                f("param_count", NativeGroups.CALL_PARAM_COUNT_OFFSET),
                f("condition", NativeGroups.CALL_CONDITION_OFFSET),
                f("position", NativeGroups.CALL_POSITION_OFFSET));
        verify(rust, "group/ffi.rs:SpecDesc", NativeGroups.SPEC_SIZE,
                f("keys", NativeGroups.SPEC_KEYS_OFFSET),
                f("key_count", NativeGroups.SPEC_KEY_COUNT_OFFSET),
                f("ordered_count", NativeGroups.SPEC_ORDERED_COUNT_OFFSET),
                f("calls", NativeGroups.SPEC_CALLS_OFFSET),
                f("call_count", NativeGroups.SPEC_CALL_COUNT_OFFSET),
                f("is_backward", NativeGroups.SPEC_IS_BACKWARD_OFFSET));
        verify(rust, "group/ffi.rs:InputDesc", NativeGroups.INPUT_SIZE,
                f("columns", NativeGroups.INPUT_COLUMNS_OFFSET),
                f("column_count", NativeGroups.INPUT_COLUMN_COUNT_OFFSET),
                f("rows", NativeGroups.INPUT_ROWS_OFFSET),
                f("tokens", NativeGroups.INPUT_ROWS_OFFSET + Long.BYTES),
                f("first_token", NativeGroups.INPUT_FIRST_TOKEN_OFFSET),
                f("lasting", NativeGroups.INPUT_LASTING_OFFSET));

        // NativeJoins (kernel/join/ffi.rs)
        verify(rust, "join/ffi.rs:PairColumnDesc", NativeJoins.PAIR_COLUMN_SIZE,
                f("is_build", NativeJoins.PAIR_COLUMN_IS_BUILD_OFFSET),
                f("column", NativeJoins.PAIR_COLUMN_INDEX_OFFSET));
        verify(rust, "join/ffi.rs:SpecDesc", NativeJoins.SPEC_SIZE,
                f("kind", NativeJoins.SPEC_KIND_OFFSET),
                f("extension", NativeJoins.SPEC_EXTENSION_OFFSET),
                f("is_marked", NativeJoins.SPEC_IS_MARKED_OFFSET),
                f("is_counting", NativeJoins.SPEC_IS_COUNTING_OFFSET),
                f("keys", NativeJoins.SPEC_KEYS_OFFSET),
                f("key_count", NativeJoins.SPEC_KEY_COUNT_OFFSET),
                f("stored", NativeJoins.SPEC_STORED_OFFSET),
                f("stored_count", NativeJoins.SPEC_STORED_COUNT_OFFSET),
                f("output", NativeJoins.SPEC_OUTPUT_OFFSET),
                f("output_count", NativeJoins.SPEC_OUTPUT_COUNT_OFFSET),
                f("residual", NativeJoins.SPEC_RESIDUAL_OFFSET),
                f("residual_count", NativeJoins.SPEC_RESIDUAL_COUNT_OFFSET),
                f("paired", NativeJoins.SPEC_PAIRED_OFFSET),
                f("extremes", NativeJoins.SPEC_EXTREMES_OFFSET),
                f("is_ordered", NativeJoins.SPEC_IS_ORDERED_OFFSET),
                f("deferred", NativeJoins.SPEC_DEFERRED_OFFSET),
                f("deferred_count", NativeJoins.SPEC_DEFERRED_COUNT_OFFSET),
                f("numbers_near_keys", NativeJoins.SPEC_NUMBERS_NEAR_KEYS_OFFSET));

        // NativeKeyRows (kernel/key_rows/ffi.rs)
        verify(rust, "key_rows/ffi.rs:SpanDesc", NativeKeyRows.SPAN_BITS_SIZE_OFFSET + Long.BYTES,
                f("index", 0),
                f("first", NativeKeyRows.SPAN_FIRST_OFFSET),
                f("start", NativeKeyRows.SPAN_START_ROW_OFFSET),
                f("end", NativeKeyRows.SPAN_END_ROW_OFFSET),
                f("is_backward", NativeKeyRows.SPAN_IS_BACKWARD_OFFSET),
                f("keys", NativeKeyRows.SPAN_KEYS_OFFSET),
                f("key_count", NativeKeyRows.SPAN_KEY_COUNT_OFFSET),
                f("symbols", NativeKeyRows.SPAN_SYMBOLS_OFFSET),
                f("bits", NativeKeyRows.SPAN_BITS_OFFSET),
                f("bits_size", NativeKeyRows.SPAN_BITS_SIZE_OFFSET));

        // NativeLatestOn (kernel/latest/ffi.rs)
        verify(rust, "latest/ffi.rs:SpecDesc", NativeLatestOn.SPEC_SIZE,
                f("keys", NativeLatestOn.SPEC_KEYS_OFFSET),
                f("key_count", NativeLatestOn.SPEC_KEY_COUNT_OFFSET),
                f("kept", NativeLatestOn.SPEC_KEPT_OFFSET),
                f("kept_count", NativeLatestOn.SPEC_KEPT_COUNT_OFFSET),
                f("time", NativeLatestOn.SPEC_TIME_OFFSET),
                f("newness", NativeLatestOn.SPEC_NEWNESS_OFFSET),
                f("order", NativeLatestOn.SPEC_ORDER_OFFSET),
                f("is_rank_id", NativeLatestOn.SPEC_IS_ID_ORDER_OFFSET),
                f("has_ids", NativeLatestOn.SPEC_HAS_IDS_OFFSET),
                f("flip", NativeLatestOn.SPEC_FLIP_OFFSET));
        verify(rust, "latest/ffi.rs:KeysDesc", NativeLatestOn.KEYS_SIZE,
                f("symbols", NativeLatestOn.KEYS_SYMBOLS_OFFSET),
                f("column_count", NativeLatestOn.KEYS_COLUMN_COUNT_OFFSET),
                f("count", NativeLatestOn.KEYS_COUNT_OFFSET),
                f("listed", NativeLatestOn.KEYS_LISTED_OFFSET),
                f("listed_count", NativeLatestOn.KEYS_LISTED_COUNT_OFFSET),
                f("is_excluded", NativeLatestOn.KEYS_IS_EXCLUDED_OFFSET));
        verify(rust, "latest/ffi.rs:InputDesc", NativeLatestOn.INPUT_SIZE,
                f("columns", NativeLatestOn.INPUT_COLUMNS_OFFSET),
                f("column_count", NativeLatestOn.INPUT_COLUMN_COUNT_OFFSET),
                f("rows", NativeLatestOn.INPUT_ROWS_OFFSET),
                f("first_token", NativeLatestOn.INPUT_FIRST_TOKEN_OFFSET),
                f("ids", NativeLatestOn.INPUT_IDS_OFFSET));
        verify(rust, "latest/ffi.rs:IndexDesc", NativeLatestOn.INDEX_SIZE,
                f("index", 0),
                f("first_row", 48),
                f("end_row", NativeLatestOn.INDEX_END_ROW_OFFSET),
                f("keys", NativeLatestOn.INDEX_KEYS_OFFSET),
                f("found", NativeLatestOn.INDEX_FOUND_OFFSET),
                f("key_count", NativeLatestOn.INDEX_KEY_COUNT_OFFSET),
                f("frame", NativeLatestOn.INDEX_FRAME_OFFSET),
                f("rows", NativeLatestOn.INDEX_ROWS_OFFSET),
                f("read_keys", NativeLatestOn.INDEX_READ_KEYS_OFFSET),
                f("read_rows", NativeLatestOn.INDEX_READ_ROWS_OFFSET),
                f("new_keys", NativeLatestOn.INDEX_NEW_KEYS_OFFSET));

        // NativeOrderBy (kernel/order_by/ffi.rs)
        verify(rust, "order_by/ffi.rs:OrderByDesc", NativeOrderBy.DESC_SIZE,
                f("keys", NativeOrderBy.DESC_KEYS_OFFSET),
                f("dictionaries", NativeOrderBy.DESC_DICTIONARIES_OFFSET),
                f("key_count", NativeOrderBy.DESC_KEY_COUNT_OFFSET),
                f("columns", NativeOrderBy.DESC_COLUMNS_OFFSET),
                f("column_count", NativeOrderBy.DESC_COLUMN_COUNT_OFFSET),
                f("flags", NativeOrderBy.DESC_FLAGS_OFFSET),
                f("locator_offset", NativeOrderBy.DESC_LOCATOR_OFFSET_OFFSET),
                f("limit", NativeOrderBy.DESC_LIMIT_OFFSET),
                f("skip_first", NativeOrderBy.DESC_SKIP_FIRST_OFFSET),
                f("skip_last", NativeOrderBy.DESC_SKIP_LAST_OFFSET),
                f("drivers", NativeOrderBy.DESC_DRIVERS_OFFSET),
                f("expected_rows", NativeOrderBy.DESC_EXPECTED_ROWS_OFFSET),
                f("tie_mask", NativeOrderBy.DESC_TIE_MASK_OFFSET),
                f("sorted_orders", NativeOrderBy.DESC_SORTED_ORDERS_OFFSET));
        verify(rust, "order_by/ffi.rs:SortedOrderDesc", NativeOrderBy.SORTED_ORDER_SIZE,
                f("keys", NativeOrderBy.SORTED_ORDER_KEYS_OFFSET),
                f("count", NativeOrderBy.SORTED_ORDER_COUNT_OFFSET));

        // NativeRuntimeFilters (kernel/runtime_filter/ffi.rs)
        verify(rust, "runtime_filter/ffi.rs:RfKeyDesc", NativeRuntimeFilters.KEY_DESC_SIZE,
                f("ty", NativeRuntimeFilters.KEY_DESC_TYPE_OFFSET),
                f("is_null_equal", NativeRuntimeFilters.KEY_DESC_IS_NULL_EQUAL_OFFSET));
        verify(rust, "runtime_filter/ffi.rs:RfStatsDesc", 56,
                f("state", NativeRuntimeFilters.STATS_STATE_OFFSET),
                f("has_null", NativeRuntimeFilters.STATS_HAS_NULL_OFFSET),
                f("has_minmax", NativeRuntimeFilters.STATS_HAS_MINMAX_OFFSET),
                f("exact_value_count", NativeRuntimeFilters.STATS_EXACT_VALUE_COUNT_OFFSET),
                f("build_rows", NativeRuntimeFilters.STATS_BUILD_ROWS_OFFSET),
                f("distinct_keys", NativeRuntimeFilters.STATS_DISTINCT_KEYS_OFFSET),
                f("bloom_bytes", NativeRuntimeFilters.STATS_BLOOM_BYTES_OFFSET),
                f("bitset_bytes", NativeRuntimeFilters.STATS_BITSET_BYTES_OFFSET),
                f("has_non_null", NativeRuntimeFilters.STATS_HAS_NON_NULL_OFFSET),
                f("bypass_reason", NativeRuntimeFilters.STATS_BYPASS_REASON_OFFSET));
        verify(rust, "runtime_filter/ffi.rs:RfMinMaxDesc", 216,
                f("kind", NativeRuntimeFilters.MINMAX_KIND_OFFSET),
                f("has_null", 4),
                f("flags", NativeRuntimeFilters.MINMAX_FLAGS_OFFSET),
                f("min_len", NativeRuntimeFilters.MINMAX_MIN_LEN_OFFSET),
                f("max_len", NativeRuntimeFilters.MINMAX_MAX_LEN_OFFSET),
                f("_pad", 20),
                f("min_words", NativeRuntimeFilters.MINMAX_MIN_WORDS_OFFSET),
                f("max_words", NativeRuntimeFilters.MINMAX_MAX_WORDS_OFFSET),
                f("min_prefix", NativeRuntimeFilters.MINMAX_MIN_PREFIX_OFFSET),
                f("max_prefix", NativeRuntimeFilters.MINMAX_MAX_PREFIX_OFFSET));
        verify(rust, "runtime_filter/ffi.rs:RfExactValuesDesc", 40,
                f("count", 0),
                f("value_width", NativeRuntimeFilters.EXACT_VALUE_WIDTH_OFFSET),
                f("data", NativeRuntimeFilters.EXACT_DATA_OFFSET),
                f("data_len", 16),
                f("offsets", NativeRuntimeFilters.EXACT_OFFSETS_OFFSET),
                f("offsets_len", 32));

        // NativeSampleBy (kernel/sample_by/ffi.rs)
        verify(rust, "sample_by/ffi.rs:GridDesc", NativeSampleBy.GRID_SIZE,
                f("zone", NativeSampleBy.GRID_ZONE_OFFSET),
                f("zone_size", NativeSampleBy.GRID_ZONE_SIZE_OFFSET),
                f("ahead", NativeSampleBy.GRID_AHEAD_OFFSET),
                f("origin", NativeSampleBy.GRID_ORIGIN_OFFSET),
                f("first", NativeSampleBy.GRID_FIRST_OFFSET),
                f("end", NativeSampleBy.GRID_END_OFFSET),
                f("stride", NativeSampleBy.GRID_STRIDE_OFFSET),
                f("unit", NativeSampleBy.GRID_UNIT_OFFSET),
                f("is_nano", NativeSampleBy.GRID_IS_NANO_OFFSET));

        // NativeSort (kernel/sort/keys.rs, streams.rs)
        verify(rust, "sort/keys.rs:KeyDesc", NativeSort.KEY_SIZE,
                f("column", NativeSort.KEY_COLUMN_OFFSET),
                f("ty", NativeSort.KEY_TYPE_OFFSET),
                f("flags", NativeSort.KEY_FLAGS_OFFSET),
                f("symbol_count", NativeSort.KEY_SYMBOL_COUNT_OFFSET));
        verify(rust, "sort/streams.rs:Stretch", NativeSort.STRETCH_SIZE,
                f("stream", NativeSort.STRETCH_STREAM_OFFSET),
                f("from", NativeSort.STRETCH_LO_OFFSET),
                f("to", NativeSort.STRETCH_HI_OFFSET));

        // NativeSweepJoins (kernel/time/ffi/sweeps.rs)
        verify(rust, "time/ffi/sweeps.rs:SweepDesc", NativeSweepJoins.SWEEP_SIZE,
                f("keys", NativeSweepJoins.SWEEP_KEYS_OFFSET),
                f("key_count", NativeSweepJoins.SWEEP_KEY_COUNT_OFFSET),
                f("left", NativeSweepJoins.SWEEP_LEFT_OFFSET),
                f("left_count", NativeSweepJoins.SWEEP_LEFT_COUNT_OFFSET),
                f("right", NativeSweepJoins.SWEEP_RIGHT_OFFSET),
                f("right_count", NativeSweepJoins.SWEEP_RIGHT_COUNT_OFFSET),
                f("left_time", NativeSweepJoins.SWEEP_LEFT_TIME_OFFSET),
                f("right_time", NativeSweepJoins.SWEEP_RIGHT_TIME_OFFSET));
        verify(rust, "time/ffi/sweeps.rs:StoreDesc", NativeSweepJoins.STORE_SIZE,
                f("columns", NativeSweepJoins.STORE_COLUMNS_OFFSET),
                f("column_count", NativeSweepJoins.STORE_COLUMN_COUNT_OFFSET),
                f("time", NativeSweepJoins.STORE_TIME_OFFSET),
                f("batch_columns", NativeSweepJoins.STORE_BATCH_COLUMNS_OFFSET));
        verify(rust, "time/ffi/sweeps.rs:RangesDesc", NativeSweepJoins.RANGES_SIZE,
                f("table", NativeSweepJoins.RANGES_TABLE_OFFSET),
                f("left_store", NativeSweepJoins.RANGES_LEFT_STORE_OFFSET),
                f("right_store", NativeSweepJoins.RANGES_RIGHT_STORE_OFFSET),
                f("left_kind", NativeSweepJoins.RANGES_LEFT_KIND_OFFSET),
                f("right_kind", NativeSweepJoins.RANGES_RIGHT_KIND_OFFSET),
                f("left_time", NativeSweepJoins.RANGES_LEFT_TIME_OFFSET),
                f("right_time", NativeSweepJoins.RANGES_RIGHT_TIME_OFFSET),
                f("count", NativeSweepJoins.RANGES_COUNT_OFFSET),
                f("width", NativeSweepJoins.RANGES_WIDTH_OFFSET),
                f("is_ordered", NativeSweepJoins.RANGES_IS_ORDERED_OFFSET));

        // NativeTimeJoins (kernel/time/ffi/joins.rs, mod.rs, frames.rs, symbol_map.rs)
        verify(rust, "time/ffi/joins.rs:HorizonAggStageDesc", NativeTimeJoins.HORIZON_AGG_STAGE_SIZE,
                f("kind", NativeTimeJoins.HORIZON_AGG_STAGE_KIND_OFFSET),
                f("state_slot", NativeTimeJoins.HORIZON_AGG_STAGE_STATE_SLOT_OFFSET),
                f("columns", NativeTimeJoins.HORIZON_AGG_STAGE_COLUMNS_OFFSET),
                f("column_count", NativeTimeJoins.HORIZON_AGG_STAGE_COLUMN_COUNT_OFFSET));
        verify(rust, "time/ffi/joins.rs:TableDesc", NativeTimeJoins.TABLE_SIZE,
                f("keys", NativeTimeJoins.TABLE_KEYS_OFFSET),
                f("key_count", NativeTimeJoins.TABLE_KEY_COUNT_OFFSET),
                f("output", NativeTimeJoins.TABLE_OUTPUT_OFFSET),
                f("output_count", NativeTimeJoins.TABLE_OUTPUT_COUNT_OFFSET),
                f("time", NativeTimeJoins.TABLE_TIME_OFFSET),
                f("check", NativeTimeJoins.TABLE_CHECK_OFFSET),
                f("is_filtered", NativeTimeJoins.TABLE_IS_FILTERED_OFFSET));
        verify(rust, "time/ffi/joins.rs:HorizonDesc", NativeTimeJoins.HORIZON_SIZE,
                f("offsets", NativeTimeJoins.HORIZON_OFFSETS_OFFSET),
                f("offset_count", NativeTimeJoins.HORIZON_OFFSET_COUNT_OFFSET),
                f("sides", NativeTimeJoins.HORIZON_SIDES_OFFSET),
                f("side_count", NativeTimeJoins.HORIZON_SIDE_COUNT_OFFSET),
                f("time", NativeTimeJoins.HORIZON_TIME_OFFSET));
        verify(rust, "time/ffi/joins.rs:SideDesc", NativeTimeJoins.SIDE_SIZE,
                f("address", NativeTimeJoins.SIDE_ADDRESS_OFFSET),
                f("is_table", NativeTimeJoins.SIDE_IS_TABLE_OFFSET),
                f("check", NativeTimeJoins.SIDE_CHECK_OFFSET));
        verify(rust, "time/ffi/mod.rs:RightDesc", NativeTimeJoins.RIGHT_SIZE,
                f("keys", NativeTimeJoins.RIGHT_KEYS_OFFSET),
                f("key_count", NativeTimeJoins.RIGHT_KEY_COUNT_OFFSET),
                f("output", NativeTimeJoins.RIGHT_OUTPUT_OFFSET),
                f("output_count", NativeTimeJoins.RIGHT_OUTPUT_COUNT_OFFSET),
                f("dense", NativeTimeJoins.RIGHT_DENSE_OFFSET),
                f("dense_count", NativeTimeJoins.RIGHT_DENSE_COUNT_OFFSET),
                f("time", NativeTimeJoins.RIGHT_TIME_OFFSET),
                f("columns", NativeTimeJoins.RIGHT_COLUMN_COUNT_OFFSET));
        verify(rust, "time/ffi/mod.rs:AsofDesc", NativeTimeJoins.ASOF_SIZE,
                f("time", NativeTimeJoins.ASOF_TIME_OFFSET),
                f("is_before", NativeTimeJoins.ASOF_IS_BEFORE_OFFSET),
                f("check", NativeTimeJoins.ASOF_CHECK_OFFSET),
                f("tolerance", NativeTimeJoins.ASOF_TOLERANCE_OFFSET),
                f("before", NativeTimeJoins.ASOF_BEFORE_OFFSET),
                f("pair_left", NativeTimeJoins.ASOF_PAIR_LEFT_OFFSET),
                f("pair_left_count", NativeTimeJoins.ASOF_PAIR_LEFT_COUNT_OFFSET),
                f("pair_right", NativeTimeJoins.ASOF_PAIR_RIGHT_OFFSET),
                f("pair_right_count", NativeTimeJoins.ASOF_PAIR_RIGHT_COUNT_OFFSET));
        verify(rust, "time/ffi/mod.rs:OpenFrameDesc", NativeTimeJoins.OPEN_FRAME_SIZE,
                f("columns", NativeTimeJoins.OPEN_FRAME_COLUMNS_OFFSET),
                f("lasting", NativeTimeJoins.OPEN_FRAME_LASTING_OFFSET),
                f("passing", NativeTimeJoins.OPEN_FRAME_PASSING_OFFSET),
                f("rows", NativeTimeJoins.OPEN_FRAME_ROWS_OFFSET),
                f("column_count", NativeTimeJoins.OPEN_FRAME_COLUMN_COUNT_OFFSET),
                f("is_decided", NativeTimeJoins.OPEN_FRAME_IS_DECIDED_OFFSET));
        verify(rust, "time/table/frames.rs:FrameDesc", NativeTimeJoins.FRAME_SIZE,
                f("first_time", NativeTimeJoins.FRAME_TIME_OFFSET),
                f("last_time", NativeTimeJoins.FRAME_LAST_TIME_OFFSET),
                f("rows", NativeTimeJoins.FRAME_ROWS_OFFSET),
                f("is_exact", NativeTimeJoins.FRAME_IS_EXACT_OFFSET));
        verify(rust, "symbol_map.rs:SymbolMapDesc", NativeTimeJoins.SYMBOL_MAP_SIZE,
                f("symbols", NativeTimeJoins.SYMBOL_MAP_DICTIONARY_OFFSET),
                f("index", NativeTimeJoins.SYMBOL_MAP_ENTRIES_OFFSET),
                f("last_hash", NativeTimeJoins.SYMBOL_MAP_MAX_HASH_OFFSET));

        // NativeWindow (kernel/window/ffi.rs)
        verify(rust, "window/ffi.rs:OrderDesc", NativeWindow.ORDER_SIZE,
                f("keys", NativeWindow.ORDER_KEYS_OFFSET),
                f("key_count", NativeWindow.ORDER_KEY_COUNT_OFFSET),
                f("delivered_keys", NativeWindow.ORDER_DELIVERED_KEYS_OFFSET),
                f("has_exact_peers", NativeWindow.ORDER_HAS_EXACT_PEERS_OFFSET));
        verify(rust, "window/ffi.rs:CallDesc", NativeWindow.CALL_SIZE,
                f("family", NativeWindow.CALL_FAMILY_OFFSET),
                f("result", NativeWindow.CALL_RESULT_OFFSET),
                f("args", NativeWindow.CALL_ARGS_OFFSET),
                f("arg_count", NativeWindow.CALL_ARG_COUNT_OFFSET),
                f("params", NativeWindow.CALL_PARAMS_OFFSET),
                f("param_count", NativeWindow.CALL_PARAM_COUNT_OFFSET),
                f("lo", NativeWindow.CALL_LO_OFFSET),
                f("hi", NativeWindow.CALL_HI_OFFSET),
                f("frame_mode", NativeWindow.CALL_FRAME_MODE_OFFSET),
                f("lo_kind", NativeWindow.CALL_LO_KIND_OFFSET),
                f("hi_kind", NativeWindow.CALL_HI_KIND_OFFSET),
                f("exclusion", NativeWindow.CALL_EXCLUSION_OFFSET),
                f("is_ignoring_nulls", NativeWindow.CALL_IS_IGNORING_NULLS_OFFSET),
                f("order", NativeWindow.CALL_ORDER_OFFSET),
                f("position", NativeWindow.CALL_POSITION_OFFSET));
        verify(rust, "window/ffi.rs:KeptDesc", NativeWindow.KEPT_SIZE,
                f("column", NativeWindow.KEPT_COLUMN_OFFSET),
                f("ty", NativeWindow.KEPT_TYPE_OFFSET),
                f("is_output", NativeWindow.KEPT_IS_OUTPUT_OFFSET));
        verify(rust, "window/ffi.rs:SpecDesc", NativeWindow.SPEC_SIZE,
                f("keys", NativeWindow.SPEC_KEYS_OFFSET),
                f("key_count", NativeWindow.SPEC_KEY_COUNT_OFFSET),
                f("kept", NativeWindow.SPEC_KEPT_OFFSET),
                f("kept_count", NativeWindow.SPEC_KEPT_COUNT_OFFSET),
                f("orders", NativeWindow.SPEC_ORDERS_OFFSET),
                f("order_count", NativeWindow.SPEC_ORDER_COUNT_OFFSET),
                f("calls", NativeWindow.SPEC_CALLS_OFFSET),
                f("call_count", NativeWindow.SPEC_CALL_COUNT_OFFSET),
                f("time", NativeWindow.SPEC_TIME_OFFSET));
        verify(rust, "window/ffi.rs:InputDesc", NativeWindow.INPUT_SIZE,
                f("columns", NativeWindow.INPUT_COLUMNS_OFFSET),
                f("column_count", NativeWindow.INPUT_COLUMN_COUNT_OFFSET),
                f("rows", NativeWindow.INPUT_ROWS_OFFSET),
                f("first_token", NativeWindow.INPUT_FIRST_TOKEN_OFFSET),
                f("lasting", NativeWindow.INPUT_LASTING_OFFSET),
                f("owners", NativeWindow.INPUT_OWNERS_OFFSET));

        // NativeWindowJoins (kernel/time/ffi/windows.rs & mod.rs)
        verify(rust, "time/ffi/mod.rs:ReachDesc", 16,
                f("length", NativeWindowJoins.REACH_LENGTH_OFFSET),
                f("column", NativeWindowJoins.REACH_COLUMN_OFFSET),
                f("per", NativeWindowJoins.REACH_PER_OFFSET));
        verify(rust, "time/ffi/windows.rs:CallDesc", NativeWindowJoins.CALL_SIZE,
                f("function", NativeWindowJoins.CALL_FUNCTION_OFFSET),
                f("result", NativeWindowJoins.CALL_RESULT_OFFSET),
                f("args", NativeWindowJoins.CALL_ARGS_OFFSET),
                f("params", NativeWindowJoins.CALL_PARAMS_OFFSET),
                f("arg_count", NativeWindowJoins.CALL_ARG_COUNT_OFFSET),
                f("param_count", NativeWindowJoins.CALL_PARAM_COUNT_OFFSET),
                f("position", NativeWindowJoins.CALL_POSITION_OFFSET),
                f("condition", NativeWindowJoins.CALL_CONDITION_OFFSET));
        verify(rust, "time/ffi/windows.rs:SliceDesc", NativeWindowJoins.SLICES_SIZE,
                f("keys", NativeWindowJoins.SLICES_KEYS_OFFSET),
                f("key_count", NativeWindowJoins.SLICES_KEY_COUNT_OFFSET),
                f("columns", NativeWindowJoins.SLICES_COLUMNS_OFFSET),
                f("column_count", NativeWindowJoins.SLICES_COLUMN_COUNT_OFFSET),
                f("time", NativeWindowJoins.SLICES_TIME_OFFSET),
                f("frame_time", NativeWindowJoins.SLICES_FRAME_TIME_OFFSET));
        verify(rust, "time/ffi/windows.rs:WindowDesc", NativeWindowJoins.WINDOW_SIZE,
                f("right", NativeWindowJoins.WINDOW_RIGHT_OFFSET),
                f("slices", NativeWindowJoins.WINDOW_SLICES_OFFSET),
                f("calls", NativeWindowJoins.WINDOW_CALLS_OFFSET),
                f("call_count", NativeWindowJoins.WINDOW_CALL_COUNT_OFFSET),
                f("pair_left", NativeWindowJoins.WINDOW_PAIR_LEFT_OFFSET),
                f("pair_left_count", NativeWindowJoins.WINDOW_PAIR_LEFT_COUNT_OFFSET),
                f("pair_args", NativeWindowJoins.WINDOW_PAIR_ARGS_OFFSET),
                f("pair_arg_count", NativeWindowJoins.WINDOW_PAIR_ARG_COUNT_OFFSET),
                f("before", NativeWindowJoins.WINDOW_BEFORE_OFFSET),
                f("after", NativeWindowJoins.WINDOW_AFTER_OFFSET),
                f("time", NativeWindowJoins.WINDOW_TIME_OFFSET),
                f("has_prevailing", NativeWindowJoins.WINDOW_HAS_PREVAILING_OFFSET),
                f("has_filter", NativeWindowJoins.WINDOW_HAS_FILTER_OFFSET),
                f("prevailing_time", NativeWindowJoins.WINDOW_PREVAILING_TIME_OFFSET),
                f("prevailing_values", NativeWindowJoins.WINDOW_PREVAILING_VALUES_OFFSET),
                f("prevailing_value_count", NativeWindowJoins.WINDOW_PREVAILING_VALUE_COUNT_OFFSET));

        // Private Java layout constants checked directly from source without reflection
        final Path kernelJava = coreDir.resolve("src/main/java/io/questdb/griffin/batch/kernel");
        final Map<String, Long> callsConsts = parseJavaIntConsts(kernelJava.resolve("NativeCalls.java"));
        verify(rust, "boundary.rs:FailureDesc", 56,
                f("message", callsConsts.get("FAILURE_MESSAGE_OFFSET")),
                f("message_size", callsConsts.get("FAILURE_MESSAGE_SIZE_OFFSET")),
                f("backtrace", callsConsts.get("FAILURE_BACKTRACE_OFFSET")),
                f("backtrace_size", callsConsts.get("FAILURE_BACKTRACE_SIZE_OFFSET")),
                f("is_out_of_memory", callsConsts.get("FAILURE_IS_OUT_OF_MEMORY_OFFSET")),
                f("position", callsConsts.get("FAILURE_POSITION_OFFSET")),
                f("is_query_error", callsConsts.get("FAILURE_IS_QUERY_ERROR_OFFSET")));

        final Path idxJava = coreDir.resolve("src/main/java/io/questdb/cairo/idx");
        final Map<String, Long> efConsts = parseJavaIntConsts(idxJava.resolve("NativeEliasFano.java"));
        verify(rust, "boundary.rs:FailureDesc", 56,
                f("message", efConsts.get("FAILURE_MESSAGE_OFFSET")),
                f("message_size", efConsts.get("FAILURE_MESSAGE_SIZE_OFFSET")),
                f("backtrace", efConsts.get("FAILURE_BACKTRACE_OFFSET")),
                f("backtrace_size", efConsts.get("FAILURE_BACKTRACE_SIZE_OFFSET")),
                f("is_out_of_memory", efConsts.get("FAILURE_IS_OUT_OF_MEMORY_OFFSET")),
                f("position", efConsts.get("FAILURE_POSITION_OFFSET")),
                f("is_query_error", efConsts.get("FAILURE_IS_QUERY_ERROR_OFFSET")));

        final Map<String, Long> batchConsts = parseJavaIntConsts(kernelJava.resolve("NativeRowBatch.java"));
        verify(rust, "row_store/batch.rs:RowBatchDesc", NativeRowBatch.DESC_SIZE,
                f("rows", batchConsts.get("ROWS_OFFSET")),
                f("columns", batchConsts.get("COLUMNS_OFFSET")),
                f("column_count", batchConsts.get("COLUMN_COUNT_OFFSET")),
                f("failure", batchConsts.get("FAILURE_OFFSET")),
                f("allocated", batchConsts.get("ALLOCATED_OFFSET")),
                f("written", batchConsts.get("WRITTEN_OFFSET")),
                f("held", batchConsts.get("HELD_OFFSET")));

        final Map<String, Long> fetchConsts = parseJavaIntConsts(kernelJava.resolve("NativeRowFetch.java"));
        verify(rust, "row_store/fetch.rs:RowFetchDesc", 48,
                f("frames", fetchConsts.get("FRAMES_OFFSET")),
                f("frame_count", fetchConsts.get("FRAME_COUNT_OFFSET")),
                f("ids", fetchConsts.get("IDS_OFFSET")),
                f("allocated", fetchConsts.get("ALLOCATED_OFFSET")),
                f("first_frame", fetchConsts.get("FIRST_FRAME_OFFSET")),
                f("last_frame", fetchConsts.get("LAST_FRAME_OFFSET")));
        verify(rust, "row_store/fetch.rs:FrameRows", fetchConsts.get("FRAME_SIZE"),
                f("frame", fetchConsts.get("FRAME_OFFSET")),
                f("first", fetchConsts.get("FRAME_FIRST_OFFSET")),
                f("rows", fetchConsts.get("FRAME_ROWS_OFFSET")));

        final Map<String, Long> unnestConsts = parseJavaIntConsts(kernelJava.resolve("NativeUnnest.java"));
        verify(rust, "unnest/ffi.rs:SpecDesc", unnestConsts.get("SPEC_SIZE"),
                f("passed", unnestConsts.get("SPEC_PASSED_OFFSET")),
                f("lists", unnestConsts.get("SPEC_LISTS_OFFSET")),
                f("list_count", unnestConsts.get("SPEC_LIST_COUNT_OFFSET")),
                f("has_ordinality", unnestConsts.get("SPEC_HAS_ORDINALITY_OFFSET")));
        verify(rust, "unnest/ffi.rs:ListDesc", unnestConsts.get("LIST_SIZE"),
                f("column", unnestConsts.get("LIST_COLUMN_OFFSET")),
                f("ty", unnestConsts.get("LIST_TYPE_OFFSET")),
                f("fields", unnestConsts.get("LIST_FIELDS_OFFSET")),
                f("field_count", unnestConsts.get("LIST_FIELD_COUNT_OFFSET")),
                f("max_size", unnestConsts.get("LIST_MAX_VALUE_SIZE_OFFSET")));
        verify(rust, "unnest/ffi.rs:FieldDesc", unnestConsts.get("FIELD_SIZE"),
                f("name", unnestConsts.get("FIELD_NAME_OFFSET")),
                f("name_size", unnestConsts.get("FIELD_NAME_SIZE_OFFSET")),
                f("ty", unnestConsts.get("FIELD_TYPE_OFFSET")));

        final RustLayout pipeStep = rust.get("pipeline/ffi.rs:StepDesc");
        Assert.assertNotNull("pipeline/ffi.rs:StepDesc missing", pipeStep);
        Assert.assertEquals("NativePipelines.STEP_SIZE", pipeStep.size, NativePipelines.STEP_SIZE);
    }

    @Test
    public void testBitmapSnapshotAndAuxOnlyContractsMatchRust() throws IOException {
        final Path coreDir = locateCoreDir();

        // BitmapSnapshot.java (6 longs) <-> kernel/bitmap_index.rs::BitmapIndex (6 u64 fields in exact order)
        final String bitmapRs = Files.readString(coreDir.resolve("rust/qdbr/src/kernel/bitmap_index.rs"), StandardCharsets.UTF_8);
        final Matcher structMatch = Pattern.compile("pub\\s+struct\\s+BitmapIndex\\s*\\{(.*?)\\}", Pattern.DOTALL).matcher(bitmapRs);
        Assert.assertTrue("BitmapIndex struct not found in bitmap_index.rs", structMatch.find());
        final List<String> fields = Pattern.compile("pub\\s+(\\w+)\\s*:\\s*u64").matcher(structMatch.group(1))
                .results().map(r -> r.group(1)).toList();
        Assert.assertEquals(
                List.of("entries", "key_count", "blocks", "blocks_size", "block_mask", "column_top"),
                fields
        );
        final Map<String, Long> snapConsts = parseJavaIntConsts(
                coreDir.resolve("src/main/java/io/questdb/griffin/batch/scan/BitmapSnapshot.java")
        );
        Assert.assertEquals("BitmapSnapshot.SIZE must match BitmapIndex u64 field count", (long) fields.size(), snapConsts.get("SIZE").longValue());

        // Hidden contract (new-scan.md §5 & §6): BatchSegmentPlanner.TEXT_SET_MAX_FEW == sets.rs::MAX_FEW,
        // and VARCHAR_MAX_INLINED_BYTES == VarcharTypeDriver.VARCHAR_MAX_BYTES_FULLY_INLINED == 9
        final Map<String, Long> plannerConsts = parseJavaIntConsts(
                coreDir.resolve("src/main/java/io/questdb/griffin/batch/plan/BatchSegmentPlanner.java")
        );
        final Map<String, Long> setsConsts = parseRustPubConsts(
                coreDir.resolve("rust/qdbr/src/kernel/expr/ops/sets.rs")
        );
        Assert.assertEquals(
                "BatchSegmentPlanner.TEXT_SET_MAX_FEW must match sets.rs::MAX_FEW",
                setsConsts.get("MAX_FEW"),
                plannerConsts.get("TEXT_SET_MAX_FEW")
        );
        Assert.assertEquals(
                "BatchSegmentPlanner.VARCHAR_MAX_INLINED_BYTES must match VarcharTypeDriver.VARCHAR_MAX_BYTES_FULLY_INLINED",
                (long) VarcharTypeDriver.VARCHAR_MAX_BYTES_FULLY_INLINED,
                plannerConsts.get("VARCHAR_MAX_INLINED_BYTES").longValue()
        );
    }

    @Test
    public void testRustFfiEnumAndFlagConstantsMatchJava() throws IOException {
        final Path kernelRs = locateCoreDir().resolve("rust/qdbr/src/kernel");

        // NativeEncode flags & enum match arms (encode/mod.rs + encode/ffi.rs)
        final String encodeModSrc = Files.readString(kernelRs.resolve("encode/mod.rs"), StandardCharsets.UTF_8);
        final Map<String, Long> encodeModConsts = parseRustPubConsts(kernelRs.resolve("encode/mod.rs"));
        Assert.assertEquals(Long.valueOf(NativeEncode.FLAG_QUOTE_LARGE_NUM), encodeModConsts.get("FLAG_QUOTE_LARGE_NUM"));
        Assert.assertEquals(Long.valueOf(NativeEncode.FLAG_HAS_PRECEDING_ROW), encodeModConsts.get("FLAG_HAS_PRECEDING_ROW"));
        Assert.assertEquals(Long.valueOf(NativeEncode.COL_FLAG_PG_BINARY), encodeModConsts.get("COL_FLAG_PG_BINARY"));
        assertRustMatchCode(encodeModSrc, "Format::Pg", NativeEncode.FORMAT_PG);
        assertRustMatchCode(encodeModSrc, "Format::Csv", NativeEncode.FORMAT_CSV);
        assertRustMatchCode(encodeModSrc, "Format::Json", NativeEncode.FORMAT_JSON);

        final String encodeFfiSrc = Files.readString(kernelRs.resolve("encode/ffi.rs"), StandardCharsets.UTF_8);
        assertRustArrowValue(encodeFfiSrc, "EncodeStatus::Ok", NativeEncode.STATUS_OK);
        assertRustArrowValue(encodeFfiSrc, "EncodeStatus::BufferFull", NativeEncode.STATUS_BUFFER_FULL);
        assertRustArrowValue(encodeFfiSrc, "EncodeStatus::Fallback", NativeEncode.STATUS_FALLBACK);

        // NativeFills fill kind codes (fill/ffi.rs)
        final String fillFfiSrc = Files.readString(kernelRs.resolve("fill/ffi.rs"), StandardCharsets.UTF_8);
        assertRustMatchCode(fillFfiSrc, "Fill::Bucket", NativeFills.FILL_BUCKET);
        assertRustMatchCode(fillFfiSrc, "Fill::Key", NativeFills.FILL_KEY);
        assertRustMatchCode(fillFfiSrc, "Fill::Constant", NativeFills.FILL_CONSTANT);
        assertRustMatchCode(fillFfiSrc, "Fill::Previous", NativeFills.FILL_PREVIOUS);
        assertRustMatchCode(fillFfiSrc, "Fill::Linear", NativeFills.FILL_LINEAR);
        assertRustMatchCode(fillFfiSrc, "Fill::Way", NativeFills.FILL_WAY);
        assertRustMatchCode(fillFfiSrc, "Fill::Null", NativeFills.FILL_NULL);

        // NativeLatestOn newness & order codes (latest/ffi.rs)
        final String latestFfiSrc = Files.readString(kernelRs.resolve("latest/ffi.rs"), StandardCharsets.UTF_8);
        assertRustMatchCode(latestFfiSrc, "Newness::Time", NativeLatestOn.NEWNESS_TIME);
        assertRustMatchCode(latestFfiSrc, "Newness::Last", NativeLatestOn.NEWNESS_LAST);
        assertRustMatchCode(latestFfiSrc, "Newness::First", NativeLatestOn.NEWNESS_FIRST);
        assertRustMatchCode(latestFfiSrc, "Order::Rows", NativeLatestOn.ORDER_ROWS);
        assertRustMatchCode(latestFfiSrc, "Order::Keys", NativeLatestOn.ORDER_KEYS);
        assertRustMatchCode(latestFfiSrc, "Order::Listed", NativeLatestOn.ORDER_LISTED);

        // NativeRowBatch Progress enum discriminants (progress.rs)
        final String progressSrc = Files.readString(kernelRs.resolve("progress.rs"), StandardCharsets.UTF_8);
        assertRustEnumVariant(progressSrc, "NeedsInput", NativeRowBatch.PROGRESS_NEEDS_INPUT);
        assertRustEnumVariant(progressSrc, "HasOutput", NativeRowBatch.PROGRESS_HAS_OUTPUT);
        assertRustEnumVariant(progressSrc, "NotDone", NativeRowBatch.PROGRESS_NOT_DONE);
        assertRustEnumVariant(progressSrc, "Evaluate", NativeRowBatch.PROGRESS_EVALUATE);
        assertRustEnumVariant(progressSrc, "Failed", NativeRowBatch.PROGRESS_FAILED);
        assertRustEnumVariant(progressSrc, "DoneEarly", NativeRowBatch.PROGRESS_DONE_EARLY);

        // NativePipelines step kind codes (pipeline/ffi.rs)
        final String pipeFfiSrc = Files.readString(kernelRs.resolve("pipeline/ffi.rs"), StandardCharsets.UTF_8);
        assertRustMatchCode(pipeFfiSrc, "Step::Filter", NativePipelines.KIND_FILTER);
        assertRustMatchCode(pipeFfiSrc, "Step::Project", NativePipelines.KIND_PROJECT);
        assertRustMatchCode(pipeFfiSrc, "Step::Probe", NativePipelines.KIND_PROBE);
        assertRustMatchBlockCode(pipeFfiSrc, "Step::DynamicFilter", NativePipelines.KIND_DYNAMIC_FILTER);
        assertRustMatchCode(pipeFfiSrc, "Step::FilterCount", NativePipelines.KIND_FILTER_COUNT);
        Assert.assertTrue("expected self.kind == " + NativePipelines.KIND_GROUP_PUSH + " for Step::GroupPush",
                pipeFfiSrc.contains("self.kind == " + NativePipelines.KIND_GROUP_PUSH));

        // Top-K dynamic bar prefilter sentinel return codes (order_by/mod.rs)
        final Map<String, Long> orderByConsts = parseRustPubConsts(kernelRs.resolve("order_by/mod.rs"));
        Assert.assertEquals(Long.valueOf(ScanPrefilter.UNSUPPORTED), orderByConsts.get("BAR_PREFILTER_UNSUPPORTED"));
        Assert.assertEquals(Long.valueOf(ScanPrefilter.MATCH_ALL), orderByConsts.get("BAR_PREFILTER_MATCH_ALL"));
        Assert.assertEquals(Long.valueOf(NativeOrderBy.BAR_PREFILTER_INACTIVE), orderByConsts.get("BAR_PREFILTER_INACTIVE"));
    }

    private static void assertRustMatchBlockCode(String rustSrc, String variant, int expectedCode) {
        final Pattern p = Pattern.compile("\\b(\\d+)\\s*=>\\s*\\{(?:[^{}]|\\{[^{}]*\\})*?" + Pattern.quote(variant) + "\\b", Pattern.DOTALL);
        final Matcher m = p.matcher(rustSrc);
        Assert.assertTrue("could not find Rust match block arm 'N => { ... " + variant + " }'", m.find());
        Assert.assertEquals(variant, expectedCode, Integer.parseInt(m.group(1)));
    }

    private static void assertRustArrowValue(String rustSrc, String variant, int expectedCode) {
        final Pattern p = Pattern.compile(Pattern.quote(variant) + "\\s*=>\\s*(\\d+)\\b");
        final Matcher m = p.matcher(rustSrc);
        Assert.assertTrue("could not find Rust arm '" + variant + " => N'", m.find());
        Assert.assertEquals(variant, expectedCode, Integer.parseInt(m.group(1)));
    }

    private static void assertRustEnumVariant(String rustSrc, String variant, int expectedCode) {
        final Pattern p = Pattern.compile("\\b" + Pattern.quote(variant) + "\\s*=\\s*(\\d+)\\b");
        final Matcher m = p.matcher(rustSrc);
        Assert.assertTrue("could not find Rust enum variant '" + variant + " = N'", m.find());
        Assert.assertEquals(variant, expectedCode, Integer.parseInt(m.group(1)));
    }

    private static void assertRustMatchCode(String rustSrc, String variant, int expectedCode) {
        final Pattern p = Pattern.compile("\\b(\\d+)\\s*=>\\s*(?:Ok\\()?" + Pattern.quote(variant) + "\\b");
        final Matcher m = p.matcher(rustSrc);
        Assert.assertTrue("could not find Rust match arm 'N => " + variant + "'", m.find());
        Assert.assertEquals(variant, expectedCode, Integer.parseInt(m.group(1)));
    }

    private static FieldCheck f(String name, Number offset) {
        Assert.assertNotNull("missing Java constant for Rust field " + name, offset);
        return new FieldCheck(name, offset.intValue());
    }

    private static Path locateCoreDir() {
        Path cur = Paths.get("").toAbsolutePath();
        for (int i = 0; i < 6 && cur != null; i++) {
            if (Files.isDirectory(cur.resolve("rust/qdbr/src/kernel"))) {
                return cur;
            }
            if (Files.isDirectory(cur.resolve("core/rust/qdbr/src/kernel"))) {
                return cur.resolve("core");
            }
            cur = cur.getParent();
        }
        throw new AssertionError("could not locate core/ directory from " + Paths.get("").toAbsolutePath());
    }

    private static Map<String, RustLayout> parseAllRustLayouts(Path kernelDir) throws IOException {
        final Map<String, RustLayout> layouts = new LinkedHashMap<>();
        try (Stream<Path> walk = Files.walk(kernelDir)) {
            final List<Path> files = walk.filter(p -> p.toString().endsWith(".rs")).sorted().toList();
            for (Path file : files) {
                final String rel = kernelDir.relativize(file).toString().replace('\\', '/');
                final String content = Files.readString(file, StandardCharsets.UTF_8);
                final Matcher m = ASSERT_LAYOUT_PATTERN.matcher(content);
                while (m.find()) {
                    final String body = m.group(1);
                    final String[] parts = body.split(",");
                    Assert.assertTrue("malformed assert_layout! in " + rel + ": " + body, parts.length >= 2);
                    final String structName = parts[0].trim();
                    final int size = Integer.parseInt(parts[1].trim());
                    final Map<String, Integer> fields = new LinkedHashMap<>();
                    for (int i = 2; i < parts.length; i++) {
                        final String part = parts[i].trim();
                        if (part.isEmpty()) {
                            continue;
                        }
                        final Matcher fm = FIELD_OFFSET_PATTERN.matcher(part);
                        Assert.assertTrue("malformed field in assert_layout! " + rel + ": " + part, fm.matches());
                        fields.put(fm.group(1), Integer.parseInt(fm.group(2)));
                    }
                    layouts.put(rel + ":" + structName, new RustLayout(size, fields));
                }
            }
        }
        return layouts;
    }

    private static Map<String, Long> parseJavaIntConsts(Path javaFile) throws IOException {
        final String content = Files.readString(javaFile, StandardCharsets.UTF_8);
        final Map<String, Long> map = new HashMap<>();
        final Matcher m = JAVA_CONST_INT_PATTERN.matcher(content);
        while (m.find()) {
            map.put(m.group(1), Long.parseLong(m.group(2)));
        }
        return map;
    }

    private static Map<String, Long> parseRustPubConsts(Path rustFile) throws IOException {
        final String content = Files.readString(rustFile, StandardCharsets.UTF_8);
        final Map<String, Long> map = new HashMap<>();
        final Matcher m = RUST_PUB_CONST_INT_PATTERN.matcher(content);
        while (m.find()) {
            final String raw = m.group(2).replace("_", "");
            final long val = raw.startsWith("0x") ? Long.parseLong(raw.substring(2), 16) : Long.parseLong(raw);
            map.put(m.group(1), val);
        }
        return map;
    }

    private static void verify(Map<String, RustLayout> rust, String key, Number javaSize, FieldCheck... checks) {
        final RustLayout layout = rust.get(key);
        Assert.assertNotNull("Rust assert_layout! not found for " + key, layout);
        Assert.assertEquals(key + " size mismatch", layout.size, javaSize.intValue());
        Assert.assertEquals(key + " field count mismatch", layout.fields.size(), checks.length);
        for (FieldCheck check : checks) {
            final Integer rustOffset = layout.fields.get(check.name);
            Assert.assertNotNull(key + " missing Rust field " + check.name, rustOffset);
            Assert.assertEquals(key + "." + check.name + " offset mismatch", rustOffset.intValue(), check.offset);
        }
    }

    private record FieldCheck(String name, int offset) {
    }

    private record RustLayout(int size, Map<String, Integer> fields) {
    }
}
