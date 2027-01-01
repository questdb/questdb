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

package io.questdb.griffin.batch.kernel;

import java.lang.invoke.MethodHandle;

import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * The ASOF, LT and HORIZON joins of the batch engine, qdbr's kernels of the joins by time. {@link NativeSweepJoins} has
 * those that read both sides in time order, and {@link NativeWindowJoins} the WINDOW JOIN. Java schedules every call, and
 * a call that failed throws a {@code CairoException}, flagged out of memory when the allocator refused.
 * <p>
 * <b>Objects.</b> A specification belongs to a plan and serves its executions, also at once; every other object belongs to
 * one execution. Each allocates through the {@code QdbAllocator} at {@code allocator}, which outlives it. A driver belongs
 * to one thread at a time. Java destroys a right side after the last call of a driver that reads it.
 * <p>
 * <b>Batches.</b> A batch is a table of {@link NativeExpressions#COLUMN_DESC_SIZE}-byte column descriptors, and at most as
 * many rows as a batch of the kernels has. The columns of a left batch stay until its output is read. Those of a batch that
 * a right side keeps stay for the call alone, but for the texts of a column with a 1 in the bytes at {@code lasting}: these
 * stay as long as the side, which then keeps their addresses. The dictionary of a SYMBOL column stays as long as the side.
 * <p>
 * <b>Output.</b> A call that returns rows writes them to the {@link NativeRowBatch} at {@code batch}, which stays as it is
 * until a call writes it again, for as long as the left batch and the right sides are there. A batch with a failure ends
 * before the left row that failed.
 * <p>
 * <b>A right side that is collected.</b> {@link #pushRight} by any number of drivers, at once; {@link #finishRight} by each
 * of them; then {@link #nextRightRound} and, for each of the tasks it counts, {@link #mergeRight}, again at once, until a
 * round has no task. Any number of threads may then join left batches with it. A join fails with the error of a row without
 * a time when {@link #hasNullTime}.
 * <p>
 * <b>A right side that is a table.</b> Its rows stay where they are. {@link #createTable} takes for each frame, in time
 * order, a time that none of its rows is before, and the most rows it can have; a frame may turn out to be empty. The table
 * learns the first times as the drivers open the frames. A driver begins a left batch, and then returns
 * <ul>
 * <li>{@link NativeRowBatch#PROGRESS_NEEDS_INPUT} for a frame, which Java opens: its columns are the output columns of the
 * specification, the times, and the keys, each with all rows of the frame;</li>
 * <li>{@link NativeRowBatch#PROGRESS_EVALUATE} for a filter: Java evaluates it over the rows of the batch, which have the
 * columns of the frame, or those of {@link #asofHasPairs}, and passes a BOOLEAN column of as many rows back;</li>
 * <li>the output.</li>
 * </ul>
 * The columns of a frame stay until the driver asks for another one, or Java closes it.
 */
public final class NativeTimeJoins {
    public static final int ASOF_BEFORE_OFFSET = 24;
    // the left side of an ASOF or LT join: its times (a column and its type), whether a match lies before its row (LT),
    // the BOOLEAN column without which a row has no match or -1, the oldest a match may be, in the finer unit of the
    // two sides, or -1, and how far before the times the matches are looked for, see REACH_ of NativeWindowJoins
    public static final int ASOF_CHECK_OFFSET = 12;
    public static final int ASOF_IS_BEFORE_OFFSET = 8;
    // the columns of both sides that a filter over them reads, for a join with a table, a negative count without one
    public static final int ASOF_PAIR_LEFT_COUNT_OFFSET = 48;
    public static final int ASOF_PAIR_LEFT_OFFSET = 40;
    public static final int ASOF_PAIR_RIGHT_COUNT_OFFSET = 64;
    public static final int ASOF_PAIR_RIGHT_OFFSET = 56;
    public static final int ASOF_SIZE = 72;
    public static final int ASOF_TIME_OFFSET = 0;
    public static final int ASOF_TOLERANCE_OFFSET = 16;
    // the descriptions, for sizeOf
    public static final int DESC_ASOF = 1;
    public static final int DESC_FRAME = 8;
    public static final int DESC_HORIZON = 3;
    public static final int DESC_HORIZON_AGG_STAGE = 14;
    public static final int DESC_OPEN_FRAME = 9;
    public static final int DESC_RANGES = 12;
    public static final int DESC_RIGHT = 0;
    public static final int DESC_SIDE = 4;
    public static final int DESC_SLICES = 11;
    public static final int DESC_STORE = 13;
    public static final int DESC_SWEEP = 5;
    public static final int DESC_SYMBOL_MAP = 10;
    public static final int DESC_TABLE = 2;
    public static final int DESC_WINDOW = 6;
    public static final int DESC_WINDOW_CALL = 7;
    // a frame of a table: a time that none of its rows is before, a time that none is after (Long.MAX_VALUE when unknown),
    // the most rows it can have, and non-zero when the first time is the exact time of its first row
    public static final int FRAME_IS_EXACT_OFFSET = 24;
    public static final int FRAME_LAST_TIME_OFFSET = 8;
    public static final int FRAME_ROWS_OFFSET = 16;
    public static final int FRAME_SIZE = 32;
    public static final int FRAME_TIME_OFFSET = 0;
    // a HORIZON join: its offsets, longs that rise in the unit of the left side, its right sides, and the times of the
    // left side
    public static final int HORIZON_OFFSETS_OFFSET = 0;
    public static final int HORIZON_OFFSET_COUNT_OFFSET = 8;
    public static final int HORIZON_SIDES_OFFSET = 16;
    public static final int HORIZON_SIDE_COUNT_OFFSET = 24;
    public static final int HORIZON_SIZE = 40;
    public static final int HORIZON_TIME_OFFSET = 32;
    // fused HORIZON JOIN + GROUP BY sink modes
    public static final int HORIZON_AGG_MODE_DIRECT_SINGLE = 0;
    public static final int HORIZON_AGG_MODE_DIRECT_OFFSET = 1;
    // fused HORIZON JOIN + GROUP BY stage description (HorizonAggStageDesc)
    public static final int HORIZON_AGG_STAGE_KIND_OFFSET = 0;
    public static final int HORIZON_AGG_STAGE_STATE_SLOT_OFFSET = 4;
    public static final int HORIZON_AGG_STAGE_COLUMNS_OFFSET = 8;
    public static final int HORIZON_AGG_STAGE_COLUMN_COUNT_OFFSET = 16;
    public static final int HORIZON_AGG_STAGE_SIZE = 24;
    public static final int HORIZON_AGG_STAGE_FILTER = 0;
    public static final int HORIZON_AGG_STAGE_PROJECT = 1;
    // fused HORIZON JOIN + GROUP BY step result codes
    public static final int HORIZON_AGG_STEP_DONE = 0;
    public static final int HORIZON_AGG_STEP_YIELD = 1;
    public static final int HORIZON_AGG_STEP_NEED_FRAME = 2;
    public static final int HORIZON_AGG_STEP_EVALUATE = 3;
    public static final int HORIZON_AGG_STEP_FAILED = 4;
    // a frame that a driver asked for: its columns, a byte for each that tells whether its texts outlive the frame, and
    // when a test told rows that fail the filter, a bit for each row that is set for the others; the numbers of its rows,
    // maybe 0 for a frame without rows that pass, which needs no columns, and of its columns, ints; whether every row that
    // the test left passes, a long
    public static final int OPEN_FRAME_COLUMNS_OFFSET = 0;
    public static final int OPEN_FRAME_COLUMN_COUNT_OFFSET = 28;
    public static final int OPEN_FRAME_IS_DECIDED_OFFSET = 32;
    public static final int OPEN_FRAME_LASTING_OFFSET = 8;
    public static final int OPEN_FRAME_PASSING_OFFSET = 16;
    public static final int OPEN_FRAME_ROWS_OFFSET = 24;
    public static final int OPEN_FRAME_SIZE = 40;
    public static final int RANGE_STEP_DONE = 0;
    public static final int RANGE_STEP_HAS_DIRECT_OUTPUT = 2;
    public static final int RANGE_STEP_HAS_PACKED_OUTPUT = 3;
    public static final int RANGE_STEP_HAS_PARTIAL_OUTPUT = 4;
    public static final int RANGE_STEP_NEED_FRAME = 1;
    // a collected side: its keys, the columns the join returns, those a WINDOW join reads, its times, and the
    // number of columns of a batch
    public static final int RIGHT_COLUMN_COUNT_OFFSET = 56;
    public static final int RIGHT_DENSE_COUNT_OFFSET = 40;
    public static final int RIGHT_DENSE_OFFSET = 32;
    public static final int RIGHT_KEYS_OFFSET = 0;
    public static final int RIGHT_KEY_COUNT_OFFSET = 8;
    public static final int RIGHT_OUTPUT_COUNT_OFFSET = 24;
    public static final int RIGHT_OUTPUT_OFFSET = 16;
    public static final int RIGHT_SIZE = 64;
    public static final int RIGHT_TIME_OFFSET = 48;
    // a right side of a HORIZON join: the address of its specification, or in an execution of the side or table itself,
    // whether it is a table, and the BOOLEAN column without which a left row has no match on a collected side, or -1
    public static final int SIDE_ADDRESS_OFFSET = 0;
    public static final int SIDE_CHECK_OFFSET = 12;
    public static final int SIDE_IS_TABLE_OFFSET = 8;
    public static final int SIDE_SIZE = 16;
    // the symbol map of a key column of a table: the address of its dictionary, see NativeExpressions#SYMBOLS_DESC_SIZE, or 0
    // for a column that is no SYMBOL; the bitmap index that has the places of the keys of each hash, which are longs: the
    // addresses of its entries and of its blocks behind their number and size, the values of a block less one, and 0; the
    // largest hash, a long
    public static final int SYMBOL_MAP_BLOCKS_OFFSET = 24;
    public static final int SYMBOL_MAP_BLOCKS_SIZE_OFFSET = 32;
    public static final int SYMBOL_MAP_BLOCK_MASK_OFFSET = 40;
    public static final int SYMBOL_MAP_DICTIONARY_OFFSET = 0;
    public static final int SYMBOL_MAP_ENTRIES_OFFSET = 8;
    public static final int SYMBOL_MAP_ENTRY_COUNT_OFFSET = 16;
    public static final int SYMBOL_MAP_MAX_HASH_OFFSET = 56;
    public static final int SYMBOL_MAP_SIZE = 64;
    // a table: its keys, the types of its output columns, its times, the BOOLEAN column without which a left row has no
    // match or -1, and whether a filter chooses its rows
    public static final int TABLE_CHECK_OFFSET = 40;
    public static final int TABLE_IS_FILTERED_OFFSET = 44;
    public static final int TABLE_KEYS_OFFSET = 0;
    public static final int TABLE_KEY_COUNT_OFFSET = 8;
    public static final int TABLE_OUTPUT_COUNT_OFFSET = 24;
    public static final int TABLE_OUTPUT_OFFSET = 16;
    public static final int TABLE_SIZE = 48;
    public static final int TABLE_TIME_OFFSET = 32;
    private static final MethodHandle ADVANCE_RANGE_ROUND = NativeCalls.bind("qdb_time_advance_range_round", JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle ASOF_FRAME = NativeCalls.bind("qdb_time_asof_frame", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle ASOF_HAS_PAIRS = NativeCalls.bindGetter("qdb_time_asof_has_pairs", JAVA_LONG);
    private static final MethodHandle ASOF_ROWS_READ = NativeCalls.bindGetter("qdb_time_asof_rows_read", JAVA_LONG);
    private static final MethodHandle BEGIN_HORIZON = NativeCalls.bind("qdb_time_begin_horizon", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_INT);
    private static final MethodHandle BEGIN_HORIZON_AGG = NativeCalls.bind("qdb_time_begin_horizon_agg", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_INT);
    private static final MethodHandle BEGIN_HORIZON_AGG_MORSEL = NativeCalls.bind("qdb_time_begin_horizon_agg_morsel", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_INT);
    private static final MethodHandle BEGIN_TABLE_ASOF = NativeCalls.bind("qdb_time_begin_table_asof", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT);
    private static final MethodHandle CLEAR_TABLE = NativeCalls.bind("qdb_time_clear_table", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CLOSE_ASOF_FRAME = NativeCalls.bind("qdb_time_close_asof_frame", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CLOSE_HORIZON_AGG_FRAMES = NativeCalls.bind("qdb_time_close_horizon_agg_frames", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CLOSE_HORIZON_FRAMES = NativeCalls.bind("qdb_time_close_horizon_frames", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_ASOF = NativeCalls.bind("qdb_time_create_asof", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_HORIZON = NativeCalls.bind("qdb_time_create_horizon", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_HORIZON_AGG_DRIVER = NativeCalls.bind("qdb_time_create_horizon_agg_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_LONG);
    private static final MethodHandle CREATE_HORIZON_AGG_GROUPING = NativeCalls.bind("qdb_time_create_horizon_agg_grouping", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_LONG);
    private static final MethodHandle CREATE_HORIZON_SPEC = NativeCalls.bind("qdb_time_create_horizon_spec", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_RANGE_DRIVER = NativeCalls.bind("qdb_time_create_range_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_RANGE_JOIN = NativeCalls.bind("qdb_time_create_range_join", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_INT, JAVA_INT, JAVA_INT, JAVA_LONG);
    private static final MethodHandle CREATE_RIGHT = NativeCalls.bind("qdb_time_create_right", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle CREATE_RIGHT_DRIVER = NativeCalls.bind("qdb_time_create_right_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle CREATE_RIGHT_SPEC = NativeCalls.bind("qdb_time_create_right_spec", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_TABLE = NativeCalls.bind("qdb_time_create_table", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT);
    private static final MethodHandle CREATE_TABLE_ASOF = NativeCalls.bind("qdb_time_create_table_asof", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle CREATE_TABLE_SPEC = NativeCalls.bind("qdb_time_create_table_spec", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle DESTROY_ASOF = NativeCalls.bind("qdb_time_destroy_asof", null, JAVA_LONG);
    private static final MethodHandle DESTROY_HORIZON = NativeCalls.bind("qdb_time_destroy_horizon", null, JAVA_LONG);
    private static final MethodHandle DESTROY_HORIZON_AGG_DRIVER = NativeCalls.bind("qdb_time_destroy_horizon_agg_driver", null, JAVA_LONG);
    private static final MethodHandle DESTROY_HORIZON_AGG_GROUPING = NativeCalls.bind("qdb_time_destroy_horizon_agg_grouping", null, JAVA_LONG);
    private static final MethodHandle DESTROY_HORIZON_SPEC = NativeCalls.bind("qdb_time_destroy_horizon_spec", null, JAVA_LONG);
    private static final MethodHandle DESTROY_RANGE_DRIVER = NativeCalls.bind("qdb_time_destroy_range_driver", null, JAVA_LONG);
    private static final MethodHandle DESTROY_RANGE_JOIN = NativeCalls.bind("qdb_time_destroy_range_join", null, JAVA_LONG);
    private static final MethodHandle DESTROY_RIGHT = NativeCalls.bind("qdb_time_destroy_right", null, JAVA_LONG);
    private static final MethodHandle DESTROY_RIGHT_DRIVER = NativeCalls.bind("qdb_time_destroy_right_driver", null, JAVA_LONG);
    private static final MethodHandle DESTROY_RIGHT_SPEC = NativeCalls.bind("qdb_time_destroy_right_spec", null, JAVA_LONG);
    private static final MethodHandle DESTROY_TABLE = NativeCalls.bind("qdb_time_destroy_table", null, JAVA_LONG);
    private static final MethodHandle DESTROY_TABLE_ASOF = NativeCalls.bind("qdb_time_destroy_table_asof", null, JAVA_LONG);
    private static final MethodHandle DESTROY_TABLE_SPEC = NativeCalls.bind("qdb_time_destroy_table_spec", null, JAVA_LONG);
    private static final MethodHandle FINISH_HORIZON_AGG = NativeCalls.bind("qdb_time_finish_horizon_agg", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle FINISH_RIGHT = NativeCalls.bind("qdb_time_finish_right", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle HAS_NULL_TIME = NativeCalls.bindGetter("qdb_time_has_null_time", JAVA_LONG);
    private static final MethodHandle HORIZON_AGG_EXPANDED_ROWS = NativeCalls.bindGetter("qdb_time_horizon_agg_expanded_rows", JAVA_LONG);
    private static final MethodHandle HORIZON_AGG_FAILURE = NativeCalls.bindGetter("qdb_time_horizon_agg_failure", JAVA_LONG);
    private static final MethodHandle HORIZON_AGG_FILTERED_ROWS = NativeCalls.bindGetter("qdb_time_horizon_agg_filtered_rows", JAVA_LONG);
    private static final MethodHandle HORIZON_AGG_FRAME = NativeCalls.bind("qdb_time_horizon_agg_frame", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle HORIZON_AGG_PARTS = NativeCalls.bindGetter("qdb_time_horizon_agg_parts", JAVA_LONG);
    private static final MethodHandle HORIZON_AGG_READER_NEXT = NativeCalls.bind("qdb_time_horizon_agg_reader_next", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle HORIZON_AGG_ROWS_READ = NativeCalls.bindGetter("qdb_time_horizon_agg_rows_read", JAVA_LONG);
    private static final MethodHandle HORIZON_AGG_SIDE = NativeCalls.bind("qdb_time_horizon_agg_side", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle HORIZON_FRAME = NativeCalls.bind("qdb_time_horizon_frame", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle HORIZON_ROWS_READ = NativeCalls.bindGetter("qdb_time_horizon_rows_read", JAVA_LONG);
    private static final MethodHandle HORIZON_SIDE = NativeCalls.bind("qdb_time_horizon_side", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle JOIN_ASOF = NativeCalls.bind("qdb_time_join_asof", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_LONG);
    private static final MethodHandle MERGE_HORIZON_AGG = NativeCalls.bind("qdb_time_merge_horizon_agg", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle MERGE_RIGHT = NativeCalls.bind("qdb_time_merge_right", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle NEXT_HORIZON = NativeCalls.bind("qdb_time_next_horizon", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG);
    private static final MethodHandle NEXT_HORIZON_AGG_ROUND = NativeCalls.bind("qdb_time_next_horizon_agg_round", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle NEXT_RIGHT_ROUND = NativeCalls.bind("qdb_time_next_right_round", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle NEXT_TABLE_ASOF = NativeCalls.bind("qdb_time_next_table_asof", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle OPEN_ASOF_FRAME = NativeCalls.bind("qdb_time_open_asof_frame", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle OPEN_HORIZON_AGG_FRAME = NativeCalls.bind("qdb_time_open_horizon_agg_frame", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle OPEN_HORIZON_FRAME = NativeCalls.bind("qdb_time_open_horizon_frame", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle PUSH_RIGHT = NativeCalls.bind("qdb_time_push_right", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RANGE_BEGIN_BATCH = NativeCalls.bind("qdb_time_range_begin_batch", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT);
    private static final MethodHandle RANGE_BEGIN_PHASE0 = NativeCalls.bind("qdb_time_range_begin_phase0", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT);
    private static final MethodHandle RANGE_BEGIN_PHASE1 = NativeCalls.bind("qdb_time_range_begin_phase1", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
    private static final MethodHandle RANGE_CLOSE_FRAME = NativeCalls.bind("qdb_time_range_close_frame", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RANGE_FINISH_PHASE0 = NativeCalls.bind("qdb_time_range_finish_phase0", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RANGE_FLUSH_OPEN_FRAME = NativeCalls.bind("qdb_time_range_flush_open_frame", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RANGE_OPEN_FRAME = NativeCalls.bind("qdb_time_range_open_frame", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RANGE_ROWS_READ = NativeCalls.bindGetter("qdb_time_range_rows_read", JAVA_LONG);
    private static final MethodHandle RANGE_STEP_BATCH = NativeCalls.bind("qdb_time_range_step_batch", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RANGE_STEP_PHASE1 = NativeCalls.bind("qdb_time_range_step_phase1", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RANGE_WANTED_FRAME = NativeCalls.bind("qdb_time_range_wanted_frame", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_ASOF = NativeCalls.bind("qdb_time_renew_asof", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_HORIZON = NativeCalls.bind("qdb_time_renew_horizon", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_HORIZON_AGG_DRIVER = NativeCalls.bind("qdb_time_renew_horizon_agg_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_HORIZON_AGG_GROUPING = NativeCalls.bind("qdb_time_renew_horizon_agg_grouping", JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG);
    private static final MethodHandle RENEW_RANGE_DRIVER = NativeCalls.bind("qdb_time_renew_range_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_RANGE_JOIN = NativeCalls.bind("qdb_time_renew_range_join", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_RIGHT = NativeCalls.bind("qdb_time_renew_right", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG);
    private static final MethodHandle RENEW_RIGHT_DRIVER = NativeCalls.bind("qdb_time_renew_right_driver", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_TABLE = NativeCalls.bind("qdb_time_renew_table", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RENEW_TABLE_ASOF = NativeCalls.bind("qdb_time_renew_table_asof", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RESET_RANGE_JOIN_STORE = NativeCalls.bind("qdb_time_reset_range_join_store", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_LONG, JAVA_INT);
    private static final MethodHandle RESET_RANGE_JOIN_TABLE = NativeCalls.bind("qdb_time_reset_range_join_table", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_LONG, JAVA_INT);
    private static final MethodHandle RESET_TABLE = NativeCalls.bind("qdb_time_reset_table", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT);
    private static final MethodHandle RESOLVE_ASOF = NativeCalls.bind("qdb_time_resolve_asof", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RESOLVE_HORIZON = NativeCalls.bind("qdb_time_resolve_horizon", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RESOLVE_HORIZON_AGG = NativeCalls.bind("qdb_time_resolve_horizon_agg", JAVA_LONG, JAVA_LONG, JAVA_LONG);
    private static final MethodHandle RIGHT_FAILURE = NativeCalls.bind("qdb_time_right_failure", JAVA_LONG, JAVA_LONG);
    private static final MethodHandle SIZE_OF = NativeCalls.bindGetter("qdb_time_desc_size", JAVA_INT);
    private static final MethodHandle STEP_HORIZON_AGG = NativeCalls.bind("qdb_time_step_horizon_agg", JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_LONG);

    private NativeTimeJoins() {
    }

    /**
     * The number of the frame that the driver asks for.
     */
    public static long asofFrame(long driver) {
        try {
            return NativeCalls.check((long) ASOF_FRAME.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Whether the rows of {@link NativeRowBatch#PROGRESS_EVALUATE} are pairs of a left and a right row, with the columns
     * that the description of the driver names, for the filter over both sides. Otherwise they are rows of the frame.
     */
    public static boolean asofHasPairs(long driver) {
        try {
            return NativeCalls.check((long) ASOF_HAS_PAIRS.invokeExact(driver)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The rows of the table that the driver has read.
     */
    public static long asofRowsRead(long driver) {
        try {
            return NativeCalls.check((long) ASOF_ROWS_READ.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Kept for {@code FrameTable} compatibility now that morsel-slice mode is replaced by time-range partitioning.
     */
    public static boolean isAsofMorselReady(long table, int ordinal) {
        return true;
    }

    /**
     * Takes a left batch. {@code sides} has a {@link #SIDE_SIZE}-byte description of each right side, in the order of
     * the specification.
     */
    public static void beginHorizon(long driver, long sides, int sideCount, long columns, int columnCount, int rows) {
        try {
            NativeCalls.check((long) BEGIN_HORIZON.invokeExact(driver, sides, sideCount, columns, columnCount, rows));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Takes a left batch.
     */
    public static void beginTableAsof(long driver, long table, long columns, int columnCount, int rows) {
        try {
            NativeCalls.check((long) BEGIN_TABLE_ASOF.invokeExact(driver, table, columns, columnCount, rows));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Closes the frame that is open, between two batches.
     */
    public static void closeAsofFrame(long driver) {
        try {
            NativeCalls.check((long) CLOSE_ASOF_FRAME.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Closes the frames that are open, between two batches.
     */
    public static void closeHorizonFrames(long driver) {
        try {
            NativeCalls.check((long) CLOSE_HORIZON_FRAMES.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * A driver of a join with a collected side, of the {@link #ASOF_SIZE}-byte description at {@code asof}.
     */
    public static long createAsof(long spec, long allocator, long asof) {
        try {
            return NativeCalls.check((long) CREATE_ASOF.invokeExact(spec, allocator, asof));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * A driver of a HORIZON join.
     */
    public static long createHorizon(long spec, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_HORIZON.invokeExact(spec, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The specification that the {@link #HORIZON_SIZE} bytes at {@code horizon} describe. It keeps the specifications
     * of its sides.
     */
    public static long createHorizonSpec(long horizon, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_HORIZON_SPEC.invokeExact(horizon, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * A right side to collect about {@code expectedRows} rows in, by {@code drivers} drivers. {@code window} is the
     * specification of the WINDOW join that it is of, see {@link NativeWindowJoins#createSpec}, or 0.
     */
    public static long createRight(long spec, long window, long allocator, long expectedRows, int drivers) {
        try {
            return NativeCalls.check((long) CREATE_RIGHT.invokeExact(spec, window, allocator, expectedRows, drivers));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The driver {@code number} of a right side, which count from 0, for the specifications of {@link #createRight}.
     */
    public static long createRightDriver(long spec, long window, long allocator, int number) {
        try {
            return NativeCalls.check((long) CREATE_RIGHT_DRIVER.invokeExact(spec, window, allocator, number));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The specification that the {@link #RIGHT_SIZE} bytes at {@code right} describe.
     */
    public static long createRightSpec(long right, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_RIGHT_SPEC.invokeExact(right, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * A table of {@code frameCount} frames of {@link #FRAME_SIZE} bytes. {@code symbolMaps} has {@link #SYMBOL_MAP_SIZE}
     * bytes for each key column; the symbol maps stay as long as the table.
     */
    public static long createTable(long spec, long allocator, long frames, int frameCount, long symbolMaps, int keyCount) {
        try {
            return NativeCalls.check((long) CREATE_TABLE.invokeExact(spec, allocator, frames, frameCount, symbolMaps, keyCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * A driver of a join with a table, see {@link #createAsof}.
     */
    public static long createTableAsof(long spec, long allocator, long asof) {
        try {
            return NativeCalls.check((long) CREATE_TABLE_ASOF.invokeExact(spec, allocator, asof));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The specification that the {@link #TABLE_SIZE} bytes at {@code table} describe.
     */
    public static long createTableSpec(long table, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_TABLE_SPEC.invokeExact(table, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyAsof(long driver) {
        try {
            DESTROY_ASOF.invokeExact(driver);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyHorizon(long driver) {
        try {
            DESTROY_HORIZON.invokeExact(driver);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyHorizonSpec(long spec) {
        try {
            DESTROY_HORIZON_SPEC.invokeExact(spec);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyRight(long right) {
        try {
            DESTROY_RIGHT.invokeExact(right);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyRightDriver(long driver) {
        try {
            DESTROY_RIGHT_DRIVER.invokeExact(driver);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyRightSpec(long spec) {
        try {
            DESTROY_RIGHT_SPEC.invokeExact(spec);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyTable(long table) {
        try {
            DESTROY_TABLE.invokeExact(table);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyTableAsof(long driver) {
        try {
            DESTROY_TABLE_ASOF.invokeExact(driver);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyTableSpec(long spec) {
        try {
            DESTROY_TABLE_SPEC.invokeExact(spec);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Ends the input of a driver.
     */
    public static void finishRight(long right, long driver) {
        try {
            NativeCalls.check((long) FINISH_RIGHT.invokeExact(right, driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Whether a row of a right side has no time, once every driver finished.
     */
    public static boolean hasNullTime(long right) {
        try {
            return NativeCalls.check((long) HAS_NULL_TIME.invokeExact(right)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The number of the frame that the driver asks for, of the table of {@link #horizonSide}.
     */
    public static long horizonFrame(long driver) {
        try {
            return NativeCalls.check((long) HORIZON_FRAME.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The rows of the tables that the driver has read.
     */
    public static long horizonRowsRead(long driver) {
        try {
            return NativeCalls.check((long) HORIZON_ROWS_READ.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The number of the right side whose table the driver searches, or -1 between searches.
     */
    public static int horizonSide(long driver) {
        try {
            return (int) NativeCalls.check((long) HORIZON_SIDE.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Joins a left batch: the output has its columns as they are and the output columns of the right side, a row for
     * each left row.
     */
    public static void joinAsof(long driver, long right, long columns, int columnCount, int rows, long batch) {
        try {
            NativeCalls.check((long) JOIN_ASOF.invokeExact(driver, right, columns, columnCount, rows, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Runs a task of the round, which waits for no other.
     */
    public static void mergeRight(long right, long driver, int task) {
        try {
            NativeCalls.check((long) MERGE_RIGHT.invokeExact(right, driver, task));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Goes on with the left batch: the output has the columns of the left side, the offset, the time it leads to, and
     * the columns of each right side. {@link NativeRowBatch#PROGRESS_NEEDS_INPUT} and {@link
     * NativeRowBatch#PROGRESS_EVALUATE} are about the table of {@link #horizonSide}, and the left batch is done when
     * that is none.
     */
    public static int nextHorizon(long driver, long sides, int sideCount, long batch) {
        try {
            return (int) NativeCalls.check((long) NEXT_HORIZON.invokeExact(driver, sides, sideCount, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Plans the next round of a right side, once every driver finished or every task of the last round ended, and
     * returns its number of tasks, or 0 when the side is ready. The longs at {@code dictionaries} are the address of
     * the dictionary of each column of a batch, or 0.
     */
    public static int nextRightRound(long right, long dictionaries, int columnCount) {
        try {
            return (int) NativeCalls.check((long) NEXT_RIGHT_ROUND.invokeExact(right, dictionaries, columnCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Goes on with the left batch, which {@link NativeRowBatch#PROGRESS_HAS_OUTPUT} ends, with an output as that of
     * {@link #joinAsof}.
     */
    public static int nextTableAsof(long driver, long table, long batch) {
        try {
            return (int) NativeCalls.check((long) NEXT_TABLE_ASOF.invokeExact(driver, table, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Opens the frame that the driver asks for, which {@link #OPEN_FRAME_SIZE} bytes at {@code frame} describe.
     */
    public static void openAsofFrame(long driver, long table, long frame) {
        try {
            NativeCalls.check((long) OPEN_ASOF_FRAME.invokeExact(driver, table, frame));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Opens the frame that the driver asks for, of the table of {@link #horizonSide}, see {@link #openAsofFrame}.
     */
    public static void openHorizonFrame(long driver, long table, long frame) {
        try {
            NativeCalls.check((long) OPEN_HORIZON_FRAME.invokeExact(driver, table, frame));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Keeps the rows of a batch. Of rows with the same time, the one with the highest token is the latest: the tokens
     * are the longs at {@code tokens}, or those from {@code firstToken} on when that is 0. Returns false when a time or
     * a key failed, see {@link #rightFailure}.
     */
    public static boolean pushRight(long right, long driver, long columns, int columnCount, long lasting, int rows, long tokens, long firstToken) {
        try {
            return NativeCalls.check((long) PUSH_RIGHT.invokeExact(right, driver, columns, columnCount, lasting, rows, tokens, firstToken)) != 0;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Drops frame metadata and symbol map pointers of {@code table} while retaining vector capacities.
     */
    public static void clearTable(long table) {
        try {
            NativeCalls.check((long) CLEAR_TABLE.invokeExact(table));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Makes a driver of a join with a collected side as it was when it was new, after an execution that ended. It frees
     * {@code excess} bytes of its memory, or all that it can.
     */
    public static void renewAsof(long driver, long excess) {
        try {
            NativeCalls.check((long) RENEW_ASOF.invokeExact(driver, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * {@link #renewAsof} for a driver of a HORIZON join.
     */
    public static void renewHorizon(long driver, long excess) {
        try {
            NativeCalls.check((long) RENEW_HORIZON.invokeExact(driver, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Resets a collected right side for another execution, freeing {@code excess} bytes or all it can.
     */
    public static void renewRight(long right, long expectedRows, int driverCount, long excess) {
        try {
            NativeCalls.check((long) RENEW_RIGHT.invokeExact(right, expectedRows, driverCount, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Resets a driver of a collected right side for another execution of {@code right}.
     */
    public static void renewRightDriver(long driver, long right, long excess) {
        try {
            NativeCalls.check((long) RENEW_RIGHT_DRIVER.invokeExact(driver, right, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Shrinks idle buffers of a cleared {@code table} by {@code excess} bytes.
     */
    public static void renewTable(long table, long excess) {
        try {
            NativeCalls.check((long) RENEW_TABLE.invokeExact(table, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * {@link #renewAsof} for a driver of a join with a table.
     */
    public static void renewTableAsof(long driver, long excess) {
        try {
            NativeCalls.check((long) RENEW_TABLE_ASOF.invokeExact(driver, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Repopulates {@code table} for a new execution's frames and symbol maps.
     */
    public static void resetTable(long table, long spec, long frames, int frameCount, long symbols, int keyCount) {
        try {
            NativeCalls.check((long) RESET_TABLE.invokeExact(table, spec, frames, frameCount, symbols, keyCount));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Takes the values of the filter, the BOOLEAN column whose descriptor is at {@code values}.
     */
    public static void resolveAsof(long driver, long values) {
        try {
            NativeCalls.check((long) RESOLVE_ASOF.invokeExact(driver, values));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Takes the values of the filter, see {@link #resolveAsof}.
     */
    public static void resolveHorizon(long driver, long values) {
        try {
            NativeCalls.check((long) RESOLVE_HORIZON.invokeExact(driver, values));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The address of the error, see {@link NativeExpressions#cellError}, of the last push of a driver, or 0.
     */
    public static long rightFailure(long driver) {
        try {
            return NativeCalls.check((long) RIGHT_FAILURE.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * The size of the description {@code desc}, one of the {@code DESC_} constants, as Rust lays it out.
     */
    public static int sizeOf(int desc) {
        try {
            return (int) NativeCalls.check((long) SIZE_OF.invokeExact(desc));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    // ---- Fused HORIZON JOIN + GROUP BY ----

    public static long createHorizonAggGrouping(long groupSpec, long horizonSpec, int mode, int driverCount, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_HORIZON_AGG_GROUPING.invokeExact(groupSpec, horizonSpec, mode, driverCount, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyHorizonAggGrouping(long grouping) {
        try {
            DESTROY_HORIZON_AGG_GROUPING.invokeExact(grouping);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void renewHorizonAggGrouping(long grouping, int driverCount, long excess) {
        try {
            NativeCalls.check((long) RENEW_HORIZON_AGG_GROUPING.invokeExact(grouping, driverCount, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long createHorizonAggDriver(long horizonSpec, long groupSpec, int mode, int masterOutputCols, long stages, int stageCount, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_HORIZON_AGG_DRIVER.invokeExact(horizonSpec, groupSpec, mode, masterOutputCols, stages, stageCount, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyHorizonAggDriver(long driver) {
        try {
            DESTROY_HORIZON_AGG_DRIVER.invokeExact(driver);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void renewHorizonAggDriver(long driver, long grouping, long excess) {
        try {
            NativeCalls.check((long) RENEW_HORIZON_AGG_DRIVER.invokeExact(driver, grouping, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void beginHorizonAggMorsel(long driver, int morselOrdinal, long morselOrderNumber, boolean isMorselOrdered, boolean isSingleDriver) {
        try {
            NativeCalls.check((long) BEGIN_HORIZON_AGG_MORSEL.invokeExact(driver, morselOrdinal, morselOrderNumber, isMorselOrdered ? 1 : 0, isSingleDriver ? 1 : 0));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void beginHorizonAgg(long driver, long sides, int sideCount, long columns, int columnCount, int rows) {
        try {
            NativeCalls.check((long) BEGIN_HORIZON_AGG.invokeExact(driver, sides, sideCount, columns, columnCount, rows));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static int stepHorizonAgg(long grouping, long driver, long sides, int sideCount, long states, int stateCount, long scratchShare, long chunkBatch) {
        try {
            return (int) NativeCalls.check((long) STEP_HORIZON_AGG.invokeExact(grouping, driver, sides, sideCount, states, stateCount, scratchShare, chunkBatch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static int horizonAggSide(long driver) {
        try {
            return (int) NativeCalls.check((long) HORIZON_AGG_SIDE.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long horizonAggFrame(long driver) {
        try {
            return NativeCalls.check((long) HORIZON_AGG_FRAME.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void openHorizonAggFrame(long driver, long table, long frame) {
        try {
            NativeCalls.check((long) OPEN_HORIZON_AGG_FRAME.invokeExact(driver, table, frame));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void resolveHorizonAgg(long driver, long values) {
        try {
            NativeCalls.check((long) RESOLVE_HORIZON_AGG.invokeExact(driver, values));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void closeHorizonAggFrames(long driver) {
        try {
            NativeCalls.check((long) CLOSE_HORIZON_AGG_FRAMES.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long horizonAggFailure(long driver) {
        try {
            return NativeCalls.check((long) HORIZON_AGG_FAILURE.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long horizonAggRowsRead(long driver) {
        try {
            return NativeCalls.check((long) HORIZON_AGG_ROWS_READ.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long horizonAggExpandedRows(long driver) {
        try {
            return NativeCalls.check((long) HORIZON_AGG_EXPANDED_ROWS.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long horizonAggFilteredRows(long driver) {
        try {
            return NativeCalls.check((long) HORIZON_AGG_FILTERED_ROWS.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long finishHorizonAgg(long grouping, long driver) {
        try {
            return NativeCalls.check((long) FINISH_HORIZON_AGG.invokeExact(grouping, driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static int nextHorizonAggRound(long grouping) {
        try {
            return (int) NativeCalls.check((long) NEXT_HORIZON_AGG_ROUND.invokeExact(grouping));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void mergeHorizonAgg(long grouping, long driver, long task) {
        try {
            NativeCalls.check((long) MERGE_HORIZON_AGG.invokeExact(grouping, driver, task));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static int horizonAggParts(long grouping) {
        try {
            return (int) NativeCalls.check((long) HORIZON_AGG_PARTS.invokeExact(grouping));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static int horizonAggReaderNext(long reader, long grouping, long batch) {
        try {
            return (int) NativeCalls.check((long) HORIZON_AGG_READER_NEXT.invokeExact(reader, grouping, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long createRangeJoin(
            long spec,
            long desc,
            long masterCols,
            int masterCount,
            int maxWidth,
            boolean isOrdered,
            boolean hasPrefix,
            boolean isStoreRight,
            long allocator
    ) {
        try {
            return NativeCalls.check((long) CREATE_RANGE_JOIN.invokeExact(
                    spec,
                    desc,
                    masterCols,
                    masterCount,
                    maxWidth,
                    isOrdered ? 1 : 0,
                    hasPrefix ? 1 : 0,
                    isStoreRight ? 1 : 0,
                    allocator
            ));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyRangeJoin(long join) {
        try {
            DESTROY_RANGE_JOIN.invokeExact(join);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void renewRangeJoin(long join, long excess) {
        try {
            NativeCalls.check((long) RENEW_RANGE_JOIN.invokeExact(join, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void resetRangeJoinTable(long join, long table, boolean isOrdered, boolean hasPrefix, long prefixEnd, int roundWidth) {
        try {
            NativeCalls.check((long) RESET_RANGE_JOIN_TABLE.invokeExact(
                    join, table, isOrdered ? 1 : 0, hasPrefix ? 1 : 0, prefixEnd, roundWidth
            ));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void resetRangeJoinStore(long join, long store, boolean isOrdered, boolean hasPrefix, long prefixEnd, int roundWidth) {
        try {
            NativeCalls.check((long) RESET_RANGE_JOIN_STORE.invokeExact(
                    join, store, isOrdered ? 1 : 0, hasPrefix ? 1 : 0, prefixEnd, roundWidth
            ));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void advanceRangeRound(long join, int nextRoundWidth) {
        try {
            NativeCalls.check((long) ADVANCE_RANGE_ROUND.invokeExact(join, nextRoundWidth));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long createRangeDriver(long join, long allocator) {
        try {
            return NativeCalls.check((long) CREATE_RANGE_DRIVER.invokeExact(join, allocator));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void destroyRangeDriver(long driver) {
        try {
            DESTROY_RANGE_DRIVER.invokeExact(driver);
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void renewRangeDriver(long driver, long excess) {
        try {
            NativeCalls.check((long) RENEW_RANGE_DRIVER.invokeExact(driver, excess));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void rangeBeginPhase0(
            long driver,
            long join,
            long table,
            long store,
            int slotIdx,
            long rightFromExcl,
            long rightToIncl,
            boolean isFirstNoPrefix,
            boolean isLastRange
    ) {
        try {
            NativeCalls.check((long) RANGE_BEGIN_PHASE0.invokeExact(
                    driver,
                    join,
                    table,
                    store,
                    slotIdx,
                    rightFromExcl,
                    rightToIncl,
                    isFirstNoPrefix ? 1 : 0,
                    isLastRange ? 1 : 0
            ));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void rangeBeginBatch(long driver, long join, long table, long columns, int columnCount, int rows) {
        try {
            NativeCalls.check((long) RANGE_BEGIN_BATCH.invokeExact(driver, join, table, columns, columnCount, rows));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static int rangeStepBatch(long driver, long join, long table, long store, long batch) {
        try {
            return (int) NativeCalls.check((long) RANGE_STEP_BATCH.invokeExact(driver, join, table, store, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static int rangeFinishPhase0(long driver, long join, long table, long store) {
        try {
            return (int) NativeCalls.check((long) RANGE_FINISH_PHASE0.invokeExact(driver, join, table, store));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void rangeBeginPhase1(long driver, long join, int slotIdx) {
        try {
            NativeCalls.check((long) RANGE_BEGIN_PHASE1.invokeExact(driver, join, slotIdx));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static int rangeStepPhase1(long driver, long join, long table, long store, long batch) {
        try {
            return (int) NativeCalls.check((long) RANGE_STEP_PHASE1.invokeExact(driver, join, table, store, batch));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static int rangeWantedFrame(long driver) {
        try {
            return (int) NativeCalls.check((long) RANGE_WANTED_FRAME.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void rangeOpenFrame(long driver, long join, long table, long frame) {
        try {
            NativeCalls.check((long) RANGE_OPEN_FRAME.invokeExact(driver, join, table, frame));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void rangeCloseFrame(long driver) {
        try {
            NativeCalls.check((long) RANGE_CLOSE_FRAME.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static void rangeFlushOpenFrame(long driver, long join) {
        try {
            NativeCalls.check((long) RANGE_FLUSH_OPEN_FRAME.invokeExact(driver, join));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    public static long rangeRowsRead(long driver) {
        try {
            return NativeCalls.check((long) RANGE_ROWS_READ.invokeExact(driver));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}
