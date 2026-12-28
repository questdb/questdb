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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeRuntimeFilters;
import io.questdb.griffin.batch.plan.RuntimeFilterSpec;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.TestOnly;

import java.util.function.Function;

/**
 * Package-local test hooks for white-box join verification without widening join implementation visibility.
 */
public final class JoinTestHooks {
    private JoinTestHooks() {
    }

    @TestOnly
    public static boolean isJoinSidesInput(SegmentInput input) {
        return input.getClass().getEnclosingClass() == JoinSides.class;
    }

    @TestOnly
    public static boolean isSerialJoinSidesSource(BatchSource source) {
        return source.getClass().getEnclosingClass() == SerialJoinSides.class;
    }

    @TestOnly
    public static long planSpliceRangeRows(
            long rowCount,
            int maxRows,
            int width,
            long rowBytes,
            long parquetRowGroupRows,
            long maxParquetFrameRows,
            boolean isOrdered,
            boolean isFixed,
            boolean hasLimit,
            long limitBytes,
            boolean hasCopiedTexts
    ) {
        return SpliceInput.planRangeRows(
                rowCount,
                maxRows,
                width,
                rowBytes,
                parquetRowGroupRows,
                maxParquetFrameRows,
                isOrdered,
                isFixed,
                hasLimit,
                limitBytes,
                hasCopiedTexts
        );
    }

    @TestOnly
    public static int planSpliceWidth(int driverCount, boolean isOrdered) {
        return SpliceInput.planWidth(driverCount, isOrdered);
    }

    @TestOnly
    public static void verifyFrameTableRefCountAndFaults(
            CairoConfiguration configuration,
            SqlCompiler compiler,
            String sql,
            SqlExecutionContext context,
            Function<RecordCursorFactory, TableScan> extractTableScan
    ) throws SqlException {
        // Scenario 1: FrameTable with 2 readers, close FrameTable directly, double-close reader 1, reader 2 still opens/reads.
        try (RecordCursorFactory tableFactory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final TableScan scan = extractTableScan.apply(tableFactory);
            final TimeRight right = allColumnsTimeRight(scan.getMetadata());
            final FrameTable table = new FrameTable(scan, right, false, null);
            final FrameReader r1 = new FrameReader(configuration, table, null, false, null);
            final FrameReader r2 = new FrameReader(configuration, table, null, false, null);
            // Premature direct close while 2 readers are live must NOT free spec/scan.
            table.close();
            if (table.getSpec() == 0) {
                throw new AssertionError("FrameTable freed native spec while 2 readers were live");
            }
            try (BatchOpen open = new BatchOpen(context)) {
                r1.open(open);
                r2.open(open);
                open.finish();
            }
            if (table.getRowCount() <= 0) {
                throw new AssertionError("expected positive row count from open FrameTable");
            }
            // Release & double-close r1; r2 must still work.
            CairoException.rethrowCleanupFailure(r1.release(null));
            r1.close();
            r1.close();
            if (table.getSpec() == 0) {
                throw new AssertionError("FrameTable freed native spec after double-closing r1 while r2 was live");
            }
            if (table.getRowCount() <= 0) {
                throw new AssertionError("r2 lost access to FrameTable after r1 double-close");
            }
            CairoException.rethrowCleanupFailure(r2.release(null));
            r2.close();
            if (table.getSpec() != 0) {
                throw new AssertionError("FrameTable leaked native spec after last reader closed");
            }
        }

        // Scenario 2: FrameTable with 0 readers closed directly twice frees cleanly and is idempotent.
        try (RecordCursorFactory tableFactory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final TableScan scan = extractTableScan.apply(tableFactory);
            final TimeRight right = allColumnsTimeRight(scan.getMetadata());
            final FrameTable standalone = new FrameTable(scan, right, false, null);
            if (standalone.getSpec() == 0) {
                throw new AssertionError("expected non-zero spec on standalone FrameTable");
            }
            standalone.close();
            standalone.close();
            if (standalone.getSpec() != 0) {
                throw new AssertionError("standalone FrameTable leaked native spec");
            }
        }

        // Scenario 3: Partial FrameReader construction failure (the dictionaries of no predicate trigger an NPE)
        // rolls back retainReader() without leaking FrameTable when it was the only reader.
        try (RecordCursorFactory tableFactory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final TableScan scan = extractTableScan.apply(tableFactory);
            final TimeRight right = allColumnsTimeRight(scan.getMetadata());
            final FrameTable failing = new FrameTable(scan, right, false, null);
            boolean failed = false;
            try {
                new FrameReader(configuration, failing, null, true, null);
            } catch (NullPointerException expected) {
                failed = true;
            }
            if (!failed) {
                throw new AssertionError("expected FrameReader construction to fail without a predicate");
            }
            if (failing.getSpec() != 0) {
                throw new AssertionError("FrameTable leaked native spec after partial FrameReader construction failure");
            }
        }

        // Scenario 4: Sibling-present constructor rollback (readerCount: 1 -> 2 -> 1); sibling reader stays live & usable.
        try (RecordCursorFactory tableFactory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final TableScan scan = extractTableScan.apply(tableFactory);
            final TimeRight right = allColumnsTimeRight(scan.getMetadata());
            final FrameTable table = new FrameTable(scan, right, false, null);
            final FrameReader sibling = new FrameReader(configuration, table, null, false, null);
            boolean failed = false;
            try {
                new FrameReader(configuration, table, null, true, null);
            } catch (NullPointerException expected) {
                failed = true;
            }
            if (!failed) {
                throw new AssertionError("expected second FrameReader construction to fail without a predicate");
            }
            if (table.getSpec() == 0) {
                throw new AssertionError("FrameTable freed native spec after sibling-present constructor rollback");
            }
            try (BatchOpen open = new BatchOpen(context)) {
                sibling.open(open);
                open.finish();
            }
            if (table.getRowCount() <= 0) {
                throw new AssertionError("sibling reader lost access to FrameTable after second reader constructor rollback");
            }
            CairoException.rethrowCleanupFailure(sibling.release(null));
            sibling.close();
            if (table.getSpec() != 0) {
                throw new AssertionError("FrameTable leaked native spec after sibling closed");
            }
        }
    }

    @TestOnly
    public static void verifyNativeSweepDoubleClose() {
        final GenericRecordMetadata meta = new GenericRecordMetadata();
        meta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
        final IntList outCols = new IntList();
        outCols.add(0);
        final SweepSide leftSide = new SweepSide(meta, 0, outCols);
        final SweepSide rightSide = new SweepSide(meta, 0, outCols);
        final NativeSweep sweep = new NativeSweep(leftSide, rightSide, JoinKeyColumns.NONE, null);
        sweep.close();
        sweep.close();
    }

    @TestOnly
    public static void verifyRuntimeFilterTerminalGuards() {
        final RuntimeFilter rf1 = new RuntimeFilter(RuntimeFilterSpec.forTesting("rf#guard1", ColumnType.INT), null);
        final RuntimeFilter rf2 = new RuntimeFilter(RuntimeFilterSpec.forTesting("rf#guard2", ColumnType.INT), null);
        final StringSink stats = new StringSink();
        try {
            if (!rf1.bypassForCycle()) {
                throw new AssertionError("expected bypassForCycle() to transition from unbuilt");
            }
            rf1.markEmpty();
            stats.clear();
            rf1.formatBuildStats(stats);
            if (rf1.getState() != NativeRuntimeFilters.STATE_BYPASSED
                    || !stats.toString().contains("bypassed: dependency cycle")) {
                throw new AssertionError("markEmpty() overwrote CYCLE bypassed filter: " + stats);
            }
            if (rf1.markBypassedIfUnbuilt(RuntimeFilter.BypassReason.STOPPED)) {
                throw new AssertionError("markBypassedIfUnbuilt() overwrote CYCLE bypassed filter");
            }
            stats.clear();
            rf1.formatBuildStats(stats);
            if (!stats.toString().contains("bypassed: dependency cycle")) {
                throw new AssertionError("bypass reason changed from CYCLE: " + stats);
            }

            rf2.markEmpty();
            if (rf2.getState() != NativeRuntimeFilters.STATE_EMPTY) {
                throw new AssertionError("expected STATE_EMPTY");
            }
            if (rf2.bypassForCycle() || rf2.markBypassedIfUnbuilt(RuntimeFilter.BypassReason.EMPTY_PROBE)) {
                throw new AssertionError("bypass overwrote STATE_EMPTY filter");
            }
            if (rf2.getState() != NativeRuntimeFilters.STATE_EMPTY) {
                throw new AssertionError("state changed from STATE_EMPTY");
            }
        } finally {
            Misc.free(rf2);
            Misc.free(rf1);
        }
    }

    @TestOnly
    public static void verifySpliceSingleDriverBudgetGroup(MemoryTracker tracker) {
        SpliceInput.verifySingleDriverBudgetGroup(tracker);
    }

    private static TimeRight allColumnsTimeRight(RecordMetadata meta) throws SqlException {
        if (meta.getTimestampIndex() < 0) {
            throw new AssertionError("expected designated timestamp column");
        }
        final IntList outputCols = new IntList();
        for (int i = 0, n = meta.getColumnCount(); i < n; i++) {
            outputCols.add(i);
        }
        return TimeRight.of(meta, JoinKeyColumns.NONE, outputCols);
    }
}
