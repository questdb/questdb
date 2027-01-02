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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.QueryBudget;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.std.IntList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.TestOnly;

/**
 * Narrow package-scoped hooks exposing package-private join helpers to tests without widening visibility.
 */
@TestOnly
public final class JoinTestHooks {
    private JoinTestHooks() {
    }

    @TestOnly
    public static long frameTableSpec(FrameTable table) {
        return table.getSpec();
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
    public static boolean markRuntimeFilterBypassedEmptyProbe(RuntimeFilter filter) {
        return filter.markBypassedIfUnbuilt(RuntimeFilter.BypassReason.EMPTY_PROBE);
    }

    @TestOnly
    public static boolean markRuntimeFilterBypassedStopped(RuntimeFilter filter) {
        return filter.markBypassedIfUnbuilt(RuntimeFilter.BypassReason.STOPPED);
    }

    @TestOnly
    public static void markRuntimeFilterEmpty(RuntimeFilter filter) {
        filter.markEmpty();
    }

    @TestOnly
    public static FrameTable newAllColumnsFrameTable(TableScan scan) throws SqlException {
        final RecordMetadata meta = scan.getMetadata();
        if (meta.getTimestampIndex() < 0) {
            throw new AssertionError("expected designated timestamp column");
        }
        final IntList outputCols = new IntList();
        for (int i = 0, n = meta.getColumnCount(); i < n; i++) {
            outputCols.add(i);
        }
        return new FrameTable(scan, TimeRight.of(meta, JoinKeyColumns.NONE, outputCols), false, null);
    }

    @TestOnly
    public static FrameReader newFrameReader(CairoConfiguration configuration, FrameTable table, boolean hasDictionaries) {
        return new FrameReader(configuration, table, null, hasDictionaries, null);
    }

    @TestOnly
    public static QuietCloseable newNativeSweep(RecordMetadata meta, int timestampCol, IntList outCols) {
        final SweepSide leftSide = new SweepSide(meta, timestampCol, outCols);
        final SweepSide rightSide = new SweepSide(meta, timestampCol, outCols);
        return new NativeSweep(leftSide, rightSide, JoinKeyColumns.NONE, null);
    }

    @TestOnly
    public static QueryBudget.Handle newSpliceSingleDriverPagesHandle(Object budgetOwner) {
        return SpliceInput.newSingleDriverPagesHandle(budgetOwner);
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
}
