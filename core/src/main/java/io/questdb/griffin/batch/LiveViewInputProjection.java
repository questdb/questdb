/*******************************************************************************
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


package io.questdb.griffin.batch;

import io.questdb.griffin.batch.plan.BatchPlanGenerator;
import io.questdb.griffin.batch.scan.IndexScan;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The input of the window stage of one live view on the batch engine, which the planner builds at once with the view's
 * stages: the filter and the projections of the base rows, compiled for each driver of a parallel read of the applied
 * base, which it owns, and the reads of the applied base and of the WAL through them, which borrow them. The planner
 * decides the drivers, see {@link BatchPlanGenerator#compileLiveViewStages}: with more than one, a range that its caller
 * reads with a budget of a batch of rows or more takes the parallel read, see {@link #read}. A view with no filter and
 * no projection reads its base rows as they are.
 */
public final class LiveViewInputProjection implements QuietCloseable {
    final boolean filters;
    final RecordMetadata metadata;
    // the operators of each driver, which start with the filter where the input filters
    private final ObjList<ObjList<BatchOperator>> drivers;
    // the read of the rows of the filter alone, which skips the projections
    private final LiveViewRead filtered;
    // A turn can end at any output row. Never evaluate an observable expression beyond it.
    private final boolean isByRow;
    private final boolean isIdentity;
    // the read of the drivers, or null for one driver
    private final @Nullable LiveViewRead parallel;
    // the read of the first driver's operators on the consumer's thread
    private final LiveViewRead serial;
    // the read of the WAL through the first driver's operators, or null for a view that reads its base rows as they are
    private final @Nullable LiveViewWalInput walInput;

    /**
     * The input of {@code drivers}, the operators of each driver over rows of {@code base}, which start with a filter
     * with {@code filters} and deliver rows of {@code metadata}. Takes the operators, also on failure.
     */
    public LiveViewInputProjection(CairoConfiguration configuration, RecordMetadata base, RecordMetadata metadata, boolean filters,
                                   boolean isByRow, ObjList<ObjList<BatchOperator>> drivers) {
        this.filters = filters;
        this.isByRow = isByRow;
        this.metadata = metadata;
        this.drivers = drivers;
        final ObjList<BatchOperator> first = drivers.getQuick(0);
        this.isIdentity = first.size() == 0;
        LiveViewRead serial = null;
        LiveViewRead filtered = null;
        LiveViewRead parallel = null;
        try {
            serial = new LiveViewRead.Serial(configuration, base, borrow(first, first.size()), false, null, filters);
            filtered = new LiveViewRead.Serial(configuration, base, borrow(first, filters ? 1 : 0), false, null, filters);
            if (drivers.size() > 1) {
                final ObjList<ObjList<BatchOperator>> copies = new ObjList<>(drivers.size());
                for (int i = 0, n = drivers.size(); i < n; i++) {
                    copies.add(borrow(drivers.getQuick(i), drivers.getQuick(i).size()));
                }
                parallel = new LiveViewRead.Parallel(configuration, base, metadata, copies, filters);
            }
            this.walInput = isIdentity ? null : new LiveViewWalInput(borrow(first, first.size()), filters, metadata.getTimestampIndex());
        } catch (Throwable th) {
            closeOperators(Misc.freeBestEffort(Misc.freeBestEffort(Misc.freeBestEffort(th, parallel), filtered), serial));
            throw th;
        }
        this.serial = serial;
        this.filtered = filtered;
        this.parallel = parallel;
    }

    /**
     * The rows of the batches of a read whose caller reads at most {@code rowBudget} rows of it before it stops, a whole
     * batch when the budget is not positive: a turn of a refresh exceeds its budget by less than a batch.
     */
    int batchRows(long rowBudget) {
        if (isByRow) {
            return 1;
        }
        return rowBudget > 0 ? (int) Math.min(rowBudget, BatchRuntime.BATCH_ROW_COUNT) : BatchRuntime.BATCH_ROW_COUNT;
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeBestEffort(null, walInput);
        failure = Misc.freeBestEffort(failure, parallel);
        failure = Misc.freeBestEffort(failure, filtered);
        failure = Misc.freeBestEffort(failure, serial);
        CairoException.rethrowCleanupFailure(closeOperators(failure));
    }

    /**
     * The read of the rows of the WAL, or null for a view that reads its base rows as they are.
     */
    public @Nullable LiveViewWalInput getWalInput() {
        return walInput;
    }

    /**
     * The filter of the first driver, which a read of the view's bounds borrows; call it where the input filters.
     */
    BatchOperator filter() {
        assert filters;
        return drivers.getQuick(0).getQuick(0);
    }

    /**
     * The column of the designated timestamp among the rows of a read, or -1 when the read delivers the base rows as they
     * are, whose timestamp its caller finds itself; {@code isProjected}: the read delivers the projected rows.
     */
    int getProjectedTimestampIndex(boolean isProjected) {
        return isProjected && !isIdentity ? metadata.getTimestampIndex() : -1;
    }

    /**
     * Builds a serial indexed read over {@code base} that borrows the first driver's filter and input projections and
     * takes ownership of {@code index}.
     */
    LiveViewRead newIndexedRead(CairoConfiguration configuration, RecordMetadata base, IndexScan index) {
        final ObjList<BatchOperator> first = drivers.getQuick(0);
        return new LiveViewRead.Serial(configuration, base, borrow(first, first.size()), false, index, filters);
    }

    /**
     * The read of a range whose caller reads at most {@code rowBudget} rows before it stops, see {@link #batchRows}:
     * the projected rows with {@code isProjected}, otherwise the rows of the filter alone. The drivers read the projected
     * rows of a budget of a batch or more; the consumer's thread reads the rest, so a budget under a batch has no read
     * run ahead of it.
     */
    LiveViewRead read(long rowBudget, boolean isProjected) {
        if (!isProjected) {
            return filtered;
        }
        return parallel != null && batchRows(rowBudget) == BatchRuntime.BATCH_ROW_COUNT ? parallel : serial;
    }

    private static ObjList<BatchOperator> borrow(ObjList<BatchOperator> operators, int count) {
        final ObjList<BatchOperator> borrowed = new ObjList<>(count);
        for (int i = 0; i < count; i++) {
            borrowed.add(operators.getQuick(i));
        }
        return borrowed;
    }

    private @Nullable Throwable closeOperators(@Nullable Throwable failure) {
        for (int i = 0, n = drivers.size(); i < n; i++) {
            failure = Misc.freeObjListBestEffort(failure, drivers.getQuick(i));
        }
        drivers.clear();
        return failure;
    }
}
