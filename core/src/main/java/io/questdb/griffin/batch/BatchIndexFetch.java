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

package io.questdb.griffin.batch;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/** Fetches bounded runs of index locators in frame order and publishes them in key order. */
final class BatchIndexFetch implements BatchOperator {
    // a row per index locator of the input, in input order, whose columns it reads from the table's frames itself
    static final BatchTraits TRAITS = BatchTraits.sameRows().secondInput().replay();
    private final BatchView available;
    private final BatchView fetched;
    // the rows the scan defers, whose frames it records for the fetch
    private final ScanRows deferredRows;
    private final int keyColumn;
    // the frame row ids of the deferred rows of a publish
    private final DirectLongList requested = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final DirectLongList rows = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final TableScan scan;
    private BatchCopier copier;
    private SymbolTableSource symbols;
    private int offset;
    private int requestLimit;

    /**
     * A fetch of the rows that the index read of {@code scan}, a scan of its own, defers.
     */
    BatchIndexFetch(TableScan scan, int keyColumn) {
        this.keyColumn = keyColumn;
        this.scan = scan;
        available = new BatchView(scan.getColumnCount());
        fetched = new BatchView(scan.getColumnCount());
        deferredRows = scan.retainIndexRows();
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(release(null));
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        output.setRowCount(0);
        final int count = input.getRowCount();
        if (count == 0) {
            return Progress.NEED_INPUT;
        }
        final boolean isDeferring = deferredRows.isIndexRowsDeferred();
        final boolean materialized = isDeferring && isMaterialized(input);
        if (!isDeferring || materialized && rows.size() == 0 && offset == 0) {
            for (int i = 0, n = getColumnCount(); i < n; i++) {
                output.getColumn(i).copyFrom(input.getColumn(i));
            }
            output.passRows(input);
            return Progress.NEED_INPUT;
        }
        final int hi = Math.min(count, offset + requestLimit - (int) rows.size());
        if (materialized && hi > offset) {
            copier.append(input, offset, hi, available);
        }
        for (int i = offset; i < hi; i++) {
            rows.add((materialized ? Long.MIN_VALUE : 0) | input.getRowId(i));
        }
        offset = hi;
        if (rows.size() == requestLimit) {
            publish(output);
        }
        offset = hi == count ? 0 : hi;
        return offset == 0 ? Progress.NEED_INPUT : Progress.HAVE_MORE_OUTPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        if (rows.size() > 0) {
            publish(output);
        }
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return scan.getColumnCount();
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return symbols.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return symbols.newSymbolTable(columnIndex);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen batchOpen) throws SqlException {
        final SqlExecutionContext context = batchOpen.getExecutionContext();
        offset = 0;
        symbols = input;
        if (deferredRows.isIndexRowsDeferred()) {
            if (copier == null) {
                copier = BatchCopier.forExecution(scan.getMetadata());
            }
            available.open(context.getMemoryTracker());
            fetched.open(context.getMemoryTracker());
            requested.setMemoryTracker(context.getMemoryTracker());
            deferredRows.open(context);
            rows.setMemoryTracker(context.getMemoryTracker());
            final long budget = context.getMemoryTracker() != null ? context.getMemoryTracker().getBudget().getGatherByteLimit() : 0;
            requestLimit = budget > 0 ? (int) Math.max(1, Math.min(BatchRuntime.BATCH_ROW_COUNT, budget / (2 * Long.BYTES)))
                    : BatchRuntime.BATCH_ROW_COUNT;
            rows.ensureCapacity(requestLimit);
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        failure = deferredRows.release(failure);
        requested.close();
        failure = available.release(failure);
        failure = fetched.release(failure);
        rows.close();
        symbols = null;
        return failure;
    }

    @Override
    public long reportedSize(long inputSize) {
        return inputSize;
    }

    private boolean isMaterialized(BatchView input) {
        return input.getColumn(keyColumn).getLayout() != ColumnView.LAYOUT_ABSENT || deferredRows.isNativeFrame(RetainedRows.locator(input, 0));
    }

    private void publish(BatchView output) {
        final int n = (int) rows.size();
        final int direct = available.getRowCount();
        if (direct < n) {
            requested.clear();
            requested.ensureCapacity(n - direct);
            for (int i = 0; i < n; i++) {
                final long row = rows.get(i);
                if (row >= 0) {
                    requested.add(RetainedRows.locator(row));
                }
            }
            deferredRows.fetch(requested, 0, n - direct, direct == 0 ? output : fetched, 0, 0);
        }
        if (direct > 0) {
            copier.clear(output);
            for (int lo = 0, availableRow = 0, fetchedRow = 0; lo < n; ) {
                final boolean stored = rows.get(lo) < 0;
                int hi = lo + 1;
                while (hi < n && (rows.get(hi) < 0) == stored) {
                    hi++;
                }
                if (stored) {
                    copier.append(available, availableRow, availableRow + hi - lo, output);
                    availableRow += hi - lo;
                } else {
                    copier.append(fetched, fetchedRow, fetchedRow + hi - lo, output);
                    fetchedRow += hi - lo;
                }
                lo = hi;
            }
            copier.clear(available);
        }
        final ColumnBuffer buffer = output.getBuffer(getColumnCount(), ColumnType.LONG);
        buffer.clear();
        final long address = buffer.appendFixedRows(n);
        for (int i = 0; i < n; i++) {
            Unsafe.putLong(address + (long) i * Long.BYTES, rows.get(i) & Long.MAX_VALUE);
        }
        buffer.publish(output.setRowIds(0, -1), null);
        rows.clear();
    }
}
