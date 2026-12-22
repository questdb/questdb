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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.bool.GuardedFilterFunctionFactory;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * A read that a guard over runtime constants gates, see {@link GuardedFilterFunctionFactory}: the rows of
 * {@code filtered} where the guard applies its filter, and those of {@code openPipeline}, which reads the input without
 * it, otherwise. The open evaluates the guard and opens the pipeline it chooses alone.
 */
final class GuardedReadSource implements BatchSource {
    private final BatchPipeline filtered;
    private final Function guard;
    private final boolean isGuardWaiting;
    private final BatchPipeline openPipeline;
    private @Nullable BatchPipeline active;
    private boolean isGuardOpen;

    GuardedReadSource(BatchPipeline filtered, BatchPipeline openPipeline, Function guard, boolean isGuardWaiting) {
        this.filtered = filtered;
        this.openPipeline = openPipeline;
        this.guard = guard;
        this.isGuardWaiting = isGuardWaiting;
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        if (isGuardWaiting) {
            open.await(this::evaluateGuard);
            open.then(this::openActive);
        } else {
            open.then(this::evaluateAndOpen);
        }
    }

    private void evaluateAndOpen(BatchOpen open) throws SqlException {
        evaluateGuard(open);
        active.beginOpen(open);
    }

    private void evaluateGuard(BatchOpen open) throws SqlException {
        isGuardOpen = true;
        final boolean isApplied;
        try {
            isApplied = GuardedFilterFunctionFactory.isFilterApplied(guard, open.getExecutionContext());
        } catch (QueryPendingException e) {
            throw e;
        } catch (Throwable th) {
            isGuardOpen = false;
            throw th;
        }
        isGuardOpen = false;
        active = isApplied ? filtered : openPipeline;
    }

    private void openActive(BatchOpen open) throws SqlException {
        active.beginOpen(open);
    }

    @Override
    public long calculateSize() {
        return active != null ? active.calculateSize() : -1;
    }

    @Override
    public long calculateSizeForCount() {
        return active != null ? active.calculateSizeForCount() : -1;
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, guard);
        failure = Misc.freeBestEffort(failure, filtered);
        failure = Misc.freeBestEffort(failure, openPipeline);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void demand(long rows) {
        if (active != null) {
            active.demand(rows);
        }
    }

    @Override
    public void finishRead() {
        if (active != null) {
            active.finishRead();
        }
    }

    @Override
    public int getScanDirection() {
        if (active != null) {
            return active.getScanDirection();
        }
        final int direction = openPipeline.getScanDirection();
        return filtered.getScanDirection() == direction ? direction : RecordCursorFactory.SCAN_DIRECTION_OTHER;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return active.getSymbolTable(columnIndex);
    }

    @Override
    public boolean hasDeferredProjection() {
        return filtered.hasDeferredProjection() || openPipeline.hasDeferredProjection();
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return active.newSymbolTable(columnIndex);
    }

    @Override
    public @Nullable BatchView next() {
        return active.next();
    }

    @Override
    public @Nullable BatchView nextBuffered() {
        return active.nextBuffered();
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        if (active != null) {
            active.readEvidence(sink);
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (isGuardOpen) {
            isGuardOpen = false;
            failure = Function.cursorClosed(failure, guard);
        }
        final BatchPipeline current = active;
        active = null;
        return current != null ? BatchSource.releaseSafely(current, failure) : failure;
    }

    @Override
    public long reportedSize() {
        return active != null ? active.reportedSize() : -1;
    }

    @Override
    public boolean retainsNativePages() {
        return active != null ? active.retainsNativePages() : filtered.retainsNativePages() && openPipeline.retainsNativePages();
    }

    @Override
    public @Nullable ScanAccess scanAccess() {
        return active != null ? active.scanAccess() : null;
    }

    @Override
    public void startScanAhead() {
        if (active != null) {
            active.startScanAhead();
        }
    }

    @Override
    public void stop() {
        if (active != null) {
            active.stop();
        }
    }
}
