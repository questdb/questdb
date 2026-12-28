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

import io.questdb.griffin.batch.scan.ScanAccess;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.bool.GuardedFilterFunctionFactory;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Single-driver source for a guarded read: evaluates the guard at open and delegates directly to the chosen
 * {@link BatchSource} without fan-out or driver segment wrapping.
 */
final class GuardedSource implements BatchSource {
    private final BatchSource filtered;
    private final Function guard;
    private final boolean isGuardWaiting;
    private final BatchSource unfiltered;
    private final BatchOpen.Step evaluateGuard = this::evaluateGuard;
    private final BatchOpen.Step openChosen = this::openChosen;
    private boolean isChosenOpen;
    private boolean isFilterApplied;
    private boolean isGuardOpen;

    GuardedSource(BatchSource filtered, BatchSource unfiltered, Function guard, boolean isGuardWaiting) {
        this.filtered = filtered;
        this.unfiltered = unfiltered;
        this.guard = guard;
        this.isGuardWaiting = isGuardWaiting;
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        if (isGuardWaiting) {
            open.await(evaluateGuard);
        } else {
            evaluateGuard(open);
        }
        open.then(openChosen);
    }

    @Override
    public long calculateSize() {
        return chosen().calculateSize();
    }

    @Override
    public long calculateSizeForCount() {
        return chosen().calculateSizeForCount();
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, guard);
        failure = Misc.freeBestEffort(failure, filtered);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, unfiltered));
    }

    @Override
    public void demand(long rows, long enoughRows) {
        chosen().demand(rows, enoughRows);
    }

    @Override
    public void finishRead() {
        chosen().finishRead();
    }

    @Override
    public @Nullable TableScan getFrameScan() {
        return null;
    }

    @Override
    public int getScanDirection() {
        final int filteredDir = filtered.getScanDirection();
        return filteredDir == unfiltered.getScanDirection() ? filteredDir : RecordCursorFactory.SCAN_DIRECTION_OTHER;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return chosen().getSymbolTable(columnIndex);
    }

    @Override
    public boolean hasDeferredProjection() {
        return filtered.hasDeferredProjection() || unfiltered.hasDeferredProjection();
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return chosen().newSymbolTable(columnIndex);
    }

    @Override
    public @Nullable BatchView next() {
        return chosen().next();
    }

    @Override
    public @Nullable BatchView nextBuffered() {
        return chosen().nextBuffered();
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        if (isChosenOpen) {
            chosen().readEvidence(sink);
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        failure = releaseGuard(failure);
        if (!isChosenOpen) {
            return failure;
        }
        isChosenOpen = false;
        return chosen().release(failure);
    }

    @Override
    public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        if (isChosenOpen) {
            chosen().collectUnbuiltProducedFilters(out);
        } else {
            filtered.collectUnbuiltProducedFilters(out);
            unfiltered.collectUnbuiltProducedFilters(out);
        }
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        return isChosenOpen
                ? chosen().hasUnreadyRuntimeFilter(candidates)
                : filtered.hasUnreadyRuntimeFilter(candidates) || unfiltered.hasUnreadyRuntimeFilter(candidates);
    }

    @Override
    public long preDynamicFilterReportedSize() {
        return chosen().preDynamicFilterReportedSize();
    }

    @Override
    public long reportedSize() {
        return chosen().reportedSize();
    }

    @Override
    public void resumeAfterErrors() {
        chosen().resumeAfterErrors();
    }

    @Override
    public boolean retainsNativePages() {
        return isChosenOpen ? chosen().retainsNativePages() : filtered.retainsNativePages() && unfiltered.retainsNativePages();
    }

    @Override
    public long rowBound() {
        return chosen().rowBound();
    }

    @Override
    public int deliveredOrdinal() {
        return chosen().deliveredOrdinal();
    }

    @Override
    public @Nullable ScanAccess scanAccess() {
        return chosen().scanAccess();
    }

    @Override
    public void serveLongBatches() {
        filtered.serveLongBatches();
        unfiltered.serveLongBatches();
    }

    @Override
    public void startScanAhead() {
        chosen().startScanAhead();
    }

    @Override
    public void stop() {
        if (isChosenOpen) {
            chosen().stop();
        }
    }

    @Override
    public void setOutputRetained(boolean retained) {
        filtered.setOutputRetained(retained);
        unfiltered.setOutputRetained(retained);
    }

    private BatchSource chosen() {
        return isFilterApplied ? filtered : unfiltered;
    }

    private void evaluateGuard(BatchOpen open) throws SqlException {
        isGuardOpen = true;
        try {
            isFilterApplied = GuardedFilterFunctionFactory.isFilterApplied(guard, open.getExecutionContext());
        } catch (QueryPendingException e) {
            throw e;
        } catch (Throwable th) {
            isGuardOpen = false;
            throw th;
        }
        isGuardOpen = false;
    }

    private void openChosen(BatchOpen open) throws SqlException {
        isChosenOpen = true;
        chosen().beginOpen(open);
    }

    private @Nullable Throwable releaseGuard(@Nullable Throwable failure) {
        if (isGuardOpen) {
            isGuardOpen = false;
            return Function.cursorClosed(failure, guard);
        }
        return failure;
    }
}
