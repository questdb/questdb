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
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.scan.ScanAccess;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Shared {@link BatchSource} base for single-driver sources that choose between two upstream
 * {@link BatchSource}s at open time (such as guarded filters, adaptive ASOF joins, and serial join
 * sides) and forward all execution calls to {@link #chosen()}.
 */
public abstract class EitherSource implements BatchSource {
    protected final BatchSource first;
    protected final BatchSource second;
    protected boolean isChosenOpen;

    protected EitherSource(BatchSource first, BatchSource second) {
        this.first = first;
        this.second = second;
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
        CairoException.rethrowCleanupFailure(closeSources(release(null)));
    }

    @Override
    public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        if (isChosen()) {
            chosen().collectUnbuiltProducedFilters(out);
        } else {
            first.collectUnbuiltProducedFilters(out);
            second.collectUnbuiltProducedFilters(out);
        }
    }

    @Override
    public int deliveredOrdinal() {
        return chosen().deliveredOrdinal();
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
        final int firstDir = first.getScanDirection();
        return firstDir == second.getScanDirection() ? firstDir : RecordCursorFactory.SCAN_DIRECTION_OTHER;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return chosen().getSymbolTable(columnIndex);
    }

    @Override
    public boolean hasDeferredProjection() {
        return first.hasDeferredProjection() || second.hasDeferredProjection();
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        return isChosen()
                ? chosen().hasUnreadyRuntimeFilter(candidates)
                : first.hasUnreadyRuntimeFilter(candidates) || second.hasUnreadyRuntimeFilter(candidates);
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
    public long preDynamicFilterReportedSize() {
        return chosen().preDynamicFilterReportedSize();
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (!isChosenOpen) {
            return failure;
        }
        isChosenOpen = false;
        return chosen().release(failure);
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
        return isChosen() ? chosen().retainsNativePages() : first.retainsNativePages() && second.retainsNativePages();
    }

    @Override
    public long rowBound() {
        return chosen().rowBound();
    }

    @Override
    public @Nullable ScanAccess scanAccess() {
        return chosen().scanAccess();
    }

    @Override
    public void serveLongBatches() {
        first.serveLongBatches();
        second.serveLongBatches();
    }

    @Override
    public void setOutputRetained(boolean retained) {
        first.setOutputRetained(retained);
        second.setOutputRetained(retained);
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

    protected abstract BatchSource chosen();

    protected @Nullable Throwable closeSources(@Nullable Throwable failure) {
        failure = Misc.freeBestEffort(failure, first);
        return Misc.freeBestEffort(failure, second);
    }

    protected boolean isChosen() {
        return isChosenOpen;
    }
}
