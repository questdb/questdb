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
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

import java.util.function.Consumer;

public interface BatchSource extends SymbolTableSource, QuietCloseable {

    /** Keeps the primary failure even when an extension throws while its source is being released. */
    static @Nullable Throwable releaseSafely(BatchSource source, @Nullable Throwable failure) {
        try {
            return source.release(failure);
        } catch (Throwable th) {
            return Misc.foldCleanupFailure(failure, th);
        }
    }

    static long unionSize(long first, long second) {
        return first >= 0 && second >= 0 && first <= Long.MAX_VALUE - second ? first + second : -1;
    }

    void beginOpen(BatchOpen open) throws SqlException;

    /**
     * Called before {@link #next()} with the rows of its batches the consumer still reads; a source whose evaluation
     * the consumer could observe evaluates no row beyond them, see {@link BatchOperator#demand}. The consumer reads no more
     * than {@code enoughRows}, {@link Long#MAX_VALUE} unless a LIMIT tells: a source that collects its rows hands on what it
     * has once it has as many, see {@link BatchOperator#enoughRows}.
     */
    default void demand(long rows, long enoughRows) {
    }

    /**
     * The morsel ordinal of the last batch delivered by this source, or 0 for sources without morsel ordinals.
     */
    default int deliveredOrdinal() {
        return 0;
    }

    default void drain(Consumer<BatchView> sink) {
        BatchView batch;
        while ((batch = next()) != null) {
            sink.accept(batch);
        }
    }

    /**
     * The column of the scan that column {@code columnIndex} reads unchanged, -1 when it computes it, for a source
     * whose {@link #getFrameScan()} is not null.
     */
    default int getFrameColumnIndex(int columnIndex) {
        return columnIndex;
    }

    /**
     * The scan whose rows the source delivers unchanged, each column a column of the scan, for a consumer that reads
     * the page frames of the scan in place of the rows: touch(), the Parquet export and COPY, see
     * {@link MorselScan#getFrameScan()}; null for a source that computes or selects its rows, or whose scan has no
     * frames.
     */
    default @Nullable TableScan getFrameScan() {
        return null;
    }

    default int getScanDirection() {
        return RecordCursorFactory.SCAN_DIRECTION_OTHER;
    }

    /**
     * Appends every still-unbuilt {@link RuntimeFilter} produced inside this source to {@code out}.
     */
    default void collectUnbuiltProducedFilters(io.questdb.std.ObjList<RuntimeFilter> out) {
    }

    /**
     * Whether any still-unbuilt {@link RuntimeFilter} in {@code candidates} is consumed inside this source.
     */
    default boolean hasUnreadyRuntimeFilter(io.questdb.std.ObjList<RuntimeFilter> candidates) {
        return false;
    }

    /**
     * The rows this source reports before any attached dynamic runtime filter reduces them, or -1.
     * Used solely by {@code BuildSide.SMALLER} side selection so adding a runtime filter hint never flips the chosen build side.
     */
    default long preDynamicFilterReportedSize() {
        return reportedSize();
    }

    /**
     * Only SYMBOL columns have symbol tables, so a source without them is never asked for one.
     */
    @Override
    default SymbolTable getSymbolTable(int columnIndex) {
        throw new UnsupportedOperationException("source has no SYMBOL columns");
    }

    @Override
    default SymbolTable newSymbolTable(int columnIndex) {
        throw new UnsupportedOperationException("source has no SYMBOL columns");
    }

    public default boolean hasDeferredProjection() {
        return false;
    }

    /**
     * Returns a nonempty batch borrowed until the next call, {@link #finishRead()} or release, or null at end of input.
     * A wait that another source or operator of the query meets leaves the batch valid, so a consumer may hold it
     * across a paused read of its other input. A source that meets a wait registers it with the task-wait sink before
     * throwing QueryPendingException and resumes the same request on retry. It must deliver previously produced rows
     * before starting a read that can wait.
     */
    @Nullable
    BatchView next();

    /**
     * Takes another already published batch of the current morsel, or returns null. A miss leaves the current
     * view valid. This call neither waits nor starts another morsel or branch, and leaves pending source errors
     * for the next ordinary read. A successful take ends the previous view's lifetime as {@link #next()} would.
     */
    default @Nullable BatchView nextBuffered() {
        return null;
    }

    /**
     * Adds what the source keeps in the open execution to {@code sink}, see {@link ExchangeEvidence}.
     */
    default void readEvidence(ExchangeEvidence sink) {
    }

    /**
     * Whether each column the source delivers that is a native page of a table stays mapped until the source is
     * released, so a consumer can keep a reference to it instead of a copy.
     */
    default boolean retainsNativePages() {
        return false;
    }

    /**
     * Tells the open source, before the first batch, that its consumer keeps the last rows, see
     * {@link BatchOperator#resumeAfterErrors}. A source that goes on after the error of a row delivers the error in the place
     * of the row, see {@link BatchView#getRowError()}.
     */
    default void resumeAfterErrors() {
    }

    /**
     * The access to the scan whose rows the source delivers in order, for a consumer that reads the tail of the scan or
     * a range of its rows, see {@link ScanAccess}, or null.
     */
    default @Nullable ScanAccess scanAccess() {
        return null;
    }

    /**
     * Marks whether a downstream consumer may retain output batches beyond the next {@link #next()} call.
     * Composite sources propagate this to upstream sources whose batches they may expose zero-copy.
     */
    default void setOutputRetained(boolean retained) {
    }

    /**
     * The consumer takes batches of up to {@link BatchRuntime#LONG_BATCH_ROW_COUNT} rows, see
     * {@link BatchOperator#readsLongBatches}: a source that serves ranges of rows which it need neither copy nor gather
     * makes them as long. Called before the first batch, for all executions.
     */
    default void serveLongBatches() {
    }

    /**
     * Lets a source that reads a table in parallel start before the first {@link #next()}; others ignore it.
     */
    default void startScanAhead() {
    }

    /** Releases the execution, preserving the primary failure and adding any cleanup failures to it. */
    public @Nullable Throwable release(@Nullable Throwable failure);

    /**
     * The exact number of rows the source delivers when it knows them without delivering any, as legacy's cursor
     * reports a size, or -1. Called after {@link #beginOpen} and before the first {@link #next()}.
     */
    default long reportedSize() {
        return -1;
    }

    /**
     * The exact number of rows the source delivers, counted without delivering any, as legacy's cursor calculates its
     * size, which may cost more than {@link #reportedSize()}; -1 when only delivering the rows counts them. Called after
     * {@link #beginOpen} and before the first {@link #next()}.
     */
    default long calculateSize() {
        return reportedSize();
    }

    /**
     * The rows the source delivers at most when it tells them without delivering any, or -1. Called as
     * {@link #reportedSize()} is.
     */
    default long rowBound() {
        return reportedSize();
    }

    /** The value for a direct COUNT of this source, or -1 when it requires reading the rows. */
    default long calculateSizeForCount() {
        return calculateSize();
    }

    /**
     * The consumer needs no further batch. The last batch returned stays valid until {@link #release(Throwable)}.
     */
    default void stop() {
    }

    /** The consumer has finished using the last batch. Symbol tables remain available until release. */
    default void finishRead() {
    }
}
