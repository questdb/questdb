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

import io.questdb.griffin.batch.scan.AtomicFrameSlice;
import org.jetbrains.annotations.Nullable;

/**
 * The source of one driver of a {@link DriverSegment}, which its {@link SegmentInput} creates: it claims the morsels of
 * the input, opens each and serves its rows in batches. A source that produces the rows of a morsel into storage of its
 * own does it in windows, which the driver admits before the source produces them, so the memory a driver holds stays
 * within the share of the query. A source over another input's batches, a lane of a fan-out, produces no storage of its
 * own: its admission, window and decode hooks do nothing, as their defaults.
 */
public interface DriverSource extends BatchSource {

    /**
     * The byte limit of the window the source reads ahead of the one it serves, which no lease reads yet: the source
     * asks for the window after it before it published, and the admission keeps it reserved beside that one. 0 for
     * none, and for a source that asks for its next unit only once the units before it published.
     */
    default long aheadWindowBytes() {
        return 0;
    }

    /**
     * Whether {@link #claimNext} finds a morsel of phase {@code phase} now and claims it in less time than a driver takes to
     * wait for the claim: it neither waits, nor opens anything, nor fails.
     */
    default boolean canClaimAtOnce(int phase) {
        return false;
    }

    /**
     * Claims the next morsel of phase {@code phase} of the input, see {@link SegmentRows}, of at most {@code maxRows}
     * rows; false when the phase has no more rows.
     */
    boolean claimNext(int phase, int maxRows);

    /**
     * Materializes slice {@code slice} of a published {@link AtomicFrameSlice} lock-free outside the scheduler lock.
     */
    default void claimAtomicSlice(AtomicFrameSlice atomic, int slice) {
        throw new UnsupportedOperationException();
    }

    /**
     * Publishes remaining slices of an open native frame for lock-free atomic claiming starting at {@code baseOrdinal},
     * or returns null when the source has no open native frame suitable for lock-free slicing.
     */
    default @Nullable AtomicFrameSlice tryPublishAtomicFrame(int phase, int maxRows, int baseOrdinal) {
        return null;
    }

    /**
     * The rows of the claimed morsel that the source reads, whose storage the delivery admits before the driver produces
     * them; 0 for a morsel that is a batch another input produced, which takes no admission.
     */
    default int claimedRows() {
        return 0;
    }

    /**
     * Whether stages that the source runs look up frames of a table, see {@link BatchOperator#looksUpFrames()}.
     */
    default boolean looksUpFrames() {
        return false;
    }

    /**
     * Ends the current morsel: the storage its published batches still read stays with them.
     */
    default void finishFrame() {
    }

    /**
     * Lets go of the per-morsel decode progress state while retaining warm reusable page buffers across
     * morsels when the query runs without a memory limit. Defaults to {@link #forgetPages()}.
     */
    default void forgetMorselPages() {
        forgetPages();
    }

    /**
     * Lets go of the transient memory the source keeps for the next window of its morsel.
     */
    default void forgetPages() {
    }

    /**
     * Frees idle warm pooled storages (never any active morsel or in-flight batch storage) while keeping reuse enabled
     * once capacity returns.
     */
    default void freeWarmStorages() {
    }

    default int getBatchRows() {
        return BatchRuntime.BATCH_ROW_COUNT;
    }

    /**
     * Whether the batches of the morsel read storage of the source, which {@link #finishFrame} leaves with them.
     */
    default boolean isHeld() {
        return false;
    }

    /**
     * Leaves the claimed morsel, however the driver leaves it: at its end, when it fails, or when the driver fails.
     * Folds any cleanup failure into {@code failure} and returns the combined failure.
     */
    default @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
        return failure;
    }

    /**
     * Lowers the rows of the next window to {@code rows}, at least a batch.
     */
    default void limitWindow(int rows) {
    }

    /**
     * Lowers the decoded storage a window and its warm pool may take while the driver holds large decompressed pages
     * (e.g. a Parquet dictionary) under a memory limit; ignored when the source does not decode in bounded windows.
     */
    default void limitWindowBytes(long bytes) {
    }

    /**
     * The next batch of the claimed morsel, or null at its end. A batch without rows ends a step that put none out, so
     * that the driver checks its query before the next.
     */
    @Override
    @Nullable BatchView next();

    /**
     * Opens the claimed morsel, morsel {@code ordinal} of the segment.
     */
    default void openMorsel(int ordinal) {
    }

    /**
     * The transient bytes of dictionary pages the next dictionary-filter test of the claimed morsel will hold while it
     * runs, reserved before testing under a memory limit; 0 when no untested dictionary filter applies.
     */
    default long pendingDictionaryPageBytes() {
        return 0;
    }

    /**
     * The transient bytes the next window of {@code rows} rows holds while the source produces it.
     */
    default long pendingPageBytes(int rows) {
        return 0;
    }

    /**
     * The rows the next read of the morsel produces into new storage, 0 when it produces none.
     */
    default int pendingWindowRows() {
        return 0;
    }

    /**
     * The storage the source holds at most while it reads the rows of its input into windows of its own under the
     * window budget {@code windowBytes}, see {@link #setWindowByteLimit}, when no consumer keeps a batch past the step
     * of the driver; 0 for a source of mapped pages or of another input's batches, and -1 when the source cannot bound
     * it.
     */
    default long readWindowBytes(long windowBytes) {
        return 0;
    }

    /**
     * Whether {@link #releaseSpareMemory()} has open decode storage to free when switching branches.
     */
    default boolean hasSpareMemory() {
        return false;
    }

    /**
     * Frees the memory the source keeps for later windows once the input has no more morsels.
     */
    default void releaseSpareMemory() {
    }

    default void rewindFilter() {
    }

    /**
     * Restores standard {@link BatchRuntime#BATCH_ROW_COUNT} batches after an earlier execution
     * enabled {@link #serveLongBatches()} on this source.
     */
    default void serveNormalBatches() {
    }

    /**
     * Makes the open source serve at most {@code rows} rows in a batch, where that is less than the plan's; one over
     * batches that another input produced passes them on as they are.
     */
    default void setBatchRows(int rows) {
    }

    /**
     * Sets the bytes that a stage of the pipelines that the source reads may write at once, 0 for any number.
     */
    default void setBatchByteLimit(long bytes) {
    }

    /**
     * Whether this source is a direct morsel source that can pass listed latest order through without copying.
     */
    default boolean isDirectMorselSource() {
        return false;
    }

    /**
     * Enables direct local delivery when the segment delivers to a synchronous local sink with no stages.
     */
    default void setDirectLocal() {
    }

    /**
     * Sets the storage a window may take in this execution, 0 for none.
     */
    default void setWindowByteLimit(long bytes) {
    }


    /**
     * The byte limit of {@code owner} when it is the storage of the window the source serves, whose first lease pays
     * for it with the share of the reservation the admissions kept, see {@link #aheadWindowBytes}; 0 for any other
     * owner.
     */
    default long windowByteLimit(BufferOwner owner) {
        return 0;
    }

    /**
     * The bytes a row of the next window is expected to take.
     */
    default long windowRowBytes() {
        return 0;
    }
}
