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

/**
 * The source of one driver of a {@link DriverSegment}, which its {@link SegmentInput} creates: it claims the morsels of
 * the input, opens each and serves its rows in batches. A source that produces the rows of a morsel into storage of its
 * own does it in windows, which the driver admits before the source produces them, so the memory a driver holds stays
 * within the share of the query. A source over another input's batches, a lane of a fan-out, produces no storage of its
 * own: its admission, window and decode hooks do nothing.
 */
interface DriverSource extends BatchSource {

    void addDecodeEvidence(ExchangeEvidence sink);

    /**
     * The byte limit of the window the source reads ahead of the one it serves, which no lease reads yet: the source
     * asks for the window after it before it published, and the admission keeps it reserved beside that one. 0 for
     * none, and for a source that asks for its next unit only once the units before it published.
     */
    default long aheadWindowBytes() {
        return 0;
    }

    /**
     * Claims the next morsel of the input, of at most {@code maxRows} rows; false when the input has no more rows.
     */
    boolean claimNext(int maxRows);

    /**
     * The rows of the claimed morsel that the source reads, whose storage the delivery admits before the driver produces
     * them; 0 for a morsel that is a batch another input produced, which takes no admission.
     */
    int claimedRows();

    /**
     * Ends the current morsel: the storage its published batches still read stays with them.
     */
    void finishFrame();

    /**
     * Lets go of the transient memory the source keeps for the next window of its morsel.
     */
    void forgetPages();

    int getBatchRows();

    /**
     * Whether the batches of the morsel read storage of the source, which {@link #finishFrame} leaves with them.
     */
    boolean isHeld();

    /**
     * Lowers the rows of the next window to {@code rows}, at least a batch.
     */
    void limitWindow(int rows);

    void openMorsel();

    /**
     * The transient bytes the next window of {@code rows} rows holds while the source produces it.
     */
    long pendingPageBytes(int rows);

    /**
     * The rows the next read of the morsel produces into new storage, 0 when it produces none.
     */
    int pendingWindowRows();

    /**
     * The storage the source holds at most while it reads the rows of its input into windows of its own under the
     * window budget {@code windowBytes}, see {@link #setWindowByteLimit}, when no consumer keeps a batch past the step
     * of the driver; 0 for a source of mapped pages or of another input's batches, and -1 when the source cannot bound
     * it.
     */
    long readWindowBytes(long windowBytes);

    /**
     * Frees the memory the source keeps for later windows once the input has no more morsels.
     */
    void releaseSpareMemory();

    void rewindFilter();

    void setBatchRows(int rows);

    /**
     * Sets the storage a window may take in this execution, 0 for none.
     */
    void setWindowByteLimit(long bytes);

    /**
     * The rows the source served since the last call.
     */
    long takeServedRows();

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
    long windowRowBytes();
}
