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

package io.questdb.griffin.batch.scan;


import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.RetainedRows;

/**
 * Reads the located columns of retained rows by their locators, a batch at a time, for one thread; the {@link RetainedRows}
 * that made it owns it.
 */
public interface RowFetch {
    /**
     * Adds {@code count} rows to the next batch, which takes {@link BatchRuntime#BATCH_ROW_COUNT} at most: those whose
     * locators are the values of {@code ids}, a LONG column, from row {@code from} on, plus {@code offset}, see
     * {@link RetainedRows#LOCATOR_OFFSET}. They come in any order, and a row may repeat.
     */
    void add(ColumnView ids, long offset, int from, int count);

    /**
     * Reads the rows added into {@code output}, in their order: into the memory that it has for the columns of a Rust
     * operator, see {@link BatchView#getNativeOutputs}. The columns of a fetch that appends lie there behind those that the
     * consumer wrote for the same rows, see {@link RetainedRows#newFetch}. The consumer then has the columns of the output
     * read them, see {@link #publish}.
     * <p>
     * A fetch that waits for reads under a task-wait sink registers its wait with the sink and throws
     * {@link io.questdb.griffin.QueryPendingException}: the caller calls it again once the wait fires, with the same output,
     * which continues it, see {@link #isPending}, and calls no other fetch of the rows meanwhile. A fetch without a sink waits
     * in place.
     */
    void fetch(BatchView output);

    /**
     * The bytes of memory the fetch holds besides the batch as its last fetch returned: its lists of the rows, and the windows
     * that read the located values back, which it keeps for the fetches after it. A consumer that sizes its batches by the
     * bytes of their rows counts them, so that a batch and its read-back take no more than the batch's share of the query's
     * memory.
     */
    long getHeldBytes();

    /**
     * The bytes that the lists of the fetch take for a row of a batch, which size the first one.
     */
    long getListBytes();

    /**
     * The bytes that a copy of the values of a row takes on average, as far as mapped pages tell, or 0. A batch whose rows lie
     * in one frame refers to its pages and takes less, which tells nothing about the next one.
     */
    long getRowBytes();

    /**
     * Whether a fetch waited, whose rows are those of the next call.
     */
    boolean isPending();

    /**
     * Has {@code column}, a column of the output of the last fetch, read published column {@code c} of the retained rows, which
     * these locate, see {@link RetainedRows#isLocated}.
     */
    void publish(int c, ColumnView column);

    /**
     * Discards pending added rows and any temporary buffers allocated during a failed fetch so the caller can retry with fewer rows.
     */
    default void reset(BatchView output) {
        throw new UnsupportedOperationException();
    }
}
