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


package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.NativeBatch;
import io.questdb.griffin.batch.kernel.NativeGroups;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The rows that one thread hands to the kernels of a GROUP BY, see {@link GroupSpec}. A row has a place in the order of the
 * morsels and of their rows, which tells the first and the last row of a group. Rows that a scan reads backward for the
 * GROUP BY have it in the order of their table, which is the reverse.
 */
final class GroupRows implements QuietCloseable {
    private final NativeBatch batches;
    // of the rows of a call
    private final KeptBlock description;
    private final boolean isBackward;
    private boolean isOpen;
    private int morsel;
    private long morselRows;
    private boolean retainsPages;

    /**
     * {@code memory}: that of the descriptions, which stay for the next execution then, or null.
     */
    GroupRows(GroupSpec spec, @Nullable ExecutionMemory memory) {
        this.batches = new NativeBatch(spec.getRows(), spec.getDictionaryColumns(), memory);
        this.description = new KeptBlock(memory);
        this.isBackward = spec.isBackward();
    }

    @Override
    public void close() {
        isOpen = false;
        Misc.free(description);
        Misc.free(batches);
    }

    /**
     * The next rows are the first ones of morsel {@code ordinal}.
     */
    void beginMorsel(int ordinal) {
        morsel = ordinal;
        morselRows = 0;
    }

    /**
     * Describes the rows of {@code batch}, the next ones of the morsel, and returns the address of the description, see
     * {@link NativeGroups#INPUT_SIZE}, which stays until the next call.
     */
    long describe(BatchView batch) {
        final long address = description.get(NativeGroups.INPUT_SIZE, batches.getMemoryTracker());
        Unsafe.putLong(address + NativeGroups.INPUT_COLUMNS_OFFSET, batches.describe(batch, 0));
        if (retainsPages) {
            batches.findLasting(batch);
        }
        Unsafe.putLong(address + NativeGroups.INPUT_LASTING_OFFSET, retainsPages ? batches.getLasting() : 0);
        Unsafe.putLong(address + NativeGroups.INPUT_COLUMN_COUNT_OFFSET, batches.getColumnCount());
        Unsafe.putLong(address + NativeGroups.INPUT_ROWS_OFFSET, batch.getRowCount());
        final long token = ((long) morsel << Integer.SIZE) + morselRows;
        Unsafe.putLong(address + NativeGroups.INPUT_FIRST_TOKEN_OFFSET, isBackward ? ~token : token);
        morselRows += batch.getRowCount();
        return address;
    }

    /**
     * Advances the morsel row offset after a fused native pipeline pushed {@code pushedRows} rows directly.
     */
    void advanceMorselRows(long pushedRows) {
        morselRows += pushedRows;
    }

    /**
     * The un-complemented starting order token for the next rows of the active morsel.
     */
    long getFirstToken() {
        return ((long) morsel << Integer.SIZE) + morselRows;
    }

    /**
     * The morsel of the rows, or -1 before the first one.
     */
    int getMorsel() {
        return morsel;
    }

    boolean isOpen() {
        return isOpen;
    }

    /**
     * {@code retainsPages}: whether the input keeps its pages for as long as the groups, see
     * {@link BatchSource#retainsNativePages}, so that these need no copies of their texts.
     */
    void open(@Nullable MemoryTracker tracker, boolean retainsPages) {
        batches.open(tracker);
        this.retainsPages = retainsPages;
        morsel = -1;
        isOpen = true;
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        isOpen = false;
        description.release();
        return batches.release(failure);
    }
}
