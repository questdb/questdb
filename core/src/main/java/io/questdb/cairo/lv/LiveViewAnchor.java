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

package io.questdb.cairo.lv;

import io.questdb.cairo.sql.Function;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The ANCHOR clause of a live view's window as its window factory compiled it: the function the anchor map dispatches
 * on, the window-input columns the anchored window partitions by, whether the anchor rises with the designated
 * timestamp, and the segment bounds a localized repair reads. The factory owns the function until the runtime takes
 * it.
 */
public final class LiveViewAnchor implements QuietCloseable {
    private final @Nullable LiveViewCheckpointAnchorPlan checkpointPlan;
    private final boolean isMonotone;
    private final IntList partitionColumnIndexes;
    private final String windowName;
    private Function function;

    public LiveViewAnchor(
            String windowName,
            Function function,
            IntList partitionColumnIndexes,
            boolean isMonotone,
            @Nullable LiveViewCheckpointAnchorPlan checkpointPlan
    ) {
        this.windowName = windowName;
        this.function = function;
        this.partitionColumnIndexes = partitionColumnIndexes;
        this.isMonotone = isMonotone;
        this.checkpointPlan = checkpointPlan;
    }

    @Override
    public void close() {
        function = Misc.free(function);
    }

    /**
     * Where the anchor's segments begin and end, or null when the anchor has no fixed boundary; see
     * {@code LiveViewCheckpointFunctionCompiler.anchorPlan}.
     */
    public @Nullable LiveViewCheckpointAnchorPlan getCheckpointPlan() {
        return checkpointPlan;
    }

    public IntList getPartitionColumnIndexes() {
        return partitionColumnIndexes;
    }

    public String getWindowName() {
        return windowName;
    }

    /**
     * Whether the anchor never decreases while the designated timestamp rises, which lets the anchor map evict the
     * partitions the frontier left behind.
     */
    public boolean isMonotone() {
        return isMonotone;
    }

    /**
     * Hands the anchor function over to the caller, which frees it; null once taken.
     */
    public Function takeFunction() {
        final Function taken = function;
        function = null;
        return taken;
    }
}
