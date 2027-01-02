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

package io.questdb.griffin.batch.sort;

import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.engine.LimitBounds;
import org.jetbrains.annotations.TestOnly;

/**
 * Narrow package-scoped hooks exposing package-private sort helpers to tests without widening implementation visibility.
 */
@TestOnly
public final class SortTestHooks {
    private SortTestHooks() {
    }

    @TestOnly
    public static boolean batchMergeShouldGatherNatively(int totalRows, long stretchCount) {
        return BatchMerge.shouldGatherNatively(totalRows, stretchCount);
    }

    @TestOnly
    public static long mergeRangesAtOrBelow(long time, boolean isInputNs, boolean isOutputNs) {
        return MergeRanges.atOrBelow(time, isInputNs, isOutputNs);
    }

    @TestOnly
    public static long mergeRangesBeforeBorder(long border, boolean isInputNs, boolean isOutputNs) {
        return MergeRanges.beforeBorder(border, isInputNs, isOutputNs);
    }

    @TestOnly
    public static long mergeRangesToOutputTime(long time, boolean isInputNs, boolean isOutputNs) {
        return MergeRanges.toOutputTime(time, isInputNs, isOutputNs);
    }

    @TestOnly
    public static BatchOperator newBatchLimit(LimitBounds bounds, BatchCopier copier, int driverCount, boolean isBackward) {
        return new BatchLimit(bounds, copier, driverCount, isBackward);
    }
}
