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

import io.questdb.griffin.batch.DriverSource;
import io.questdb.std.MemoryTracker;
import org.jetbrains.annotations.Nullable;

/**
 * The source of one driver of a {@link MorselScan}: it claims a morsel of the scan, opens it and serves its rows in
 * batches, see {@link DriverSource}.
 */
public interface MorselReader extends DriverSource {

    /**
     * Detaches any late filter bound through {@link #openLateFilter}.
     */
    default void closeLateFilter() {
    }

    /**
     * Makes the reader test the rows of the Parquet morsels it decodes in windows on their dictionaries, for the filter
     * of the first predicate over the scan, see {@link DictionaryConjuncts}. Pass null to detach.
     */
    default void openDictionaries(@Nullable DictionaryConjuncts conjuncts) {
        // a reader of native frames alone has none
    }

    /**
     * Attaches a secondary Stage-1 dictionary filter (e.g. a static WHERE filter after a Stage-0
     * {@code DynamicFilterOperator} or late-split early filter) whose tests chain onto Stage 0's kept bitmap.
     */
    default void openSecondaryDictionaries(@Nullable DictionaryConjuncts conjuncts) {
    }

    /**
     * Makes {@code filter}, the filter of the first predicate over the scan, choose the rows of the windows whose other
     * columns the reader reads after the filter's, where it reads a window in two phases, see {@link LateFilterSource};
     * its rows take memory of {@code memoryTracker}.
     */
    void openLateFilter(LateFilterRows filter, @Nullable MemoryTracker memoryTracker);
}
