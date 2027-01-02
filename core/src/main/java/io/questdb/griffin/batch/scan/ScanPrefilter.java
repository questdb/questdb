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

import io.questdb.std.DirectIntList;

/**
 * Immutable, thread-safe single-column SIMD prefilter pushed down from a terminal sink (such as
 * admission-capped {@code HashGroups} once its key set freezes) to an explicit-IO scan so
 * non-matching rows skip reading payload columns.
 */
public interface ScanPrefilter {
    /**
     * Return code of {@link #scan} when an absent column's canonical NULL matches the frozen key
     * set so every row in the window survives.
     */
    int MATCH_ALL = -2;
    /**
     * Extra trailing {@code int} slots required past {@code rows} in {@code outRows} for SIMD
     * scatter/store padding.
     */
    int OUTPUT_SLACK_INTS = 64;
    /**
     * Return code of {@link #scan} when the prefilter cannot evaluate the column (for example,
     * column type mismatch) and the caller must read all rows normally.
     */
    int UNSUPPORTED = -1;

    /**
     * Scan column index (in the scan's output metadata) tested by this prefilter.
     */
    int columnIndex();

    /**
     * Scans {@code rows} contiguous fixed-width values at {@code dataAddr} (or canonical NULL for
     * every row when {@code isAbsent} is true), writing strictly ascending surviving row offsets
     * {@code [0, rows)} into {@code outRows}. When {@code !isAbsent && rows > 0}, {@code outRows}
     * must have capacity at least {@code rows + OUTPUT_SLACK_INTS}.
     *
     * @return count {@code >= 0} of surviving offsets written to {@code outRows},
     * {@link #MATCH_ALL}, or {@link #UNSUPPORTED}
     */
    int scan(long dataAddr, long dataSize, int columnType, int rows, boolean isAbsent, DirectIntList outRows);
}
