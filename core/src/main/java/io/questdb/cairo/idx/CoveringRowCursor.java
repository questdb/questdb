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

package io.questdb.cairo.idx;

import io.questdb.cairo.sql.RowCursor;
import io.questdb.std.DirectIntList;

public interface CoveringRowCursor extends RowCursor, CoveringIndexCursor {

    /** Reads a contiguous run of sidecar ordinals within one generation, returning its relative row ids in cursor order. */
    int readRun(DirectIntList rowIds, int maxRows);

    /** Lowest address of the current run in a fixed-width column, or zero when the column needs a point read. */
    long getFixedRunAddress(int includeIdx, int type);

    void positionInRun(int row);

    long seekToLast();
}
