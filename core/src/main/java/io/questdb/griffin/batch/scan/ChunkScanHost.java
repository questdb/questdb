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

import io.questdb.cairo.read.FileReadQueue;
import io.questdb.std.IntHashSet;
import org.jetbrains.annotations.Nullable;

/**
 * Shared explicit-IO row-group scan host for {@link ChunkReads} and {@link ChunkStorage},
 * implemented by both {@link IoTableScan} and {@link IoParquetScan}.
 */
interface ChunkScanHost {

    @Nullable IntHashSet earlyColumns();

    int getExecutionGeneration();

    long getGapBytes();

    FileReadQueue getQueue();

    long holdRowGroup(long bytes);

    boolean isRowGroupMemoryTight(long bytes);

    void leaveRowGroup(long bytes);

    void leaveRowGroup(long bytes, int generation);

    void recordFullyReadColumns(int fileIndex, boolean isAllRead, IntHashSet columns);

    ChunkStorage takeChunkStorage();
}
