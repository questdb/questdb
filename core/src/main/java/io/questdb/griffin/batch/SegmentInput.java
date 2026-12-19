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

import io.questdb.griffin.SqlException;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * What the drivers of a {@link DriverSegment} read, which the segment owns: a scan of a table, whose morsels the drivers
 * claim, see {@link ScanInput}, or the batches of one serial input, which lanes claim in turn, see {@link FanOutInput}.
 * The input opens and releases with each execution of the segment and creates the source of each driver once.
 */
interface SegmentInput extends QuietCloseable {

    /**
     * Opens the input for an execution, as steps of {@code open}, before the segment opens its drivers.
     */
    void beginOpen(BatchOpen open) throws SqlException;

    /**
     * The rows of the input when its snapshot tells them without counting, see {@link BatchSource#calculateSize()}.
     */
    long calculateSize();

    /**
     * The source of the segment's driver {@code driver}, which the driver owns.
     */
    DriverSource newDriverSource(int driver);

    /**
     * Ends the execution's read of the input, after its drivers stopped, and returns {@code failure} with the failure
     * to release folded in.
     */
    @Nullable Throwable release(@Nullable Throwable failure);

    long reportedSize();

    /**
     * Stops the work the input does for the drivers: a serial input stops producing.
     */
    void stop();
}
