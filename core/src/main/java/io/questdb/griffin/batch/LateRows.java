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

import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Rows that a stage of the drivers of a segment puts out once the drivers read every row before them, such as those of a
 * RIGHT join that nothing matched: a further phase of the rows of the segment, see {@link SegmentRows}. The drivers claim
 * them in units, each a morsel of the segment, and pass them to the stages after that one.
 */
public interface LateRows {
    /**
     * Whether these late rows come from another input (such as unmatched rows of a RIGHT/FULL join), so total output
     * rows can exceed the bound derived from the segment's own input and stages.
     */
    default boolean hasExternalRows() {
        return true;
    }

    /**
     * Whether one driver alone reads these late rows (e.g. a single final bucket unit), so the scheduler wakes at most
     * one waiting driver when this phase opens.
     */
    default boolean isSolo() {
        return false;
    }

    /**
     * The reader of driver {@code driver}.
     */
    Reader newReader(int driver);

    /**
     * Opens the rows for the execution of {@code context}, before the stages of any driver.
     */
    void open(SqlExecutionContext context) throws SqlException;

    /**
     * Adds what the late rows measured in the open execution to {@code sink}, see {@link ExchangeEvidence}.
     */
    default void readEvidence(ExchangeEvidence sink) {
    }

    /**
     * Ends the execution, once the drivers released their stages and readers.
     */
    default @Nullable Throwable release(@Nullable Throwable failure) {
        return failure;
    }

    /**
     * Seeds any shared first-observation coordinator from {@code scan} on the owner thread before drivers start.
     */
    default void seedFirstObservation(MorselScan scan) {
    }

    /**
     * Tells how many drivers may read the rows of the open execution, before the first of them opens. The others may open
     * once that one runs, or never.
     */
    default void setDriverCount(int driverCount) {
    }

    /**
     * Tells that the first driver leads the others: it reads the rows alone from the first one on. With false they join it:
     * they read the rows behind its last morsel, which it may still be in, once the call returned.
     */
    default void setLeading(boolean isLeading) {
    }

    interface Reader extends QuietCloseable {
        /**
         * Claims the next unit of the rows, one driver at a time; false when none is left.
         */
        boolean claimNext();

        /**
         * The stage of the drivers that the rows enter, the one after the stage that puts them out.
         */
        int getEntryStage();

        /**
         * Writes the next batch of the claimed unit to {@code output}, that of the stage before {@link #getEntryStage()},
         * and returns whether there is one.
         */
        boolean next(BatchView output);

        void open(BatchOpen open) throws SqlException;

        @Nullable Throwable release(@Nullable Throwable failure);
    }
}
