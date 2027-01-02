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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.LateRows;
import io.questdb.griffin.batch.SegmentRows;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of a build that a join step returns by themselves, such as those of a RIGHT step that nothing matched: a further
 * phase of the rows of a segment, whose units the drivers claim once they read every row before them, see
 * {@link SegmentRows}.
 */
final class UnmatchedRows implements LateRows {
    private final JoinBuild build;
    private final int entryStage;
    private final @Nullable ExecutionMemory memory;
    private long nextUnit;

    /**
     * The rows of {@code build}, which enter the stages of a driver at {@code entryStage}, the stage after the operator of
     * the step.
     */
    UnmatchedRows(JoinBuild build, int entryStage, @Nullable ExecutionMemory memory) {
        this.build = build;
        this.entryStage = entryStage;
        this.memory = memory;
    }

    @Override
    public boolean hasExternalRows() {
        return build.getSpec().returnsBuildRows();
    }

    @Override
    public Reader newReader(int driver) {
        return new Reader(driver == 0 ? memory : null);
    }

    @Override
    public void open(SqlExecutionContext context) {
        nextUnit = 0;
    }

    final class Reader implements LateRows.Reader {
        private final JoinBuildReader reader;
        // whether the claimed unit has rows to read
        private boolean isUnitOpen;

        Reader(@Nullable ExecutionMemory memory) {
            this.reader = new JoinBuildReader(build, memory);
        }

        @Override
        public void close() {
            Misc.free(reader);
        }

        @Override
        public boolean claimNext() {
            if (nextUnit >= build.getUnitCount()) {
                return false;
            }
            reader.begin(nextUnit++);
            isUnitOpen = true;
            return true;
        }

        @Override
        public int getEntryStage() {
            return entryStage;
        }

        @Override
        public boolean next(BatchView output) {
            while (isUnitOpen) {
                isUnitOpen = reader.next(output);
                if (output.getRowCount() > 0) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public void open(BatchOpen open) throws SqlException {
            isUnitOpen = false;
            // the execution may have built the input whose rows return as they probe
            if (build.getSpec().returnsBuildRows()) {
                reader.open(open);
            }
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            return reader.release(failure);
        }
    }
}
