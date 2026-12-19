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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameState;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The time frames of a table's snapshot, which the readers of the drivers of an execution share, see
 * {@link FrameTable}: every frame is known once the rows open, and a reader that reaches a frame whose partition
 * another driver is still opening waits for it.
 */
final class SharedFrameRows extends FrameRows {
    private final FrameTable snapshot;
    private final SharedOpen.Hold<SqlExecutionContext> snapshotHold;
    private @Nullable ConcurrentTimeFrameState frames;

    /**
     * Takes {@code scan}.
     */
    SharedFrameRows(CairoConfiguration configuration, TableScan scan) {
        super(configuration, scan);
        this.snapshot = new FrameTable(scan);
        this.snapshotHold = snapshot.newHold();
    }

    @Override
    public void close() {
        Misc.free(ends);
        Misc.free(snapshot);
    }

    @Override
    PageFrameAddressCache addressCache() {
        return frames.getAddressCache();
    }

    @Override
    boolean extend() {
        return false;
    }

    @Override
    void openRows(BatchOpen open) throws SqlException {
        final SqlExecutionContext context = open.getExecutionContext();
        snapshotHold.attach(context);
        frames = snapshot.frames();
        ends.setMemoryTracker(context.getMemoryTracker());
        ends.reopen();
        long total = 0;
        for (int i = 0, n = frames.getFrameCount(); i < n; i++) {
            total = Math.addExact(total, frames.getFrameRowCounts().get(i));
            ends.add(total);
        }
    }

    @Override
    void prepareFrame(int frame) {
        if (!frames.tryEnsurePartitionOpened(frames.getFramePartitionIndexes().get(frame))) {
            throw QueryPendingException.INSTANCE;
        }
    }

    @Override
    @Nullable Throwable releaseRows(@Nullable Throwable failure) {
        frames = null;
        failure = snapshotHold.detach(failure);
        return Misc.freeBestEffort(failure, ends);
    }
}
