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

import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of the branches of a UNION ALL, each branch to its end, in order: the plan describes consecutive UNION ALL
 * branches with no stage between them as one list of branches, see {@link ConcatDescriptor}. The branch after the one
 * the consumer reads may start its scan ahead, see {@link BatchSource#startScanAhead()}. Owns the branches.
 */
public final class BatchUnionAllSource implements BatchSource {
    private final ObjList<BatchSource> branches;
    // the rows the consumer still reads, which the branch it reads takes
    private long demand = Long.MAX_VALUE;
    private int index;
    private int nextToStart;

    public BatchUnionAllSource(ObjList<BatchSource> branches) {
        this.branches = branches;
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        index = 0;
        nextToStart = 1;
        for (int i = 0, n = branches.size(); i < n; i++) {
            final BatchSource branch = branches.getQuick(i);
            if (open.isPending()) {
                open.then(branch::beginOpen);
            } else {
                branch.beginOpen(open);
            }
        }
    }

    @Override
    public long calculateSize() {
        return size(true);
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeObjListBestEffort(null, branches);
        branches.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public boolean hasDeferredProjection() {
        for (int i = 0, n = branches.size(); i < n; i++) {
            if (branches.getQuick(i).hasDeferredProjection()) {
                return true;
            }
        }
        return false;
    }

    @Override
    public void demand(long rows) {
        demand = rows;
    }

    @Override
    public @Nullable BatchView next() {
        while (index < branches.size()) {
            if (nextToStart == index + 1 && nextToStart < branches.size()) {
                branches.getQuick(nextToStart++).startScanAhead();
            }
            final BatchSource branch = branches.getQuick(index);
            branch.demand(demand);
            final BatchView batch = branch.next();
            if (batch != null) {
                return batch;
            }
            index++;
        }
        return null;
    }

    @Override
    public @Nullable BatchView nextBuffered() {
        return index < branches.size() ? branches.getQuick(index).nextBuffered() : null;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        for (int i = 0, n = branches.size(); i < n; i++) {
            failure = BatchSource.releaseSafely(branches.getQuick(i), failure);
        }
        demand = Long.MAX_VALUE;
        return failure;
    }

    @Override
    public long reportedSize() {
        return size(false);
    }

    @Override
    public void finishRead() {
        for (int i = 0, n = branches.size(); i < n; i++) {
            branches.getQuick(i).finishRead();
        }
    }

    @Override
    public void stop() {
        for (int i = 0, n = branches.size(); i < n; i++) {
            branches.getQuick(i).stop();
        }
    }

    private long size(boolean calculate) {
        long size = 0;
        for (int i = 0, n = branches.size(); i < n; i++) {
            final BatchSource branch = branches.getQuick(i);
            size = BatchSource.unionSize(size, calculate ? branch.calculateSize() : branch.reportedSize());
        }
        return size;
    }
}
