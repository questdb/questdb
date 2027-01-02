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

package io.questdb.griffin.batch.window;

import io.questdb.cairo.lv.LiveViewStatePageReader;
import io.questdb.cairo.lv.LiveViewStatePageWriter;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.std.Unsafe;

/**
 * Legacy stores the packed ORDER BY values, rank, and the ordinal of the next row.
 * The kernel keeps the number of rows already seen. An anchor reset is followed by a row
 * before a checkpoint can observe the partition again.
 */
final class LiveViewKernelCheckpointRank implements LiveViewKernelCheckpoint {
    private final int keyBytes;

    LiveViewKernelCheckpointRank(WindowRankingKernels.Rank kernel) {
        keyBytes = kernel.peerKeyBytes();
    }

    @Override
    public int formatVersion() {
        return 1;
    }

    @Override
    public void freeze(LiveViewStatePageWriter sink, long state) {
        for (int i = 0; i < keyBytes; i++) {
            sink.putByte(Unsafe.getByte(state + WindowRankingKernels.Rank.KEYS + i));
        }
        sink.putLong(Unsafe.getLong(state + WindowRankingKernels.Rank.RANK));
        sink.putLong(Unsafe.getLong(state + WindowRankingKernels.Rank.COUNT) + 1);
    }

    @Override
    public boolean isDirtyTracked() {
        return false;
    }

    @Override
    public void reset(long state) {
        Unsafe.putLong(state + WindowRankingKernels.Rank.COUNT, 0);
    }

    @Override
    public long restore(LiveViewStatePageReader source, long offset, long state, GroupByAllocator heap) {
        for (int i = 0; i < keyBytes; i++) {
            Unsafe.putByte(state + WindowRankingKernels.Rank.KEYS + i, source.getByte(offset++));
        }
        Unsafe.putLong(state + WindowRankingKernels.Rank.RANK, source.getLong(offset));
        Unsafe.putLong(state + WindowRankingKernels.Rank.COUNT, source.getLong(offset + Long.BYTES) - 1);
        return offset + 2 * Long.BYTES;
    }
}
