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

import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The ranking families: row_number(), rank() and dense_rank(), over the positions of a partition's rows in the window's
 * order and the peer groups of its ORDER BY keys. Without ORDER BY every row of a partition is a peer of every other.
 */
final class WindowRankingKernels {
    private WindowRankingKernels() {
    }

    /**
     * rank() and dense_rank(): the position of the first peer of the row, or the count of the peer groups up to the
     * row's, 1 without ORDER BY. Each partition keeps its count, its last rank and the
     * keys of its last row.
     */
    static final class Rank implements WindowKernel {
        static final int COUNT = 0;
        static final int KEYS = 2 * Long.BYTES;
        static final int RANK = Long.BYTES;
        private final boolean isDense;
        // null without ORDER BY
        private final @Nullable WindowPeerKeys keys;

        Rank(boolean isDense, @Nullable WindowPeerKeys keys) {
            this.isDense = isDense;
            this.keys = keys;
        }

        int peerKeyBytes() {
            assert keys != null;
            return keys.getWidth();
        }

        @Override
        public void initialize(long state) {
            assert keys != null;
            Unsafe.putLong(state + COUNT, 0);
        }

        @Override
        public int stateSize() {
            return keys == null ? 0 : KEYS + ((Math.max(Integer.BYTES, keys.getWidth()) + 7) & ~7);
        }

        @Override
        public int stream(Batch batch, long output) {
            if (keys == null) {
                for (int i = 0; i < batch.count; i++) {
                    Unsafe.putLong(output + ((long) i << 3), 1);
                }
                return batch.count;
            }
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3));
                final long count = Unsafe.getLong(state + COUNT) + 1;
                final boolean isPeer = count > 1 && keys.isPeer(batch.input, batch.inputLo + i, state + KEYS);
                keys.store(batch.input, batch.inputLo + i, state + KEYS);
                long rank = 1;
                if (count > 1) {
                    rank = Unsafe.getLong(state + RANK);
                    if (!isPeer) {
                        rank = isDense ? rank + 1 : count;
                    }
                }
                Unsafe.putLong(state + COUNT, count);
                Unsafe.putLong(state + RANK, rank);
                Unsafe.putLong(output + ((long) i << 3), rank);
            }
            return batch.count;
        }
    }

    /**
     * The position of the row in its partition, from 1: row_number() and a running count(*).
     */
    static final class RowNumber implements WindowAccumulatorGroup.Member {
        @Override
        public void initialize(long state) {
            Unsafe.putLong(state, 0);
        }

        @Override
        public int stateSize() {
            return Long.BYTES;
        }

        @Override
        public WindowAccumulatorGroup.Family sharedFamily() {
            return WindowAccumulatorGroup.Family.ROW_COUNT;
        }

        @Override
        public int stream(Batch batch, long output) {
            return stream(batch, output, null, 0);
        }

        @Override
        public int stream(Batch batch, long output, @Nullable WindowAccumulatorGroup group, int projectionLo) {
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3));
                final long number = Unsafe.getLong(state) + 1;
                Unsafe.putLong(state, number);
                Unsafe.putLong(output + ((long) i << 3), number);
                if (group != null) {
                    group.write(state, ((long) projectionLo + i) << 3);
                }
            }
            return batch.count;
        }

        @Override
        public void write(long state, long output) {
            Unsafe.putLong(output, Unsafe.getLong(state));
        }
    }
}
