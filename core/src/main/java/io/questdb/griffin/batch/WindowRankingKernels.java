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

import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The ranking families: row_number(), rank(), dense_rank(), percent_rank(), cume_dist() and ntile(n), over the
 * positions of a partition's rows in the window's order and the peer groups of its ORDER BY keys. Without ORDER BY
 * every row of a partition is a peer of every other. The distribution families read whole partitions, so they never
 * stream, as legacy evaluates them in two passes.
 */
final class WindowRankingKernels {
    private WindowRankingKernels() {
    }

    private static void writeLong(WindowKernel.Run run, int position, long value) {
        Unsafe.putLong(run.results + ((long) Unsafe.getInt(run.ordinals + ((long) position << 2)) << 3), value);
    }

    private static void writeDouble(WindowKernel.Run run, int position, double value) {
        Unsafe.putDouble(run.results + ((long) Unsafe.getInt(run.ordinals + ((long) position << 2)) << 3), value);
    }

    /**
     * cume_dist(): the share of the partition's rows up to the last peer of the row, 1.0 without ORDER BY, which
     * streams.
     */
    static final class CumeDist extends Distribution {
        CumeDist(boolean isOrdered) {
            super(isOrdered, 1.0);
        }

        @Override
        public void evaluate(WindowKernel.Run run) {
            final int lo = run.lo;
            final int hi = run.hi;
            if (!isOrdered) {
                for (int p = lo; p < hi; p++) {
                    writeDouble(run, p, 1.0);
                }
                return;
            }
            final double rows = hi - lo;
            int group = lo;
            for (int p = lo + 1; p <= hi; p++) {
                if (p == hi || Unsafe.getInt(run.peers + ((long) p << 2)) != 0) {
                    final double value = (double) (p - lo) / rows;
                    for (int q = group; q < p; q++) {
                        writeDouble(run, q, value);
                    }
                    group = p;
                }
            }
        }
    }

    /**
     * ntile(n): the bucket of the row's position among n buckets of the partition, the first of which take a row more
     * than the others when the rows do not divide evenly.
     */
    static final class Ntile extends Distribution {
        private final long buckets;

        Ntile(long buckets) {
            super(false, Double.NaN);
            this.buckets = buckets;
        }

        @Override
        public void evaluate(WindowKernel.Run run) {
            final long rows = run.hi - run.lo;
            final long size = rows / buckets;
            final long remainder = rows % buckets;
            final long threshold = remainder * (size + 1);
            for (int p = run.lo; p < run.hi; p++) {
                final long number = p - run.lo + 1;
                writeLong(run, p, number <= threshold ? (number - 1) / (size + 1) + 1 : (number - threshold - 1) / size + 1 + remainder);
            }
        }
    }

    /**
     * percent_rank(): {@code (rank - 1) / (rows - 1)}, 0.0 for a partition of one row and without ORDER BY, which
     * streams.
     */
    static final class PercentRank extends Distribution {
        PercentRank(boolean isOrdered) {
            super(isOrdered, 0.0);
        }

        @Override
        public void evaluate(WindowKernel.Run run) {
            final int lo = run.lo;
            final int hi = run.hi;
            final long rows = hi - lo;
            long rank = 1;
            for (int p = lo; p < hi; p++) {
                if (isOrdered && Unsafe.getInt(run.peers + ((long) p << 2)) != 0) {
                    rank = p - lo + 1;
                }
                writeDouble(run, p, rows <= 1 ? 0.0 : (double) (rank - 1) / (double) (rows - 1));
            }
        }
    }

    /**
     * rank() and dense_rank(): the position of the first peer of the row, or the count of the peer groups up to the
     * row's, 1 without ORDER BY. Each partition keeps its count and last rank. A stream copies the previous keys,
     * and a cached pass keeps the previous ordinal to compare keys in the retained columns.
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
        public void evaluate(Run run) {
            if (keys == null) {
                for (int p = run.lo; p < run.hi; p++) {
                    writeLong(run, p, 1);
                }
                return;
            }
            long rank = 0;
            long dense = 0;
            for (int p = run.lo; p < run.hi; p++) {
                if (Unsafe.getInt(run.peers + ((long) p << 2)) != 0) {
                    rank = p - run.lo + 1;
                    dense++;
                }
                writeLong(run, p, isDense ? dense : rank);
            }
        }

        @Override
        public void initialize(long state) {
            assert keys != null;
            Unsafe.putLong(state + COUNT, 0);
        }

        @Override
        public boolean isBackward() {
            return false;
        }

        @Override
        public boolean readsPeers() {
            return keys != null;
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
                final long state = Unsafe.getLong(batch.states + ((long) i << 3)) + batch.offset;
                final long count = Unsafe.getLong(state + COUNT) + 1;
                final boolean peer;
                if (batch.retained != null) {
                    final int index = batch.retainedLo + i;
                    final int row = batch.retainedOrdinals == 0 ? index : Unsafe.getInt(batch.retainedOrdinals + ((long) index << 2));
                    peer = count > 1 && batch.retained.isPeer(keys, Unsafe.getInt(state + KEYS), row);
                    Unsafe.putInt(state + KEYS, row);
                } else {
                    peer = count > 1 && keys.isPeer(batch.input, batch.inputLo + i, state + KEYS);
                    keys.store(batch.input, batch.inputLo + i, state + KEYS);
                }
                long rank = 1;
                if (count > 1) {
                    rank = Unsafe.getLong(state + RANK);
                    if (!peer) {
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
        public void evaluate(Run run) {
            for (int p = run.lo; p < run.hi; p++) {
                writeLong(run, p, p - run.lo + 1);
            }
        }

        @Override
        public void initialize(long state) {
            Unsafe.putLong(state, 0);
        }

        @Override
        public boolean isBackward() {
            return false;
        }

        @Override
        public boolean readsPeers() {
            return false;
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
                final long state = Unsafe.getLong(batch.states + ((long) i << 3)) + batch.offset;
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

    /**
     * A family that reads the whole partition, which legacy evaluates in two passes; without ORDER BY, where every row
     * is a peer of every other, a distribution but ntile() is a constant, which streams.
     */
    private abstract static class Distribution implements WindowKernel {
        final boolean isOrdered;
        // the value of every row without ORDER BY, NaN for a family that reads the partition's rows even so
        private final double unordered;

        Distribution(boolean isOrdered, double unordered) {
            this.isOrdered = isOrdered;
            this.unordered = unordered;
        }

        @Override
        public void initialize(long state) {
            throw new AssertionError("a distribution of a partition does not stream");
        }

        @Override
        public boolean isBackward() {
            return false;
        }

        @Override
        public boolean readsPeers() {
            return isOrdered;
        }

        @Override
        public int stateSize() {
            return 0;
        }

        @Override
        public int stream(Batch batch, long output) {
            assert !isOrdered && !Double.isNaN(unordered) : "a distribution of a partition does not stream";
            for (int i = 0; i < batch.count; i++) {
                Unsafe.putDouble(output + ((long) i << 3), unordered);
            }
            return batch.count;
        }
    }
}
