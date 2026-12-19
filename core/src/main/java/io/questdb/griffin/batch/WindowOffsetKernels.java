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

import io.questdb.cairo.ColumnType;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.WindowValueKernels.COUNT;
import static io.questdb.griffin.batch.WindowValueKernels.RING;

/**
 * The offset families: lag(x, k, default) and lead(x, k, default), the value of the row k rows before or after the
 * current one in its partition, the default where there is none; with IGNORE NULLS, of the k-th row before or after it
 * whose value is not NULL. Offset 0 is the current row's value, as legacy returns it under either NULLS clause. The
 * frame clause does not apply. lead() reads rows after the current one, so it streams only offset 0, and it traverses
 * a sorted window backward, as legacy evaluates it as lag() over the reversed rows.
 */
final class WindowOffsetKernels {
    private WindowOffsetKernels() {
    }

    /**
     * lag(), which a streamed partition evaluates over a ring of its last k values, or of its last k values that are
     * not NULL.
     */
    static class Lag extends Offset {
        Lag(int type, long offset, boolean isIgnoreNulls) {
            super(type, offset, isIgnoreNulls);
        }

        @Override
        void evaluateOffset(Run run) {
            final long ordinals = run.ordinals;
            if (!isIgnoreNulls) {
                for (int p = run.lo; p < run.hi; p++) {
                    final int ordinal = ordinal(ordinals, p);
                    final long target = run.results + ((long) ordinal << shift);
                    if (p - run.lo >= offset) {
                        WindowValues.copy(width, run.values + ((long) ordinal(ordinals, (int) (p - offset)) << shift), target);
                    } else {
                        writeDefault(run.rowValue, ordinal, target);
                    }
                }
                return;
            }
            // the positions of the run's values that are not NULL
            int count = 0;
            for (int p = run.lo; p < run.hi; p++) {
                final int ordinal = ordinal(ordinals, p);
                final long target = run.results + ((long) ordinal << shift);
                if (count >= offset) {
                    final int source = Unsafe.getInt(run.scratch + ((count - offset) << 2));
                    WindowValues.copy(width, run.values + ((long) ordinal(ordinals, source) << shift), target);
                } else {
                    run.rowValue.write(ordinal, target);
                }
                if (!WindowValues.isNull(tag, run.values + ((long) ordinal << shift))) {
                    Unsafe.putInt(run.scratch + ((long) count++ << 2), p);
                }
            }
        }

        @Override
        public boolean isBackward() {
            return false;
        }
    }

    /**
     * An ordinary streamed LAG with an eight-byte value and an implicit NULL default keeps its previous word.
     */
    static final class PreviousLong extends Lag {
        PreviousLong(int type) {
            super(type, 1, false);
        }

        @Override
        public void initialize(long state) {
            WindowValues.putNull(tag, state);
        }

        @Override
        public int stateSize() {
            return Long.BYTES;
        }

        @Override
        void streamOffset(Batch batch, long output) {
            for (int row = 0; row < batch.count; row++) {
                final long index = (long) row << 3;
                final long state = Unsafe.getLong(batch.states + index) + batch.offset;
                Unsafe.putLong(output + index, Unsafe.getLong(state));
                Unsafe.putLong(state, Unsafe.getLong(batch.values + index));
            }
        }
    }

    /**
     * lead(), whose positive offset reads a cached partition in reverse. Offset zero reads the current row.
     */
    static final class Lead extends Offset {
        Lead(int type, long offset, boolean isIgnoreNulls) {
            super(type, offset, isIgnoreNulls);
        }

        @Override
        void evaluateOffset(Run run) {
            final long ordinals = run.ordinals;
            if (!isIgnoreNulls) {
                for (int p = run.lo; p < run.hi; p++) {
                    final int ordinal = ordinal(ordinals, p);
                    final long target = run.results + ((long) ordinal << shift);
                    if (run.hi - p > offset) {
                        WindowValues.copy(width, run.values + ((long) ordinal(ordinals, (int) (p + offset)) << shift), target);
                    } else {
                        run.rowValue.write(ordinal, target);
                    }
                }
                return;
            }
            int total = 0;
            for (int p = run.lo; p < run.hi; p++) {
                if (!WindowValues.isNull(tag, run.values + ((long) ordinal(ordinals, p) << shift))) {
                    Unsafe.putInt(run.scratch + ((long) total++ << 2), p);
                }
            }
            // the values that are not NULL up to the current row
            long count = 0;
            for (int p = run.lo; p < run.hi; p++) {
                final int ordinal = ordinal(ordinals, p);
                final long target = run.results + ((long) ordinal << shift);
                if (!WindowValues.isNull(tag, run.values + ((long) ordinal << shift))) {
                    count++;
                }
                final long index = count + offset - 1;
                if (index < total) {
                    final int source = Unsafe.getInt(run.scratch + (index << 2));
                    WindowValues.copy(width, run.values + ((long) ordinal(ordinals, source) << shift), target);
                } else {
                    run.rowValue.write(ordinal, target);
                }
            }
        }

        @Override
        public boolean isBackward() {
            return offset > 0;
        }
    }

    abstract static class Offset implements WindowKernel {
        boolean readsDefaultFirst;
        final boolean isIgnoreNulls;
        final long offset;
        final int shift;
        final int tag;
        final int width;

        Offset(int type, long offset, boolean isIgnoreNulls) {
            this.tag = ColumnType.tagOf(type);
            this.width = WindowValues.widthOf(type);
            this.shift = ColumnType.pow2SizeOf(type);
            this.offset = offset;
            this.isIgnoreNulls = isIgnoreNulls;
        }

        static int ordinal(long ordinals, int position) {
            return Unsafe.getInt(ordinals + ((long) position << 2));
        }

        @Override
        public final void evaluate(Run run) {
            if (offset > 0) {
                evaluateOffset(run);
                return;
            }
            for (int p = run.lo; p < run.hi; p++) {
                final long ordinal = ordinal(run.ordinals, p);
                WindowValues.copy(width, run.values + (ordinal << shift), run.results + (ordinal << shift));
            }
        }

        @Override
        public boolean readsPeers() {
            return false;
        }

        @Override
        public int scratchSize() {
            // the positions of the run's values that are not NULL
            return isIgnoreNulls && offset > 0 ? Integer.BYTES : 0;
        }

        @Override
        public final int stream(Batch batch, long output) {
            if (offset > 0) {
                streamOffset(batch, output);
            } else {
                // offset 0 is the current row's value under either NULLS clause
                Unsafe.copyMemory(batch.values, output, (long) batch.count << shift);
            }
            return batch.count;
        }

        /** An unpartitioned offset reads a missing value's default before its current argument. */
        boolean prepareDefault(WindowRowValue value, BatchView row, long state, long output) {
            if (Unsafe.getLong(state + COUNT) < offset) {
                value.of(row);
                value.write(0, output);
                return value.resolve() != 0;
            }
            return true;
        }

        abstract void evaluateOffset(Run run);

        @Override
        public void initialize(long state) {
            Unsafe.putLong(state + COUNT, 0);
            WindowRing.initialize(state + RING);
        }

        @Override
        public int stateSize() {
            return offset == 0 ? 0 : RING + WindowRing.SIZE;
        }

        // LAG walks forward and a cached LEAD walks backward. Both keep the last offset values in that traversal.
        void streamOffset(Batch batch, long output) {
            final boolean singleEntry = offset == 1 && !isIgnoreNulls;
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3)) + batch.offset;
                final long ring = state + RING;
                final long count = Unsafe.getLong(state + COUNT);
                final long target = output + ((long) i << shift);
                final long value = batch.values + ((long) i << shift);
                if (singleEntry && count > 0) {
                    WindowRing.replaceSingleEntry(ring, width, count, value, target);
                    Unsafe.putLong(state + COUNT, count + 1);
                    continue;
                }
                if (count >= offset) {
                    WindowValues.copy(width, WindowRing.addressOf(ring, width, count - offset), target);
                } else if (!batch.defaultPrepared) {
                    writeDefault(batch.rowValue, batch.inputRow(i), target);
                }
                if (!isIgnoreNulls || !WindowValues.isNull(tag, value)) {
                    WindowValues.copy(width, value, WindowRing.append(ring, batch.heap, width, count));
                    Unsafe.putLong(state + COUNT, count + 1);
                    WindowRing.dropBefore(ring, count + 1 - offset);
                }
            }
        }

        final void writeDefault(@Nullable WindowRowValue rowValue, int row, long target) {
            if (rowValue == null) {
                // A delayed LAST_VALUE returns NULL before its frame contains a row.
                WindowValues.putNull(tag, target);
            } else {
                rowValue.write(row, target);
            }
        }
    }
}
