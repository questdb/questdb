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

import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.orderby.SortKeyType;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;

final class BatchKeySort implements QuietCloseable {
    static final int VAR_KEY_OFFSET = 24;
    private static final int BREAKER_ROW_MASK = 16_383;
    // the tasks that sort the buckets of a large sort, for an execution of several drivers
    private final @Nullable ParallelBuckets parallelBuckets;
    private final RadixSort radix = new RadixSort();
    private final long sortStepCount;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private SqlExecutionContext context;
    private int entrySize;
    // the bucket tasks opened for the execution, at its first sort that can run them
    private boolean isParallelOpen;
    private boolean isVariable;
    private int keyLongs;
    private int longsPerEntry;
    private int maxRadixWord;

    /**
     * {@code workers}: the drivers of the execution, which sort the buckets of a large sort in parallel when it runs
     * several.
     */
    BatchKeySort(long sortStepCount, int workers) {
        this.sortStepCount = sortStepCount;
        this.parallelBuckets = workers > 1 ? new ParallelBuckets(Math.min(256, workers)) : null;
    }

    /**
     * Ends the sorts of an execution; the sort opens again for the next one.
     */
    @Override
    public void close() {
        if (isParallelOpen) {
            isParallelOpen = false;
            parallelBuckets.tasks.release();
        }
        circuitBreaker = null;
        context = null;
    }

    void open(SortKeyType keyType, SqlExecutionContext context) {
        this.context = context;
        isVariable = keyType.isVariable();
        entrySize = keyType.entrySize();
        longsPerEntry = entrySize / Long.BYTES;
        keyLongs = keyType.keyLength() / Long.BYTES;
        maxRadixWord = isVariable ? 1 : longsPerEntry - 1;
    }

    void sort(long base, long count, MemoryCARW keyHeap, SqlExecutionCircuitBreaker breaker, boolean parallel) {
        circuitBreaker = breaker;
        if (isVariable && keyHeap.getAppendOffset() > 0) {
            // the native routine reads key tails by address
            final long heapAddress = keyHeap.addressOf(0);
            for (long field = base + VAR_KEY_OFFSET, hi = field + count * entrySize; field < hi; field += entrySize) {
                Unsafe.putLong(field, Unsafe.getLong(field) + heapAddress);
            }
        }
        if (count <= sortStepCount) {
            nativeSort(base, count, circuitBreaker);
            return;
        }
        if (parallel && parallelBuckets != null && !isParallelOpen) {
            parallelBuckets.tasks.open(context);
            isParallelOpen = true;
        }
        final boolean isParallel = isParallelOpen && parallel && parallelBuckets.tasks.taskCount(parallelBuckets.workerCount, 0) > 1;
        radix.sortRange(base, count, 0, breaker, isParallel ? parallelBuckets : null);
    }

    private static int byteAt(long entry, int word, int shift) {
        return (int) (Unsafe.getLong(entry + ((long) word << 3)) >>> shift) & 0xFF;
    }

    private void nativeSort(long address, long count, SqlExecutionCircuitBreaker breaker) {
        if (isVariable) {
            Vect.sortEncodedVarEntries(address, count, 0L, Long.MAX_VALUE, 0, 0);
        } else {
            Vect.sortEncodedEntries(address, count, keyLongs, Long.MAX_VALUE, 0, 0);
        }
        breaker.statefulThrowExceptionIfTrippedTimeThrottled();
    }

    private final class RadixSort {
        private final ObjList<long[]> radixCounts = new ObjList<>();
        private final long[] swap = new long[SortKeyType.MAX_ENTRY_LONGS];
        private long[] radixNext;

        /**
         * Distributes the entries into the buckets of their byte at the position, in place, in bucket order.
         */
        private void distribute(long address, int word, int shift, long[] counts, SqlExecutionCircuitBreaker breaker) {
            if (radixNext == null) {
                radixNext = new long[256];
            }
            final long[] next = radixNext;
            long start = 0;
            for (int b = 0; b < 256; b++) {
                next[b] = start;
                start += counts[b];
            }
            long end = 0;
            int moved = 0;
            for (int b = 0; b < 256; b++) {
                end += counts[b];
                while (next[b] < end) {
                    final long entry = address + next[b] * entrySize;
                    int entryByte = byteAt(entry, word, shift);
                    if (entryByte != b) {
                        for (int i = 0; i < longsPerEntry; i++) {
                            swap[i] = Unsafe.getLong(entry + ((long) i << 3));
                        }
                        do {
                            final long target = address + next[entryByte]++ * entrySize;
                            for (int i = 0; i < longsPerEntry; i++) {
                                final long value = Unsafe.getLong(target + ((long) i << 3));
                                Unsafe.putLong(target + ((long) i << 3), swap[i]);
                                swap[i] = value;
                            }
                            if ((++moved & BREAKER_ROW_MASK) == 0) {
                                breaker.statefulThrowExceptionIfTrippedTimeThrottled();
                            }
                            entryByte = (int) (swap[word] >>> shift) & 0xFF;
                        } while (entryByte != b);
                        for (int i = 0; i < longsPerEntry; i++) {
                            Unsafe.putLong(entry + ((long) i << 3), swap[i]);
                        }
                    }
                    next[b]++;
                    if ((++moved & BREAKER_ROW_MASK) == 0) {
                        breaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                }
            }
        }

        private long[] radixCounts(int word, int shift) {
            final int level = (word << 3) + ((56 - shift) >> 3);
            long[] counts = radixCounts.getQuiet(level);
            if (counts == null) {
                radixCounts.extendAndSet(level, counts = new long[256]);
            }
            Arrays.fill(counts, 0);
            return counts;
        }

        /**
         * Sorts in native calls of at most {@link #sortStepCount} entries: a larger range splits into the buckets of the
         * first byte in which its smallest and largest entries differ, which cover disjoint key ranges. A variable range
         * whose prefix words are all equal is one call, which compares the key tails.
         */
        private void sortRange(long address, long count, int word, SqlExecutionCircuitBreaker breaker, @Nullable ParallelBuckets buckets) {
            final long hi = address + count * entrySize;
            for (; count > sortStepCount && word <= maxRadixWord; word++) {
                // unsigned order as signed order of the words with their sign bit flipped
                long min = Long.MAX_VALUE;
                long max = Long.MIN_VALUE;
                int visited = 0;
                for (long entry = address; entry < hi; entry += entrySize) {
                    if ((++visited & BREAKER_ROW_MASK) == 0) {
                        breaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                    final long value = Unsafe.getLong(entry + ((long) word << 3)) ^ Long.MIN_VALUE;
                    min = Math.min(min, value);
                    max = Math.max(max, value);
                }
                if (min != max) {
                    final int shift = 56 - (Long.numberOfLeadingZeros(min ^ max) & ~7);
                    final long[] counts = radixCounts(word, shift);
                    for (long entry = address; entry < hi; entry += entrySize) {
                        counts[byteAt(entry, word, shift)]++;
                        if ((++visited & BREAKER_ROW_MASK) == 0) {
                            breaker.statefulThrowExceptionIfTrippedTimeThrottled();
                        }
                    }
                    distribute(address, word, shift, counts, breaker);
                    breaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    final int nextWord = shift > 0 ? word : word + 1;
                    if (buckets != null) {
                        buckets.run(address, counts, nextWord);
                        return;
                    }
                    long bucket = address;
                    for (int b = 0; b < 256; b++) {
                        if (counts[b] > 1) {
                            sortRange(bucket, counts[b], nextWord, breaker, null);
                        }
                        bucket += counts[b] * entrySize;
                    }
                    return;
                }
            }
            nativeSort(address, count, breaker);
        }
    }

    private final class ParallelBuckets {
        private final long[] addresses;
        private final long[] counts;
        private final ObjList<RadixSort> radices;
        private final BatchPartitionTasks tasks;
        private final int workerCount;
        private int size;
        private int word;

        private ParallelBuckets(int workerCount) {
            this.workerCount = workerCount;
            addresses = new long[256];
            counts = new long[addresses.length];
            radices = new ObjList<>(workerCount);
            for (int i = 0; i < workerCount; i++) {
                radices.add(new RadixSort());
            }
            tasks = new BatchPartitionTasks(workerCount, this::sort);
        }

        private void run(long address, long[] bucketSizes, int word) {
            this.word = word;
            size = 0;
            for (int b = 0; b < bucketSizes.length; b++) {
                final long count = bucketSizes[b];
                if (count > 1) {
                    addresses[size] = address;
                    counts[size++] = count;
                }
                address += count * entrySize;
            }
            if (size > 0) {
                tasks.run(size);
            }
        }

        private void sort(int bucket, int task) {
            radices.getQuick(task).sortRange(addresses[bucket], counts[bucket], word, tasks.breaker(task), null);
        }
    }
}
