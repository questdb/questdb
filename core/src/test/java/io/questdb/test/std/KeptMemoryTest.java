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

package io.questdb.test.std;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.std.KeptMemory;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.PerQueryMemoryTrackerProvider;
import io.questdb.std.Unsafe;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class KeptMemoryTest {
    private static final long BYTES = 16 * 1024;

    @Test
    public void testAnExecutionPaysForWhatItTakesItself() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(0)) {
                final KeptMemory memory = new KeptMemory(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
                final MemoryTracker first = acquire(provider, 1);
                memory.begin(first);
                Assert.assertEquals(0, first.getUsed());
                final LongList batches = new LongList();
                create(memory, batches, BYTES);
                final long bytes = memory.getBytes();
                Assert.assertEquals(bytes, first.getUsed());
                memory.end();
                Assert.assertEquals(0, first.getUsed());
                Assert.assertEquals(bytes, memory.getBytes());

                // the next one does not pay for what is there, and what it frees makes room for what it takes
                final MemoryTracker second = acquire(provider, 2);
                memory.begin(second);
                Assert.assertEquals(0, second.getUsed());
                final LongList others = new LongList();
                create(memory, others, 2 * bytes);
                Assert.assertEquals(memory.getBytes() - bytes, second.getUsed());
                destroy(batches);
                Assert.assertEquals(memory.getBytes() - bytes, second.getUsed());
                create(memory, others, 4 * bytes);
                Assert.assertEquals(memory.getBytes() - bytes, second.getUsed());
                Assert.assertEquals(0, first.getUsed());
                memory.end();
                memory.end();
                Assert.assertEquals(0, second.getUsed());

                // one that frees all that it finds ends even too, which the tracker checks as it closes
                final MemoryTracker third = acquire(provider, 3);
                memory.begin(third);
                destroy(others);
                Assert.assertEquals(0, third.getUsed());
                memory.end();
                memory.close();
                first.close();
                second.close();
                third.close();
            }
        });
    }

    @Test
    public void testAnExecutionDoesNotPayForCountedBytes() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(0)) {
                final KeptMemory memory = new KeptMemory(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
                final MemoryTracker first = acquire(provider, 1);
                memory.begin(first);
                memory.count(BYTES);
                Assert.assertEquals(BYTES, memory.getBytes());
                Assert.assertEquals(BYTES, memory.getBytes(MemoryTag.NATIVE_DEFAULT));
                Assert.assertEquals(0, memory.getBytes(MemoryTag.NATIVE_GROUP_BY_FUNCTION));
                Assert.assertEquals(0, first.getUsed());
                memory.end();
                Assert.assertEquals(0, first.getUsed());

                final MemoryTracker second = acquire(provider, 2);
                memory.begin(second);
                memory.count(-BYTES);
                Assert.assertEquals(0, second.getUsed());
                Assert.assertEquals(0, memory.getBytes());
                memory.end();
                memory.close();
                first.close();
                second.close();
            }
        });
    }

    @Test
    public void testAnExecutionWithoutATracker() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final KeptMemory memory = new KeptMemory(MemoryTag.NATIVE_DEFAULT, MemoryTag.NATIVE_GROUP_BY_FUNCTION);
            Assert.assertEquals(0, memory.getBytes());
            memory.begin(null);
            final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
            final long batch = NativeRowBatch.create(memory.getAllocator(MemoryTag.NATIVE_GROUP_BY_FUNCTION));
            final long bytes = memory.getBytes();
            Assert.assertTrue(bytes > 0);
            // the global counters know the memory as any other, by its tag
            Assert.assertEquals(before + bytes, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION));
            final long other = NativeRowBatch.create(memory.getAllocator(MemoryTag.NATIVE_DEFAULT));
            Assert.assertEquals(2 * bytes, memory.getBytes());
            Assert.assertEquals(bytes, memory.getBytes(MemoryTag.NATIVE_GROUP_BY_FUNCTION));
            Assert.assertEquals(bytes, memory.getBytes(MemoryTag.NATIVE_DEFAULT));
            final long description = memory.calloc(64);
            Assert.assertEquals(2 * bytes + 64, memory.getBytes());
            Assert.assertEquals(bytes + 64, memory.getBytes(MemoryTag.NATIVE_DEFAULT));
            Assert.assertEquals(0, memory.free(description, 64));
            Assert.assertEquals(bytes, memory.getBytes(MemoryTag.NATIVE_DEFAULT));
            Assert.assertEquals(before + bytes, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION));
            memory.end();
            NativeRowBatch.destroy(batch);
            Assert.assertEquals(0, memory.getBytes(MemoryTag.NATIVE_GROUP_BY_FUNCTION));
            Assert.assertEquals(bytes, memory.getBytes());
            NativeRowBatch.destroy(other);
            Assert.assertEquals(0, memory.getBytes());
            memory.close();
        });
    }

    @Test
    public void testTheFirstExecutionPaysForWhatJavaWrites() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(2 * BYTES)) {
                final KeptMemory memory = new KeptMemory(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
                final MemoryTracker first = acquire(provider, 1);
                memory.begin(first);
                final long description = memory.calloc(BYTES);
                for (long i = 0; i < BYTES; i += Long.BYTES) {
                    Assert.assertEquals(0, Unsafe.getLong(description + i));
                }
                Assert.assertEquals(BYTES, memory.getBytes());
                Assert.assertEquals(BYTES, memory.getBytes(MemoryTag.NATIVE_DEFAULT));
                Assert.assertEquals(0, memory.getBytes(MemoryTag.NATIVE_GROUP_BY_FUNCTION));
                Assert.assertEquals(BYTES, first.getUsed());
                try {
                    memory.calloc(BYTES + 1);
                    Assert.fail();
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                }
                Assert.assertEquals(BYTES, memory.getBytes());
                memory.end();
                Assert.assertEquals(0, first.getUsed());

                final MemoryTracker second = acquire(provider, 2);
                memory.begin(second);
                Assert.assertEquals(0, second.getUsed());
                memory.end();
                Assert.assertEquals(BYTES, memory.getBytes());
                // its owner may close between two executions
                Assert.assertEquals(0, memory.free(description, BYTES));
                Assert.assertEquals(0, memory.getBytes());
                memory.close();
                first.close();
                second.close();
            }
        });
    }

    @Test
    public void testTheLimitOfTheFirstExecutionFitsTheNext() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(BYTES)) {
                final KeptMemory memory = new KeptMemory(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
                final LongList batches = new LongList();
                int size = 0;
                for (int i = 0; i < 3; i++) {
                    final MemoryTracker tracker = acquire(provider, i);
                    memory.begin(tracker);
                    final int found = batches.size();
                    try {
                        create(memory, batches, Long.MAX_VALUE);
                        Assert.fail();
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                    }
                    // each takes as many as the first one, whatever it found
                    if (i == 0) {
                        size = batches.size();
                        Assert.assertTrue(size > 0);
                    }
                    Assert.assertEquals(size, batches.size() - found);
                    memory.end();
                    tracker.close();
                }
                destroy(batches);
                memory.close();
            }
        });
    }

    private static MemoryTracker acquire(PerQueryMemoryTrackerProvider provider, long queryId) {
        return provider.acquire(AllowAllSecurityContext.INSTANCE, queryId, MemoryTrackerWorkload.QUERY);
    }

    /**
     * Adds batches to {@code batches} until all of the memory takes at least {@code bytes}.
     */
    private static void create(KeptMemory memory, LongList batches, long bytes) {
        while (memory.getBytes() < bytes) {
            batches.add(NativeRowBatch.create(memory.getAllocator(MemoryTag.NATIVE_GROUP_BY_FUNCTION)));
        }
    }

    private static void destroy(LongList batches) {
        for (int i = 0, n = batches.size(); i < n; i++) {
            NativeRowBatch.destroy(batches.getQuick(i));
        }
    }

    private static PerQueryMemoryTrackerProvider newProvider(long queryLimit) {
        return new PerQueryMemoryTrackerProvider(new DefaultCairoConfiguration("") {
            @Override
            public long getQueryMemoryLimitBytes() {
                return queryLimit;
            }
        });
    }
}
