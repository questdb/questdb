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

package io.questdb.test.griffin.batch;

import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchExecutionPool;
import org.junit.Assert;
import org.junit.Test;

import java.util.HashSet;
import java.util.Set;

public class BatchExecutionPoolTest {
    @Test
    public void testFailedExecutionsNeverReturnToThePool() throws Exception {
        final Set<Integer> discarded = new HashSet<>();
        final BatchExecutionPool<Integer> pool = new BatchExecutionPool<>(0, 2, BatchExecutionPool.DEFAULT_MAX_IDLE_BYTES) {
            private int next;

            @Override
            protected void discard(Integer execution) {
                Assert.assertTrue(discarded.add(execution));
            }

            @Override
            protected Integer newExecution(SqlExecutionContext context) {
                return ++next;
            }
        };
        try (pool) {
            final Integer plan = pool.acquire(null);
            final Integer second = pool.acquire(null);
            Assert.assertEquals(0, plan.intValue());
            Assert.assertEquals(1, second.intValue());
            Assert.assertNull(pool.release(plan, true, null));
            Assert.assertEquals(Set.of(0), discarded);
            final RuntimeException cleanup = new RuntimeException("cleanup");
            Assert.assertSame(cleanup, pool.release(second, false, cleanup));
            Assert.assertEquals(Set.of(0, 1), discarded);
            final Integer third = pool.acquire(null);
            Assert.assertEquals(2, third.intValue());
            pool.release(third);
            Assert.assertEquals(2, pool.acquire(null).intValue());
            Assert.assertEquals(3, pool.acquire(null).intValue());
            final Integer fourth = pool.acquire(null);
            Assert.assertEquals(4, fourth.intValue());
            pool.release(2);
            pool.release(3);
            pool.release(4);
            Assert.assertEquals(Set.of(0, 1, 4), discarded);
        }
        Assert.assertEquals(Set.of(0, 1, 2, 3, 4), discarded);
    }

    @Test
    public void testIdleExecutionsServeOnlyTheContextsTheyFit() throws Exception {
        final Set<Integer> discarded = new HashSet<>();
        final int[] drivers = {4};
        final BatchExecutionPool<Integer> pool = new BatchExecutionPool<>(40, 2, BatchExecutionPool.DEFAULT_MAX_IDLE_BYTES) {
            private int next;

            @Override
            protected void discard(Integer execution) {
                Assert.assertTrue(discarded.add(execution));
            }

            @Override
            protected boolean isFit(Integer execution, SqlExecutionContext context) {
                return execution / 10 == drivers[0];
            }

            @Override
            protected Integer newExecution(SqlExecutionContext context) {
                return drivers[0] * 10 + ++next;
            }
        };
        try (pool) {
            drivers[0] = 2;
            Assert.assertEquals(21, pool.acquire(null).intValue());
            pool.release(21);
            // pool holds [40, 21] (at maxIdle=2); an execution of 1 driver cannot fit either and is discarded on return
            drivers[0] = 1;
            Assert.assertEquals(12, pool.acquire(null).intValue());
            pool.release(12);
            Assert.assertEquals(Set.of(12), discarded);
            drivers[0] = 2;
            Assert.assertEquals(21, pool.acquire(null).intValue());
            drivers[0] = 4;
            Assert.assertEquals(40, pool.acquire(null).intValue());
            Assert.assertEquals(43, pool.acquire(null).intValue());
            pool.release(43);
            pool.release(40);
            // pool is full at [43, 40], so returning 21 discards it
            pool.release(21);
            Assert.assertEquals(Set.of(12, 21), discarded);
            Assert.assertEquals(40, pool.acquire(null).intValue());
            Assert.assertEquals(43, pool.acquire(null).intValue());
            pool.release(40);
            pool.release(43);
        }
        Assert.assertEquals(Set.of(12, 21, 40, 43), discarded);
    }

    @Test
    public void testKeepBoundedStackAcrossOverlappingExecutions() throws Exception {
        final Set<Integer> discarded = new HashSet<>();
        final BatchExecutionPool<Integer> pool = new BatchExecutionPool<>(0, 8, BatchExecutionPool.DEFAULT_MAX_IDLE_BYTES) {
            private int next;

            @Override
            protected void discard(Integer execution) {
                Assert.assertTrue(discarded.add(execution));
            }

            @Override
            protected Integer newExecution(SqlExecutionContext context) {
                return ++next;
            }
        };
        try (pool) {
            final Integer[] opened = new Integer[12];
            for (int i = 0; i < opened.length; i++) {
                opened[i] = pool.acquire(null);
                Assert.assertEquals(i, opened[i].intValue());
            }
            for (int i = 0; i < opened.length; i++) {
                pool.release(opened[i]);
            }
            // Keeps 8 idle executions (0..7) and discards the 4 excess (8..11).
            Assert.assertEquals(Set.of(8, 9, 10, 11), discarded);
            // Re-acquiring 8 concurrent executions reuses all 8 pooled executions in LIFO order with zero new allocations.
            final Set<Integer> reused = new HashSet<>();
            for (int i = 0; i < 8; i++) {
                reused.add(pool.acquire(null));
            }
            Assert.assertEquals(Set.of(0, 1, 2, 3, 4, 5, 6, 7), reused);
            for (Integer e : reused) {
                if (e != 7) {
                    pool.release(e);
                }
            }
            pool.close();
            Assert.assertThrows(IllegalStateException.class, () -> pool.acquire(null));
            Assert.assertFalse(discarded.contains(7));
            pool.release(7);
        }
        Assert.assertEquals(12, discarded.size());
    }

    @Test
    public void testMemoryBudgetBoundsIdleExecutions() throws Exception {
        final Set<Integer> discarded = new HashSet<>();
        final BatchExecutionPool<Integer> pool = new BatchExecutionPool<>(0, 16, 100L) {
            private int next;

            @Override
            protected void discard(Integer execution) {
                Assert.assertTrue(discarded.add(execution));
            }

            @Override
            protected long idleBytes(Integer execution) {
                return 40L;
            }

            @Override
            protected Integer newExecution(SqlExecutionContext context) {
                return ++next;
            }
        };
        try (pool) {
            final Integer a = pool.acquire(null);
            final Integer b = pool.acquire(null);
            final Integer c = pool.acquire(null);
            pool.release(a); // 40 bytes <= 100
            pool.release(b); // 80 bytes <= 100
            pool.release(c); // 120 bytes > 100 -> discarded
            Assert.assertEquals(Set.of(c), discarded);
        }
        Assert.assertEquals(3, discarded.size());
    }

    @Test
    public void testConstructorDoesNotCallIdleBytesAndBudgetDoesNotOverflow() throws Exception {
        final Set<Integer> discarded = new HashSet<>();
        final boolean[] isIdleBytesCalledDuringCtor = {false};
        final BatchExecutionPool<Integer> pool = new BatchExecutionPool<>(0, 4, Long.MAX_VALUE) {
            private final boolean isInitialized = true;
            private int next;

            @Override
            protected void discard(Integer execution) {
                Assert.assertTrue(discarded.add(execution));
            }

            @Override
            protected long idleBytes(Integer execution) {
                if (!isInitialized) {
                    isIdleBytesCalledDuringCtor[0] = true;
                }
                return Long.MAX_VALUE - 10L;
            }

            @Override
            protected Integer newExecution(SqlExecutionContext context) {
                return ++next;
            }
        };
        Assert.assertFalse("constructor must not call overridable idleBytes()", isIdleBytesCalledDuringCtor[0]);
        try (pool) {
            final Integer a = pool.acquire(null);
            final Integer b = pool.acquire(null);
            // Releasing a fills almost Long.MAX_VALUE; releasing b must not overflow signed long and must discard b.
            pool.release(a);
            pool.release(b);
            Assert.assertEquals(Set.of(b), discarded);
        }
        Assert.assertEquals(Set.of(0, 1), discarded);
    }
}
