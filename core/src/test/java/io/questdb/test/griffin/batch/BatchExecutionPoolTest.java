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
        final BatchExecutionPool<Integer> pool = new BatchExecutionPool<>(0) {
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
            pool.release(2);
            pool.release(3);
            Assert.assertEquals(Set.of(0, 1, 3), discarded);
        }
        Assert.assertEquals(Set.of(0, 1, 2, 3), discarded);
    }

    @Test
    public void testIdleExecutionsServeOnlyTheContextsTheyFit() throws Exception {
        // an execution fits the opens whose driver count its tens digit is: the plan's own execution serves only
        // those, and so does the spare, so an open for any other count builds an execution of its own
        final Set<Integer> discarded = new HashSet<>();
        final int[] drivers = {4};
        final BatchExecutionPool<Integer> pool = new BatchExecutionPool<>(40) {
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
            // the spare fits no open of one driver, nor does the plan's execution
            drivers[0] = 1;
            Assert.assertEquals(12, pool.acquire(null).intValue());
            pool.release(12);
            Assert.assertEquals(Set.of(12), discarded);
            drivers[0] = 2;
            Assert.assertEquals(21, pool.acquire(null).intValue());
            drivers[0] = 4;
            Assert.assertEquals(40, pool.acquire(null).intValue());
            // the plan's execution is checked out: another open of four builds its own, which returns first and stays
            // as the spare, so the execution of two that returns after it is discarded
            Assert.assertEquals(43, pool.acquire(null).intValue());
            pool.release(43);
            pool.release(21);
            pool.release(40);
            Assert.assertEquals(Set.of(12, 21), discarded);
            Assert.assertEquals(40, pool.acquire(null).intValue());
            Assert.assertEquals(43, pool.acquire(null).intValue());
            pool.release(40);
            pool.release(43);
        }
        Assert.assertEquals(Set.of(12, 21, 40, 43), discarded);
    }

    @Test
    public void testKeepPlanAndOneSpareAcrossOverlappingExecutions() throws Exception {
        final Set<Integer> discarded = new HashSet<>();
        final BatchExecutionPool<Integer> pool = new BatchExecutionPool<>(0) {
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
            for (int i = 1; i < opened.length; i++) {
                pool.release(opened[i]);
            }
            Assert.assertEquals(10, discarded.size());
            pool.release(opened[0]);
            final Integer first = pool.acquire(null);
            final Integer second = pool.acquire(null);
            Assert.assertEquals(Set.of(0, 1), Set.of(first, second));
            pool.release(first);
            pool.close();
            Assert.assertThrows(IllegalStateException.class, () -> pool.acquire(null));
            Assert.assertFalse(discarded.contains(second));
            pool.release(second);
        }
        Assert.assertEquals(12, discarded.size());
    }
}
