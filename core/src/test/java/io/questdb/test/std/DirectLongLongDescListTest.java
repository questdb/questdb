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

import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.DirectLongLongDescList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Rnd;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.PriorityQueue;

public class DirectLongLongDescListTest {
    private static final Log LOG = LogFactory.getLog(DirectLongLongDescListTest.class);

    @Test
    public void testCapacityOne() {
        try (DirectLongLongDescList queue = new DirectLongLongDescList(1, MemoryTag.NATIVE_DEFAULT)) {
            queue.add(10, Long.MIN_VALUE);
            Assert.assertEquals(1, queue.size());
            queue.add(20, 0);
            queue.add(30, -5);
            queue.add(40, Long.MAX_VALUE);
            queue.add(50, Long.MAX_VALUE);
            Assert.assertEquals(1, queue.size());

            DirectLongLongDescList.Cursor cursor = queue.getCursor();
            cursor.toTop();
            Assert.assertTrue(cursor.hasNext());
            Assert.assertEquals(40, cursor.index());
            Assert.assertEquals(Long.MAX_VALUE, cursor.value());
            Assert.assertFalse(cursor.hasNext());
        }
    }

    @Test
    public void testFillOrderAndSkipCursor() {
        try (DirectLongLongDescList queue = new DirectLongLongDescList(8, MemoryTag.NATIVE_DEFAULT)) {
            // Insert fewer elements than capacity in ascending order (shifts on every insert)
            // and with boundary values.
            queue.add(1, Long.MIN_VALUE);
            queue.add(2, -10);
            queue.add(3, 0);
            queue.add(4, 5);
            queue.add(5, Long.MAX_VALUE);
            Assert.assertEquals(5, queue.size());

            long[] expected = {Long.MAX_VALUE, 5, 0, -10, Long.MIN_VALUE};
            long[] expectedIdx = {5, 4, 3, 2, 1};
            DirectLongLongDescList.Cursor cursor = queue.getCursor();

            for (int skip = 0; skip <= expected.length + 2; skip++) {
                cursor.toTop(skip);
                for (int i = skip; i < expected.length; i++) {
                    Assert.assertTrue("skip=" + skip + ", i=" + i, cursor.hasNext());
                    Assert.assertEquals(expectedIdx[i], cursor.index());
                    Assert.assertEquals(expected[i], cursor.value());
                }
                Assert.assertFalse("skip=" + skip, cursor.hasNext());
            }
        }
    }

    @Test
    public void testFuzz() {
        final int N = 100000;
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final int duplicateProb = rnd.nextInt(100);
        final PriorityQueue<Long> oracle = new PriorityQueue<>(100, (l1, l2) -> Long.compare(l2, l1));
        try (DirectLongLongDescList queue = new DirectLongLongDescList(100, MemoryTag.NATIVE_DEFAULT)) {
            long v = rnd.nextLong();
            for (long i = 0; i < N; i++) {
                if (rnd.nextInt(100) > duplicateProb) {
                    v = rnd.nextLong();
                }
                queue.add(v, v);
                oracle.add(v);
            }

            DirectLongLongDescList.Cursor cursor = queue.getCursor();
            for (int i = 0, n = queue.size(); i < n; i++) {
                Long vLong = oracle.poll();
                Assert.assertNotNull(vLong);
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals((long) vLong, cursor.index());
                Assert.assertEquals((long) vLong, cursor.value());
            }
            Assert.assertFalse(cursor.hasNext());
        }
    }

    @Test
    public void testReopen() {
        try (DirectLongLongDescList queue = new DirectLongLongDescList(10, MemoryTag.NATIVE_DEFAULT)) {
            Assert.assertEquals(10, queue.getCapacity());
            Assert.assertEquals(0, queue.size());
            Assert.assertFalse(queue.getCursor().hasNext());

            queue.add(1, 1);
            Assert.assertEquals(1, queue.size());

            queue.clear();
            Assert.assertEquals(0, queue.size());

            queue.add(1, 1);
            Assert.assertEquals(1, queue.size());

            queue.close();
            Assert.assertEquals(0, queue.size());

            queue.reopen();
            Assert.assertEquals(10, queue.getCapacity());
            Assert.assertEquals(0, queue.size());

            queue.add(1, 1);

            DirectLongLongDescList.Cursor cursor = queue.getCursor();
            cursor.toTop();
            Assert.assertTrue(cursor.hasNext());
            Assert.assertEquals(1, cursor.index());
            Assert.assertEquals(1, cursor.value());
            Assert.assertFalse(cursor.hasNext());
        }
    }

    @Test
    public void testSmoke() {
        try (DirectLongLongDescList queue = new DirectLongLongDescList(10, MemoryTag.NATIVE_DEFAULT)) {
            Assert.assertEquals(10, queue.getCapacity());
            Assert.assertEquals(0, queue.size());
            Assert.assertFalse(queue.getCursor().hasNext());

            for (long i = 0; i < 100; i++) {
                queue.add(i, i);
            }
            Assert.assertEquals(10, queue.getCapacity());
            Assert.assertEquals(10, queue.size());

            DirectLongLongDescList.Cursor cursor = queue.getCursor();
            cursor.toTop();
            for (long i = 99; i > 89; i--) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(i, cursor.index());
                Assert.assertEquals(i, cursor.value());
            }
            Assert.assertFalse(cursor.hasNext());
        }
    }
}
