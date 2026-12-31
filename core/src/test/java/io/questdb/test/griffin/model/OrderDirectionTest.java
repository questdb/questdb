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

package io.questdb.test.griffin.model;

import io.questdb.griffin.model.OrderDirection;
import org.junit.Assert;
import org.junit.Test;

public class OrderDirectionTest {

    @Test
    public void testPredicates() {
        Assert.assertFalse(OrderDirection.hasNullOrder(0));
        Assert.assertFalse(OrderDirection.hasNullOrder(1));
        for (int d = 2; d <= 5; d++) {
            Assert.assertTrue(OrderDirection.hasNullOrder(d));
        }
        Assert.assertFalse(OrderDirection.isDescending(0));
        Assert.assertTrue(OrderDirection.isDescending(1));
        Assert.assertFalse(OrderDirection.isDescending(2));
        Assert.assertTrue(OrderDirection.isDescending(3));
        Assert.assertFalse(OrderDirection.isDescending(4));
        Assert.assertTrue(OrderDirection.isDescending(5));
        Assert.assertTrue(OrderDirection.isNullsFirst(2));
        Assert.assertTrue(OrderDirection.isNullsFirst(3));
        Assert.assertFalse(OrderDirection.isNullsFirst(4));
        Assert.assertFalse(OrderDirection.isNullsFirst(5));
    }

    @Test
    public void testReverse() {
        Assert.assertEquals(1, OrderDirection.reverse(0));
        Assert.assertEquals(0, OrderDirection.reverse(1));
        Assert.assertEquals(5, OrderDirection.reverse(2));
        Assert.assertEquals(2, OrderDirection.reverse(5));
        Assert.assertEquals(4, OrderDirection.reverse(3));
        Assert.assertEquals(3, OrderDirection.reverse(4));
    }

    @Test
    public void testToPlain() {
        Assert.assertEquals(0, OrderDirection.toPlain(0));
        Assert.assertEquals(1, OrderDirection.toPlain(1));
        Assert.assertEquals(0, OrderDirection.toPlain(2));
        Assert.assertEquals(1, OrderDirection.toPlain(5));
        Assert.assertEquals(3, OrderDirection.toPlain(3));
        Assert.assertEquals(4, OrderDirection.toPlain(4));
    }
}
