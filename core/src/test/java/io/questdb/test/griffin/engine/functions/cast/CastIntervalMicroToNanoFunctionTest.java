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

package io.questdb.test.griffin.engine.functions.cast;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.cast.CastIntervalMicroToNanoFunction;
import io.questdb.griffin.engine.functions.constants.IntervalConstant;
import io.questdb.std.Interval;
import io.questdb.std.Numbers;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class CastIntervalMicroToNanoFunctionTest {

    @Test
    public void testConvertsEachBound() {
        assertConverted(0, 1, 0, 1_000);
        assertConverted(-7, 5, -7_000, 5_000);
        // NULL bounds stay NULL, each on its own
        assertConverted(Numbers.LONG_NULL, Numbers.LONG_NULL, Numbers.LONG_NULL, Numbers.LONG_NULL);
        assertConverted(Numbers.LONG_NULL, 5, Numbers.LONG_NULL, 5_000);
        assertConverted(-7, Numbers.LONG_NULL, -7_000, Numbers.LONG_NULL);
        // the widest microsecond values the nanosecond range holds
        assertConverted(-9_223_372_036_854_775L, 9_223_372_036_854_775L, -9_223_372_036_854_775_000L, 9_223_372_036_854_775_000L);
    }

    @Test
    public void testOutOfNanosRangeFails() {
        assertOutOfRange(9_223_372_036_854_776L, 9_223_372_036_854_776L);
        assertOutOfRange(0, 9_223_372_036_854_776L);
        assertOutOfRange(-9_223_372_036_854_776L, 0);
        assertOutOfRange(Numbers.LONG_NULL + 1, 0);
    }

    @Test
    public void testTypeAndPlan() {
        CastIntervalMicroToNanoFunction function = new CastIntervalMicroToNanoFunction(
                new IntervalConstant(1, 2, ColumnType.INTERVAL_TIMESTAMP_MICRO));
        Assert.assertEquals(ColumnType.INTERVAL_TIMESTAMP_NANO, function.getType());
        // it writes each conversion into one Interval it owns
        Assert.assertFalse(function.isThreadSafe());
        TextPlanSink sink = new TextPlanSink();
        function.toPlan(sink);
        TestUtils.assertEquals("('1970-01-01T00:00:00.000Z', '1970-01-01T00:00:00.000Z')::interval", sink.getSink());
    }

    private static void assertConverted(long lo, long hi, long expectedLo, long expectedHi) {
        CastIntervalMicroToNanoFunction function = new CastIntervalMicroToNanoFunction(
                new IntervalConstant(lo, hi, ColumnType.INTERVAL_TIMESTAMP_MICRO));
        Interval interval = function.getInterval(null);
        Assert.assertEquals(expectedLo, interval.getLo());
        Assert.assertEquals(expectedHi, interval.getHi());
    }

    private static void assertOutOfRange(long lo, long hi) {
        CastIntervalMicroToNanoFunction function = new CastIntervalMicroToNanoFunction(
                new IntervalConstant(lo, hi, ColumnType.INTERVAL_TIMESTAMP_MICRO));
        try {
            function.getInterval(null);
            Assert.fail("bounds [" + lo + ", " + hi + "] are outside the nanosecond range");
        } catch (ImplicitCastException e) {
            final long outOfRange = lo != Numbers.LONG_NULL && (lo > 9_223_372_036_854_775L || lo < -9_223_372_036_854_775L) ? lo : hi;
            TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: " + outOfRange + " [TIMESTAMP -> TIMESTAMP_NS]");
        }
    }
}
