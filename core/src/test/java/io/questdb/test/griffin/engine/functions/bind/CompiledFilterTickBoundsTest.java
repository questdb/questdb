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

package io.questdb.test.griffin.engine.functions.bind;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.bind.CompiledFilterLeanSelector;
import io.questdb.griffin.engine.functions.bind.CompiledFilterTickBoundBindVariable;
import io.questdb.griffin.engine.functions.bind.CompiledFilterTickBounds;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class CompiledFilterTickBoundsTest extends AbstractCairoTest {
    // 2024-01-05 is a Friday and 2024-01-06 a Saturday.
    private static final long FRI = Micros.toMicros(2024, 1, 5, 10, 0);
    private static final long FRI_END = Micros.toMicros(2024, 1, 6, 0, 0) - 1;
    private static final long FRI_START = Micros.toMicros(2024, 1, 5, 0, 0);
    private static final long SAT = Micros.toMicros(2024, 1, 6, 10, 0);

    @Test
    public void testBoundAboveMaxIntervalCountFailsQuery() throws Exception {
        // getMaxIntervalCount() proves the bound the JIT filter relies on. Were it wrong, dropping the
        // intervals past the bound would drop rows, so the query fails instead.
        final CompiledFilterTickBounds bounds = newBounds("[$yesterday, $tomorrow]", ColumnType.TIMESTAMP, 1, false);
        for (int i = 0; i < 2; i++) {
            setCurrentMicros(FRI);
            try {
                bounds.init(sqlExecutionContext);
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertContains(
                        e.getFlyweightMessage(),
                        "tick expression yields more intervals than the JIT filter checks [expression=[$yesterday, $tomorrow], intervals=2, max=1]"
                );
            }
        }
    }

    @Test
    public void testBoundsFollowTheClock() throws Exception {
        final CompiledFilterTickBounds bounds = newBounds("$today#workday", ColumnType.TIMESTAMP, 2, false);
        final CompiledFilterTickBoundBindVariable lo0 = new CompiledFilterTickBoundBindVariable(bounds, 0);
        final CompiledFilterTickBoundBindVariable hi1 = new CompiledFilterTickBoundBindVariable(bounds, 3);

        setCurrentMicros(FRI);
        lo0.init(null, sqlExecutionContext);
        hi1.init(null, sqlExecutionContext);
        assertBounds(bounds, FRI_START, FRI_END, Long.MAX_VALUE, Long.MIN_VALUE);
        Assert.assertEquals(FRI_START, lo0.getLong(null));
        Assert.assertEquals(Long.MIN_VALUE, hi1.getLong(null));

        // No interval at a weekend: both checks get the padding, which matches no row.
        setCurrentMicros(SAT);
        lo0.init(null, sqlExecutionContext);
        assertBounds(bounds, Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE, Long.MIN_VALUE);
        Assert.assertEquals(Long.MAX_VALUE, lo0.getLong(null));

        // The clock at 0, which no "now" sentinel could tell from an unset one: 1970-01-01 is a
        // Thursday.
        setCurrentMicros(0);
        hi1.init(null, sqlExecutionContext);
        assertBounds(bounds, 0, Micros.DAY_MICROS - 1, Long.MAX_VALUE, Long.MIN_VALUE);
    }

    @Test
    public void testDateBoundsBeforeEpochInMilliseconds() throws Exception {
        // Before 1970, a bound in micros is negative, and truncation rounds it toward zero rather
        // than inward. 1969-12-31 is [-86_400_000_000, -1] in micros and holds the DATE values
        // [-86_400_000, -1]. Truncating the hi would give 0, which is 1970-01-01T00:00:00.000.
        setCurrentMicros(-Micros.DAY_MICROS + 10 * Micros.HOUR_MICROS);
        CompiledFilterTickBounds bounds = newBounds("$today", ColumnType.TIMESTAMP, 1, true);
        bounds.init(sqlExecutionContext);
        assertBounds(bounds, -86_400_000, -1);

        // [23:59:58.999500, 23:59:59.000499] holds 23:59:59.000 only, which is -1000 ms. Flooring
        // the lo would give -1001 ms, and truncating the hi -999 ms.
        setCurrentMicros(-Micros.SECOND_MICROS);
        bounds = newBounds("$now - 500u;1T", ColumnType.TIMESTAMP, 1, true);
        bounds.init(sqlExecutionContext);
        assertBounds(bounds, -1000, -1000);
    }

    @Test
    public void testDateBoundsInMilliseconds() throws Exception {
        // The JIT compares a DATE key in milliseconds, and a micro interval holds the DATE values
        // whose micros it holds. The padding keeps its values.
        setCurrentMicros(FRI);
        CompiledFilterTickBounds bounds = newBounds("$yesterday", ColumnType.TIMESTAMP, 2, true);
        bounds.init(sqlExecutionContext);
        assertBounds(bounds, FRI_START / 1000 - 86_400_000, FRI_START / 1000 - 1, Long.MAX_VALUE, Long.MIN_VALUE);

        // [09:59:59.999999, 09:59:59.999999] holds no whole millisecond.
        bounds = newBounds("$now - 1u", ColumnType.TIMESTAMP, 1, true);
        bounds.init(sqlExecutionContext);
        assertBounds(bounds, FRI / 1000, FRI / 1000 - 1);

        // [10:00:00.000500, 10:00:00.001499] holds 10:00:00.001.
        bounds = newBounds("$now + 500u;1T", ColumnType.TIMESTAMP, 1, true);
        bounds.init(sqlExecutionContext);
        assertBounds(bounds, FRI / 1000 + 1, FRI / 1000 + 1);
    }

    @Test
    public void testLeanSelectorFollowsTheClock() throws Exception {
        // The selector holds 1 while each of its expressions yields at most its lean limit, so that
        // the padding fills every check after each IN's lean limit. London repeats 01:00 to 02:00
        // on 2024-10-27, which splits the slot at 01:30 in two, and $today merges with 2024-10-28
        // on that day and on the next.
        final CompiledFilterTickBounds slot = newBounds("$todayT01:30@Europe/London", ColumnType.TIMESTAMP, 2, false);
        final CompiledFilterTickBounds days = newBounds("[$today, 2024-10-28]", ColumnType.TIMESTAMP, 2, false);
        final ObjList<CompiledFilterTickBounds> bounds = new ObjList<>();
        final IntList limits = new IntList();
        bounds.add(slot);
        limits.add(1);
        bounds.add(days);
        limits.add(1);
        final CompiledFilterLeanSelector selector = new CompiledFilterLeanSelector(bounds, limits);
        // the selector keeps its own copies of bounds and limits
        bounds.clear();
        limits.clear();

        // The selector evaluates the expressions itself, whatever order the factory initializes the
        // bind variables in.
        assertLeanSelector(selector, Micros.toMicros(2024, 10, 26, 12, 0), 0, slot, 1, days, 2);
        assertLeanSelector(selector, Micros.toMicros(2024, 10, 27, 12, 0), 0, slot, 2, days, 1);
        assertLeanSelector(selector, Micros.toMicros(2024, 10, 28, 12, 0), 1, slot, 1, days, 1);
        assertLeanSelector(selector, Micros.toMicros(2024, 10, 29, 12, 0), 1, slot, 1, days, 1);
        // the same "now" again
        assertLeanSelector(selector, Micros.toMicros(2024, 10, 29, 12, 0), 1, slot, 1, days, 1);

        // Multi-slot lean limit (4) alongside a 1-slot limit: returns 1 when 4 <= 4 and 1 <= 1, and
        // 0 when 2024-10-27 splits the four slots into 8 > 4.
        final CompiledFilterTickBounds fourSlots = newBounds("[$today]T[01:10,01:20,01:30,01:40]@Europe/London", ColumnType.TIMESTAMP, 8, false);
        bounds.add(fourSlots);
        limits.add(4);
        bounds.add(slot);
        limits.add(1);
        final CompiledFilterLeanSelector multiSelector = new CompiledFilterLeanSelector(bounds, limits);
        bounds.clear();
        limits.clear();
        assertLeanSelector(multiSelector, Micros.toMicros(2024, 10, 26, 12, 0), 1, fourSlots, 4, slot, 1);
        assertLeanSelector(multiSelector, Micros.toMicros(2024, 10, 27, 12, 0), 0, fourSlots, 8, slot, 2);

        // An expression without an interval leaves the lean filter its padding too: 2024-10-27 is a
        // Sunday.
        final CompiledFilterTickBounds weekdays = newBounds("[$yesterday, $today]#workday", ColumnType.TIMESTAMP, 2, false);
        bounds.add(weekdays);
        limits.add(1);
        assertLeanSelector(new CompiledFilterLeanSelector(bounds, limits), Micros.toMicros(2024, 10, 27, 12, 0), 1, weekdays, 0);

        // It resolves before the execution starts, and does not change while it runs.
        Assert.assertEquals(ColumnType.LONG, selector.getType());
        Assert.assertTrue(selector.isNonDeterministic());
        Assert.assertTrue(selector.isRuntimeConstant());
        Assert.assertTrue(selector.isStableWithinExecution());
        final TextPlanSink planSink = new TextPlanSink();
        selector.toPlan(planSink);
        TestUtils.assertEquals("lean filter selector", planSink.getSink());
    }

    @Test
    public void testNanosBounds() throws Exception {
        final CompiledFilterTickBounds bounds = newBounds("$now - 1h..$now", ColumnType.TIMESTAMP_NANO, 1, false);
        setCurrentMicros(FRI);
        bounds.init(sqlExecutionContext);
        assertBounds(bounds, (FRI - Micros.HOUR_MICROS) * 1000, FRI * 1000);
    }

    // Initializes the selector at the clock, and checks it and the interval counts of its bounds,
    // given as pairs of the bounds and their count.
    private static void assertLeanSelector(CompiledFilterLeanSelector selector, long micros, long expected, Object... boundsAndCounts) {
        setCurrentMicros(micros);
        selector.init(null, sqlExecutionContext);
        for (int i = 0; i < boundsAndCounts.length; i += 2) {
            Assert.assertEquals("bounds " + i / 2, (int) (Integer) boundsAndCounts[i + 1], ((CompiledFilterTickBounds) boundsAndCounts[i]).getIntervalCount());
        }
        Assert.assertEquals(expected, selector.getLong(null));
    }

    private static void assertBounds(CompiledFilterTickBounds bounds, long... expected) {
        Assert.assertEquals(expected.length, 2 * bounds.getMaxIntervalCount());
        for (int i = 0; i < expected.length; i++) {
            Assert.assertEquals("bound " + i, expected[i], bounds.getBound(i));
        }
    }

    private static CompiledFilterTickBounds newBounds(
            String expression,
            int timestampType,
            int maxIntervalCount,
            boolean isDate
    ) throws SqlException {
        final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        final CompiledTickExpression compiledExpr = IntervalUtils.compileTickExpr(
                driver,
                configuration,
                expression,
                0,
                expression.length(),
                0
        );
        return new CompiledFilterTickBounds(compiledExpr, driver.getTimestampType(), maxIntervalCount, isDate);
    }
}
