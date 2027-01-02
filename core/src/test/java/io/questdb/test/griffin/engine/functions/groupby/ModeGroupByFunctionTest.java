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

package io.questdb.test.griffin.engine.functions.groupby;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.VarcharFunction;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.functions.groupby.ModeDoubleGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ModeLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ModeStringGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ModeSymbolGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ModeVarcharGroupByFunction;
import io.questdb.griffin.engine.groupby.FastGroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByAllocatorFactory;
import io.questdb.griffin.engine.groupby.SimpleMapValue;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TestRecord;
import org.junit.Assert;
import org.junit.Test;

/**
 * Temporary tables are used in this class, generated via union and long_sequence.
 * Please check the comment on `testModeWithGroupBy` for clarity.
 */
public class ModeGroupByFunctionTest extends AbstractCairoTest {

    @Test
    public void testMergeAllNullTextGroups() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    GroupByAllocator allocator = GroupByAllocatorFactory.createAllocator(configuration);
                    SimpleMapValue dest = new SimpleMapValue(1);
                    SimpleMapValue src = new SimpleMapValue(1)
            ) {
                for (GroupByFunction mode : new GroupByFunction[]{
                        new ModeStringGroupByFunction(configuration, StrConstant.NULL),
                        new ModeVarcharGroupByFunction(configuration, VarcharConstant.NULL)
                }) {
                    mode.setAllocator(allocator);
                    mode.initValueIndex(0);
                    mode.computeFirst(dest, null, 0);
                    mode.computeFirst(src, null, 1);
                    mode.merge(dest, src);
                    if (mode.getType() == ColumnType.STRING) {
                        Assert.assertTrue(mode.getStrA(dest) == null && mode.getStrB(dest) == null);
                    } else {
                        Assert.assertTrue(mode.getVarcharA(dest) == null && mode.getVarcharB(dest) == null);
                    }
                }
            }
        });
    }

    @Test
    public void testMergeEmptyAndPopulatedTextGroups() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    GroupByAllocator allocator = GroupByAllocatorFactory.createAllocator(configuration);
                    SimpleMapValue dest = new SimpleMapValue(1);
                    SimpleMapValue src = new SimpleMapValue(1)
            ) {
                for (GroupByFunction mode : new GroupByFunction[]{
                        new ModeStringGroupByFunction(configuration, StrConstant.newInstance("")),
                        new ModeVarcharGroupByFunction(configuration, new VarcharConstant(""))
                }) {
                    mode.setAllocator(allocator);
                    mode.initValueIndex(0);
                    mode.setNull(dest);
                    mode.computeFirst(src, null, 0);
                    mode.merge(dest, src);
                    mode.setNull(src);
                    mode.merge(dest, src);
                    if (mode.getType() == ColumnType.STRING) {
                        Assert.assertEquals(0, mode.getStrLen(dest));
                    } else {
                        Assert.assertEquals(0, mode.getVarcharSize(dest));
                    }
                }
            }
        });
    }

    @Test
    public void testModeAllNull() throws Exception {
        assertQuery("select mode(l) as mode_long, mode(s) as mode_string, mode(v) as mode_varchar from tab")
                .ddl("create table tab as (" +
                        "select null::long as l, null::string as s, null::varchar as v from long_sequence(5)" +
                        ")")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        mode_long\tmode_string\tmode_varchar
                        null\t\t
                        """);
    }

    @Test
    public void testModeDouble() throws Exception {
        assertQuery("select mode(f) from tab")
                .ddl("create table tab as (" +
                        "select 1.5 as f from long_sequence(3) " +
                        "union all " +
                        "select 2.5 as f from long_sequence(1) " +
                        "union all " +
                        "select 3.5 as f from long_sequence(2)" +
                        ")")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        mode
                        1.5
                        """);
    }

    @Test
    public void testModeEmpty() throws Exception {
        assertQuery("select mode(l) as mode_long, mode(s) as mode_string, mode(v) as mode_varchar from tab")
                .ddl("create table tab (l long, s string, v varchar)")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        mode_long\tmode_string\tmode_varchar
                        null\t\t
                        """);
    }

    @Test
    public void testModeString() throws Exception {
        assertQuery("select mode(f) from tab")
                .ddl("create table tab as (" +
                        "select 'apple' as f from long_sequence(3) " +
                        "union all " +
                        "select 'banana' as f from long_sequence(1) " +
                        "union all " +
                        "select 'cherry' as f from long_sequence(2)" +
                        ")")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        mode
                        apple
                        """);
    }

    @Test
    public void testModeSymbol() throws Exception {
        assertQuery("select mode(f) from tab")
                .ddl("create table tab as (" +
                        "select 'AAPL'::symbol as f from long_sequence(4) " +
                        "union all " +
                        "select 'MSFT'::symbol as f from long_sequence(2) " +
                        "union all " +
                        "select 'GOOGL'::symbol as f from long_sequence(1)" +
                        ")")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        mode
                        AAPL
                        """);
    }

    @Test
    public void testModeVarchar() throws Exception {
        assertQuery("select mode(f) from tab")
                .ddl("create table tab as (" +
                        "select 'hello'::varchar as f from long_sequence(3) " +
                        "union all " +
                        "select 'world'::varchar as f from long_sequence(1) " +
                        "union all " +
                        "select 'test'::varchar as f from long_sequence(2)" +
                        ")")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        mode
                        hello
                        """);
    }


    /**
     * The temporary table unrolls to this:
     * <p>
     * | trader | symbol |<br>
     * | ----- | ------- |<br>
     * | Alice | AAPL    |<br>
     * | Alice | AAPL    |<br>
     * | Alice | AAPL    |<br>
     * | Alice | GOOGL   |<br>
     * | Bob   | MSFT    |<br>
     * | Bob   | MSFT    |<br>
     * | Bob   | MSFT    |<br>
     * | Bob   | MSFT    |<br>
     * | Bob   | ISLA    |<br>
     * | Bob   | ISLA    |<br>
     * </p>
     */
    @Test
    public void testModeWithGroupBy() throws Exception {
        assertQuery("select trader, mode(symbol) as most_frequent_symbol from trades group by trader order by trader")
                .ddl("create table trades as (" +
                        "select 'Alice' as trader, 'AAPL'::symbol as symbol from long_sequence(3) " +
                        "union all " +
                        "select 'Alice' as trader, 'GOOGL'::symbol as symbol from long_sequence(1) " +
                        "union all " +
                        "select 'Bob' as trader, 'MSFT'::symbol as symbol from long_sequence(4) " +
                        "union all " +
                        "select 'Bob' as trader, 'TSLA'::symbol as symbol from long_sequence(2)" +
                        ")")
                .expectSize()
                .returns("""
                        trader\tmost_frequent_symbol
                        Alice\tAAPL
                        Bob\tMSFT
                        """);
    }

    @Test
    public void testModeWithHighCardinality() throws Exception {
        assertQuery("select mode(f) from tab")
                .ddl("create table tab as (" +
                        "select 'frequent_value' as f from long_sequence(50) " +
                        "union all " +
                        "select 'value_' || x as f from long_sequence(1000)" +
                        ")")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        mode
                        frequent_value
                        """);
    }

    @Test
    public void testModeWithJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table prices as (" +
                            "select 'AAPL'::symbol as symbol, 150.0 as price from long_sequence(1) " +
                            "union all " +
                            "select 'MSFT'::symbol as symbol, 200.0 as price from long_sequence(1)" +
                            "); ");
            execute(
                    "create table orders as (select 'AAPL'::symbol as symbol, 'BUY' as side from long_sequence(3) " +
                            "union all " +
                            "select 'AAPL'::symbol as symbol, 'SELL' as side from long_sequence(1) " +
                            "union all " +
                            "select 'MSFT'::symbol as symbol, 'SELL' as side from long_sequence(4) " +
                            "union all " +
                            "select 'MSFT'::symbol as symbol, 'BUY' as side from long_sequence(2))"
            );
            assertQuery("select p.symbol, mode(o.side) as mode_side " +
                    "from prices p " +
                    "join orders o on p.symbol = o.symbol " +
                    "group by p.symbol " +
                    "order by p.symbol")
                    .noLeakCheck()
                    .ddl(null)
                    .expectSize()
                    .returns("""
                            symbol\tmode_side
                            AAPL\tBUY
                            MSFT\tSELL
                            """);
        });
    }

    @Test
    public void testModeWithLargeDataset() throws Exception {
        assertQuery("select mode(f) from tab")
                .ddl("create table tab as (" +
                        "select 'target' as f from long_sequence(100) " +
                        "union all " +
                        "select rnd_str(10, 10, 0) as f from long_sequence(5000)" +
                        ")")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        mode
                        target
                        """);
    }

    @Test
    public void testModeWithMixedDataTypes() throws Exception {
        assertQuery("select mode(l) mode_long, mode(d) mode_double, mode(s) mode_string, mode(sym) mode_symbol, mode(b) mode_boolean from tab")
                .ddl("create table tab as (" +
                        "select 100L as l, 1.5 as d, 'apple' as s, 'AAPL'::symbol as sym, true as b from long_sequence(3) " +
                        "union all " +
                        "select 200L as l, 2.5 as d, 'banana' as s, 'MSFT'::symbol as sym, false as b from long_sequence(1) " +
                        "union all " +
                        "select 300L as l, 3.5 as d, 'cherry' as s, 'GOOGL'::symbol as sym, true as b from long_sequence(2)" +
                        ")")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        mode_long\tmode_double\tmode_string\tmode_symbol\tmode_boolean
                        100\t1.5\tapple\tAAPL\ttrue
                        """);
    }

    @Test
    public void testModeWithNaNAndInfinity() throws Exception {
        assertQuery("select mode(f) from tab")
                .ddl("create table tab as (" +
                        "select 1.0 as f from long_sequence(3) " +
                        "union all " +
                        "select 'NaN'::double as f from long_sequence(1) " +
                        "union all " +
                        "select cast('+Infinity' as double) as f from long_sequence(1) " +
                        "union all " +
                        "select cast('-Infinity' as double) as f from long_sequence(1)" +
                        ")")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        mode
                        1.0
                        """);
    }

    @Test
    public void testModeWithNulls() throws Exception {
        assertQuery("select mode(f) from tab")
                .ddl("create table tab as (" +
                        "select null::long as f from long_sequence(3) " +
                        "union all " +
                        "select 5L as f from long_sequence(4) " +
                        "union all " +
                        "select 10L as f from long_sequence(2)" +
                        ")")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        mode
                        5
                        """);
    }

    @Test
    public void testModeWithOrderBy() throws Exception {
        assertQuery("select g, mode(f) from tab group by g order by mode(f) desc")
                .ddl("create table tab as (" +
                        "select 'A' as g, 1L as f from long_sequence(5) " +
                        "union all " +
                        "select 'B' as g, 2L as f from long_sequence(5) " +
                        "union all " +
                        "select 'C' as g, 3L as f from long_sequence(5)" +
                        ")")
                .expectSize()
                .returns("""
                        g\tmode
                        C\t3
                        B\t2
                        A\t1
                        """);
    }

    @Test
    public void testModeWithSampleBy() throws Exception {
        assertQuery("select k, mode(f) from tab sample by 1h")
                .ddl("create table tab as (" +
                        "select " +
                        "case when x % 3 = 1 then 'A' " +
                        "when x % 3 = 2 then 'B' " +
                        "else 'C' end as f, " +
                        "timestamp_sequence(0, 60*60*1000000L/10) k " +
                        "from long_sequence(30)" +
                        ") timestamp(k) partition by HOUR")
                .timestamp("k")
                .expectSize()
                .returns("""
                        k\tmode
                        1970-01-01T00:00:00.000000Z\tA
                        1970-01-01T01:00:00.000000Z\tB
                        1970-01-01T02:00:00.000000Z\tC
                        """);
    }

    @Test
    public void testModeWithSubquery() throws Exception {
        assertQuery("select department, mode(rating) as most_common_rating " +
                "from (" +
                "  select department, rating " +
                "  from employees " +
                "  where rating >= 70" +
                ") " +
                "group by department " +
                "order by department")
                .ddl("create table employees as (" +
                        "select 'Engineering' as department, 85L as rating from long_sequence(4) " +
                        "union all " +
                        "select 'Engineering' as department, 90L as rating from long_sequence(2) " +
                        "union all " +
                        "select 'Engineering' as department, 60L as rating from long_sequence(1) " +
                        "union all " +
                        "select 'Sales' as department, 75L as rating from long_sequence(3) " +
                        "union all " +
                        "select 'Sales' as department, 80L as rating from long_sequence(1) " +
                        "union all " +
                        "select 'Sales' as department, 65L as rating from long_sequence(1)" +
                        ")")
                .expectSize()
                .returns("""
                        department\tmost_common_rating
                        Engineering\t85
                        Sales\t75
                        """);
    }

    @Test
    public void testModeSetEmptyAllowsComputeNext() throws Exception {
        assertMemoryLeak(() -> {
            final Record record = new TestRecord();
            final Utf8String utf8Val = new Utf8String("hello");
            try (
                    GroupByAllocator allocator = new FastGroupByAllocator(1024, 1024 * 1024);
                    SimpleMapValue value = new SimpleMapValue(1)
            ) {
                // ModeLongGroupByFunction
                ModeLongGroupByFunction modeLong = new ModeLongGroupByFunction(configuration, new LongFunction() {
                    @Override
                    public long getLong(Record rec) {
                        return 42L;
                    }
                });
                modeLong.initValueTypes(new ArrayColumnTypes());
                modeLong.setAllocator(allocator);
                modeLong.setEmpty(value);
                Assert.assertEquals(0L, value.getLong(0));
                modeLong.computeNext(value, record, 0);
                Assert.assertEquals(42L, modeLong.getLong(value));

                // ModeDoubleGroupByFunction
                ModeDoubleGroupByFunction modeDouble = new ModeDoubleGroupByFunction(configuration, new DoubleFunction() {
                    @Override
                    public double getDouble(Record rec) {
                        return 3.5;
                    }
                });
                modeDouble.initValueTypes(new ArrayColumnTypes());
                modeDouble.setAllocator(allocator);
                modeDouble.setEmpty(value);
                Assert.assertEquals(0L, value.getLong(0));
                modeDouble.computeNext(value, record, 0);
                Assert.assertEquals(3.5, modeDouble.getDouble(value), 0.0);

                // ModeStringGroupByFunction
                ModeStringGroupByFunction modeStr = new ModeStringGroupByFunction(configuration, new StrFunction() {
                    @Override
                    public CharSequence getStrA(Record rec) {
                        return "world";
                    }

                    @Override
                    public CharSequence getStrB(Record rec) {
                        return "world";
                    }
                });
                modeStr.initValueTypes(new ArrayColumnTypes());
                modeStr.setAllocator(allocator);
                modeStr.setEmpty(value);
                Assert.assertEquals(0L, value.getLong(0));
                modeStr.computeNext(value, record, 0);
                Assert.assertEquals("world", modeStr.getStrA(value).toString());

                // ModeVarcharGroupByFunction
                ModeVarcharGroupByFunction modeVarchar = new ModeVarcharGroupByFunction(configuration, new VarcharFunction() {
                    @Override
                    public Utf8Sequence getVarcharA(Record rec) {
                        return utf8Val;
                    }

                    @Override
                    public Utf8Sequence getVarcharB(Record rec) {
                        return utf8Val;
                    }
                });
                modeVarchar.initValueTypes(new ArrayColumnTypes());
                modeVarchar.setAllocator(allocator);
                modeVarchar.setEmpty(value);
                Assert.assertEquals(0L, value.getLong(0));
                modeVarchar.computeNext(value, record, 0);
                Assert.assertTrue(Utf8s.equals(utf8Val, modeVarchar.getVarcharA(value)));

                // ModeSymbolGroupByFunction
                ModeSymbolGroupByFunction modeSym = new ModeSymbolGroupByFunction(configuration, new SymbolFunction() {
                    @Override
                    public int getInt(Record rec) {
                        return 7;
                    }

                    @Override
                    public boolean isSymbolTableStatic() {
                        return true;
                    }

                    @Override
                    public CharSequence getSymbol(Record rec) {
                        return "sym7";
                    }

                    @Override
                    public CharSequence getSymbolB(Record rec) {
                        return "sym7";
                    }

                    @Override
                    public CharSequence valueBOf(int key) {
                        return key == 7 ? "sym7" : null;
                    }

                    @Override
                    public CharSequence valueOf(int key) {
                        return key == 7 ? "sym7" : null;
                    }
                });
                modeSym.initValueTypes(new ArrayColumnTypes());
                modeSym.setAllocator(allocator);
                modeSym.setEmpty(value);
                Assert.assertEquals(0L, value.getLong(0));
                modeSym.computeNext(value, record, 0);
                Assert.assertEquals(7, modeSym.getInt(value));
                Assert.assertNotEquals(SymbolTable.VALUE_IS_NULL, modeSym.getInt(value));
            }
        });
    }
}