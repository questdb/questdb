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

package io.questdb.test.griffin.engine.functions.date;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.constants.CharConstant;
import io.questdb.griffin.engine.functions.date.TimestampDiffFunctionFactory;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8String;
import io.questdb.test.griffin.engine.AbstractFunctionFactoryTest;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.BindVariableTestSetter;
import org.junit.Assert;
import org.junit.Test;

public class TimestampDiffFunctionFactoryTest extends AbstractFunctionFactoryTest {

    @Test
    public void testDayConstantEndNaN() throws Exception {
        assertQuery("select datediff('d', to_timestamp(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('d', to_timestamp_ns(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testDayConstantSimple() throws Exception {
        assertQuery("select datediff('d', to_timestamp(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        365
                        365
                        """);

        assertQuery("select datediff('d', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        365
                        365
                        """);

        assertQuery("select datediff('d', to_timestamp(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        365
                        365
                        """);

        assertQuery("select datediff('d', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        365
                        365
                        """);
    }

    @Test
    public void testDayConstantStartNaN() throws Exception {
        assertQuery("select datediff('d', cast(NaN as long), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('d', cast(NaN as long), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testDayEndNan() throws Exception {
        assertMemoryLeak(() -> call('d', 1587275364886758L, Numbers.LONG_NULL).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testDayNegative() throws Exception {
        assertMemoryLeak(() -> call('d', 1587707359886758L, 1587275359886758L).andAssert(5, 0.0001));
    }

    @Test
    public void testDaySimple() throws Exception {
        assertMemoryLeak(() -> call('d', 1587275359886758L, 1587707359886758L).andAssert(5, 0.0001));
    }

    @Test
    public void testDayStartNan() throws Exception {
        assertMemoryLeak(() -> call('d', Numbers.LONG_NULL, 1587275359886758L).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testDynamicFunction() throws Exception {
        execute("create table x as (" +
                "select " +
                "rnd_symbol('u', 'n', 'T') as s," +
                "timestamp_sequence(0, 1000000) as ts, " +
                "timestamp_sequence_ns(0, 2000000000) as ts_ns " +
                "from long_sequence(10)" +
                ") timestamp(ts)");
        assertQuery("select datediff('u', 1000000::timestamp, ts) from x;")
                .expectSize()
                .returns("""
                        datediff
                        1000000
                        0
                        1000000
                        2000000
                        3000000
                        4000000
                        5000000
                        6000000
                        7000000
                        8000000
                        """);

        assertQuery("select datediff('u', 1000000000::timestamp_ns, ts) from x;")
                .expectSize()
                .returns("""
                        datediff
                        1000000
                        0
                        1000000
                        2000000
                        3000000
                        4000000
                        5000000
                        6000000
                        7000000
                        8000000
                        """);

        assertQuery("select datediff('n', ts, 1000000000::timestamp_ns) from x;")
                .expectSize()
                .returns("""
                        datediff
                        1000000000
                        0
                        1000000000
                        2000000000
                        3000000000
                        4000000000
                        5000000000
                        6000000000
                        7000000000
                        8000000000
                        """);

        assertQuery("select datediff('u', ts, 1000000::timestamp) from x;")
                .expectSize()
                .returns("""
                        datediff
                        1000000
                        0
                        1000000
                        2000000
                        3000000
                        4000000
                        5000000
                        6000000
                        7000000
                        8000000
                        """);

        assertQuery("select s, datediff(s, ts, ts_ns) from x;")
                .expectSize()
                .returns("""
                        s\tdatediff
                        u\t0
                        u\t1000000
                        n\t2000000000
                        T\t3000
                        T\t4000
                        T\t5000
                        T\t6000
                        n\t7000000000
                        u\t8000000
                        n\t9000000000
                        """);
    }

    @Test
    public void testHourConstantEndNaN() throws Exception {
        assertQuery("select datediff('h', to_timestamp(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('h', to_timestamp_ns(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testHourConstantSimple() throws Exception {
        assertQuery("select datediff('h', to_timestamp(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        8760
                        8760
                        """);
        assertQuery("select datediff('h', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        8760
                        8760
                        """);
        assertQuery("select datediff('h', to_timestamp(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        8760
                        8760
                        """);
        assertQuery("select datediff('h', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        8760
                        8760
                        """);
    }

    @Test
    public void testHourConstantStartNaN() throws Exception {
        assertQuery("select datediff('h', cast(NaN as long), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('h', cast(NaN as long), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testHourEndNan() throws Exception {
        assertMemoryLeak(() -> call('h', 1587275364886758L, Numbers.LONG_NULL).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testHourNegative() throws Exception {
        assertMemoryLeak(() -> call('h', 1587293359886758L, 1587275359886758L).andAssert(5, 0.0001));
    }

    @Test
    public void testHourSimple() throws Exception {
        assertMemoryLeak(() -> call('h', 1587275359886758L, 1587293359886758L).andAssert(5, 0.0001));
    }

    @Test
    public void testHourStartNan() throws Exception {
        assertMemoryLeak(() -> call('h', Numbers.LONG_NULL, 1587275359886758L).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testMicroConstantEndNaN() throws Exception {
        assertQuery("select datediff('u', to_timestamp(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('u', to_timestamp_ns(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testMicroConstantSimple() throws Exception {
        assertQuery("select datediff('u', to_timestamp(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        31536000000000
                        31536000000000
                        """);

        assertQuery("select datediff('u', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        31536000000000
                        31536000000000
                        """);
        assertQuery("select datediff('u', to_timestamp(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        31536000000000
                        31536000000000
                        """);
        assertQuery("select datediff('u', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        31536000000000
                        31536000000000
                        """);
    }

    @Test
    public void testMicroConstantStartNaN() throws Exception {
        assertQuery("select datediff('u', cast(NaN as long), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('u', cast(NaN as long), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testMicroEndNan() throws Exception {
        assertMemoryLeak(() -> call('u', 1587275364886758L, Numbers.LONG_NULL).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testMicroNegative() throws Exception {
        assertMemoryLeak(() -> call('u', 1587275364886753L, 1587275364886758L).andAssert(5, 0.0001));
    }

    @Test
    public void testMicroSimple() throws Exception {
        assertMemoryLeak(() -> call('u', 1587275359886758L, 1587275359886763L).andAssert(5, 0.0001));
    }

    @Test
    public void testMicroStartNan() throws Exception {
        assertMemoryLeak(() -> call('u', Numbers.LONG_NULL, 1587275359886758L).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testMilliConstantEndNaN() throws Exception {
        assertQuery("select datediff('T', to_timestamp(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('T', to_timestamp_ns(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testMilliConstantSimple() throws Exception {
        assertQuery("select datediff('T', to_timestamp(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        31536000000
                        31536000000
                        """);

        assertQuery("select datediff('T', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        31536000000
                        31536000000
                        """);

        assertQuery("select datediff('T', to_timestamp(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        31536000000
                        31536000000
                        """);

        assertQuery("select datediff('T', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        31536000000
                        31536000000
                        """);
    }

    @Test
    public void testMilliConstantStartNaN() throws Exception {
        assertQuery("select datediff('T', cast(NaN as long), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('T', cast(NaN as long), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testMilliEndNan() throws Exception {
        assertMemoryLeak(() -> call('T', 1587275364886758L, Numbers.LONG_NULL).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testMilliNegative() throws Exception {
        assertMemoryLeak(() -> call('T', 1587275364881758L, 1587275364886758L).andAssert(5, 0.0001));
    }

    @Test
    public void testMilliSimple() throws Exception {
        assertMemoryLeak(() -> call('T', 1587275359886758L, 1587275359891758L).andAssert(5, 0.0001));
    }

    @Test
    public void testMilliStartNan() throws Exception {
        assertMemoryLeak(() -> call('T', Numbers.LONG_NULL, 1587275359886758L).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testMinuteConstantEndNaN() throws Exception {
        assertQuery("select datediff('m', to_timestamp(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('m', to_timestamp_ns(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testMinuteConstantSimple() throws Exception {
        assertQuery("select datediff('m', to_timestamp(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        525600
                        525600
                        """);

        assertQuery("select datediff('m', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        525600
                        525600
                        """);

        assertQuery("select datediff('m', to_timestamp(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        525600
                        525600
                        """);

        assertQuery("select datediff('m', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        525600
                        525600
                        """);
    }

    @Test
    public void testMinuteConstantStartNaN() throws Exception {
        assertQuery("select datediff('m', cast(NaN as long), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('m', cast(NaN as long), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testMinuteEndNan() throws Exception {
        assertMemoryLeak(() -> call('m', 1587275364886758L, Numbers.LONG_NULL).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testMinuteNegative() throws Exception {
        assertMemoryLeak(() -> call('m', 1587275659886758L, 1587275359886758L).andAssert(5, 0.0001));
    }

    @Test
    public void testMinuteSimple() throws Exception {
        assertMemoryLeak(() -> call('m', 1587275359886758L, 1587275659886758L).andAssert(5, 0.0001));
    }

    @Test
    public void testMinuteStartNan() throws Exception {
        assertMemoryLeak(() -> call('m', Numbers.LONG_NULL, 1587275359886758L).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testMonthConstantEndNaN() throws Exception {
        assertQuery("select datediff('M', to_timestamp(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('M', to_timestamp_ns(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testMonthConstantSimple() throws Exception {
        assertQuery("select datediff('M', to_timestamp(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        12
                        12
                        """);

        assertQuery("select datediff('M', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        12
                        12
                        """);

        assertQuery("select datediff('M', to_timestamp(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        12
                        12
                        """);

        assertQuery("select datediff('M', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        12
                        12
                        """);
    }

    @Test
    public void testMonthConstantStartNaN() throws Exception {
        assertQuery("select datediff('M', cast(NaN as long), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('M', cast(NaN as long), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testMonthEndNan() throws Exception {
        assertMemoryLeak(() -> call('M', 1587275364886758L, Numbers.LONG_NULL).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testMonthNegative() throws Exception {
        assertMemoryLeak(() -> call('M', 1600494559886758L, 1587275359886758L).andAssert(5, 0.0001));
    }

    @Test
    public void testMonthSimple() throws Exception {
        assertMemoryLeak(() -> call('M', 1587275359886758L, 1600494559886758L).andAssert(5, 0.0001));
    }

    @Test
    public void testMonthStartNan() throws Exception {
        assertMemoryLeak(() -> call('M', Numbers.LONG_NULL, 1587275359886758L).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testNanoConstantEndNaN() throws Exception {
        assertQuery("select datediff('n', to_timestamp(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('n', to_timestamp_ns(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testNanoConstantSimple() throws Exception {
        assertQuery("select datediff('n', to_timestamp(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        31536000000000000
                        31536000000000000
                        """);

        assertQuery("select datediff('n', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        31536000000000000
                        31536000000000000
                        """);
        assertQuery("select datediff('n', to_timestamp(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        31536000000000000
                        31536000000000000
                        """);
        assertQuery("select datediff('n', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        31536000000000000
                        31536000000000000
                        """);
    }

    @Test
    public void testNanoConstantStartNaN() throws Exception {
        assertQuery("select datediff('n', cast(NaN as long), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('n', cast(NaN as long), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testNanoEndNan() throws Exception {
        assertMemoryLeak(() -> call('n', 1587275364886758L, Numbers.LONG_NULL).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testNanoNegative() throws Exception {
        assertMemoryLeak(() -> call('n', 1587275364886753L, 1587275364886758L).andAssert(5000, 0.0001));
    }

    @Test
    public void testNanoSimple() throws Exception {
        assertMemoryLeak(() -> call('n', 1587275359886758L, 1587275359886763L).andAssert(5000, 0.0001));
    }

    @Test
    public void testNanoStartNan() throws Exception {
        assertMemoryLeak(() -> call('n', Numbers.LONG_NULL, 1587275359886758L).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testRuntimeConstantTextFailsAtQueryStart() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT)");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1), ('2024-01-01T23:59:59.000000Z', 2)");
            execute("CREATE TABLE e (ts TIMESTAMP, v INT)");
            for (String textType : new String[]{"STRING", "VARCHAR"}) {
                final String error = "inconvertible value: `abc` [" + textType + " -> TIMESTAMP_NS]";
                final ObjList<BindVarTuple> cases = new ObjList<>();
                cases.add(BindVarTuple.ok("valid text", """
                        v\tdiff
                        1\t86400
                        2\t1
                        """, text(textType, "2024-01-02")));
                final String overRows = "SELECT v, datediff('s', ts, :e) diff FROM t";
                cases.add(BindVarTuple.fails("invalid text", overRows.indexOf(":e"), error, text(textType, "abc")));
                assertQuery(overRows).noLeakCheck().expectSize().assertBinds(cases);

                cases.clear();
                final String overNoRows = "SELECT v, datediff('s', ts, :e) diff FROM e";
                cases.add(BindVarTuple.fails("invalid text over no rows", overNoRows.indexOf(":e"), error, text(textType, "abc")));
                assertQuery(overNoRows).noLeakCheck().expectSize().assertBinds(cases);
            }
        });
    }

    @Test
    public void testRuntimeConstantTextParsesOnce() throws Exception {
        final FunctionParser parser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
        final FunctionFactoryDescriptor descriptor = new FunctionFactoryDescriptor(getFunctionFactory());
        final CountingTextFunction text = new CountingTextFunction("2021-01-01T00:00:01.000000Z");
        final ObjList<Function> args = new ObjList<>(CharConstant.newInstance('s'), new ColumnFunction(1_609_459_200_000_000L), text);
        final IntList argPositions = new IntList();
        argPositions.add(9);
        argPositions.add(14);
        argPositions.add(18);
        parser.getFunctionResolver().convertTemporalText(new FunctionResolver.Resolution(), descriptor, args, argPositions);
        try (Function function = parser.getFunctionResolver().createFunction(descriptor, 0, "datediff", args, argPositions, sqlExecutionContext)) {
            function.init(null, sqlExecutionContext);
            for (int i = 0; i < 1_000; i++) {
                Assert.assertEquals(1, function.getLong(null));
            }
            Assert.assertEquals(1, text.getStrACalls);
        }
    }

    @Test
    public void testSecondConstantEndNaN() throws Exception {
        assertQuery("select datediff('s', to_timestamp(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('s', to_timestamp_ns(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testSecondConstantSimple() throws Exception {
        assertQuery("select datediff('s', to_timestamp(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        31536000
                        31536000
                        """);

        assertQuery("select datediff('s', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        31536000
                        31536000
                        """);

        assertQuery("select datediff('s', to_timestamp(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        31536000
                        31536000
                        """);

        assertQuery("select datediff('s', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        31536000
                        31536000
                        """);
    }

    @Test
    public void testSecondConstantStartNaN() throws Exception {
        assertQuery("select datediff('s', cast(NaN as long), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('s', cast(NaN as long), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testSecondEndNan() throws Exception {
        assertMemoryLeak(() -> call('s', 1587275364886758L, Numbers.LONG_NULL).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testSecondNegative() throws Exception {
        assertMemoryLeak(() -> call('s', 1587275364886758L, 1587275359886758L).andAssert(5, 0.0001));
    }

    @Test
    public void testSecondSimple() throws Exception {
        assertMemoryLeak(() -> call('s', 1587275359886758L, 1587275364886758L).andAssert(5, 0.0001));
    }

    @Test
    public void testSecondStartNan() throws Exception {
        assertMemoryLeak(() -> call('s', Numbers.LONG_NULL, 1587275359886758L).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testUnknownPeriod() throws Exception {
        assertMemoryLeak(() -> call('/', 1587275359886758L, 1587275364886758L).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testWeekConstantEndNaN() throws Exception {
        assertQuery("select datediff('w', to_timestamp(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('w', to_timestamp_ns(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testWeekConstantSimple() throws Exception {
        assertQuery("select datediff('w', to_timestamp(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        52
                        52
                        """);

        assertQuery("select datediff('w', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        52
                        52
                        """);

        assertQuery("select datediff('w', to_timestamp(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        52
                        52
                        """);

        assertQuery("select datediff('w', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        52
                        52
                        """);
    }

    @Test
    public void testWeekConstantStartNaN() throws Exception {
        assertQuery("select datediff('w', cast(NaN as long), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('w', cast(NaN as long), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testWeekEndNan() throws Exception {
        assertMemoryLeak(() -> call('w', 1587275364886758L, Numbers.LONG_NULL).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testWeekNegative() throws Exception {
        assertMemoryLeak(() -> call('w', 1590299359886758L, 1587275359886758L).andAssert(5, 0.0001));
    }

    @Test
    public void testWeekSimple() throws Exception {
        assertMemoryLeak(() -> call('w', 1587275359886758L, 1590299359886758L).andAssert(5, 0.0001));
    }

    @Test
    public void testWeekStartNan() throws Exception {
        assertMemoryLeak(() -> call('w', Numbers.LONG_NULL, 1587275359886758L).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testYearConstantEndNaN() throws Exception {
        assertQuery("select datediff('y', to_timestamp(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('y', to_timestamp_ns(concat('202',x),'yyyy'), cast(NaN as long)) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testYearConstantSimple() throws Exception {
        assertQuery("select datediff('y', to_timestamp(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        1
                        1
                        """);

        assertQuery("select datediff('y', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        1
                        1
                        """);

        assertQuery("select datediff('y', to_timestamp(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        1
                        1
                        """);

        assertQuery("select datediff('y', to_timestamp_ns(concat('202',x),'yyyy'), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        1
                        1
                        """);
    }

    @Test
    public void testYearConstantStartNaN() throws Exception {
        assertQuery("select datediff('y', cast(NaN as long), to_timestamp(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);

        assertQuery("select datediff('y', cast(NaN as long), to_timestamp_ns(concat('202', x+1),'yyyy')) from long_sequence(2);")
                .expectSize()
                .returns("""
                        datediff
                        null
                        null
                        """);
    }

    @Test
    public void testYearEndNan() throws Exception {
        assertMemoryLeak(() -> call('y', 1587275364886758L, Numbers.LONG_NULL).andAssert(Double.NaN, 0.0001));
    }

    @Test
    public void testYearNegative() throws Exception {
        assertMemoryLeak(() -> call('y', 1745041759886758L, 1587275359886758L).andAssert(5, 0.0001));
    }

    @Test
    public void testYearSimple() throws Exception {
        assertMemoryLeak(() -> call('y', 1587275359886758L, 1745041759886758L).andAssert(5, 0.0001));
    }

    @Test
    public void testYearStartNan() throws Exception {
        assertMemoryLeak(() -> call('y', Numbers.LONG_NULL, 1587275359886758L).andAssert(Double.NaN, 0.0001));
    }

    @Override
    protected FunctionFactory getFunctionFactory() {
        return new TimestampDiffFunctionFactory();
    }

    private static BindVariableTestSetter text(String textType, String value) {
        return bindVariableService -> {
            if (textType.equals("STRING")) {
                bindVariableService.setStr("e", value);
            } else {
                bindVariableService.setVarchar("e", new Utf8String(value));
            }
        };
    }

    private static class ColumnFunction extends TimestampFunction {
        private final long value;

        private ColumnFunction(long value) {
            super(ColumnType.TIMESTAMP_MICRO);
            this.value = value;
        }

        @Override
        public long getTimestamp(Record rec) {
            return value;
        }
    }

    private static class CountingTextFunction extends StrFunction {
        private final String value;
        private int getStrACalls;

        private CountingTextFunction(String value) {
            this.value = value;
        }

        @Override
        public CharSequence getStrA(Record rec) {
            getStrACalls++;
            return value;
        }

        @Override
        public CharSequence getStrB(Record rec) {
            return getStrA(rec);
        }

        @Override
        public boolean isRuntimeConstant() {
            return true;
        }
    }
}
