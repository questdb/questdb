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

package io.questdb.test.griffin.engine.functions.math;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.engine.functions.math.LeastNumericFunctionFactory;
import io.questdb.test.griffin.engine.AbstractFunctionFactoryTest;
import org.junit.Test;

public class LeastNumericFunctionFactoryTest extends AbstractFunctionFactoryTest {

    @Test
    public void testLeastNumericFunctionFactoryDecimalAndNanos() throws Exception {
        // the number of an instant is that of its LONG, whatever unit it counts
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DECIMAL(18,2), w DECIMAL(60,2), i DECIMAL(1,0), n TIMESTAMP_NS)");
            execute("INSERT INTO t VALUES (1500.25m, 1500.25m, 7m, 1500), (1499.99m, 1499.99m, 7m, 1500), (NULL, NULL, NULL, 1500), (3.5m, 3.5m, 7m, NULL)");
            assertQuery("SELECT least(d, n) d, least(n, w) w, least(i, n) i FROM t")
                    .expectSize()
                    .returns("""
                            d\tw\ti
                            1500.00\t1500.00\t7
                            1499.99\t1499.99\t7
                            1500.00\t1500.00\t1500
                            3.50\t3.50\t7
                            """);
        });
    }

    @Test
    public void testLeastNumericFunctionFactoryDecimalNulls() throws Exception {
        // NULL arguments are skipped, the result is NULL only when every argument is NULL
        assertQuery("select least(null::decimal(2,0), null::decimal(2,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select least(null::decimal(4,0), null::decimal(4,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select least(null::decimal(9,0), null::decimal(9,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select least(null::decimal(18,0), null::decimal(18,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select least(null::decimal(38,0), null::decimal(38,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select least(null::decimal(76,0), null::decimal(76,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");

        // single argument
        assertQuery("select least(null::decimal(2,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select least(null::decimal(4,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select least(null::decimal(9,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select least(null::decimal(18,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select least(null::decimal(38,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select least(null::decimal(76,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");

        // differing scales
        assertQuery("select least(null::decimal(1,0), null::decimal(2,1)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select least(null::decimal(2,0), null::decimal(4,2)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select least(null::decimal(5,0), null::decimal(9,4)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select least(null::decimal(9,0), null::decimal(18,9)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select least(null::decimal(19,0), null::decimal(38,19)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select least(null::decimal(38,0), null::decimal(76,38)) is null n")
                .expectSize()
                .returns("n\ntrue\n");

        // mixed NULL and non-NULL, the non-NULL argument wins
        assertQuery("select least(1::decimal(1,0), null::decimal(2,1))")
                .expectSize()
                .columnType(0, ColumnType.getDecimalType(2, 1))
                .returns("least\n1.0\n");
        assertQuery("select least(null::decimal(2,0), 1::decimal(4,2))")
                .expectSize()
                .columnType(0, ColumnType.getDecimalType(4, 2))
                .returns("least\n1.00\n");
        assertQuery("select least(1::decimal(5,0), null::decimal(9,4))")
                .expectSize()
                .columnType(0, ColumnType.getDecimalType(9, 4))
                .returns("least\n1.0000\n");
        assertQuery("select least(null::decimal(9,0), 1::decimal(18,9))")
                .expectSize()
                .columnType(0, ColumnType.getDecimalType(18, 9))
                .returns("least\n1.000000000\n");
        assertQuery("select least(1::decimal(19,0), null::decimal(38,19))")
                .expectSize()
                .columnType(0, ColumnType.getDecimalType(38, 19))
                .returns("least\n1.0000000000000000000\n");
        assertQuery("select least(null::decimal(38,0), 1::decimal(76,38))")
                .expectSize()
                .columnType(0, ColumnType.getDecimalType(76, 38))
                .returns("least\n1.00000000000000000000000000000000000000\n");
    }

    @Test
    public void testLeastNumericFunctionFactoryDecimalNullsMixedWithDouble() throws Exception {
        // a NULL decimal must be skipped, not treated as a value, once the result is promoted to double
        assertQuery("select least(1.5, null::decimal(2,0)) = 1.5 v")
                .expectSize()
                .returns("v\ntrue\n");
        assertQuery("select least(1.5, null::decimal(4,1)) = 1.5 v")
                .expectSize()
                .returns("v\ntrue\n");
        assertQuery("select least(1.5, null::decimal(9,2)) = 1.5 v")
                .expectSize()
                .returns("v\ntrue\n");
        assertQuery("select least(1.5, null::decimal(18,3)) = 1.5 v")
                .expectSize()
                .returns("v\ntrue\n");
        assertQuery("select least(1.5, null::decimal(38,2)) = 1.5 v")
                .expectSize()
                .returns("v\ntrue\n");
        assertQuery("select least(1.5, null::decimal(76,2)) = 1.5 v")
                .expectSize()
                .returns("v\ntrue\n");

        // reversed argument order
        assertQuery("select least(null::decimal(2,0), 1.5) = 1.5 v")
                .expectSize()
                .returns("v\ntrue\n");
        assertQuery("select least(null::decimal(38,2), 1.5) = 1.5 v")
                .expectSize()
                .returns("v\ntrue\n");
        assertQuery("select least(null::decimal(76,2), 1.5) = 1.5 v")
                .expectSize()
                .returns("v\ntrue\n");

        // float promotes to the double path too
        assertQuery("select least(1.5f, null::decimal(38,2)) = 1.5 v")
                .expectSize()
                .returns("v\ntrue\n");

        // a NULL decimal next to a non-NULL decimal, both widened to the double path
        assertQuery("select least(9.5, 2::decimal(9,2), null::decimal(9,2)) = 2.0 v")
                .expectSize()
                .returns("v\ntrue\n");
        assertQuery("select least(9.5, null::decimal(76,2), 2::decimal(38,2)) = 2.0 v")
                .expectSize()
                .returns("v\ntrue\n");

        // NULL only when every argument is NULL
        assertQuery("select least(null::double, null::decimal(38,2)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select least(null::decimal(2,0), null::double) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select least(null::decimal(76,2), null::decimal(2,0), null::double) is null n")
                .expectSize()
                .returns("n\ntrue\n");

        // no-regression guard, no NULL argument at all
        assertQuery("select least(9.5, 2::decimal(38,2)) = 2.0 v")
                .expectSize()
                .returns("v\ntrue\n");
        assertQuery("select least(1.5, 2::decimal(38,2)) = 1.5 v")
                .expectSize()
                .returns("v\ntrue\n");
    }

    @Test
    public void testLeastNumericFunctionFactoryDecimalOverflow() throws Exception {
        assertQuery("select least(123.456::decimal(76,73), 99999::int)")
                .fails(43, "inconvertible value: 99999 [INT -> DECIMAL(76,73)]");
    }

    @Test
    public void testLeastNumericFunctionFactoryDecimals() throws Exception {
        assertSqlWithTypes("least\n6.000:DECIMAL(8,3)\n", "select least(12::decimal(4,0), 6::decimal(4,3), null::decimal(5,0))");
        assertSqlWithTypes("least\n6.000:DECIMAL(28,3)\n", "select least(12::decimal(24,0), 6::decimal(24,3), null::decimal(25,0))");
        assertSqlWithTypes("least\n6.000:DECIMAL(48,3)\n", "select least(12::decimal(44,0), 6::decimal(44,3), null::decimal(45,0))");
        assertSqlWithTypes("least\n2.0:DECIMAL(2,1)\n", "select least(null::decimal(1,0), 2::decimal(2,1), 3::decimal(1,0))");
        assertSqlWithTypes("least\n1.00:DECIMAL(4,2)\n", "select least(1::decimal(1,0), 12.34::decimal(4,2), 6.7::decimal(2,1))");
        assertSqlWithTypes("least\n0.000:DECIMAL(8,3)\n", "select least(123.456::decimal(6,3), 100::short, null::byte)");
        assertSqlWithTypes("least\n123.45600:DECIMAL(15,5)\n", "select least(123.456::decimal(6,3), 99999::int, 123456.78901::DECIMAL(11,5))");
    }

    @Test
    public void testLeastNumericFunctionFactoryAllNulls() throws Exception {
        assertSqlWithTypes("least\nnull:LONG\n", "select least(null::long, null::long)");
        assertSqlWithTypes("least\nnull:DOUBLE\n", "select least(null::double, null::double)");
    }

    @Test
    public void testLeastNumericFunctionFactoryBytes() throws Exception {
        assertSqlWithTypes("least\n1:BYTE\n", "select least(1::byte, 40::byte)");
        assertSqlWithTypes("least\n1:BYTE\n", "select least(1::byte, 4::byte, 3::byte, 12::byte, 8::byte)");
    }

    @Test
    public void testLeastNumericFunctionFactoryConversions() throws Exception {
        assertSqlWithTypes("least\n1:INT\n", "select least(1, 4)");
        assertSqlWithTypes("least\n1:LONG\n", "select least(1, 4L)");
        assertSqlWithTypes("least\n1:LONG\n", "select least(1::short, 4L)");
        assertSqlWithTypes("least\n1:SHORT\n", "select least(1::short, 4::byte)");
        assertSqlWithTypes("least\n1.0:FLOAT\n", "select least(1::short, 4f)");
        assertSqlWithTypes("least\n1.0:DOUBLE\n", "select least(1::short, 4.0)");
        assertSqlWithTypes("least\n1.0:DOUBLE\n", "select least(1f, 4.0::double)");
        assertSqlWithTypes("least\n1.0:FLOAT\n", "select least(1f, 4::int)");
        // A short has a precision of 5 (32,768), when scaling it to match the decimal, we have a precision of 6 and a
        // scale of 1 -> DECIMAL(6, 1)
        assertSqlWithTypes("least\n1.0:DECIMAL(6,1)\n", "select least(1::decimal(2,1), 4::short)");
        // Doubles takes precedence over decimal has they have a much bigger range
        assertSqlWithTypes("least\n1.0:DOUBLE\n", "select least(4::decimal(2,1), 1d, null::decimal(1,0))");
    }

    @Test
    public void testLeastNumericFunctionFactoryDates() throws Exception {
        assertSqlWithTypes(
                "least\n2020-09-10T00:00:00.000Z:DATE\n",
                "select least('2020-09-10'::date, '2020-09-11'::date)"
        );
        assertSqlWithTypes(
                "least\n2020-09-03T00:00:00.000Z:DATE\n",
                "select least('2020-09-10'::date, '2020-09-11'::date, '2020-09-03'::date)"
        );
    }

    @Test
    public void testLeastNumericFunctionFactoryDoubles() throws Exception {
        assertSqlWithTypes("least\n5.3:DOUBLE\n", "select least(5.3, 9.2)");
        assertSqlWithTypes("least\n3.2:DOUBLE\n", "select least(5.3, 9.2, 6.5, 11.6, 3.2)");
    }

    @Test
    public void testLeastNumericFunctionFactoryFloats() throws Exception {
        assertSqlWithTypes("least\n5.3:FLOAT\n", "select least(5.3f, 9.2f)");
        assertSqlWithTypes("least\n3.2:FLOAT\n", "select least(5.3f, 9.2f, 6.5f, 11.6f, 3.2f)");
    }

    @Test
    public void testLeastNumericFunctionFactoryInts() throws Exception {
        assertSqlWithTypes("least\n1:INT\n", "select least(1, 40)");
        assertSqlWithTypes("least\n1:INT\n", "select least(1, 4, 3, 12, 8)");
    }

    @Test
    public void testLeastNumericFunctionFactoryLongs() throws Exception {
        assertSqlWithTypes("least\n1:LONG\n", "select least(1L, 40L)");
        assertSqlWithTypes("least\n1:LONG\n", "select least(1L, 4L, 3L, 12L, 8L)");
    }

    @Test
    public void testLeastNumericFunctionFactoryMixedTimestampIntegers() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT 1::date d, 999::timestamp ts, 999_999::timestamp_ns tn, 1::byte b, 2::short s, 3 i, 4L l FROM long_sequence(1))");
            assertQuery("SELECT least(null::timestamp, null::short, '2020-01-01T00:00:00.000000000Z'::timestamp_ns) FROM t")
                    .expectSize()
                    .columnType(0, ColumnType.TIMESTAMP_NANO)
                    .returns("least\n1970-01-01T00:00:00.000000000Z\n");
            assertQuery("SELECT least(1::byte, 2::short, 1::timestamp, 1001::timestamp_ns)")
                    .expectSize()
                    .returns("least\n1970-01-01T00:00:00.000000001Z\n");
            assertQuery("SELECT least(d, ts, tn, b, s, i, l, null) nano, least(d, ts, b, s, i, l, null) micro FROM t")
                    .expectSize()
                    .columnType(0, ColumnType.TIMESTAMP_NANO)
                    .columnType(1, ColumnType.TIMESTAMP_MICRO)
                    .returns("nano\tmicro\n1970-01-01T00:00:00.000000001Z\t1970-01-01T00:00:00.000001Z\n");
            assertQuery("SELECT least(null::short, null::byte, null::date, null::timestamp_ns) zero, least(null, null::date, null::timestamp_ns, null::int, null::long) missing")
                    .expectSize()
                    .returns("zero\tmissing\n1970-01-01T00:00:00.000000000Z\t\n");

            bindVariableService.setDate(0, 1);
            bindVariableService.setTimestamp(1, 999);
            bindVariableService.setTimestampNano(2, 999_999);
            bindVariableService.setByte(3, (byte) 1);
            bindVariableService.setShort(4, (short) 2);
            assertQuery("SELECT least($1, $2, $3, $4, $5)")
                    .expectSize()
                    .columnType(0, ColumnType.TIMESTAMP_NANO)
                    .returns("least\n1970-01-01T00:00:00.000000001Z\n");
        });
    }

    @Test
    public void testLeastNumericFunctionFactoryNulls() throws Exception {
        assertSqlWithTypes("least\n1:LONG\n", "select least(1L, null, 2L)");
        assertSqlWithTypes("least\n1:LONG\n", "select least(null, 1L, 2L)");
        assertSqlWithTypes("least\n1:LONG\n", "select least(1L, 2L, null)");
        assertSqlWithTypes("least\n1.0:DOUBLE\n", "select least(1.0, null, 2.0)");
        assertSqlWithTypes("least\n1.0:DOUBLE\n", "select least(null, 1.0, 2.0)");
        assertSqlWithTypes("least\n1.0:DOUBLE\n", "select least(1.0, 2.0, null)");
        // verify that we've cleaned up the counter array after the NULL returned earlier
        assertSqlWithTypes("least\n1:INT\n", "select least(1, 2)");
    }

    @Test
    public void testLeastNumericFunctionFactoryShorts() throws Exception {
        assertSqlWithTypes("least\n1:SHORT\n", "select least(1::short, 40::short)");
        assertSqlWithTypes("least\n1:SHORT\n", "select least(1::short, 4::short, 3::short, 12::short, 8::short)");
    }

    @Test
    public void testLeastNumericFunctionFactoryTimestamps() throws Exception {
        assertSqlWithTypes(
                "least\n2020-09-10T20:00:00.000000Z:TIMESTAMP\n",
                "select least('2020-09-10T20:00:00.000000Z'::timestamp, '2020-09-10T20:01:00.000000Z'::timestamp)"
        );
        assertSqlWithTypes(
                "least\n2020-09-01T20:00:00.000000Z:TIMESTAMP\n",
                "select least('2020-09-10T20:00:00.000000Z'::timestamp, '2020-09-10T20:01:00.000000Z'::timestamp, '2020-09-01T20:00:00.000000Z'::timestamp, null)"
        );
        assertSqlWithTypes(
                "least\n2020-09-10T20:00:00.000000123Z:TIMESTAMP_NS\n",
                "select least('2020-09-10T20:00:00.000000123Z'::timestamp_ns, '2020-09-10T20:01:00.000000123Z'::timestamp_ns, '2020-09-11T20:00:00.000000789Z'::timestamp_ns, null)"
        );
        assertSqlWithTypes(
                "least\n2020-09-10T00:00:00.000000000Z:TIMESTAMP_NS\n",
                "select least('2020-09-10T00:00:00.000Z'::date, '2020-09-10T20:01:00.000000Z'::timestamp, '2020-09-11T20:00:00.000000789Z'::timestamp_ns, null)"
        );
        assertSqlWithTypes(
                """
                        least
                        1970-01-01T00:00:00.123456789Z:TIMESTAMP_NS
                        """,
                "select least('2020-09-10T00:00:00.000Z'::date, '2020-09-10T20:01:00.000000Z'::timestamp, '2020-09-11T20:00:00.000000789Z'::timestamp_ns, null, 123456789L)"
        );
        assertSqlWithTypes(
                """
                        least
                        2020-09-10T00:00:00.000000Z:TIMESTAMP
                        """,
                "select least('2020-09-10T00:00:00.000Z'::date, '2020-09-10T20:01:00.000000Z'::timestamp, '2020-09-11T20:00:00.000000Z'::timestamp, null, 123456789000000000L)"
        );
    }

    @Test
    public void testLeastNumericFunctionFactoryUnsupportedTypes() throws Exception {
        assertQuery("select least(5, 5.2, 'abc', 2)").fails(21, "unsupported type");
        assertQuery("select least(5, 5.2, 'abc'::varchar, 2)").fails(26, "unsupported type");
    }

    @Test
    public void testLeastNumericFunctionFactoryWith1Arg() throws Exception {
        assertSqlWithTypes("least\n40:LONG\n", "select least(40::long)");
        assertSqlWithTypes("least\n40.2:DOUBLE\n", "select least(40.2::double)");
    }

    @Test
    public void testLeastNumericFunctionFactoryWithData() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_int() a, rnd_int() b from long_sequence(20))");

            assertSqlWithTypes(
                    """
                            least
                            -1148479920:INT
                            -727724771:INT
                            -948263339:INT
                            592859671:INT
                            -847531048:INT
                            -2041844972:INT
                            -1575378703:INT
                            806715481:INT
                            1569490116:INT
                            -409854405:INT
                            1530831067:INT
                            -1532328444:INT
                            -1849627000:INT
                            -1432278050:INT
                            -1792928964:INT
                            -1844391305:INT
                            -1153445279:INT
                            -1715058769:INT
                            -1125169127:INT
                            -1975183723:INT
                            """,
                    "select least(a, b) from x"
            );
        });
    }

    @Test
    public void testLeastNumericFunctionFactoryWithNoArgs() throws Exception {
        assertQuery("select least();").fails(7, "at least one argument is required ");
    }

    @Test
    public void testMultiLeastFunctionInSingleQuery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (timestamp TIMESTAMP, symbol SYMBOL, price DOUBLE, amount DOUBLE) TIMESTAMP(timestamp) PARTITION BY DAY;");
            execute(
                    "INSERT INTO x VALUES " +
                            "('2021-10-05T11:31:35.878Z', 'AAPL', 245, 123.4), " +
                            "('2021-10-05T12:31:35.878Z', 'AAPL', 245, 123.3), " +
                            "('2021-10-05T13:31:35.878Z', 'AAPL', 250, 123.1), " +
                            "('2021-10-05T14:31:35.878Z', 'AAPL', 250, 123.0);"
            );

            assertQuery("select least(price, 247), least(amount, 123.2) from x")
                    .expectSize()
                    .returns("""
                            least\tleast1
                            245.0\t123.2
                            245.0\t123.2
                            247.0\t123.1
                            247.0\t123.0
                            """);
        });
    }

    @Override
    protected FunctionFactory getFunctionFactory() {
        return new LeastNumericFunctionFactory();
    }
}
