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
import io.questdb.griffin.engine.functions.math.GreatestNumericFunctionFactory;
import io.questdb.test.griffin.engine.AbstractFunctionFactoryTest;
import org.junit.Test;

public class GreatestNumericFunctionFactoryTest extends AbstractFunctionFactoryTest {

    @Test
    public void testGreatestNumericFunctionFactoryAllNulls() throws Exception {
        assertSqlWithTypes("greatest\nnull:LONG\n", "select greatest(null::long, null::long)");
        assertSqlWithTypes("greatest\nnull:DOUBLE\n", "select greatest(null::double, null::double)");
    }

    @Test
    public void testGreatestNumericFunctionFactoryBytes() throws Exception {
        assertSqlWithTypes("greatest\n40:BYTE\n", "select greatest(1::byte, 40::byte)");
        assertSqlWithTypes("greatest\n12:BYTE\n", "select greatest(1::byte, 4::byte, 3::byte, 12::byte, 8::byte)");
    }

    @Test
    public void testGreatestNumericFunctionFactoryConversions() throws Exception {
        assertSqlWithTypes("greatest\n4:INT\n", "select greatest(1, 4)");
        assertSqlWithTypes("greatest\n4:LONG\n", "select greatest(1, 4L)");
        assertSqlWithTypes("greatest\n4:LONG\n", "select greatest(1::short, 4L)");
        assertSqlWithTypes("greatest\n4:SHORT\n", "select greatest(1::short, 4::byte)");
        assertSqlWithTypes("greatest\n4.0:FLOAT\n", "select greatest(1::short, 4f)");
        assertSqlWithTypes("greatest\n4.0:DOUBLE\n", "select greatest(1::short, 4.0)");
        assertSqlWithTypes("greatest\n4.0:DOUBLE\n", "select greatest(1f, 4.0::double)");
        assertSqlWithTypes("greatest\n4.0:FLOAT\n", "select greatest(1f, 4::int)");
        // A short has a precision of 5 (32,768), when scaling it to match the decimal, we have a precision of 6 and a
        // scale of 1 -> DECIMAL(6, 1)
        assertSqlWithTypes("greatest\n4.0:DECIMAL(6,1)\n", "select greatest(1::decimal(2,1), 4::short)");
        // Doubles takes precedence over decimal has they have a much bigger range
        assertSqlWithTypes("greatest\n4.0:DOUBLE\n", "select greatest(4::decimal(2,1), 1d, null::decimal(1,0))");
    }

    @Test
    public void testGreatestNumericFunctionFactoryDates() throws Exception {
        assertSqlWithTypes(
                "greatest\n2020-09-11T00:00:00.000Z:DATE\n",
                "select greatest('2020-09-10'::date, '2020-09-11'::date)"
        );
        assertSqlWithTypes(
                "greatest\n2020-09-13T00:00:00.000Z:DATE\n",
                "select greatest('2020-09-10'::date, '2020-09-11'::date, '2020-09-13'::date)"
        );
    }

    @Test
    public void testGreatestNumericFunctionFactoryDecimalAndNanos() throws Exception {
        // the number of an instant is that of its LONG, whatever unit it counts
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DECIMAL(18,2), w DECIMAL(60,2), i DECIMAL(1,0), n TIMESTAMP_NS)");
            execute("INSERT INTO t VALUES (1500.25m, 1500.25m, 7m, 1500), (1499.99m, 1499.99m, 7m, 1500), (NULL, NULL, NULL, 1500), (3.5m, 3.5m, 7m, NULL)");
            assertQuery("SELECT greatest(d, n) d, greatest(n, w) w, greatest(i, n) i FROM t")
                    .expectSize()
                    .returns("""
                            d\tw\ti
                            1500.25\t1500.25\t1500
                            1500.00\t1500.00\t1500
                            1500.00\t1500.00\t1500
                            3.50\t3.50\t7
                            """);
        });
    }

    @Test
    public void testGreatestNumericFunctionFactoryDecimalNulls() throws Exception {
        // NULL arguments are skipped, the result is NULL only when every argument is NULL
        assertQuery("select greatest(null::decimal(2,0), null::decimal(2,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select greatest(null::decimal(4,0), null::decimal(4,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select greatest(null::decimal(9,0), null::decimal(9,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select greatest(null::decimal(18,0), null::decimal(18,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select greatest(null::decimal(38,0), null::decimal(38,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select greatest(null::decimal(76,0), null::decimal(76,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");

        // single argument
        assertQuery("select greatest(null::decimal(2,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select greatest(null::decimal(4,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select greatest(null::decimal(9,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select greatest(null::decimal(18,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select greatest(null::decimal(38,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select greatest(null::decimal(76,0)) is null n")
                .expectSize()
                .returns("n\ntrue\n");

        // differing scales
        assertQuery("select greatest(null::decimal(1,0), null::decimal(2,1)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select greatest(null::decimal(2,0), null::decimal(4,2)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select greatest(null::decimal(5,0), null::decimal(9,4)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select greatest(null::decimal(9,0), null::decimal(18,9)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select greatest(null::decimal(19,0), null::decimal(38,19)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select greatest(null::decimal(38,0), null::decimal(76,38)) is null n")
                .expectSize()
                .returns("n\ntrue\n");

        // mixed NULL and non-NULL, the non-NULL argument wins
        assertQuery("select greatest(1::decimal(1,0), null::decimal(2,1))")
                .expectSize()
                .columnType(0, ColumnType.getDecimalType(2, 1))
                .returns("greatest\n1.0\n");
        assertQuery("select greatest(null::decimal(2,0), 1::decimal(4,2))")
                .expectSize()
                .columnType(0, ColumnType.getDecimalType(4, 2))
                .returns("greatest\n1.00\n");
        assertQuery("select greatest(1::decimal(5,0), null::decimal(9,4))")
                .expectSize()
                .columnType(0, ColumnType.getDecimalType(9, 4))
                .returns("greatest\n1.0000\n");
        assertQuery("select greatest(null::decimal(9,0), 1::decimal(18,9))")
                .expectSize()
                .columnType(0, ColumnType.getDecimalType(18, 9))
                .returns("greatest\n1.000000000\n");
        assertQuery("select greatest(1::decimal(19,0), null::decimal(38,19))")
                .expectSize()
                .columnType(0, ColumnType.getDecimalType(38, 19))
                .returns("greatest\n1.0000000000000000000\n");
        assertQuery("select greatest(null::decimal(38,0), 1::decimal(76,38))")
                .expectSize()
                .columnType(0, ColumnType.getDecimalType(76, 38))
                .returns("greatest\n1.00000000000000000000000000000000000000\n");
    }

    @Test
    public void testGreatestNumericFunctionFactoryDecimalNullsMixedWithDouble() throws Exception {
        // a NULL decimal must be skipped, not treated as a value, once the result is promoted to double
        assertQuery("select greatest(-1.5, null::decimal(2,0)) = -1.5 v")
                .expectSize()
                .returns("v\ntrue\n");
        assertQuery("select greatest(-1.5, null::decimal(4,1)) = -1.5 v")
                .expectSize()
                .returns("v\ntrue\n");
        assertQuery("select greatest(-1.5, null::decimal(9,2)) = -1.5 v")
                .expectSize()
                .returns("v\ntrue\n");
        assertQuery("select greatest(-1.5, null::decimal(18,3)) = -1.5 v")
                .expectSize()
                .returns("v\ntrue\n");
        assertQuery("select greatest(-1.5, null::decimal(38,2)) = -1.5 v")
                .expectSize()
                .returns("v\ntrue\n");
        assertQuery("select greatest(-1.5, null::decimal(76,2)) = -1.5 v")
                .expectSize()
                .returns("v\ntrue\n");

        // reversed argument order
        assertQuery("select greatest(null::decimal(2,0), -1.5) = -1.5 v")
                .expectSize()
                .returns("v\ntrue\n");
        assertQuery("select greatest(null::decimal(38,2), -1.5) = -1.5 v")
                .expectSize()
                .returns("v\ntrue\n");
        assertQuery("select greatest(null::decimal(76,2), -1.5) = -1.5 v")
                .expectSize()
                .returns("v\ntrue\n");

        // float promotes to the double path too
        assertQuery("select greatest(-1.5f, null::decimal(38,2)) = -1.5 v")
                .expectSize()
                .returns("v\ntrue\n");

        // a NULL decimal next to a non-NULL decimal, both widened to the double path
        assertQuery("select greatest(-9.5, -2::decimal(9,2), null::decimal(9,2)) = -2.0 v")
                .expectSize()
                .returns("v\ntrue\n");
        assertQuery("select greatest(-9.5, null::decimal(76,2), -2::decimal(38,2)) = -2.0 v")
                .expectSize()
                .returns("v\ntrue\n");

        // NULL only when every argument is NULL
        assertQuery("select greatest(null::double, null::decimal(38,2)) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select greatest(null::decimal(2,0), null::double) is null n")
                .expectSize()
                .returns("n\ntrue\n");
        assertQuery("select greatest(null::decimal(76,2), null::decimal(2,0), null::double) is null n")
                .expectSize()
                .returns("n\ntrue\n");

        // no-regression guard, no NULL argument at all
        assertQuery("select greatest(-9.5, -2::decimal(38,2)) = -2.0 v")
                .expectSize()
                .returns("v\ntrue\n");
        assertQuery("select greatest(-1.5, -2::decimal(38,2)) = -1.5 v")
                .expectSize()
                .returns("v\ntrue\n");
    }

    @Test
    public void testGreatestNumericFunctionFactoryDecimalOverflow() throws Exception {
        assertQuery("select greatest(123.456::decimal(76,73), 99999::int)")
                .fails(46, "inconvertible value: 99999 [INT -> DECIMAL(76,73)]");
    }

    @Test
    public void testGreatestNumericFunctionFactoryDecimals() throws Exception {
        assertSqlWithTypes("greatest\n6.000:DECIMAL(8,3)\n", "select greatest(2::decimal(4,0), 6::decimal(4,3), null::decimal(5,0))");
        assertSqlWithTypes("greatest\n6.000:DECIMAL(28,3)\n", "select greatest(2::decimal(24,0), 6::decimal(24,3), null::decimal(25,0))");
        assertSqlWithTypes("greatest\n6.000:DECIMAL(48,3)\n", "select greatest(2::decimal(44,0), 6::decimal(44,3), null::decimal(45,0))");
        assertSqlWithTypes("greatest\n2.0:DECIMAL(2,1)\n", "select greatest(null::decimal(1,0), 2::decimal(2,1), 1::decimal(1,0))");
        assertSqlWithTypes("greatest\n12.34:DECIMAL(4,2)\n", "select greatest(1::decimal(1,0), 12.34::decimal(4,2), 6.7::decimal(2,1))");
        assertSqlWithTypes("greatest\n123.456:DECIMAL(8,3)\n", "select greatest(123.456::decimal(6,3), 100::short, null::byte)");
        assertSqlWithTypes("greatest\n123456.78901:DECIMAL(15,5)\n", "select greatest(123.456::decimal(6,3), 99999::int, 123456.78901::DECIMAL(11,5))");
    }

    @Test
    public void testGreatestNumericFunctionFactoryDoubles() throws Exception {
        assertSqlWithTypes("greatest\n9.2:DOUBLE\n", "select greatest(5.3, 9.2)");
        assertSqlWithTypes("greatest\n11.6:DOUBLE\n", "select greatest(5.3, 9.2, 6.5, 11.6, 3.2)");
    }

    @Test
    public void testGreatestNumericFunctionFactoryFloats() throws Exception {
        assertSqlWithTypes("greatest\n9.2:FLOAT\n", "select greatest(5.3f, 9.2f)");
        assertSqlWithTypes("greatest\n11.6:FLOAT\n", "select greatest(5.3f, 9.2f, 6.5f, 11.6f, 3.2f)");
    }

    @Test
    public void testGreatestNumericFunctionFactoryInts() throws Exception {
        assertSqlWithTypes("greatest\n40:INT\n", "select greatest(1, 40)");
        assertSqlWithTypes("greatest\n12:INT\n", "select greatest(1, 4, 3, 12, 8)");
    }

    @Test
    public void testGreatestNumericFunctionFactoryLongs() throws Exception {
        assertSqlWithTypes("greatest\n40:LONG\n", "select greatest(1L, 40L)");
        assertSqlWithTypes("greatest\n12:LONG\n", "select greatest(1L, 4L, 3L, 12L, 8L)");
    }

    @Test
    public void testGreatestNumericFunctionFactoryMixedTimestampIntegers() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT 1::date d, 999::timestamp ts, 999_999::timestamp_ns tn, 1::byte b, 2::short s, 3 i, 4L l FROM long_sequence(1))");
            assertQuery("SELECT greatest(null::timestamp, null::short, '2020-01-01T00:00:00.000000000Z'::timestamp_ns) FROM t")
                    .expectSize()
                    .columnType(0, ColumnType.TIMESTAMP_NANO)
                    .returns("greatest\n2020-01-01T00:00:00.000000000Z\n");
            assertQuery("SELECT greatest(2001::short, 1::byte, 1::timestamp, 1001::timestamp_ns)")
                    .expectSize()
                    .returns("greatest\n1970-01-01T00:00:00.000002001Z\n");
            assertQuery("SELECT greatest(d, ts, tn, b, s, i, l, null) nano, greatest(d, ts, b, s, i, l, null) micro FROM t")
                    .expectSize()
                    .columnType(0, ColumnType.TIMESTAMP_NANO)
                    .columnType(1, ColumnType.TIMESTAMP_MICRO)
                    .returns("nano\tmicro\n1970-01-01T00:00:00.001000000Z\t1970-01-01T00:00:00.001000Z\n");
            assertQuery("SELECT greatest(null::short, null::byte, null::date, null::timestamp_ns) zero, greatest(null, null::date, null::timestamp_ns, null::int, null::long) missing")
                    .expectSize()
                    .returns("zero\tmissing\n1970-01-01T00:00:00.000000000Z\t\n");

            bindVariableService.setDate(0, 1);
            bindVariableService.setTimestamp(1, 999);
            bindVariableService.setTimestampNano(2, 999_999);
            bindVariableService.setByte(3, (byte) 1);
            bindVariableService.setShort(4, (short) 2);
            assertQuery("SELECT greatest($1, $2, $3, $4, $5)")
                    .expectSize()
                    .columnType(0, ColumnType.TIMESTAMP_NANO)
                    .returns("greatest\n1970-01-01T00:00:00.001000000Z\n");
        });
    }

    @Test
    public void testGreatestNumericFunctionFactoryNulls() throws Exception {
        assertSqlWithTypes("greatest\n2:LONG\n", "select greatest(1L, null, 2L)");
        assertSqlWithTypes("greatest\n2:LONG\n", "select greatest(null, 1L, 2L)");
        assertSqlWithTypes("greatest\n2:LONG\n", "select greatest(1L, 2L, null)");
        assertSqlWithTypes("greatest\n2.0:DOUBLE\n", "select greatest(1.0, null, 2.0)");
        assertSqlWithTypes("greatest\n2.0:DOUBLE\n", "select greatest(null, 1.0, 2.0)");
        assertSqlWithTypes("greatest\n2.0:DOUBLE\n", "select greatest(1.0, 2.0, null)");
        // verify that we've cleaned up the counter array after the NULL returned earlier
        assertSqlWithTypes("greatest\n2:INT\n", "select greatest(1, 2)");
    }

    @Test
    public void testGreatestNumericFunctionFactoryShorts() throws Exception {
        assertSqlWithTypes("greatest\n40:SHORT\n", "select greatest(1::short, 40::short)");
        assertSqlWithTypes("greatest\n12:SHORT\n", "select greatest(1::short, 4::short, 3::short, 12::short, 8::short)");
    }

    @Test
    public void testGreatestNumericFunctionFactoryTimestamps() throws Exception {
        assertSqlWithTypes(
                "greatest\n2020-09-10T20:01:00.000000Z:TIMESTAMP\n",
                "select greatest('2020-09-10T20:00:00.000000Z'::timestamp, '2020-09-10T20:01:00.000000Z'::timestamp)"
        );
        assertSqlWithTypes(
                "greatest\n2020-09-11T20:00:00.000000Z:TIMESTAMP\n",
                "select greatest('2020-09-10T20:00:00.000000Z'::timestamp, '2020-09-10T20:01:00.000000Z'::timestamp, '2020-09-11T20:00:00.000000Z'::timestamp, null)"
        );
        assertSqlWithTypes(
                "greatest\n2020-09-11T20:00:00.000000789Z:TIMESTAMP_NS\n",
                "select greatest('2020-09-10T20:00:00.000000123Z'::timestamp_ns, '2020-09-10T20:01:00.000000123Z'::timestamp_ns, '2020-09-11T20:00:00.000000789Z'::timestamp_ns, null)"
        );
        assertSqlWithTypes(
                "greatest\n2020-09-11T20:00:00.000000789Z:TIMESTAMP_NS\n",
                "select greatest('2020-09-10T20:00:00.000Z'::date, '2020-09-10T20:01:00.000000Z'::timestamp, '2020-09-11T20:00:00.000000789Z'::timestamp_ns, null)"
        );
        assertSqlWithTypes(
                "greatest\n2020-09-11T20:00:00.000000789Z:TIMESTAMP_NS\n",
                "select greatest('2020-09-10T20:00:00.000Z'::date, '2020-09-10T20:01:00.000000Z'::timestamp, '2020-09-11T20:00:00.000000789Z'::timestamp_ns, null, 123456789L)"
        );
        assertSqlWithTypes(
                "greatest\n2020-09-11T20:00:00.000000Z:TIMESTAMP\n",
                "select greatest('2020-09-10T20:00:00.000Z'::date, '2020-09-10T20:01:00.000000Z'::timestamp, '2020-09-11T20:00:00.000000Z'::timestamp, null, 123456789L)"
        );
    }

    @Test
    public void testGreatestNumericFunctionFactoryUnsupportedTypes() throws Exception {
        assertQuery("select greatest(5, 5.2, 'abc', 2)").fails(24, "unsupported type");
        assertQuery("select greatest(5, 5.2, 'abc'::varchar, 2)").fails(29, "unsupported type");
    }

    @Test
    public void testGreatestNumericFunctionFactoryWith1Arg() throws Exception {
        assertSqlWithTypes("greatest\n40:LONG\n", "select greatest(40::long)");
        assertSqlWithTypes("greatest\n40.2:DOUBLE\n", "select greatest(40.2::double)");
    }

    @Test
    public void testGreatestNumericFunctionFactoryWithData() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_int() a, rnd_int() b from long_sequence(20))");

            assertSqlWithTypes(
                    "greatest\n" +
                            "315515118:INT\n" +
                            "1548800833:INT\n" +
                            "73575701:INT\n" +
                            "1326447242:INT\n" +
                            "1868723706:INT\n" +
                            "-1191262516:INT\n" +
                            "-1436881714:INT\n" +
                            "1545253512:INT\n" +
                            "1573662097:INT\n" +
                            "339631474:INT\n" +
                            "1904508147:INT\n" +
                            "-1458132197:INT\n" +
                            "1125579207:INT\n" +
                            "426455968:INT\n" +
                            "-85170055:INT\n" +
                            "-1520872171:INT\n" +
                            "-1101822104:INT\n" +
                            "1404198:INT\n" +
                            "1631244228:INT\n" +
                            "-1252906348:INT\n",
                    "select greatest(a, b) from x"
            );
        });
    }

    @Test
    public void testGreatestNumericFunctionFactoryWithNoArgs() throws Exception {
        assertQuery("select greatest();").fails(7, "at least one argument is required ");
    }

    @Test
    public void testMultiGreatFunctionInSingleQuery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (timestamp TIMESTAMP, symbol SYMBOL, price DOUBLE, amount DOUBLE) TIMESTAMP(timestamp) PARTITION BY DAY;");
            execute(
                    "INSERT INTO x VALUES " +
                            "('2021-10-05T11:31:35.878Z', 'AAPL', 245, 123.4), " +
                            "('2021-10-05T12:31:35.878Z', 'AAPL', 245, 123.3), " +
                            "('2021-10-05T13:31:35.878Z', 'AAPL', 250, 123.1), " +
                            "('2021-10-05T14:31:35.878Z', 'AAPL', 250, 123.0);"
            );

            assertQuery("select greatest(price, 247), greatest(amount, 123.2) from x")
                    .expectSize()
                    .returns("greatest\tgreatest1\n" +
                            "247.0\t123.4\n" +
                            "247.0\t123.3\n" +
                            "250.0\t123.2\n" +
                            "250.0\t123.2\n");
        });
    }

    @Override
    protected FunctionFactory getFunctionFactory() {
        return new GreatestNumericFunctionFactory();
    }
}
