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

package io.questdb.test.griffin.engine.functions.lt;

import io.questdb.cairo.ColumnType;
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

public class LtTimestampCursorFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testCompareNanoTimestampWithNull() throws Exception {
        testCompareTimestampWithNull(ColumnType.TIMESTAMP_NANO);
    }

    @Test
    public void testCompareTimestampWithNull() throws Exception {
        testCompareTimestampWithNull(ColumnType.TIMESTAMP_MICRO);
    }

    @Test
    public void testMultiRowCursorFails() throws Exception {
        // a scalar sub-query yielding more than one row is an error, reported at the sub-query position
        assertMemoryLeak(() -> {
            execute("create table x as (select timestamp_sequence(0, 2500000) ts from long_sequence(2))");
            // timestamp cursor column
            assertQuery("select * from x where ts < (select ts from x)")
                    .fails(28, "scalar sub-query returned more than one row");
            // string cursor column
            assertQuery("select * from x where ts < (select '1970-01-01' from x)")
                    .fails(28, "scalar sub-query returned more than one row");
            // varchar cursor column (separately implemented reader)
            assertQuery("select * from x where ts < (select '1970-01-01'::varchar from x)")
                    .fails(28, "scalar sub-query returned more than one row");
        });
    }

    @Test
    public void testMultiRowCursorFailsOnDesignatedTimestamp() throws Exception {
        // On a designated-timestamp column, ts < (select ...) is extracted as an interval intrinsic and
        // evaluated by RuntimeIntervalModel instead of the cursor-comparison factory. A scalar sub-query
        // must still reject more than one row here rather than silently taking an arbitrary first row,
        // and the error must point at the offending sub-query, same as the factory path does.
        assertMemoryLeak(() -> {
            execute("create table x as (" +
                    "select timestamp_sequence(0, 2500000) ts from long_sequence(5)" +
                    ") timestamp(ts) partition by day");
            assertQuery("select * from x where ts < (select ts from x limit 2)")
                    .fails(28, "scalar sub-query returned more than one row");
            assertQuery("select * from x where ts <= (select ts from x limit 2)")
                    .fails(29, "scalar sub-query returned more than one row");
        });
    }

    @Test
    public void testInclusiveBoundAtTypeMaximumSelectsFullDomain() throws Exception {
        // ts <= (select scalar at Long.MAX_VALUE) encodes an inclusive runtime bound with no
        // adjustment, so it must not wrap around and must select the full non-null domain, for
        // both the microsecond and the nanosecond designated timestamp drivers. The strict
        // (ts > scalar) wrap-around guard is covered separately; the negated arm of that guard
        // is unreachable because no subtract operation encodes a positive adjustment.
        assertMemoryLeak(() -> {
            execute("create table x as (" +
                    "select timestamp_sequence(0, 2500000) ts from long_sequence(5)" +
                    ") timestamp(ts) partition by day");
            assertQuery("select count() c from x where ts <= (select 9223372036854775807::timestamp)")
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\n5\n");
            execute("create table y as (" +
                    "select timestamp_sequence(0, 2500000)::timestamp_ns ts from long_sequence(5)" +
                    ") timestamp(ts) partition by day");
            assertQuery("select count() c from y where ts <= (select 9223372036854775807::timestamp_ns)")
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\n5\n");
        });
    }

    @Test
    public void testStrictBoundAtTypeMinimumMatchesNothing() throws Exception {
        // The MIN-side mirror of the `ts > Long.MAX_VALUE` wrap: `ts < Long.MIN_VALUE` would
        // wrap the interval high bound to Long.MAX_VALUE and select every row - if it were
        // expressible. It is not: Long.MIN_VALUE doubles as the timestamp NULL sentinel, so the
        // exact MIN epoch literal is rejected at parse time and every functional route hits the
        // NULL check before the adjustment. These are reachability sentinels: if literal
        // parsing ever starts accepting the MIN epoch value, IntervalExtractor needs the
        // same wrap guard as IntervalExtractor, and this test will flag it.
        assertMemoryLeak(() -> {
            execute("create table x as (" +
                    "select timestamp_sequence(0, 2500000) ts from long_sequence(2)" +
                    ") timestamp(ts) partition by day");
            execute("create table y as (" +
                    "select timestamp_sequence(0, 2500000)::timestamp_ns ts from long_sequence(2)" +
                    ") timestamp(ts) partition by day");

            // a strict bound one past the domain minimum: the high bound adjusts down to
            // Long.MIN_VALUE without wrapping and matches nothing
            assertQuery("select count() c from x where ts < -9223372036854775807")
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\n0\n");
            assertQuery("select count() c from y where ts < -9223372036854775807")
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\n0\n");

            // the exact MIN epoch literal does not parse as a timestamp - the wrap is unreachable
            assertException("select count() c from x where ts < -9223372036854775808", 35, "Invalid date");
        });
    }

    @Test
    public void testCompareTimestampWithCursorCall() throws Exception {
        // a cursor call rather than a sub-query: its columns are known once the call is instantiated
        assertMemoryLeak(() -> {
            execute("create table x as (select timestamp_sequence('2024-01-01', 86_400_000_000L) ts from long_sequence(3))");
            final String series = "generate_series('2024-01-02'::timestamp, '2024-01-02'::timestamp, '1d')";
            assertQuery("select ts from x where ts < " + series)
                    .noLeakCheck()
                    .returns("ts\n2024-01-01T00:00:00.000000Z\n");
            assertQuery("select ts from x where ts > " + series)
                    .noLeakCheck()
                    .returns("ts\n2024-01-03T00:00:00.000000Z\n");
            assertQuery("select ts from x where ts = " + series)
                    .noLeakCheck()
                    .returns("ts\n2024-01-02T00:00:00.000000Z\n");
            assertQuery("select ts from x where ts < long_sequence(1)")
                    .fails(28, "cannot compare TIMESTAMP and LONG");
            assertQuery("select ts from x where ts < table_columns('x')")
                    .fails(28, "select must provide exactly one column");
        });
    }

    @Test
    public void testCursorCallOfAnotherTypeFailsOnBothEngines() throws Exception {
        // binding cannot tell the column of a cursor call, so the function of the comparison rejects its type: an engine
        // that skips the check reads the column as a type it has not, or finds no row
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT timestamp_sequence('2024-01-01', 86_400_000_000L) ts, x::INT i, x l, x::DOUBLE d, 'a' || x s, ('a' || x)::SYMBOL sym FROM long_sequence(3))");
            final String instants = "generate_series('2024-01-02'::timestamp, '2024-01-02'::timestamp, '1d')";
            final Object[][] cases = {
                    {"ts < ", "long_sequence(1)", "cannot compare TIMESTAMP and LONG"},
                    {"ts > ", "long_sequence(1)", "cannot compare TIMESTAMP and LONG"},
                    {"ts = ", "long_sequence(1)", "cannot compare TIMESTAMP and LONG"},
                    {"ts != ", "long_sequence(1)", "cannot compare TIMESTAMP and LONG"},
                    {"ts BETWEEN '2024-01-01' AND ", "long_sequence(1)", "cannot compare TIMESTAMP and LONG"},
                    {"ts BETWEEN ", "long_sequence(1) AND '2024-01-02'", "cannot compare TIMESTAMP and LONG"},
                    {"i = ", instants, "cannot compare INT and TIMESTAMP"},
                    {"l < ", instants, "cannot compare LONG and TIMESTAMP"},
                    {"d > ", instants, "cannot compare DOUBLE and TIMESTAMP"},
                    {"s = ", "long_sequence(1)", "cannot compare STRING and LONG"},
                    {"sym IN ", "long_sequence(1)", "supported column types are VARCHAR, SYMBOL and STRING, found: LONG"},
                    {"sym NOT IN ", "long_sequence(1)", "supported column types are VARCHAR, SYMBOL and STRING, found: LONG"},
                    {"ts < ", "table_columns('x')", "select must provide exactly one column"}
            };
            for (Object[] c : cases) {
                final String prefix = "SELECT i FROM x WHERE " + c[0];
                // the error of an IN points at the operator, that of a comparison at the cursor
                final int position = prefix.endsWith("IN ") ? prefix.length() - 3 : prefix.length();
                assertQuery(prefix + c[1]).noLeakCheck().fails(position, (String) c[2]);
            }
            // a cursor call of a type the function takes, beside an operand that reads a sub-query of its own
            assertQuery("SELECT i FROM x WHERE CASE WHEN ts < (SELECT max(ts) FROM x) THEN ts END < " + instants)
                    .noLeakCheck()
                    .returns("i\n1\n");
            assertQuery("SELECT i FROM x WHERE ts BETWEEN " + instants + " AND " + instants)
                    .noLeakCheck()
                    .returns("i\n2\n");
        });
    }

    @Test
    public void testCompareTimestampWithString() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (" +
                    "select rnd_varchar() a, timestamp_sequence(0, 2500000) ts from long_sequence(10)" +
                    ") timestamp(ts) partition by day");

            assertQuery("select * from x where ts < (select '1970-01-03T21:26')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            &\uDA1F\uDE98|\uD924\uDE04۲ӄǈ2L\t1970-01-01T00:00:00.000000Z
                            8#3TsZ\t1970-01-01T00:00:02.500000Z
                            zV衞͛Ԉ龘и\uDA89\uDFA4~\t1970-01-01T00:00:05.000000Z
                            ṟ\u1AD3ڎBH뤻䰭\u008B}ѱ\t1970-01-01T00:00:07.500000Z
                            \uDB8D\uDE4Eᯤ\\篸{\uD9D7\uDFE5\uDAE9\uDF46OF\t1970-01-01T00:00:10.000000Z
                            \uDBAE\uDD12ɜ|\t1970-01-01T00:00:12.500000Z
                            \uDB59\uDF3B룒jᷚ\t1970-01-01T00:00:15.000000Z
                            Z 4xL?4\t1970-01-01T00:00:17.500000Z
                            p-鳓w\t1970-01-01T00:00:20.000000Z
                            h\uDAF5\uDE17qRӽ-\t1970-01-01T00:00:22.500000Z
                            """);

            execute("create table y as (" +
                    "select rnd_varchar() a,timestamp_sequence_ns(0, 2500000000) ts from long_sequence(10)" +
                    ") timestamp(ts) partition by day");

            assertQuery("select * from y where ts < (select '1970-01-03T21:26')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            Ǆ Ԡ阷l싒8쮠\t1970-01-01T00:00:00.000000000Z
                            kɷ씌䒙\uD8F2\uDE8E>\uDAE6\uDEE3\t1970-01-01T00:00:02.500000000Z
                            XK&J"\t1970-01-01T00:00:05.000000000Z
                            \uDA43\uDFF0-㔍x钷Mͱ\t1970-01-01T00:00:07.500000000Z
                            \uD908\uDECBŗ\uDB47\uDD9C\uDA96\uDF8F㔸\t1970-01-01T00:00:10.000000000Z
                            91g>\t1970-01-01T00:00:12.500000000Z
                            l5J\\d;\t1970-01-01T00:00:15.000000000Z
                            LQ+bO\t1970-01-01T00:00:17.500000000Z
                            h볱9\t1970-01-01T00:00:20.000000000Z
                            a\uDA76\uDDD4*\uDB87\uDF60-ă堝ᢣ΄B\t1970-01-01T00:00:22.500000000Z
                            """);
        });
    }

    @Test
    public void testCompareTimestampWithStringNegated() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (" +
                    "select rnd_varchar() a, timestamp_sequence(0, 2500000) ts from long_sequence(2)" +
                    ") timestamp(ts) partition by day");

            assertQuery("select * from x where ts >= (select '1970-01-01T00:00:00.000000Z')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            &\uDA1F\uDE98|\uD924\uDE04۲ӄǈ2L\t1970-01-01T00:00:00.000000Z
                            8#3TsZ\t1970-01-01T00:00:02.500000Z
                            """);

            execute("create table y as (" +
                    "select rnd_varchar() a,timestamp_sequence_ns(0, 2500000000) ts from long_sequence(2)" +
                    ") timestamp(ts) partition by day");

            assertQuery("select * from y where ts >= (select '1970-01-01T00:00:00.000000000Z')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            zV衞͛Ԉ龘и\uDA89\uDFA4~\t1970-01-01T00:00:00.000000000Z
                            ṟ\u1AD3ڎBH뤻䰭\u008B}ѱ\t1970-01-01T00:00:02.500000000Z
                            """);
        });
    }

    @Test
    public void testCompareTimestampWithTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (" +
                    "select rnd_varchar() a, timestamp_sequence(0, 2500000) ts from long_sequence(10)" +
                    ") timestamp(ts) partition by day");
            execute("create table y as (" +
                    "select rnd_varchar() a,timestamp_sequence_ns(0, 2500000000) ts from long_sequence(10)" +
                    ") timestamp(ts) partition by day");
            assertQuery("select * from x where ts < (select max(ts) from x)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            &\uDA1F\uDE98|\uD924\uDE04۲ӄǈ2L\t1970-01-01T00:00:00.000000Z
                            8#3TsZ\t1970-01-01T00:00:02.500000Z
                            zV衞͛Ԉ龘и\uDA89\uDFA4~\t1970-01-01T00:00:05.000000Z
                            ṟ\u1AD3ڎBH뤻䰭\u008B}ѱ\t1970-01-01T00:00:07.500000Z
                            \uDB8D\uDE4Eᯤ\\篸{\uD9D7\uDFE5\uDAE9\uDF46OF\t1970-01-01T00:00:10.000000Z
                            \uDBAE\uDD12ɜ|\t1970-01-01T00:00:12.500000Z
                            \uDB59\uDF3B룒jᷚ\t1970-01-01T00:00:15.000000Z
                            Z 4xL?4\t1970-01-01T00:00:17.500000Z
                            p-鳓w\t1970-01-01T00:00:20.000000Z
                            """);
            assertQuery("select * from x where ts < (select max(ts) from y)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            &\uDA1F\uDE98|\uD924\uDE04۲ӄǈ2L\t1970-01-01T00:00:00.000000Z
                            8#3TsZ\t1970-01-01T00:00:02.500000Z
                            zV衞͛Ԉ龘и\uDA89\uDFA4~\t1970-01-01T00:00:05.000000Z
                            ṟ\u1AD3ڎBH뤻䰭\u008B}ѱ\t1970-01-01T00:00:07.500000Z
                            \uDB8D\uDE4Eᯤ\\篸{\uD9D7\uDFE5\uDAE9\uDF46OF\t1970-01-01T00:00:10.000000Z
                            \uDBAE\uDD12ɜ|\t1970-01-01T00:00:12.500000Z
                            \uDB59\uDF3B룒jᷚ\t1970-01-01T00:00:15.000000Z
                            Z 4xL?4\t1970-01-01T00:00:17.500000Z
                            p-鳓w\t1970-01-01T00:00:20.000000Z
                            """);
            assertQuery("select * from y where ts < (select max(ts) from x)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            Ǆ Ԡ阷l싒8쮠\t1970-01-01T00:00:00.000000000Z
                            kɷ씌䒙\uD8F2\uDE8E>\uDAE6\uDEE3\t1970-01-01T00:00:02.500000000Z
                            XK&J"\t1970-01-01T00:00:05.000000000Z
                            \uDA43\uDFF0-㔍x钷Mͱ\t1970-01-01T00:00:07.500000000Z
                            \uD908\uDECBŗ\uDB47\uDD9C\uDA96\uDF8F㔸\t1970-01-01T00:00:10.000000000Z
                            91g>\t1970-01-01T00:00:12.500000000Z
                            l5J\\d;\t1970-01-01T00:00:15.000000000Z
                            LQ+bO\t1970-01-01T00:00:17.500000000Z
                            h볱9\t1970-01-01T00:00:20.000000000Z
                            """);
            assertQuery("select * from y where ts < (select max(ts) from y)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            Ǆ Ԡ阷l싒8쮠\t1970-01-01T00:00:00.000000000Z
                            kɷ씌䒙\uD8F2\uDE8E>\uDAE6\uDEE3\t1970-01-01T00:00:02.500000000Z
                            XK&J"\t1970-01-01T00:00:05.000000000Z
                            \uDA43\uDFF0-㔍x钷Mͱ\t1970-01-01T00:00:07.500000000Z
                            \uD908\uDECBŗ\uDB47\uDD9C\uDA96\uDF8F㔸\t1970-01-01T00:00:10.000000000Z
                            91g>\t1970-01-01T00:00:12.500000000Z
                            l5J\\d;\t1970-01-01T00:00:15.000000000Z
                            LQ+bO\t1970-01-01T00:00:17.500000000Z
                            h볱9\t1970-01-01T00:00:20.000000000Z
                            """);
        });
    }

    @Test
    public void testCompareTimestampWithTimestampNegated() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (" +
                    "select rnd_varchar() a, timestamp_sequence(0, 2500000) ts from long_sequence(2)" +
                    ") timestamp(ts) partition by day");
            execute("create table y as (" +
                    "select rnd_varchar() a,timestamp_sequence_ns(0, 2500000000) ts from long_sequence(2)" +
                    ") timestamp(ts) partition by day");

            assertQuery("select * from x where ts >= (select max(ts) from x)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            8#3TsZ\t1970-01-01T00:00:02.500000Z
                            """);
            assertQuery("select * from x where ts >= (select max(ts) from y)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            8#3TsZ\t1970-01-01T00:00:02.500000Z
                            """);
            assertQuery("select * from y where ts >= (select max(ts) from x)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            ṟ\u1AD3ڎBH뤻䰭\u008B}ѱ\t1970-01-01T00:00:02.500000000Z
                            """);
            assertQuery("select * from y where ts >= (select max(ts) from y)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            ṟ\u1AD3ڎBH뤻䰭\u008B}ѱ\t1970-01-01T00:00:02.500000000Z
                            """);
        });
    }

    @Test
    public void testCompareTimestampWithVarchar() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (" +
                    "select rnd_varchar() a, timestamp_sequence(0, 2500000) ts from long_sequence(10)" +
                    ") timestamp(ts) partition by day");

            assertQuery("select * from x where ts < (select '1970-01-03T20:14'::varchar)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            &\uDA1F\uDE98|\uD924\uDE04۲ӄǈ2L\t1970-01-01T00:00:00.000000Z
                            8#3TsZ\t1970-01-01T00:00:02.500000Z
                            zV衞͛Ԉ龘и\uDA89\uDFA4~\t1970-01-01T00:00:05.000000Z
                            ṟ\u1AD3ڎBH뤻䰭\u008B}ѱ\t1970-01-01T00:00:07.500000Z
                            \uDB8D\uDE4Eᯤ\\篸{\uD9D7\uDFE5\uDAE9\uDF46OF\t1970-01-01T00:00:10.000000Z
                            \uDBAE\uDD12ɜ|\t1970-01-01T00:00:12.500000Z
                            \uDB59\uDF3B룒jᷚ\t1970-01-01T00:00:15.000000Z
                            Z 4xL?4\t1970-01-01T00:00:17.500000Z
                            p-鳓w\t1970-01-01T00:00:20.000000Z
                            h\uDAF5\uDE17qRӽ-\t1970-01-01T00:00:22.500000Z
                            """);

            execute("create table y as (" +
                    "select rnd_varchar() a,timestamp_sequence_ns(0, 2500000000) ts from long_sequence(10)" +
                    ") timestamp(ts) partition by day");

            assertQuery("select * from y where ts < (select '1970-01-03T20:14'::varchar)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            Ǆ Ԡ阷l싒8쮠\t1970-01-01T00:00:00.000000000Z
                            kɷ씌䒙\uD8F2\uDE8E>\uDAE6\uDEE3\t1970-01-01T00:00:02.500000000Z
                            XK&J"\t1970-01-01T00:00:05.000000000Z
                            \uDA43\uDFF0-㔍x钷Mͱ\t1970-01-01T00:00:07.500000000Z
                            \uD908\uDECBŗ\uDB47\uDD9C\uDA96\uDF8F㔸\t1970-01-01T00:00:10.000000000Z
                            91g>\t1970-01-01T00:00:12.500000000Z
                            l5J\\d;\t1970-01-01T00:00:15.000000000Z
                            LQ+bO\t1970-01-01T00:00:17.500000000Z
                            h볱9\t1970-01-01T00:00:20.000000000Z
                            a\uDA76\uDDD4*\uDB87\uDF60-ă堝ᢣ΄B\t1970-01-01T00:00:22.500000000Z
                            """);
        });
    }

    @Test
    public void testCompareTimestampWithVarcharFromTable() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table x as (" +
                            "select rnd_varchar() a, timestamp_sequence(0, 2500000) ts from long_sequence(100000)" +
                            ") timestamp(ts) partition by day"
            );
            execute(
                    "create table y as (" +
                            "select rnd_varchar() a,timestamp_sequence_ns(0, 2500000000) ts from long_sequence(100000)" +
                            ") timestamp(ts) partition by day"
            );

            assertQuery("select * from x where ts < (select ts::varchar from x order by ts desc limit 1) limit 3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            &\uDA1F\uDE98|\uD924\uDE04۲ӄǈ2L\t1970-01-01T00:00:00.000000Z
                            8#3TsZ\t1970-01-01T00:00:02.500000Z
                            zV衞͛Ԉ龘и\uDA89\uDFA4~\t1970-01-01T00:00:05.000000Z
                            """);
            assertQuery("select * from x where ts < (select ts::varchar from y order by ts desc limit 1) limit 3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            &\uDA1F\uDE98|\uD924\uDE04۲ӄǈ2L\t1970-01-01T00:00:00.000000Z
                            8#3TsZ\t1970-01-01T00:00:02.500000Z
                            zV衞͛Ԉ龘и\uDA89\uDFA4~\t1970-01-01T00:00:05.000000Z
                            """);
            assertQuery("select * from y where ts < (select ts::varchar from x order by ts desc limit 1) limit 3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            V0&&;\t1970-01-01T00:00:00.000000000Z
                            5䄛~\uDA5A\uDCB4끻\uDBD9\uDC84\uD8F3\uDE52\uDB96\uDC4Dx\t1970-01-01T00:00:02.500000000Z
                            uﮭ3\uD8C8\uDD30\uDBDA\uDEC6\uE937簡믗\t1970-01-01T00:00:05.000000000Z
                            """);
            assertQuery("select * from y where ts < (select ts::varchar from y order by ts desc limit 1) limit 3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            V0&&;\t1970-01-01T00:00:00.000000000Z
                            5䄛~\uDA5A\uDCB4끻\uDBD9\uDC84\uD8F3\uDE52\uDB96\uDC4Dx\t1970-01-01T00:00:02.500000000Z
                            uﮭ3\uD8C8\uDD30\uDBDA\uDEC6\uE937簡믗\t1970-01-01T00:00:05.000000000Z
                            """);
        });
    }

    @Test
    public void testCompareTimestampWithVarcharNegated() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table x as (" +
                            "select rnd_varchar() a, timestamp_sequence(0, 2500000) ts from long_sequence(2)" +
                            ") timestamp(ts) partition by day"
            );

            assertQuery("select * from x where ts >= (select '1970-01-01T00:00:00.000000Z'::varchar)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            &\uDA1F\uDE98|\uD924\uDE04۲ӄǈ2L\t1970-01-01T00:00:00.000000Z
                            8#3TsZ\t1970-01-01T00:00:02.500000Z
                            """);
            assertQuery("select * from x where ts >= (select '1970-01-01T00:00:00.000000000Z'::varchar)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            &\uDA1F\uDE98|\uD924\uDE04۲ӄǈ2L\t1970-01-01T00:00:00.000000Z
                            8#3TsZ\t1970-01-01T00:00:02.500000Z
                            """);

            execute(
                    "create table y as (" +
                            "select rnd_varchar() a,timestamp_sequence_ns(0, 2500000000) ts from long_sequence(2)" +
                            ") timestamp(ts) partition by day"
            );

            assertQuery("select * from y where ts >= (select '1970-01-01T00:00:00.000000Z'::varchar)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            zV衞͛Ԉ龘и\uDA89\uDFA4~\t1970-01-01T00:00:00.000000000Z
                            ṟ\u1AD3ڎBH뤻䰭\u008B}ѱ\t1970-01-01T00:00:02.500000000Z
                            """);
            assertQuery("select * from y where ts >= (select '1970-01-01T00:00:00.000000000Z'::varchar)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            zV衞͛Ԉ龘и\uDA89\uDFA4~\t1970-01-01T00:00:00.000000000Z
                            ṟ\u1AD3ڎBH뤻䰭\u008B}ѱ\t1970-01-01T00:00:02.500000000Z
                            """);
        });
    }

    @Test
    public void testPlans() throws Exception {
        testPlans(ColumnType.TIMESTAMP_MICRO);
    }

    @Test
    public void testPlansWithNano() throws Exception {
        testPlans(ColumnType.TIMESTAMP_NANO);
    }

    @Test
    public void testPreventIntImplicitCastingToTimestampInSubQuery() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab (i int)");
            execute("insert into tab values (1), (2), (3)");

            // int left operand routes to the dedicated int/cursor overload (<(IC)); it is a valid
            // numeric comparison (never an implicit cast to TIMESTAMP). Rows are present so the
            // assertion exercises the IC comparison itself, not merely that it compiles.
            assertQuery("select * from tab where i < (select max(i) from tab)") // < 3
                    .noLeakCheck()
                    .returns("i\n1\n2\n");
        });
    }

    @Test
    public void testPreventVarcharImplicitCastingToTimestampInSubQuery() throws Exception {
        // A VARCHAR left operand compares as text with a text scalar sub-query; neither side casts to TIMESTAMP.
        assertMemoryLeak(() -> {
            execute("create table x (a varchar, ts timestamp) timestamp(ts) partition by day");
            execute("insert into x values ('0', '1970-01-01T00:00:00.000000Z'), ('zzz', '1970-01-01T00:00:01.000000Z')");
            assertQuery("select a from x where a < (select '1970-01-01T00:00:00.000000Z'::varchar)")
                    .noLeakCheck()
                    .returns("a\n0\n");
        });
    }

    @Test
    public void testPreventStringImplicitCastingToTimestampInSubQuery() throws Exception {
        // A STRING left operand compares as text with a text scalar sub-query; neither side casts to TIMESTAMP.
        assertMemoryLeak(() -> {
            execute("create table x (a string, ts timestamp) timestamp(ts) partition by day");
            execute("insert into x values ('0', '1970-01-01T00:00:00.000000Z'), ('zzz', '1970-01-01T00:00:01.000000Z')");
            assertQuery("select a from x where a < (select '1970-01-01T00:00:00.000000Z'::string)")
                    .noLeakCheck()
                    .returns("a\n0\n");
        });
    }

    private void testCompareTimestampWithNull(int timestampType) throws Exception {
        assertMemoryLeak(() -> {
            String timestampTypeName = ColumnType.nameOf(timestampType);
            execute("create table x as (" +
                    "  select rnd_varchar() a, rnd_long(30000, 80000000, 1)::" + timestampTypeName + " ts from long_sequence(10)" +
                    ")");

            String expected = "a\tts\n";

            assertQuery("select * from x where ts < (select null)")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("select * from x where ts < (select null::timestamp)")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("select * from x where ts < (select null::timestamp_ns)")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("select * from x where ts < (select null::string)")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("select * from x where ts < (select null::varchar)")
                    .noLeakCheck()
                    .returns(expected);
            // no rows selected in the cursor
            assertQuery("select * from x where ts < (select 1::timestamp from x where 1 <> 1)")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("select * from x where ts < (select '11' from x where 1 <> 1)")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("select * from x where ts < (select '11'::varchar from x where 1 <> 1)")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("select * from x where ts < (select 'hello')")
                    .fails(28, "the cursor selected invalid timestamp value: hello");
            assertQuery("select * from x where ts < (select 'hello'::varchar)")
                    .fails(28, "the cursor selected invalid timestamp value: hello");
            assertQuery("select * from x where ts < (select 'hello'::varchar, 10 x)")
                    .fails(28, "select must provide exactly one column");
            assertQuery("select * from x where ts < (select 10 x)")
                    .fails(28, "cannot compare TIMESTAMP and INT");
        });
    }

    private void testPlans(int timestampType) throws Exception {
        assertMemoryLeak(() -> {
            String timestampTypeName = ColumnType.nameOf(timestampType);
            execute("create table x as (" +
                    "  select rnd_varchar() a, rnd_long(30000, 80000000, 1)::" + timestampTypeName + " ts from long_sequence(10)" +
                    ")");

            // thread-safe
            assertQuery("select * from x where ts::string::timestamp < (select null)")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation           | Table         | Workers |
                            ------------------------------------------------------
                            |* 0 | Table Scan          | x             |       1 |
                            |  1 | └─Subquery #1       |               |       1 |
                            |  2 |   └─Projection      |               |       1 |
                            |  3 |     └─Function Scan | long_sequence |       1 |
                            ------------------------------------------------------
                            
                              0 - filter: ts::STRING::TIMESTAMP < (subquery #1)
                              2 - columns: [null AS null]
                              3 - count: 1
                            """)
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: ts::string::timestamp < cursor\s
                                VirtualRecord
                                  functions: [null]
                                    long_sequence count: 1 [state-shared]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);

            assertQuery("select * from x where ts::string::timestamp < (select 1::timestamp)")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation           | Table         | Workers |
                            ------------------------------------------------------
                            |* 0 | Table Scan          | x             |       1 |
                            |  1 | └─Subquery #1       |               |       1 |
                            |  2 |   └─Projection      |               |       1 |
                            |  3 |     └─Function Scan | long_sequence |       1 |
                            ------------------------------------------------------
                            
                              0 - filter: ts::STRING::TIMESTAMP < (subquery #1)
                              2 - columns: [1::TIMESTAMP AS cast]
                              3 - count: 1
                            """)
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: ts::string::timestamp < cursor\s
                                VirtualRecord
                                  functions: [1970-01-01T00:00:00.000001Z]
                                    long_sequence count: 1 [state-shared]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);

            assertQuery("select * from x where ts::string::timestamp < (select '2015-03-11'::string)")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation           | Table         | Workers |
                            ------------------------------------------------------
                            |* 0 | Table Scan          | x             |       1 |
                            |  1 | └─Subquery #1       |               |       1 |
                            |  2 |   └─Projection      |               |       1 |
                            |  3 |     └─Function Scan | long_sequence |       1 |
                            ------------------------------------------------------
                            
                              0 - filter: ts::STRING::TIMESTAMP < (subquery #1)
                              2 - columns: ['2015-03-11' AS cast]
                              3 - count: 1
                            """)
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: ts::string::timestamp < cursor\s
                                VirtualRecord
                                  functions: ['2015-03-11']
                                    long_sequence count: 1 [state-shared]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);

            assertQuery("select * from x where ts::string::timestamp < (select '2015-03-12'::varchar)")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation           | Table         | Workers |
                            ------------------------------------------------------
                            |* 0 | Table Scan          | x             |       1 |
                            |  1 | └─Subquery #1       |               |       1 |
                            |  2 |   └─Projection      |               |       1 |
                            |  3 |     └─Function Scan | long_sequence |       1 |
                            ------------------------------------------------------
                            
                              0 - filter: ts::STRING::TIMESTAMP < (subquery #1)
                              2 - columns: ['2015-03-12' AS cast]
                              3 - count: 1
                            """)
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: ts::string::timestamp < cursor\s
                                VirtualRecord
                                  functions: ['2015-03-12']
                                    long_sequence count: 1 [state-shared]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);

            // thread-safe

            assertQuery("select * from x where ts < (select null)")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation           | Table         | Workers |
                            ------------------------------------------------------
                            |* 0 | Table Scan          | x             |       1 |
                            |  1 | └─Subquery #1       |               |       1 |
                            |  2 |   └─Projection      |               |       1 |
                            |  3 |     └─Function Scan | long_sequence |       1 |
                            ------------------------------------------------------
                            
                              0 - filter: ts < (subquery #1)
                              2 - columns: [null AS null]
                              3 - count: 1
                            """)
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: ts [thread-safe] < cursor\s
                                VirtualRecord
                                  functions: [null]
                                    long_sequence count: 1
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);

            assertQuery("select * from x where ts < (select 1::timestamp)")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation           | Table         | Workers |
                            ------------------------------------------------------
                            |* 0 | Table Scan          | x             |       1 |
                            |  1 | └─Subquery #1       |               |       1 |
                            |  2 |   └─Projection      |               |       1 |
                            |  3 |     └─Function Scan | long_sequence |       1 |
                            ------------------------------------------------------
                            
                              0 - filter: ts < (subquery #1)
                              2 - columns: [1::TIMESTAMP AS cast]
                              3 - count: 1
                            """)
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: ts [thread-safe] < cursor\s
                                VirtualRecord
                                  functions: [1970-01-01T00:00:00.000001Z]
                                    long_sequence count: 1
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);

            assertQuery("select * from x where ts < (select '2015-03-11'::string)")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation           | Table         | Workers |
                            ------------------------------------------------------
                            |* 0 | Table Scan          | x             |       1 |
                            |  1 | └─Subquery #1       |               |       1 |
                            |  2 |   └─Projection      |               |       1 |
                            |  3 |     └─Function Scan | long_sequence |       1 |
                            ------------------------------------------------------
                            
                              0 - filter: ts < (subquery #1)
                              2 - columns: ['2015-03-11' AS cast]
                              3 - count: 1
                            """)
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: ts [thread-safe] < cursor\s
                                VirtualRecord
                                  functions: ['2015-03-11']
                                    long_sequence count: 1
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);

            assertQuery("select * from x where ts < (select '2015-03-12'::varchar)")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation           | Table         | Workers |
                            ------------------------------------------------------
                            |* 0 | Table Scan          | x             |       1 |
                            |  1 | └─Subquery #1       |               |       1 |
                            |  2 |   └─Projection      |               |       1 |
                            |  3 |     └─Function Scan | long_sequence |       1 |
                            ------------------------------------------------------
                            
                              0 - filter: ts < (subquery #1)
                              2 - columns: ['2015-03-12' AS cast]
                              3 - count: 1
                            """)
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: ts [thread-safe] < cursor\s
                                VirtualRecord
                                  functions: ['2015-03-12']
                                    long_sequence count: 1
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);
        });
    }
}
