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

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.test.TestTimestampCounterFactory;
import io.questdb.griffin.engine.functions.test.TestTimestampDriftFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.engine.functions.test.SubQueryWorkerCloneAssert;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

public class GtTimestampCursorFunctionFactoryTest extends AbstractCairoTest {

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
            assertQuery("select * from x where ts > (select ts from x)")
                    .fails(28, "scalar sub-query returned more than one row");
            // string cursor column
            assertQuery("select * from x where ts > (select '1970-01-01' from x)")
                    .fails(28, "scalar sub-query returned more than one row");
            // varchar cursor column (separately implemented reader)
            assertQuery("select * from x where ts > (select '1970-01-01'::varchar from x)")
                    .fails(28, "scalar sub-query returned more than one row");
        });
    }

    @Test
    public void testMultiRowCursorFailsOnDesignatedTimestamp() throws Exception {
        // On a designated-timestamp column, ts > (select ...) is extracted as an interval intrinsic and
        // evaluated by RuntimeIntervalModel instead of the cursor-comparison factory. A scalar sub-query
        // must still reject more than one row here rather than silently taking an arbitrary first row,
        // and the error must point at the offending sub-query, same as the factory path does.
        assertMemoryLeak(() -> {
            execute("create table x as (" +
                    "select timestamp_sequence(0, 2500000) ts from long_sequence(5)" +
                    ") timestamp(ts) partition by day");
            assertQuery("select * from x where ts > (select ts from x limit 2)")
                    .fails(28, "scalar sub-query returned more than one row");
            assertQuery("select * from x where ts >= (select ts from x limit 2)")
                    .fails(29, "scalar sub-query returned more than one row");
        });
    }

    @Test
    public void testCompareTimestampWithString() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (" +
                    "select rnd_varchar() a, timestamp_sequence(0, 2500000) ts from long_sequence(10)" +
                    ") timestamp(ts) partition by day");

            assertQuery("select * from x where ts > (select '1970-01-01T00:00')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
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
                    "select rnd_varchar() a, timestamp_sequence_ns(0, 2500000000) ts from long_sequence(10)" +
                    ") timestamp(ts) partition by day");

            assertQuery("select * from y where ts > (select '1970-01-01T00:00')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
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

            assertQuery("select * from x where ts <= (select '1970-01-01T00:00:00.000000Z')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            &\uDA1F\uDE98|\uD924\uDE04۲ӄǈ2L\t1970-01-01T00:00:00.000000Z
                            """);

            execute("create table y as (" +
                    "select rnd_varchar() a, timestamp_sequence_ns(0, 2500000000) ts from long_sequence(2)" +
                    ") timestamp(ts) partition by day");

            assertQuery("select * from y where ts <= (select '1970-01-01T00:00:00.000000000Z')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            zV衞͛Ԉ龘и\uDA89\uDFA4~\t1970-01-01T00:00:00.000000000Z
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
                    "select rnd_varchar() a, timestamp_sequence_ns(0, 2500000000) ts from long_sequence(10)" +
                    ") timestamp(ts) partition by day");
            assertQuery("select * from x where ts > (select min(ts) from x)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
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
            assertQuery("select * from x where ts > (select min(ts) from y)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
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
            assertQuery("select * from y where ts > (select min(ts) from x)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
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
            assertQuery("select * from y where ts > (select min(ts) from y)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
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
    public void testCompareTimestampWithTimestampNegated() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (" +
                    "select rnd_varchar() a, timestamp_sequence(0, 2500000) ts from long_sequence(2)" +
                    ") timestamp(ts) partition by day");
            execute("create table y as (" +
                    "select rnd_varchar() a, timestamp_sequence_ns(0, 2500000000) ts from long_sequence(2)" +
                    ") timestamp(ts) partition by day");

            assertQuery("select * from x where ts <= (select min(ts) from x)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            &\uDA1F\uDE98|\uD924\uDE04۲ӄǈ2L\t1970-01-01T00:00:00.000000Z
                            """);
            assertQuery("select * from x where ts <= (select min(ts) from y)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            &\uDA1F\uDE98|\uD924\uDE04۲ӄǈ2L\t1970-01-01T00:00:00.000000Z
                            """);
            assertQuery("select * from y where ts <= (select min(ts) from x)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            zV衞͛Ԉ龘и\uDA89\uDFA4~\t1970-01-01T00:00:00.000000000Z
                            """);
            assertQuery("select * from y where ts <= (select min(ts) from y)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            zV衞͛Ԉ龘и\uDA89\uDFA4~\t1970-01-01T00:00:00.000000000Z
                            """);
        });
    }

    @Test
    public void testCompareTimestampWithVarchar() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (" +
                    "select rnd_varchar() a, timestamp_sequence(0, 2500000) ts from long_sequence(10)" +
                    ") timestamp(ts) partition by day");

            assertQuery("select * from x where ts > (select '1970-01-01T00:00'::varchar)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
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
                    "select rnd_varchar() a, timestamp_sequence_ns(0, 2500000000) ts from long_sequence(10)" +
                    ") timestamp(ts) partition by day");

            assertQuery("select * from y where ts > (select '1970-01-01T00:00'::varchar)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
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
            execute("create table x as (" +
                    "select rnd_varchar() a, timestamp_sequence(0, 2500000) ts from long_sequence(100000)" +
                    ") timestamp(ts) partition by day");
            execute("create table y as (" +
                    "select rnd_varchar() a, timestamp_sequence_ns(0, 2500000000) ts from long_sequence(100000)" +
                    ") timestamp(ts) partition by day");

            assertQuery("select * from x where ts > (select ts::varchar from x limit 1) limit 3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            8#3TsZ\t1970-01-01T00:00:02.500000Z
                            zV衞͛Ԉ龘и\uDA89\uDFA4~\t1970-01-01T00:00:05.000000Z
                            ṟ\u1AD3ڎBH뤻䰭\u008B}ѱ\t1970-01-01T00:00:07.500000Z
                            """);
            assertQuery("select * from x where ts > (select ts::varchar from y limit 1) limit 3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            8#3TsZ\t1970-01-01T00:00:02.500000Z
                            zV衞͛Ԉ龘и\uDA89\uDFA4~\t1970-01-01T00:00:05.000000Z
                            ṟ\u1AD3ڎBH뤻䰭\u008B}ѱ\t1970-01-01T00:00:07.500000Z
                            """);
            assertQuery("select * from y where ts > (select ts::varchar from x limit 1) limit 3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            5䄛~\uDA5A\uDCB4끻\uDBD9\uDC84\uD8F3\uDE52\uDB96\uDC4Dx\t1970-01-01T00:00:02.500000000Z
                            uﮭ3\uD8C8\uDD30\uDBDA\uDEC6\uE937簡믗\t1970-01-01T00:00:05.000000000Z
                            4\uE0CAcY\uD97C\uDDF1櫤ğ\t1970-01-01T00:00:07.500000000Z
                            """);
            assertQuery("select * from y where ts > (select ts::varchar from y limit 1) limit 3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            5䄛~\uDA5A\uDCB4끻\uDBD9\uDC84\uD8F3\uDE52\uDB96\uDC4Dx\t1970-01-01T00:00:02.500000000Z
                            uﮭ3\uD8C8\uDD30\uDBDA\uDEC6\uE937簡믗\t1970-01-01T00:00:05.000000000Z
                            4\uE0CAcY\uD97C\uDDF1櫤ğ\t1970-01-01T00:00:07.500000000Z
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

            assertQuery("select * from x where ts <= (select '1970-01-01T00:00:00.000000Z'::varchar)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            &\uDA1F\uDE98|\uD924\uDE04۲ӄǈ2L\t1970-01-01T00:00:00.000000Z
                            """);
            assertQuery("select * from x where ts <= (select '1970-01-01T00:00:00.000000000Z'::varchar)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            &\uDA1F\uDE98|\uD924\uDE04۲ӄǈ2L\t1970-01-01T00:00:00.000000Z
                            """);

            execute(
                    "create table y as (" +
                            "select rnd_varchar() a, timestamp_sequence_ns(0, 2500000000) ts from long_sequence(2)" +
                            ") timestamp(ts) partition by day"
            );

            assertQuery("select * from y where ts <= (select '1970-01-01T00:00:00.000000Z'::varchar)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            zV衞͛Ԉ龘и\uDA89\uDFA4~\t1970-01-01T00:00:00.000000000Z
                            """);
            assertQuery("select * from y where ts <= (select '1970-01-01T00:00:00.000000000Z'::varchar)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            a\tts
                            zV衞͛Ԉ龘и\uDA89\uDFA4~\t1970-01-01T00:00:00.000000000Z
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
    public void testUnprovenSubQueryNullAndEmptyResultsOnParallelFilter() throws Exception {
        // An empty sub-query, whose ORDER BY ... LIMIT does not prove itself stable within an execution, reaches the
        // parallel filter as a NULL bound that the worker clones of the cast left operand share. The strict
        // comparisons match no row, while = and the negated inclusive forms follow NULL = NULL and match the row
        // whose ts2 is NULL. A constant and a bind variable on the left compare with the timestamp of the highest
        // price, 00:00:02.
        runWithPool((compiler, ctx) -> {
            execute(compiler, "CREATE TABLE t (id INT, ts2 TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
            execute(
                    compiler,
                    "INSERT INTO t VALUES (1, NULL, 0), (2, '2024-01-01T00:00:01.000000Z', 1000000), (3, '2024-01-01T00:00:03.000000Z', 2000000)",
                    ctx
            );
            execute(compiler, "CREATE TABLE dim (grp INT, ts TIMESTAMP, price DOUBLE)", ctx);
            execute(compiler, "INSERT INTO dim VALUES (1, '2024-01-01T00:00:02.000000Z', 3.0), (0, '2024-01-01T00:00:05.000000Z', 0.5)", ctx);
            final String empty = "(SELECT ts FROM dim WHERE grp > 9 ORDER BY price DESC LIMIT 1)";
            final String highest = "(SELECT ts FROM dim ORDER BY price DESC LIMIT 1)";
            final String[][] cases = {
                    {"ts2::string::timestamp > " + empty, "id\n"},
                    {"ts2::string::timestamp < " + empty, "id\n"},
                    {"ts2::string::timestamp = " + empty, "id\n1\n"},
                    {"NOT (ts2::string::timestamp > " + empty + ")", "id\n1\n"},
                    {"NOT (ts2::string::timestamp < " + empty + ")", "id\n1\n"},
                    {"NOT (ts2::string::timestamp = " + empty + ")", "id\n2\n3\n"},
                    {"ts2::string::timestamp > " + highest, "id\n3\n"},
                    {"'2024-01-01T00:00:03.000000Z'::TIMESTAMP > " + highest, "id\n1\n2\n3\n"},
                    {"'2024-01-01T00:00:01.000000Z'::TIMESTAMP > " + highest, "id\n"},
            };
            for (String[] c : cases) {
                assertQuery("SELECT id FROM t WHERE " + c[0])
                        .withContext(ctx)
                        .noLeakCheck()
                        .withPlanContaining("Async Filter workers: 4")
                        .withPlanNotContaining("Filter filter: ")
                        .returns(c[1]);
            }
            final BindVariableService bindVariableService = ctx.getBindVariableService();
            bindVariableService.clear();
            // 2024-01-01T00:00:03Z and 00:00:01Z
            bindVariableService.setTimestamp(0, 1_704_067_203_000_000L);
            assertQuery("SELECT id FROM t WHERE $1 > " + highest)
                    .withContext(ctx)
                    .noLeakCheck()
                    .withPlanContaining("Async Filter workers: 4")
                    .withPlanNotContaining("Filter filter: ")
                    .returns("id\n1\n2\n3\n");
            bindVariableService.setTimestamp(0, 1_704_067_201_000_000L);
            assertQuery("SELECT id FROM t WHERE $1 > " + highest)
                    .withContext(ctx)
                    .noLeakCheck()
                    .withPlanContaining("Async Filter workers: 4")
                    .withPlanNotContaining("Filter filter: ")
                    .returns("id\n");
            bindVariableService.clear();
        });
    }

    @Test
    public void testWorkerCloneEvaluatesFrameWithDonatedUnprovenSubQueryState() throws Exception {
        // The DISTINCT of the sub-query does not prove itself stable within an execution, yet the comparison runs in
        // the parallel filter, under count() and taken over by a keyed parallel GROUP BY. The query thread runs the
        // sub-query once and every worker clone reads the bound it hands over: ts2 runs from 0 to 9_999s and passes
        // above 5_000s for x from 5_002 to 10_000.
        runWithPool((compiler, ctx) -> {
            createWorkerCloneTables(compiler, ctx);
            final String filter = "test_worker_clone(ts2::string::timestamp > (SELECT DISTINCT test_timestamp_counter(ts) FROM src), ts2::long::double)";
            SubQueryWorkerCloneAssert.assertClonesShareSubQueryResult(
                    compiler, ctx, "SELECT count() c FROM t WHERE " + filter, 5, 5_000_000_000.0, 10_000,
                    TestTimestampCounterFactory.COUNTER, 1, "c\n4999\n"
            );
            SubQueryWorkerCloneAssert.assertClonesShareSubQueryResult(
                    compiler, ctx, "SELECT x % 2 k, count() c FROM t WHERE " + filter + " GROUP BY k ORDER BY k", 9, 5_000_000_000.0, 10_000,
                    TestTimestampCounterFactory.COUNTER, 1, "k\tc\n0\t2500\n1\t2499\n"
            );
        });
    }

    @Test
    public void testWorkerClonesReadFirstResultOfDriftingSubQuery() throws Exception {
        // test_timestamp_drift() returns a later bound on every evaluation, so a sub-query over it returns a new value
        // each time it runs: the result is not stable within an execution, and the comparison still reaches the
        // parallel filter. The query thread runs the sub-query once, and every worker clone reads that first bound,
        // 5_000s: no clone sees the 6_000s a second run would return.
        runWithPool((compiler, ctx) -> {
            createWorkerCloneTables(compiler, ctx);
            TestTimestampDriftFactory.STEP.set(1_000_000_000L);
            final String filter = "test_worker_clone(ts2::string::timestamp > (SELECT DISTINCT test_timestamp_drift(ts) FROM src), ts2::long::double)";
            SubQueryWorkerCloneAssert.assertClonesShareSubQueryResult(
                    compiler, ctx, "SELECT count() c FROM t WHERE " + filter, 5, 5_000_000_000.0, 10_000,
                    TestTimestampDriftFactory.OPENS, 1, "c\n4999\n"
            );
        });
    }

    @Test
    public void testEmptyIntervalShortCircuitWithCursorBound() throws Exception {
        // WhereClauseParser traverses AND predicates right-to-left: `ts = NULL::TIMESTAMP` empties
        // the interval model before the scalar sub-query predicate on the left is parsed. The
        // builder must consume (close) the already-constructed cursor function on that no-op path
        // and the query must return an empty result.
        assertMemoryLeak(() -> {
            execute("create table x as (" +
                    "select timestamp_sequence(0, 2500000) ts from long_sequence(2)" +
                    ") timestamp(ts) partition by day");
            String[] predicates = {
                    "ts = (select min(ts) from x)",
                    "ts > (select min(ts) from x)",
                    "ts < (select max(ts) from x)",
                    "ts != (select min(ts) from x)"
            };
            for (String predicate : predicates) {
                assertQuery("select count() c from x where " + predicate + " and ts = null::timestamp")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("c\n0\n");
            }
        });
    }

    @Test
    public void testInclusiveBoundMatchesStoredTypeMaximum() throws Exception {
        // The designated timestamp rejects values beyond 9999-12-31, so the domain maximum can
        // only live in a non-designated TIMESTAMP column, where the comparison runs through the
        // cursor-comparison functions instead of the interval intrinsics. A row holding
        // Long.MAX_VALUE distinguishes the inclusive from the strict bound: `>= MAX` must match
        // exactly that row and `> MAX` must match nothing. A fixture with only small timestamps
        // cannot tell `>=` apart from `<`.
        assertMemoryLeak(() -> {
            execute("create table xmax (ts timestamp, t2 timestamp) timestamp(ts)");
            execute("insert into xmax values (0, 0), (1, 9223372036854775807)");

            // assert row identity, not counts: with one small row and one MAX row, a `>=`
            // mistakenly computing `<` would return the same count but the other row
            assertQuery("select ts::long tsv from xmax where t2 >= (select 9_223_372_036_854_775_807::timestamp)")
                    .noLeakCheck()
                    .returns("tsv\n1\n");
            assertQuery("select ts::long tsv from xmax where t2 > (select 9_223_372_036_854_775_807::timestamp)")
                    .noLeakCheck()
                    .returns("tsv\n");
            assertQuery("select ts::long tsv from xmax where t2 < (select 9_223_372_036_854_775_807::timestamp)")
                    .noLeakCheck()
                    .returns("tsv\n0\n");
            assertQuery("select ts::long tsv from xmax where t2 <= (select 9_223_372_036_854_775_807::timestamp)")
                    .noLeakCheck()
                    .returns("tsv\n0\n1\n");
        });
    }

    @Test
    public void testStrictBoundAtTypeExtremeMatchesNothing() throws Exception {
        // `ts > Long.MAX_VALUE` used to wrap the interval low bound to Long.MIN_VALUE and return
        // every row. A strict bound just past the timestamp domain must produce an empty interval
        // for constant and scalar sub-query bounds alike, on both TIMESTAMP and TIMESTAMP_NS.
        assertMemoryLeak(() -> {
            execute("create table x as (" +
                    "select timestamp_sequence(0, 2500000) ts from long_sequence(2)" +
                    ") timestamp(ts) partition by day");
            execute("create table y as (" +
                    "select timestamp_sequence_ns(0, 2500000000) ts from long_sequence(2)" +
                    ") timestamp(ts) partition by day");

            // bare epoch literal bound
            assertQuery("select count() c from x where ts > 9223372036854775807")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\n0\n");

            // constant bounds
            assertQuery("select count() c from x where ts > 9_223_372_036_854_775_807::timestamp")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\n0\n");
            assertQuery("select count() c from y where ts > 9_223_372_036_854_775_807::timestamp_ns")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\n0\n");

            // scalar sub-query bounds
            assertQuery("select count() c from x where ts > (select 9_223_372_036_854_775_807::timestamp)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\n0\n");
            assertQuery("select count() c from y where ts > (select 9_223_372_036_854_775_807::timestamp_ns)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\n0\n");

            // the inclusive bound stays a normal [MAX, MAX] interval: no rows here, no wrap-around
            assertQuery("select count() c from x where ts >= (select 9_223_372_036_854_775_807::timestamp)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\n0\n");
        });
    }

    @Test
    public void testPreventIntImplicitCastingToTimestampInSubQuery() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab (i int)");
            execute("insert into tab values (1), (2), (3)");

            // int left operand routes to the dedicated int/cursor overload (>(IC)); it is a valid
            // numeric comparison (never an implicit cast to TIMESTAMP). Rows are present so the
            // assertion exercises the IC comparison itself, not merely that it compiles.
            assertQuery("select * from tab where i > (select min(i) from tab)") // > 1
                    .noLeakCheck()
                    .returns("i\n2\n3\n");
        });
    }

    @Test
    public void testPreventVarcharImplicitCastingToTimestampInSubQuery() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (" +
                    "select rnd_varchar() a, timestamp_sequence(0, 2500000) ts from long_sequence(2)" +
                    ") timestamp(ts) partition by day");

            assertQuery("select * from x where a <= (select '1970-01-01T00:00:00.000000Z'::varchar)")
                    .fails(22, "left operand must be a DOUBLE or FLOAT, found: VARCHAR");
        });
    }

    @Test
    public void testPreventStringImplicitCastingToTimestampInSubQuery() throws Exception {
        // A STRING left operand re-routes to >(DC) exactly like VARCHAR: the DC guard rejects a
        // non-DOUBLE/FLOAT left operand, so the error flips from "must be a TIMESTAMP" to
        // "must be a DOUBLE or FLOAT". Lock the routing so it cannot silently regress.
        assertMemoryLeak(() -> {
            execute("create table x (a string, ts timestamp) timestamp(ts) partition by day");
            assertQuery("select * from x where a <= (select '1970-01-01T00:00:00.000000Z'::string)")
                    .fails(22, "left operand must be a DOUBLE or FLOAT, found: STRING");
        });
    }

    // src holds the bound 5_000s, and t holds x from 1 to 10_000 with ts and ts2 at x - 1 seconds.
    private static void createWorkerCloneTables(SqlCompiler compiler, SqlExecutionContext ctx) throws SqlException {
        execute(compiler, "CREATE TABLE src (ts TIMESTAMP)", ctx);
        execute(compiler, "INSERT INTO src VALUES (5_000_000_000)", ctx);
        execute(
                compiler,
                "CREATE TABLE t AS (" +
                        "  SELECT x, timestamp_sequence(0, 1_000_000) ts, timestamp_sequence(0, 1_000_000) ts2" +
                        "  FROM long_sequence(10_000)" +
                        ") TIMESTAMP(ts) PARTITION BY DAY",
                ctx
        );
    }

    // Runs the body against four workers, with the parallel filter in 1_000-row page frames and the dev-mode test
    // functions enabled.
    private void runWithPool(AbstractCursorFunctionFactoryTest.PoolRunnable body) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1000);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 4);
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
                TestUtils.execute(pool, (_, compiler, ctx) -> body.run(compiler, ctx), configuration, LOG);
            }
        });
    }

    private void testCompareTimestampWithNull(int timestampType) throws Exception {
        assertMemoryLeak(() -> {
            String timestampTypeName = ColumnType.nameOf(timestampType);
            execute("create table x as (" +
                    "  select rnd_varchar() a, rnd_long(30000, 80000000, 1)::" + timestampTypeName + " ts from long_sequence(10)" +
                    ")");

            String expected = "a\tts\n";

            assertQuery("select * from x where ts > (select null)")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("select * from x where ts > (select null::timestamp)")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("select * from x where ts > (select null::timestamp_ns)")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("select * from x where ts > (select null::string)")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("select * from x where ts > (select null::varchar)")
                    .noLeakCheck()
                    .returns(expected);
            // no rows selected in the cursor
            assertQuery("select * from x where ts > (select 1::timestamp from x where 1 <> 1)")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("select * from x where ts > (select '11' from x where 1 <> 1)")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("select * from x where ts > (select '11'::varchar from x where 1 <> 1)")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("select * from x where ts > (select 'hello')")
                    .fails(28, "the cursor selected invalid timestamp value: hello");
            assertQuery("select * from x where ts > (select 'hello'::varchar)")
                    .fails(28, "the cursor selected invalid timestamp value: hello");
            assertQuery("select * from x where ts > (select 'hello'::varchar, 10 x)")
                    .fails(28, "select must provide exactly one column");
            assertQuery("select * from x where ts > (select 10 x)")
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
            assertQuery("select * from x where ts > (select null)")
                    .noLeakCheck()
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: ts [thread-safe] > cursor\s
                                VirtualRecord
                                  functions: [null]
                                    long_sequence count: 1
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);

            assertQuery("select * from x where ts <= (select null)")
                    .noLeakCheck()
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: ts [thread-safe] <= cursor\s
                                VirtualRecord
                                  functions: [null]
                                    long_sequence count: 1
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);

            assertQuery("select * from x where ts > (select '2026-03-10'::timestamp)")
                    .noLeakCheck()
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: ts [thread-safe] > cursor\s
                                VirtualRecord
                                  functions: [2026-03-10T00:00:00.000000Z]
                                    long_sequence count: 1
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);

            assertQuery("select * from x where ts <= (select '2014-09-03'::string)")
                    .noLeakCheck()
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: ts [thread-safe] <= cursor\s
                                VirtualRecord
                                  functions: ['2014-09-03']
                                    long_sequence count: 1
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);

            assertQuery("select * from x where ts > (select '2020-02-21'::varchar)")
                    .noLeakCheck()
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: ts [thread-safe] > cursor\s
                                VirtualRecord
                                  functions: ['2020-02-21']
                                    long_sequence count: 1
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);

            assertQuery("select * from x where ts <= (select '2020-02-21'::varchar)")
                    .noLeakCheck()
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: ts [thread-safe] <= cursor\s
                                VirtualRecord
                                  functions: ['2020-02-21']
                                    long_sequence count: 1
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);

            // non-thread-safe
            assertQuery("select * from x where ts::varchar::timestamp > (select null)")
                    .noLeakCheck()
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: ts::varchar::timestamp > cursor\s
                                VirtualRecord
                                  functions: [null]
                                    long_sequence count: 1 [state-shared]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);

            assertQuery("select * from x where ts::varchar::timestamp > (select '2026-03-10'::timestamp)")
                    .noLeakCheck()
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: ts::varchar::timestamp > cursor\s
                                VirtualRecord
                                  functions: [2026-03-10T00:00:00.000000Z]
                                    long_sequence count: 1 [state-shared]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);

            assertQuery("select * from x where ts::varchar::timestamp > (select '2014-09-03'::string)")
                    .noLeakCheck()
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: ts::varchar::timestamp > cursor\s
                                VirtualRecord
                                  functions: ['2014-09-03']
                                    long_sequence count: 1 [state-shared]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);

            assertQuery("select * from x where ts::varchar::timestamp > (select '2020-02-21'::varchar)")
                    .noLeakCheck()
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: ts::varchar::timestamp > cursor\s
                                VirtualRecord
                                  functions: ['2020-02-21']
                                    long_sequence count: 1 [state-shared]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """);
        });
    }
}
