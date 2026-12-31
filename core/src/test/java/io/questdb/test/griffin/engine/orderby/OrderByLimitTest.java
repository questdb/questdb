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

package io.questdb.test.griffin.engine.orderby;

import io.questdb.PropertyKey;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.RecordSinkSPI;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.orderby.EncodedSortLimitedLightRecordCursorFactory;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashSet;

public class OrderByLimitTest extends AbstractCairoTest {
    // The second branch comes first, so input order differs from id order and ties show it.
    private static final String GROUPS = "(SELECT a.ts, a.id, a.s, a.v, b.ts bts FROM g a ASOF JOIN g b)";
    private static final String GROUPS_REFERENCE = "(SELECT ts, id, s, v, ts bts FROM g)";
    private static final String UNION = "(SELECT * FROM t WHERE id > 5 UNION ALL SELECT * FROM t WHERE id <= 5)";

    @Test
    public void testAsOfJoinWithNestedTopK() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE 'trades' (" +
                            "  ts TIMESTAMP," +
                            "  price DOUBLE," +
                            "  size INT" +
                            ") TIMESTAMP(ts) PARTITION BY day;"
            );
            execute(
                    "CREATE TABLE 'order_book' (" +
                            "  ts TIMESTAMP," +
                            "  bid_price DOUBLE," +
                            "  bid_size INT," +
                            "  task_price DOUBLE," +
                            "  task_size INT" +
                            ") TIMESTAMP(ts) PARTITION BY day;"
            );

            execute("INSERT INTO 'trades' VALUES ('2020-01-01T01:01', 42, 42);");
            execute("INSERT INTO 'trades' VALUES ('2020-01-01T01:02', 42, 42);");
            execute("INSERT INTO 'order_book' VALUES ('2020-01-01T01:00', 1, 1, 2, 2);");
            execute("INSERT INTO 'order_book' VALUES ('2020-01-01T01:01', 3, 3, 4, 4);");

            assertQuery("SELECT * " +
                    "FROM (" +
                    "  SELECT *" +
                    "  FROM (" +
                    "    SELECT *" +
                    "    FROM trades" +
                    "    WHERE price = '42.0'" +
                    "    ORDER BY price, size, ts" +
                    "    LIMIT 1" +
                    "  )" +
                    "  ORDER BY ts" +
                    ")" +
                    "ASOF JOIN order_book")
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            ts\tprice\tsize\tts1\tbid_price\tbid_size\ttask_price\ttask_size
                            2020-01-01T01:01:00.000000Z\t42.0\t42\t2020-01-01T01:01:00.000000Z\t3.0\t3\t4.0\t4
                            """);
        });
    }

    @Test
    public void testCopyingTopKAgainstScanKeepsNewestGroups() throws Exception {
        assertMemoryLeak(() -> {
            createGroupTable();
            for (String limit : new String[]{"6", "3_000", "2, 7", "9_223_372_036_854_775_807"}) {
                assertQuery("SELECT * FROM " + GROUPS + " ORDER BY ts DESC LIMIT " + limit)
                        .noLeakCheck()
                        .timestampDesc("ts")
                        .expectSize()
                        .withPlanContaining("Encode sort lo:", "partiallySorted: true", "AsOf Join")
                        .withBatchPlanContaining("Top K", "Asof Join Frame Lookup", "output ordered by ts desc")
                        .returns(printReference("SELECT * FROM " + GROUPS_REFERENCE + " ORDER BY ts DESC, id LIMIT " + limit));
            }
            assertQuery("SELECT * FROM " + GROUPS + " ORDER BY ts DESC, s DESC LIMIT 5")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .returns(printReference("SELECT * FROM " + GROUPS_REFERENCE + " ORDER BY ts DESC, s DESC LIMIT 5"));
            bindVariableService.setStr(0, "-1h");
            assertQuery("SELECT * FROM generate_series('2024-01-02', '2024-01-01', $1) ORDER BY 1 DESC LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("generate_series")
                    .expectSize()
                    .withPlanContaining("Encode sort lo: 3")
                    .withPlanNotContaining("partiallySorted")
                    .withBatchPlanContaining("Top K", "limit: 3", "Function Scan")
                    .returns("""
                            generate_series
                            2024-01-02T00:00:00.000000Z
                            2024-01-01T23:00:00.000000Z
                            2024-01-01T22:00:00.000000Z
                            """);
            bindVariableService.clear();
            assertQuery("SELECT * FROM " + GROUPS + " ORDER BY ts DESC LIMIT 0")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .returns("ts\tid\ts\tv\tbts\n");

            bindVariableService.setLong(0, 3L);
            try (RecordCursorFactory factory = select("SELECT id FROM " + GROUPS + " ORDER BY ts DESC LIMIT $1")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursorTwoPass("id\n19997\n19998\n19999\n", cursor, factory.getMetadata());
                }
                bindVariableService.setLong(0, -3L);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursorTwoPass("id\n2\n3\n4\n", cursor, factory.getMetadata());
                }
                bindVariableService.setLong(0, 5L);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursorTwoPass("id\n19997\n19998\n19999\n20000\n19993\n", cursor, factory.getMetadata());
                }
            }

            execute("CREATE TABLE same AS (SELECT x id, 0::TIMESTAMP ts FROM long_sequence(10_000)) TIMESTAMP(ts)");
            assertQuery("SELECT a.ts, a.id, b.ts bts FROM same a ASOF JOIN same b ORDER BY a.ts DESC LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .withPlanContaining("partiallySorted: true")
                    .withBatchPlanContaining("Top K", "Asof Join Frame Lookup", "output ordered by ts desc")
                    .returns("""
                            ts\tid\tbts
                            1970-01-01T00:00:00.000000Z\t1\t1970-01-01T00:00:00.000000Z
                            1970-01-01T00:00:00.000000Z\t2\t1970-01-01T00:00:00.000000Z
                            1970-01-01T00:00:00.000000Z\t3\t1970-01-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testCopyingTopKAlongTimestampWithinSortValueBudget() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_PAGE_SIZE, 4_096);
        node1.setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_MAX_BYTES, 262_144);
        assertMemoryLeak(() -> {
            createGroupTable();
            final String join = "(SELECT a.ts, a.id, b.ts bts FROM g a ASOF JOIN g b)";
            assertQuery("SELECT * FROM " + join + " ORDER BY ts DESC LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .returns("""
                            ts\tid\tbts
                            1970-01-01T00:00:04.999000Z\t19997\t1970-01-01T00:00:04.999000Z
                            1970-01-01T00:00:04.999000Z\t19998\t1970-01-01T00:00:04.999000Z
                            1970-01-01T00:00:04.999000Z\t19999\t1970-01-01T00:00:04.999000Z
                            """);
            if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                // cairo.sql.sort.value.max.bytes caps LEGACY copying sort value buffers; BATCH uses cairo.query.memory.limit.bytes.
                assertExceptionNoLeakCheck("SELECT * FROM " + join + " ORDER BY ts DESC", -1, "cairo.sql.sort.value.max.bytes");
            }
            assertBatchMemoryLimit("SELECT * FROM " + join + " ORDER BY ts DESC", 262_144L);

            execute("CREATE TABLE same AS (SELECT x id, 0::TIMESTAMP ts FROM long_sequence(20_000)) TIMESTAMP(ts)");
            final String same = "(SELECT a.ts, a.id, b.ts bts FROM same a ASOF JOIN same b)";
            assertQuery("SELECT * FROM " + same + " ORDER BY ts DESC LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .returns("""
                            ts\tid\tbts
                            1970-01-01T00:00:00.000000Z\t1\t1970-01-01T00:00:00.000000Z
                            1970-01-01T00:00:00.000000Z\t2\t1970-01-01T00:00:00.000000Z
                            1970-01-01T00:00:00.000000Z\t3\t1970-01-01T00:00:00.000000Z
                            """);
            assertQuery("SELECT * FROM " + same + " ORDER BY ts, id DESC LIMIT 3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tid\tbts
                            1970-01-01T00:00:00.000000Z\t20000\t1970-01-01T00:00:00.000000Z
                            1970-01-01T00:00:00.000000Z\t19999\t1970-01-01T00:00:00.000000Z
                            1970-01-01T00:00:00.000000Z\t19998\t1970-01-01T00:00:00.000000Z
                            """);
            if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                // cairo.sql.sort.value.max.bytes caps LEGACY copying sort value buffers; BATCH uses cairo.query.memory.limit.bytes.
                assertExceptionNoLeakCheck("SELECT * FROM " + same + " ORDER BY ts DESC", -1, "cairo.sql.sort.value.max.bytes");
            }
            assertBatchMemoryLimit("SELECT * FROM " + same + " ORDER BY ts DESC", 262_144L);
        });
    }

    @Test
    public void testCopyingTopKBindVariableLimits() throws Exception {
        assertMemoryLeak(() -> {
            createSmallTable();
            bindVariableService.setLong(0, 3L);
            try (RecordCursorFactory factory = select("SELECT id FROM " + UNION + " ORDER BY id LIMIT $1")) {
                if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                    // EncodedSortLimitedLightRecordCursorFactory is the legacy physical top-K factory; BATCH runs Top K in Rust.
                    TestUtils.assertFactoryInTree(
                            factory,
                            EncodedSortLimitedLightRecordCursorFactory.class,
                            "the query is no longer routed to the copying top-K"
                    );
                }
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursorTwoPass("id\n1\n2\n3\n", cursor, factory.getMetadata());
                }
                // The cached factory re-reads the limit on every execution, including a sign flip.
                bindVariableService.setLong(0, -3L);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursorTwoPass("id\n8\n9\n10\n", cursor, factory.getMetadata());
                }
            }

            bindVariableService.clear();
            bindVariableService.setLong(0, 2L);
            bindVariableService.setLong(1, 5L);
            try (RecordCursorFactory factory = select("SELECT id FROM " + UNION + " ORDER BY id DESC LIMIT $1, $2")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursorTwoPass("id\n8\n7\n6\n", cursor, factory.getMetadata());
                }
                bindVariableService.setLong(0, -5L);
                bindVariableService.setLong(1, -2L);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursorTwoPass("id\n5\n4\n3\n", cursor, factory.getMetadata());
                }
                // lo >= 0 with hi < 0 keeps every row and skips from both ends.
                bindVariableService.setLong(0, 2L);
                bindVariableService.setLong(1, -3L);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursorTwoPass("id\n8\n7\n6\n5\n4\n", cursor, factory.getMetadata());
                }
            }
        });
    }

    @Test
    public void testCopyingTopKCompaction() throws Exception {
        // Every row of an ascending input enters a descending top-K, so the buffer and the
        // row copies compact repeatedly; the var-size columns travel through each compaction.
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE big AS (
                                SELECT
                                    x id,
                                    (x % 2)::INT k,
                                    ('s' || (100_000 + x))::STRING s,
                                    ('v' || (100_000 + x))::VARCHAR v,
                                    ARRAY[x::DOUBLE, -x::DOUBLE] arr,
                                    rnd_bin(1, 8, 0) bin,
                                    ('y' || (x % 3))::SYMBOL sym,
                                    timestamp_sequence(0, 1_000) ts
                                FROM long_sequence(10_000)
                            ) TIMESTAMP(ts)"""
            );
            final String union = "(SELECT * FROM big WHERE id <= 5_000 UNION ALL SELECT * FROM big WHERE id > 5_000)";
            assertMatchesReference(
                    "SELECT * FROM " + union + " ORDER BY id DESC LIMIT 3",
                    "SELECT * FROM big WHERE id > 9_997 ORDER BY id DESC"
            );
            assertMatchesReference(
                    "SELECT * FROM " + union + " ORDER BY id LIMIT -3",
                    "SELECT * FROM big WHERE id > 9_997"
            );
            assertMatchesReference(
                    "SELECT * FROM " + union + " ORDER BY s DESC LIMIT 2, 5",
                    "SELECT * FROM big WHERE id BETWEEN 9_996 AND 9_998 ORDER BY id DESC"
            );
            assertMatchesReference(
                    "SELECT * FROM " + union + " ORDER BY v DESC LIMIT -5, -2",
                    "SELECT * FROM big WHERE id BETWEEN 3 AND 5 ORDER BY id DESC"
            );
            assertMatchesReference(
                    "SELECT * FROM " + union + " ORDER BY sym, id DESC LIMIT 3",
                    "SELECT * FROM big WHERE id IN (9_999, 9_996, 9_993) ORDER BY id DESC"
            );
            assertMatchesReference(
                    "SELECT * FROM " + union + " ORDER BY id DESC LIMIT 3_000",
                    "SELECT * FROM big WHERE id > 7_000 ORDER BY id DESC"
            );
            // Ties with the boundary row keep the input order across compactions.
            assertQuery("SELECT id, k FROM " + union + " ORDER BY k DESC LIMIT 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("id\tk\n1\t1\n3\t1\n5\t1\n");
            assertQuery("SELECT id, k FROM " + union + " ORDER BY k LIMIT -3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("id\tk\n9995\t1\n9997\t1\n9999\t1\n");
        });
    }

    @Test
    public void testCopyingTopKGrowsBatchesOfBestFirstRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE seq AS (SELECT x v FROM long_sequence(60_000))");
            final String[][] cases = {
                    {"CASE WHEN v = 1 THEN 1_000_000 ELSE v END", "3_000", "v = 1 OR v > 57_001", "3"},
                    {"CASE WHEN v % 3 = 0 THEN v ELSE -v END", "1_000", "v % 3 = 0 AND v > 57_000", "7"},
                    {"CASE WHEN v = 1 THEN 1_000_000 ELSE v END", "300", "v = 1 OR v > 59_701", "13"},
                    {"CASE WHEN v = 1 THEN 1_000_000 ELSE v END", "100", "v = 1 OR v > 59_901", "14"}
            };
            for (String[] c : cases) {
                final String sql = "SELECT * FROM (SELECT " + c[0] + " id FROM seq WHERE v <= 30_000 UNION ALL SELECT "
                        + c[0] + " id FROM seq WHERE v > 30_000) ORDER BY id DESC LIMIT " + c[1];
                assertMatchesReference(sql, "SELECT " + c[0] + " id FROM seq WHERE " + c[2] + " ORDER BY id DESC");
                assertCompactionsPerPass(sql, Long.parseLong(c[3]));
            }
        });
    }

    @Test
    public void testCopyingTopKKeepsTailOfBestFirstRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE seq AS (SELECT x v, ('s' || (100_000 + x))::SYMBOL s FROM long_sequence(60_000))");
            final String[][] cases = {
                    {"v id", "id DESC", "3_000"},
                    {"v / 7 id", "id DESC", "20"},
                    {"v / 1_000 id", "id DESC", "300"},
                    {"v % 25_000 id", "id DESC", "3_000"},
                    {"CASE WHEN v = 59_990 THEN 59_000 ELSE v END id", "id DESC", "3_000"},
                    {"CASE WHEN v <= 100 THEN NULL ELSE v END id", "id DESC", "50"},
                    {"60_001 - v id", "id", "40"},
                    {"v id", "id", "30"},
                    {"v::DOUBLE / 3 id", "id DESC", "100"},
                    {"s id", "id DESC", "40"},
                    {"v / 100 g, v", "g DESC, v", "150"},
                    {"v / 30_000 g, v", "g DESC, v DESC", "40"},
                    {"CASE WHEN v <= 4_096 THEN 5_001 - v WHEN v = 4_097 THEN 920 ELSE 910 END id, v", "id", "40"},
                    {"v id", "id DESC", "10, 25"},
                    {"1 id, v", "id DESC", "10"}
            };
            for (String[] c : cases) {
                assertMatchesReference(
                        "SELECT * FROM (SELECT " + c[0] + " FROM seq WHERE v <= 30_000 UNION ALL SELECT " + c[0]
                                + " FROM seq WHERE v > 30_000) ORDER BY " + c[1] + " LIMIT " + c[2],
                        "SELECT " + c[0] + " FROM seq ORDER BY " + c[1] + " LIMIT " + c[2]
                );
            }
            assertCompactionsPerPass(
                    "SELECT * FROM (SELECT v id FROM seq WHERE v <= 30_000 UNION ALL SELECT v id FROM seq WHERE v > 30_000) "
                            + "ORDER BY id DESC LIMIT 3_000",
                    0
            );
            assertCompactionsPerPass(
                    "SELECT * FROM (SELECT v / 7 id FROM seq WHERE v <= 30_000 UNION ALL SELECT v / 7 id FROM seq WHERE v > 30_000) "
                            + "ORDER BY id DESC LIMIT 20",
                    0
            );
            // The window compares whole keys, so a leading column shared by 30_000 rows keeps it open,
            // and it holds fewer rows than the compaction trigger.
            assertCompactionsPerPass(
                    "SELECT * FROM (SELECT v / 30_000 g, v FROM seq WHERE v <= 30_000 UNION ALL SELECT v / 30_000 g, v FROM seq WHERE v > 30_000) "
                            + "ORDER BY g DESC, v DESC LIMIT 40",
                    0
            );
        });
    }

    @Test
    public void testCopyingTopKKeepsTailOfBestFirstVarSizeKeys() throws Exception {
        // The scan encodes every row's key to check the order, so the key heap must not
        // keep those keys: 60_000 long keys need far more than this budget.
        node1.setProperty(PropertyKey.CAIRO_SQL_SORT_KEY_PAGE_SIZE, 4_096);
        node1.setProperty(PropertyKey.CAIRO_SQL_SORT_KEY_MAX_BYTES, 524_288);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE seq AS (SELECT x v FROM long_sequence(60_000))");
            // The fourth column is the compactions per pass, absent where a row breaks the order.
            final String[][] cases = {
                    {"('v' || (100_000 + v))::VARCHAR id", "id DESC", "v > 59_960", "0"},
                    {"((100_000 + v) || '_with_a_long_suffix')::VARCHAR id", "id DESC", "v > 59_960", "0"},
                    {"((100_000 + v) || '_with_a_long_suffix')::STRING id", "id DESC", "v > 59_960", "0"},
                    {"('v' || (200_000 - v) || '_with_a_long_suffix')::VARCHAR id", "id", "v > 59_960", "0"},
                    {"('sensor_' || (100_000 + v) || '_with_a_long_suffix')::VARCHAR id", "id DESC", "v > 59_960", "0"},
                    {"(CASE WHEN v = 30_500 THEN 'z' ELSE (100_000 + v) || '_with_a_long_suffix' END)::VARCHAR id", "id DESC", "v = 30_500 OR v > 59_961", null},
                    {"(CASE WHEN v <= 100 THEN 'key_' || (200_000 - v) WHEN v = 101 THEN 'key_199950' ELSE 'key_199920' END)::VARCHAR id", "id", "v BETWEEN 81 AND 100 OR v BETWEEN 102 AND 121", null}
            };
            for (String[] c : cases) {
                final String sql = "SELECT * FROM (SELECT " + c[0] + " FROM seq WHERE v <= 30_000 UNION ALL SELECT " + c[0]
                        + " FROM seq WHERE v > 30_000) ORDER BY " + c[1] + " LIMIT 40";
                assertMatchesReference(sql, "SELECT " + c[0] + " FROM seq WHERE " + c[2] + " ORDER BY " + c[1]);
                // Keys that share a long prefix stay in the window, which holds fewer rows than the compaction trigger.
                if (c[3] != null) {
                    assertCompactionsPerPass(sql, Long.parseLong(c[3]));
                }
            }
        });
    }

    @Test
    public void testCopyingTopKEmptyInputAndLargeLimit() throws Exception {
        assertMemoryLeak(() -> {
            createSmallTable();
            assertQuery("SELECT id, k FROM (SELECT * FROM t WHERE id < 0 UNION ALL SELECT * FROM t WHERE id < 0) ORDER BY k LIMIT 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("id\tk\n");
            assertQuery("SELECT id FROM " + UNION + " ORDER BY id DESC LIMIT 20")
                    .noLeakCheck()
                    .expectSize()
                    .returns("id\n10\n9\n8\n7\n6\n5\n4\n3\n2\n1\n");
            assertQuery("SELECT id FROM " + UNION + " ORDER BY id DESC LIMIT -20")
                    .noLeakCheck()
                    .expectSize()
                    .returns("id\n10\n9\n8\n7\n6\n5\n4\n3\n2\n1\n");
        });
    }

    @Test
    public void testCopyingTopKLimitShapes() throws Exception {
        assertMemoryLeak(() -> {
            createSmallTable();
            assertLimit("3", "id\n1\n2\n3\n");
            assertLimit("-3", "id\n8\n9\n10\n");
            assertLimit("2, 5", "id\n3\n4\n5\n");
            assertLimit("5, 2", "id\n3\n4\n5\n");
            assertLimit("-5, -2", "id\n6\n7\n8\n");
            assertLimit("3, 3", "id\n");
            assertLimit("0", "id\n");
            final String negativeLoPositiveHi = "SELECT id FROM " + UNION + " ORDER BY id LIMIT -3, 2";
            assertQuery(negativeLoPositiveHi)
                    .noLeakCheck()
                    .fails(negativeLoPositiveHi.indexOf("-3"), "LIMIT <negative>, <positive> is not allowed");
            // lo >= 0 with hi < 0 keeps the full sort and a separate limit.
            assertQuery("SELECT id FROM " + UNION + " ORDER BY id LIMIT 2, -3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining("Encode sort lo:")
                    .withBatchPlanContaining("Top K", "limit: 2, -3")
                    .returns("id\n3\n4\n5\n6\n7\n");
        });
    }

    @Test
    public void testCopyingTopKNullsAndVarSizeKeys() throws Exception {
        assertMemoryLeak(() -> {
            createSmallTable();
            assertQuery("SELECT id, d FROM " + UNION + " ORDER BY d LIMIT 4")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\td
                            8\tnull
                            4\tnull
                            10\t0.0
                            5\t0.0
                            """);
            assertQuery("SELECT id, d FROM " + UNION + " ORDER BY d DESC LIMIT 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\td
                            9\t4.0
                            3\t3.0
                            7\t2.0
                            """);
            assertQuery("SELECT id, s, v FROM " + UNION + " ORDER BY s DESC, v LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts\tv
                            3\ts3\tv0
                            7\ts3\tv1
                            6\ts2\t
                            2\ts2\tv2
                            9\ts1\tv0
                            """);
            assertQuery("SELECT id, s, v FROM " + UNION + " ORDER BY v, s LIMIT -3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts\tv
                            5\t\tv2
                            8\ts0\tv2
                            2\ts2\tv2
                            """);
        });
    }

    @Test
    public void testCopyingTopKOverSerialSampleBy() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE ss AS (
                                SELECT (x % 7)::INT v, ('k' || (x % 3))::SYMBOL k, (x * 10_000)::TIMESTAMP ts
                                FROM long_sequence(200_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR"""
            );
            execute("CREATE TABLE agg AS (SELECT ts, count() c, sum(v) s FROM ss SAMPLE BY 100T)");
            execute("CREATE TABLE kagg AS (SELECT ts, k, count() c, sum(v) s FROM ss SAMPLE BY 100T)");
            sqlExecutionContext.setParallelGroupByEnabled(false);
            assertQuery("SELECT ts, count() c, sum(v) s FROM ss SAMPLE BY 100T ORDER BY ts DESC LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .timestampDesc("ts")
                    .withPlanContaining("Encode sort lo: 5 partiallySorted: true", "Stream Group By")
                    .withPlanNotContaining("Limit")
                    .withBatchPlanContaining("Limit", "Stream Group By", "order: ts desc")
                    .withBatchPlanNotContaining("Sort", "Top K")
                    .returns(printReference("SELECT * FROM agg ORDER BY ts DESC LIMIT 5"));
            assertQuery("SELECT ts, k, count() c, sum(v) s FROM ss SAMPLE BY 100T ORDER BY ts DESC, k LIMIT 7")
                    .noLeakCheck()
                    .expectSize()
                    .timestampDesc("ts")
                    .returns(printReference("SELECT * FROM kagg ORDER BY ts DESC, k LIMIT 7"));
            assertQuery("SELECT ts, k, count() c, sum(v) s FROM ss SAMPLE BY 100T ORDER BY ts, k DESC LIMIT 7")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .withPlanContaining("partiallySorted: true", "Stream Group By")
                    .withBatchPlanContaining("Top K", "Stream Group By", "output ordered by ts")
                    .returns(printReference("SELECT * FROM kagg ORDER BY ts, k DESC LIMIT 7"));

            sqlExecutionContext.setParallelGroupByEnabled(true);
            assertQuery("SELECT * FROM (SELECT ts, count() c, sum(v) s FROM ss SAMPLE BY 100T ORDER BY ts DESC LIMIT 10_000) ORDER BY ts, c LIMIT 4")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .withPlanContaining("partiallySorted: true", "Frame backward scan")
                    .withBatchPlanContaining("Top K", "Stream Group By", "order: ts desc")
                    .returns(printReference("SELECT * FROM (SELECT * FROM agg ORDER BY ts DESC LIMIT 10_000) ORDER BY ts, c LIMIT 4"));
        });
    }

    @Test
    public void testCopyingTopKOverStreamSampleBy() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE ss AS (
                                SELECT (x % 7)::INT v, (x * x * 10_000)::TIMESTAMP ts
                                FROM long_sequence(300)
                            ) TIMESTAMP(ts) PARTITION BY HOUR"""
            );
            execute("CREATE TABLE agg AS (SELECT ts, count() c, sum(v) s FROM ss SAMPLE BY 1s)");
            assertQuery("SELECT ts, count() c, sum(v) s FROM ss SAMPLE BY 1s ORDER BY c DESC, ts LIMIT 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Encode sort", "lo: 3", "Stream Group By")
                    .withBatchPlanContaining("Top K", "limit: 3", "Stream Group By")
                    .returns(printReference("SELECT * FROM agg ORDER BY c DESC, ts LIMIT 3"));
            assertQuery("SELECT ts, count() c, sum(v) s FROM ss SAMPLE BY 1s ORDER BY s, ts DESC LIMIT 2, 6")
                    .noLeakCheck()
                    .expectSize()
                    .returns(printReference("SELECT * FROM agg ORDER BY s, ts DESC LIMIT 2, 6"));
            assertQuery("SELECT ts, count() c, sum(v) s FROM ss SAMPLE BY 1s ORDER BY ts DESC LIMIT 3")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Frame backward scan")
                    .withPlanNotContaining("sort")
                    .withBatchPlanContaining("Limit", "Stream Group By", "order: ts desc")
                    .withBatchPlanNotContaining("Sort", "Top K")
                    .timestampDesc("ts")
                    .returns(printReference("SELECT * FROM agg ORDER BY ts DESC LIMIT 3"));
            // An outer negative limit rewinds the top-K, which replays its copies instead of
            // re-running the stream, so the plan needs no materialization.
            assertQuery("SELECT * FROM (SELECT ts, count() c FROM ss SAMPLE BY 1s ORDER BY c DESC, ts LIMIT 5) LIMIT -2")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining("Materialize")
                    .withBatchPlanContaining("Limit", "Top K", "Stream Group By")
                    .withBatchPlanNotContaining("Materialize")
                    .returns(printReference("SELECT * FROM (SELECT ts, c FROM agg ORDER BY c DESC, ts LIMIT 5) LIMIT -2"));
        });
    }

    @Test
    public void testCopyingTopKPlanAndTies() throws Exception {
        assertMemoryLeak(() -> {
            createSmallTable();
            assertQuery("SELECT id, k FROM " + UNION + " ORDER BY k DESC, id LIMIT 4")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort lo: 4
                              keys: [k desc, id]
                                Union All
                                    Async JIT Filter workers: 1
                                      filter: 5<id
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                                    Async JIT Filter workers: 1
                                      filter: 5>=id
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                            """)
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Top K          |       |       1 |
                            |  1 | └─Union All    |       |       1 |
                            |* 2 |   ├─Table Scan | t     |       1 |
                            |* 3 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [k desc, id]
                                  limit: 4
                              2 - filter: id > 5
                              3 - filter: id <= 5
                            """)
                    .returns("""
                            id\tk
                            2\t2
                            5\t2
                            8\t2
                            1\t1
                            """);
            // Ties keep the input order, as the full sort does: ids 6..10 come before 1..5.
            assertQuery("SELECT id, k FROM " + UNION + " ORDER BY k LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tk
                            6\t0
                            9\t0
                            3\t0
                            7\t1
                            10\t1
                            """);
            assertQuery("SELECT id, k FROM " + UNION + " ORDER BY k DESC LIMIT 4")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tk
                            8\t2
                            2\t2
                            5\t2
                            7\t1
                            """);
            assertQuery("SELECT id, k FROM " + UNION + " ORDER BY k LIMIT -2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tk
                            2\t2
                            5\t2
                            """);
            assertQuery("SELECT id, sym FROM " + UNION + " ORDER BY sym DESC, id DESC LIMIT 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tsym
                            9\ty1
                            7\ty1
                            5\ty1
                            """);
        });
    }

    @Test
    public void testCopyingTopKIgnoresLightValueBudget() throws Exception {
        // The light value budget holds 4_096 entries, fewer than the limit keeps.
        node1.setProperty(PropertyKey.CAIRO_SQL_SORT_LIGHT_VALUE_MAX_BYTES, 32_768);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE big AS (SELECT x id, x::VARCHAR v FROM long_sequence(10_000))");
            final String union = "(SELECT * FROM big WHERE id <= 5_000 UNION ALL SELECT * FROM big WHERE id > 5_000)";
            assertMatchesReference(
                    "SELECT id FROM " + union + " ORDER BY id LIMIT 6_000",
                    "SELECT id FROM big WHERE id <= 6_000"
            );
            assertMatchesReference(
                    "SELECT id FROM " + union + " ORDER BY id DESC LIMIT 4_095",
                    "SELECT id FROM big WHERE id > 5_905 ORDER BY id DESC"
            );
            for (String query : new String[]{
                    "SELECT id FROM big ORDER BY id DESC",
                    "SELECT id FROM big WHERE id > 0 ORDER BY id DESC",
                    "SELECT v FROM big WHERE id > 0 ORDER BY v DESC"
            }) {
                if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                    // cairo.sql.sort.light.value.max.bytes caps LEGACY light sort only; BATCH uses cairo.query.memory.limit.bytes.
                    assertExceptionNoLeakCheck(
                            query,
                            -1,
                            "memory exceeded in EncodedSort (raise cairo.sql.sort.key.max.bytes or cairo.sql.sort.light.value.max.bytes)"
                    );
                }
                assertBatchMemoryLimit(query, 131_072L);
            }
        });
    }

    @Test
    public void testParallelTopKFitsInItsEntries() throws Exception {
        // The owner's and the worker's buffers fit, and half as much again for merge scratch does not.
        assertTopKFitsInItsEntries(700_000, "Async Top K lo: 10000");
    }

    @Test
    public void testSerialTopKFitsInItsEntries() throws Exception {
        // One buffer fits, and half as much again for merge scratch does not.
        // Batch native Top K stores 24-byte entries (including the input-order tie-breaker) up to 2 * limit
        // plus growth headroom (~584 KB for limit=10_000), while a full 60_000-row sort exceeds 960 KB.
        sqlExecutionContext.setParallelTopKEnabled(false);
        assertTopKFitsInItsEntries(
                sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH ? 650_000 : 400_000,
                "Encode sort light lo: 10000"
        );
    }

    @Test
    public void testCopyingTopKSinkSeesOnlyBaseRecords() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE seq AS (
                                SELECT x v, x * 2_654_435_761 % 60_000 r, ('s' || x)::VARCHAR s FROM long_sequence(60_000)
                            )"""
            );
            // Rows that arrive best first move their tail forward without compacting the buffer.
            Assert.assertEquals(0, assertSinkSeesOnlyBaseRecords(0));
            // Rows in no order compact the buffer and re-store the survivors.
            Assert.assertTrue(assertSinkSeesOnlyBaseRecords(1) > 0);
        });
    }

    @Test
    public void testCopyingTopKStopsEarlyAlongScan() throws Exception {
        assertMemoryLeak(() -> {
            createGroupTable();
            for (String orderBy : new String[]{" ORDER BY ts, id DESC LIMIT 6", " ORDER BY ts, s LIMIT 2, 9", " ORDER BY ts, id LIMIT 30_000"}) {
                assertQuery("SELECT * FROM " + GROUPS + orderBy)
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .withPlanContaining("partiallySorted: true", "AsOf Join")
                        .withBatchPlanContaining("Top K", "Asof Join Frame Lookup", "output ordered by ts")
                        .returns(printReference("SELECT * FROM " + GROUPS_REFERENCE + orderBy));
            }
            execute("CREATE TABLE same AS (SELECT x id, 0::TIMESTAMP ts FROM long_sequence(10_000)) TIMESTAMP(ts)");
            assertQuery("SELECT a.ts, a.id, b.ts bts FROM same a ASOF JOIN same b ORDER BY a.ts, a.id DESC LIMIT 3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tid\tbts
                            1970-01-01T00:00:00.000000Z\t10000\t1970-01-01T00:00:00.000000Z
                            1970-01-01T00:00:00.000000Z\t9999\t1970-01-01T00:00:00.000000Z
                            1970-01-01T00:00:00.000000Z\t9998\t1970-01-01T00:00:00.000000Z
                            """);
            assertQuery("SELECT a.ts, a.id, b.ts bts FROM same a ASOF JOIN same b ORDER BY a.ts, a.id DESC LIMIT 3_000")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(printReference("SELECT ts, id, ts bts FROM same ORDER BY ts, id DESC LIMIT 3_000"));
        });
    }

    @Test
    public void testCopyingTopKStopsEarlyWithinSortValueBudget() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_PAGE_SIZE, 1_024);
        node1.setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_MAX_BYTES, 1_024);
        assertMemoryLeak(() -> {
            createGroupTable();
            final String join = "(SELECT a.ts, a.id, b.ts bts FROM g a ASOF JOIN g b)";
            assertQuery("SELECT * FROM " + join + " ORDER BY ts, id DESC LIMIT 6")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tid\tbts
                            1970-01-01T00:00:00.000000Z\t4\t1970-01-01T00:00:00.000000Z
                            1970-01-01T00:00:00.000000Z\t3\t1970-01-01T00:00:00.000000Z
                            1970-01-01T00:00:00.000000Z\t2\t1970-01-01T00:00:00.000000Z
                            1970-01-01T00:00:00.000000Z\t1\t1970-01-01T00:00:00.000000Z
                            1970-01-01T00:00:00.001000Z\t8\t1970-01-01T00:00:00.001000Z
                            1970-01-01T00:00:00.001000Z\t7\t1970-01-01T00:00:00.001000Z
                            """);
            if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                // cairo.sql.sort.value.max.bytes caps LEGACY copying sort only; BATCH uses cairo.query.memory.limit.bytes.
                assertExceptionNoLeakCheck("SELECT * FROM " + join + " ORDER BY id DESC, ts LIMIT 6", -1, "cairo.sql.sort.value.max.bytes");
            }
            assertBatchMemoryLimit("SELECT * FROM " + join + " ORDER BY id DESC, ts", 131_072L);
        });
    }

    @Test
    public void testCopyingTopKWithSmallestMapPage() throws Exception {
        // The row offsets of var-size columns page at a 16th of the row page, which this page size rounds to nothing.
        node1.setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 8);
        assertMemoryLeak(() -> {
            createSmallTable();
            assertQuery("SELECT id, s, v FROM " + UNION + " ORDER BY id DESC LIMIT 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts\tv
                            10\t\tv1
                            9\ts1\tv0
                            8\ts0\tv2
                            """);
        });
    }

    @Test
    public void testCopyingTopKWithinSortKeyBudget() throws Exception {
        // A full sort of the input needs more entries than the budget holds, while
        // the top-K keeps at most its compaction trigger of entries.
        node1.setProperty(PropertyKey.CAIRO_SQL_SORT_KEY_MAX_BYTES, 131_072);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE big AS (SELECT x id FROM long_sequence(10_000))");
            final String union = "(SELECT * FROM big WHERE id <= 5_000 UNION ALL SELECT * FROM big WHERE id > 5_000)";
            assertQuery("SELECT id FROM " + union + " ORDER BY id DESC LIMIT 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("id\n10000\n9999\n9998\n");
            if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                // cairo.sql.sort.key.max.bytes caps LEGACY encoded sort keys only; BATCH uses cairo.query.memory.limit.bytes.
                assertExceptionNoLeakCheck("SELECT id FROM " + union + " ORDER BY id DESC", -1, "memory exceeded in EncodedSort");
                assertExceptionNoLeakCheck(
                        "SELECT id FROM " + union + " ORDER BY id DESC LIMIT 9_000",
                        -1,
                        "limit of 131072 memory exceeded in EncodedSort (raise cairo.sql.sort.key.max.bytes)"
                );
            }
            assertBatchMemoryLimit("SELECT id FROM " + union + " ORDER BY id DESC", 131_072L);
            assertBatchMemoryLimit("SELECT id FROM " + union + " ORDER BY id DESC LIMIT 9_000", 131_072L);
            bindVariableService.setLong(0, 2L);
            bindVariableService.setLong(1, -3L);
            if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                // cairo.sql.sort.key.max.bytes caps LEGACY encoded sort keys only; BATCH uses cairo.query.memory.limit.bytes.
                assertExceptionNoLeakCheck(
                        "SELECT id FROM (SELECT * FROM big UNION ALL SELECT * FROM big) ORDER BY id LIMIT $1, $2",
                        -1,
                        "limit of 131072 memory exceeded in EncodedSort (raise cairo.sql.sort.key.max.bytes)"
                );
            }
            assertBatchMemoryLimit("SELECT id FROM (SELECT * FROM big UNION ALL SELECT * FROM big) ORDER BY id LIMIT $1, $2", 131_072L);
        });
    }

    @Test
    public void testInputOfSortedRuns() throws Exception {
        // Each table holds the ids 0..8_999 as three interleaved runs, ascending or descending, so the top-K
        // buffer and the full sort receive several sorted runs to merge.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE asc_runs AS (
                        SELECT ((x - 1) % 3_000) * 3 + (x - 1) / 3_000 id, ('v' || (100_000 + ((x - 1) % 3_000) * 3 + (x - 1) / 3_000))::VARCHAR v
                        FROM long_sequence(9_000)
                    )""");
            execute("""
                    CREATE TABLE desc_runs AS (
                        SELECT (2_999 - (x - 1) % 3_000) * 3 + (x - 1) / 3_000 id, ('v' || (100_000 + (2_999 - (x - 1) % 3_000) * 3 + (x - 1) / 3_000))::VARCHAR v
                        FROM long_sequence(9_000)
                    )""");
            final String first = printReference("SELECT x - 1 id, ('v' || (99_999 + x))::VARCHAR v FROM long_sequence(1_000)");
            final String last = printReference("SELECT 7_999 + x id, ('v' || (107_999 + x))::VARCHAR v FROM long_sequence(1_000)");
            final String top = printReference("SELECT 9_000 - x id, ('v' || (109_000 - x))::VARCHAR v FROM long_sequence(1_000)");
            final String all = printReference("SELECT x - 1 id, ('v' || (99_999 + x))::VARCHAR v FROM long_sequence(9_000)");
            for (String table : new String[]{"asc_runs", "desc_runs"}) {
                for (String input : new String[]{table, "(SELECT * FROM " + table + " WHERE id >= 0 UNION ALL SELECT * FROM " + table + " WHERE id < 0)"}) {
                    final String select = "SELECT id, v FROM " + input;
                    assertTopK(select + " ORDER BY id LIMIT 1_000", first);
                    assertTopK(select + " ORDER BY v LIMIT 1_000", first);
                    assertTopK(select + " ORDER BY id LIMIT -1_000", last);
                    assertTopK(select + " ORDER BY id DESC LIMIT 1_000", top);
                    assertTopK(select + " ORDER BY v DESC LIMIT 1_000", top);
                    // A full sort lends the native sort no scratch, so it sorts the runs again as one array.
                    for (String key : new String[]{"id", "v"}) {
                        assertQuery(select + " ORDER BY " + key)
                                .noLeakCheck()
                                .expectSize()
                                .sizeMayVary()
                                .withPlanContaining("Encode sort")
                                .withBatchPlanContaining("Sort")
                                .returns(all);
                    }
                }
            }
            // The first run lies wholly above the second, so the merge rotates the runs instead of interleaving them.
            execute("""
                    CREATE TABLE disjoint_runs AS (
                        SELECT CASE WHEN x <= 1_000 THEN x + 1_999 ELSE x - 1_001 END id,
                               ('v' || (100_000 + CASE WHEN x <= 1_000 THEN x + 1_999 ELSE x - 1_001 END))::VARCHAR v
                        FROM long_sequence(3_000)
                    )""");
            final String disjoint = printReference("SELECT x - 1 id, ('v' || (99_999 + x))::VARCHAR v FROM long_sequence(3_000)");
            for (String input : new String[]{"disjoint_runs", "(SELECT * FROM disjoint_runs WHERE id >= 0 UNION ALL SELECT * FROM disjoint_runs WHERE id < 0)"}) {
                assertTopK("SELECT id, v FROM " + input + " ORDER BY id LIMIT 5_000", disjoint);
                assertTopK("SELECT id, v FROM " + input + " ORDER BY v LIMIT 5_000", disjoint);
            }
        });
    }

    @Test
    public void testNegativeLimitDescOrderBy() throws Exception {
        assertQuery("select price, ts " +
                "from x " +
                "where price > 0 AND ts >= '2024-01-01' AND ts <= '2024-12-31' " +
                "order by ts desc limit -1")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double() price," +
                        " timestamp_sequence('2024', 24L*60*60*1000*1000) ts" +
                        " from" +
                        " long_sequence(2)" +
                        ") timestamp(ts) partition by day")
                .timestampDesc("ts")
                .expectSize()
                .returns("""
                        price\tts
                        0.6607777894187332\t2024-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testEncodedSortLimitSubqueryHiFunctionNoLeak() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE e_t (id INT, v INT)");
            execute("INSERT INTO e_t VALUES (5, 50), (2, 20), (4, 40), (1, 10), (3, 30)");
            execute("CREATE TABLE e_a (id INT)");
            execute("INSERT INTO e_a VALUES (1), (2)");
            execute("CREATE TABLE e_b (id INT)");
            execute("INSERT INTO e_b VALUES (1), (2)");

            final String sql = """
                    SELECT id, v FROM e_t
                    ORDER BY id
                    LIMIT 1, CASE WHEN NOT (SELECT count(*) = 0 FROM e_a CROSS JOIN e_b) THEN 4 ELSE 2 END
                    """;
            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Encode sort light", "lo: 1", "hi:")
                    .withBatchPlanContaining("Top K", "limit: 1, case(NOT (subquery #1), 4, 2)")
                    .returns("""
                            id\tv
                            2\t20
                            3\t30
                            4\t40
                            """);
        });
    }

    private static void createGroupTable() throws SqlException {
        execute(
                """
                        CREATE TABLE g AS (
                            SELECT x id, ('s' || x)::STRING s, ('v' || x)::VARCHAR v, ((x - 1) / 4 * 1_000)::TIMESTAMP ts
                            FROM long_sequence(20_000)
                        ) TIMESTAMP(ts)"""
        );
    }

    private static void createSmallTable() throws SqlException {
        execute(
                """
                        CREATE TABLE t AS (
                            SELECT
                                x id,
                                (x % 3)::INT k,
                                CASE WHEN x % 4 = 0 THEN NULL ELSE (x % 5)::DOUBLE END d,
                                CASE WHEN x % 5 = 0 THEN NULL ELSE ('s' || (x % 4))::STRING END s,
                                CASE WHEN x % 6 = 0 THEN NULL ELSE ('v' || (x % 3))::VARCHAR END v,
                                ('y' || (x % 2))::SYMBOL sym,
                                timestamp_sequence(0, 1_000_000) ts
                            FROM long_sequence(10)
                        ) TIMESTAMP(ts)"""
        );
    }

    private static String printReference(String query) throws SqlException {
        final StringSink sink = new StringSink();
        printSql(query, sink);
        return sink.toString();
    }

    private void assertCompactionsPerPass(String sql, long expected) throws Exception {
        if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
            // Compaction counters are specific to legacy EncodedSortLimitedLightRecordCursorFactory.
            return;
        }
        try (RecordCursorFactory factory = select(sql)) {
            final EncodedSortLimitedLightRecordCursorFactory topK = (EncodedSortLimitedLightRecordCursorFactory) factory.getBaseFactory();
            for (int pass = 0; pass < 2; pass++) {
                final long compactions = topK.getCompactionCount();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                    }
                }
                Assert.assertEquals(sql, expected, topK.getCompactionCount() - compactions);
            }
        }
    }

    private long assertSinkSeesOnlyBaseRecords(int sortColumnIndex) throws Exception {
        final RecordCursorFactory base = select("SELECT * FROM seq WHERE v <= 30_000 UNION ALL SELECT * FROM seq WHERE v > 30_000");
        final EntityColumnFilter columnFilter = new EntityColumnFilter();
        columnFilter.of(base.getMetadata().getColumnCount());
        final RecordSink delegate = RecordSinkFactory.getInstance(configuration, new BytecodeAssembler(), base.getMetadata(), columnFilter);
        final HashSet<Class<?>> recordTypes = new HashSet<>();
        final RecordSink sink = new RecordSink() {
            @Override
            public void copy(Record r, RecordSinkSPI w) {
                recordTypes.add(r.getClass());
                delegate.copy(r, w);
            }

            @Override
            public void setFunctions(ObjList<Function> keyFunctions) {
                delegate.setFunctions(keyFunctions);
            }
        };
        final ListColumnFilter sortColumnFilter = new ListColumnFilter();
        sortColumnFilter.add(-sortColumnIndex - 1);
        try (
                EncodedSortLimitedLightRecordCursorFactory factory = new EncodedSortLimitedLightRecordCursorFactory(
                        configuration,
                        base.getMetadata(),
                        base,
                        new LimitBounds(new LongConstant(10), null, 0),
                        sortColumnFilter,
                        -1,
                        false,
                        sink,
                        configuration.getSqlSortValueMaxBytes()
                );
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            long rows = 0;
            while (cursor.hasNext()) {
                rows++;
            }
            Assert.assertEquals(10, rows);
            Assert.assertEquals(recordTypes.toString(), 1, recordTypes.size());
            return factory.getCompactionCount();
        }
    }

    private void assertLimit(String limit, String expected) throws Exception {
        assertQuery("SELECT id FROM " + UNION + " ORDER BY id LIMIT " + limit)
                .noLeakCheck()
                .expectSize()
                .withPlanContaining("Encode sort", "lo:")
                .withBatchPlanContaining("Top K", "limit:")
                .returns(expected);
    }

    private void assertTopKFitsInItsEntries(long memoryLimit, String plan) throws Exception {
        final int rows = 60_000;
        final int limit = 10_000;
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, memoryLimit);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE top_k AS (SELECT x * 7_919 % 60_013 v FROM long_sequence(" + rows + "))");
            final long[] values = new long[rows];
            for (int i = 0; i < rows; i++) {
                values[i] = (i + 1) * 7_919L % 60_013;
            }
            Arrays.sort(values);
            final StringSink expected = new StringSink();
            expected.put("v\n");
            for (int i = 0; i < limit; i++) {
                expected.put(values[i]).put('\n');
            }
            assertQuery("SELECT v FROM top_k ORDER BY v LIMIT " + limit)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining(plan)
                    .withBatchPlanContaining("Top K", "limit: 10000")
                    .returns(expected);
        });
    }

    private void assertMatchesReference(String query, String referenceQuery) throws Exception {
        assertQuery(query)
                .noLeakCheck()
                .expectSize()
                .withPlanContaining("Encode sort", "lo:", "Union All")
                .withBatchPlanContaining("Top K", "Union All")
                .returns(printReference(referenceQuery));
    }

    private void assertTopK(String query, String expected) throws Exception {
        assertQuery(query)
                .noLeakCheck()
                .expectSize()
                .withPlanContaining("lo:")
                .withBatchPlanContaining("Top K", "limit:")
                .returns(expected);
    }
}
