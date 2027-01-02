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

package io.questdb.test.griffin.engine.join;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryCacheBuilder;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Verifies cross-pass filter no-match and empty-gap caching in
 * {@code FilteredAsOfJoinNoKeyFastRecordCursorFactory} under a negative
 * LIMIT, which reads the last master rows first, and repeated {@code toTop()} passes.
 */
public class FilteredAsOfJoinTailWindowTest extends AbstractCairoTest {
    private static final long DAY_MICROS = 86_400_000_000L;
    // the plan of a scan that returns its last rows first: "Last Rows", or a parallel filter, that shows the limit
    // and reads its page frames through a backward scan
    private static final Pattern LAST_ROWS_READ = Pattern.compile(
            "(?m)^( *)(Last Rows|Async (JIT )?Filter workers: \\d+)\\n\\1  (fan-out )?limit: \\d+\\n(\\1  .*\\n)*?\\1 +Row backward scan$"
    );
    // a LIMIT any scan or filter stops at
    private static final String SCAN_LIMIT = "limit: ";

    @Test
    public void testBindVariableReexecutionRepeatedToTopAndNonStableFilter() throws Exception {
        assertMemoryLeak(() -> {
            final long step = (15L * DAY_MICROS) / 3_000L;
            execute("CREATE TABLE s AS ("
                    + "SELECT x::INT id, (x % 40)::INT v, "
                    + "timestamp_sequence('2021-01-01T00:00:00.000000Z', " + step + ") ts "
                    + "FROM long_sequence(3000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m AS ("
                    + "SELECT x::INT id, "
                    + "timestamp_sequence('2021-01-01T00:00:00.000000Z', " + step + ") ts "
                    + "FROM long_sequence(3000)) TIMESTAMP(ts) PARTITION BY DAY");

            final String fastSql = "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = $1) s WHERE s.v >= 0 LIMIT -5";
            final String refSql = "SELECT /*+ asof_linear(m s) */ m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = $1) s WHERE s.v >= 0 LIMIT -5";
            try (RecordCursorFactory fastFactory = select(fastSql);
                 RecordCursorFactory refFactory = select(refSql)) {
                final int[] bindValues = {999, 7, 999, 0, 39, 888, 7};
                for (int bv : bindValues) {
                    bindVariableService.clear();
                    bindVariableService.setInt(0, bv);
                    final String expected = drainFactory(refFactory, false);
                    final String pass1;
                    final String pass2;
                    try (RecordCursor cursor = fastFactory.getCursor(sqlExecutionContext)) {
                        pass1 = drainCursor(cursor);
                        cursor.toTop();
                        pass2 = drainCursor(cursor);
                    }
                    Assert.assertEquals("bind=" + bv + " pass1", expected, pass1);
                    Assert.assertEquals("bind=" + bv + " pass2", expected, pass2);
                }
            }
            bindVariableService.clear();

            // Non-stable filter must stay excluded from tail-windowing and reset its cache on toTop().
            final String rndSql = "SELECT m.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE rnd_int(0, 1000, 0) = 99999) s WHERE s.v >= 0 LIMIT -5";
            try (RecordCursorFactory factory = select(rndSql);
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final String plan = planOf(factory, sqlExecutionContext);
                if (!isBatchEngine()) {
                    Assert.assertTrue(plan, plan.contains("Filtered AsOf Join Fast"));
                    Assert.assertFalse(plan, plan.contains(SCAN_LIMIT));
                } else {
                    // BATCH does not push negative LIMIT into join master scans; verify Limit sits over Asof Join.
                    Assert.assertTrue(plan, plan.contains("Asof Join"));
                    Assert.assertTrue(plan, plan.contains("limit: -5"));
                }
                Assert.assertEquals("", drainCursor(cursor));
                cursor.toTop();
                Assert.assertEquals("", drainCursor(cursor));
            }
        });
    }

    @Test
    public void testCrossPassBranchCoveragePaths() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Cross-frame & same-frame emptyGap jumps inside searchBackwardsFrom(),
            //    globalNoMatch absorption of emptyGap (both emptyUntil > globalNoMatch and emptyUntil <= globalNoMatch),
            //    and passNoMatch hit inside searchBackwardsFrom() with and without TOLERANCE.
            execute("CREATE TABLE s (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s VALUES
                      (0, 0,   '2021-01-01T00:00:00.000000Z'),
                      (1, 0,   '2021-01-01T01:00:00.000000Z'),
                      (2, 0,   '2021-01-01T02:00:00.000000Z'),
                      (3, 999, '2021-01-01T03:00:00.000000Z'),
                      (4, 0,   '2021-01-01T04:00:00.000000Z'),
                      (5, 0,   '2021-01-01T05:00:00.000000Z'),
                      (6, 0,   '2021-01-01T06:00:00.000000Z'),
                      (7, 0,   '2021-01-02T01:00:00.000000Z'),
                      (8, 0,   '2021-01-02T02:00:00.000000Z'),
                      (9, 0,   '2021-01-02T03:00:00.000000Z'),
                      (10, 0,  '2021-01-03T01:00:00.000000Z'),
                      (11, 0,  '2021-01-03T02:00:00.000000Z'),
                      (12, 0,  '2021-01-03T03:00:00.000000Z')
                    """);
            execute("CREATE TABLE m (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                      (1,  '2021-01-01T00:30:00.000000Z'),
                      (2,  '2021-01-01T01:30:00.000000Z'),
                      (3,  '2021-01-01T02:30:00.000000Z'),
                      (4,  '2021-01-01T04:30:00.000000Z'),
                      (5,  '2021-01-01T05:30:00.000000Z'),
                      (6,  '2021-01-01T06:30:00.000000Z'),
                      (7,  '2021-01-02T01:30:00.000000Z'),
                      (8,  '2021-01-02T02:30:00.000000Z'),
                      (9,  '2021-01-02T03:30:00.000000Z'),
                      (10, '2021-01-03T01:30:00.000000Z'),
                      (11, '2021-01-03T02:30:00.000000Z'),
                      (12, '2021-01-03T03:30:00.000000Z')
                    """);

            // Forward pass (no LIMIT): rows 1..3 exercise !prev() and passNoMatch (no tolerance);
            // row 4 matches id=3, setting emptyGap=(3,5) in frame 0;
            // row 5 enters searchBackwardsFrom at 5, steps into same-frame emptyGap (3,5) -> jumps to 3;
            // row 6 extends same-frame emptyGap (3,7);
            // row 7 in frame 1 steps across frame boundary into emptyGap -> jumps cross-frame to (0,3);
            // row 10..12 in frame 2 exercise cross-frame emptyGap jump.
            // Second toTop() re-reads with globalNoMatch=(0,3) and emptyGap=((0,3),(2,3)) populated!
            assertMatchesLinearOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s"
            );
            assertMatchesLinearOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s TOLERANCE 2h"
            );
            assertMatchesLinearOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s TOLERANCE 2h WHERE s.v > 0 LIMIT -10"
            );
            assertMatchesLinearOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s TOLERANCE 1d WHERE s.v > 0 LIMIT -10"
            );
            assertMatchesLinearOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s TOLERANCE 2h WHERE s.v IS NULL LIMIT -10"
            );

            // 2. Construct emptyGap with emptyAfter < passNoMatch inside searchBackwardsFrom(),
            //    plus promoteGlobalNoMatch absorbing emptyGap with emptyUntil > globalNoMatch AND emptyUntil <= globalNoMatch.
            execute("DROP TABLE s");
            execute("DROP TABLE m");
            execute("CREATE TABLE s (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s VALUES
                      (0, 0, '2021-01-01T00:00:00.000000Z'),
                      (1, 0, '2021-01-01T02:00:00.000000Z'),
                      (2, 0, '2021-01-01T04:00:00.000000Z'),
                      (3, 0, '2021-01-02T00:00:00.000000Z'),
                      (4, 0, '2021-01-02T02:00:00.000000Z'),
                      (5, 0, '2021-01-02T04:00:00.000000Z'),
                      (6, 0, '2021-01-03T00:00:00.000000Z'),
                      (7, 0, '2021-01-03T02:00:00.000000Z'),
                      (8, 0, '2021-01-03T04:00:00.000000Z')
                    """);
            execute("CREATE TABLE m (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                      (1, '2021-01-01T00:30:00.000000Z'),
                      (2, '2021-01-01T02:30:00.000000Z'),
                      (3, '2021-01-01T04:30:00.000000Z'),
                      (4, '2021-01-02T00:30:00.000000Z'),
                      (5, '2021-01-02T02:30:00.000000Z'),
                      (6, '2021-01-02T04:30:00.000000Z'),
                      (7, '2021-01-03T00:30:00.000000Z'),
                      (8, '2021-01-03T02:30:00.000000Z'),
                      (9, '2021-01-03T04:30:00.000000Z')
                    """);
            // With TOLERANCE 26h and LIMIT -10:
            // - Frame 2 (Jan 3) scans back to tolerance cutoff (1,0) -> sets emptyGap=((1,0),(2,3)).
            // - Frame 1 (Jan 2) jumps to (1,0), scans back to !prev() -> promotes globalNoMatch and absorbs emptyGap where emptyUntil(2,3) > globalNoMatch(1,1)!
            // - Frame 0 (Jan 1) hits globalNoMatch fast exit.
            assertMatchesLinearOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s TOLERANCE 26h WHERE s.v > 0 LIMIT -10"
            );

            // Forward pass with TOLERANCE 3h on all-zero slave:
            // - Row 1 (Jan 1 00:30) -> !prev() -> globalNoMatch=(0,1), passNoMatch=(0,1).
            // - Row 2 (Jan 1 02:30) -> steps from (0,1) to (0,0) < globalNoMatch -> promotes globalNoMatch=(0,2)!
            // - Row 4 (Jan 2 00:30) -> hits tolerance cutoff at (0,2) (emptyGap=((0,2),(1,1))).
            // - Row 5 (Jan 2 02:30) -> steps from (1,1) to (1,0) < passNoMatch (tolerance != LONG_NULL) -> merges emptyGap=((0,2),(1,2)).
            // - On second toTop(), row 3 (Jan 1 04:30) hits globalNoMatch=(0,2) inside loop -> promotes globalNoMatch=(0,3)
            //   absorbing emptyGap ((0,2),(1,2))!
            assertMatchesLinearOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s TOLERANCE 3h"
            );

            // 3. Exercise tolerance boundaries across backward frames (isTestStart match and step-through).
            execute("DROP TABLE s");
            execute("DROP TABLE m");
            execute("CREATE TABLE s (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s VALUES
                      (0, 999, '2021-01-01T00:00:00.000000Z'),
                      (1, 0,   '2021-01-01T10:00:00.000000Z'),
                      (2, 0,   '2021-01-02T01:00:00.000000Z'),
                      (3, 0,   '2021-01-02T02:00:00.000000Z'),
                      (4, 0,   '2021-01-02T03:00:00.000000Z'),
                      (5, 0,   '2021-01-03T00:00:00.000000Z'),
                      (6, 0,   '2021-01-03T01:00:00.000000Z')
                    """);
            execute("CREATE TABLE m (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                      (1, '2021-01-01T05:00:00.000000Z'),
                      (2, '2021-01-02T01:30:00.000000Z'),
                      (3, '2021-01-02T02:30:00.000000Z'),
                      (4, '2021-01-02T03:30:00.000000Z'),
                      (5, '2021-01-03T00:30:00.000000Z'),
                      (6, '2021-01-03T01:30:00.000000Z')
                    """);
            for (String tol : new String[]{"TOLERANCE 15h", "TOLERANCE 24h", "TOLERANCE 26h", "TOLERANCE 40h"}) {
                assertMatchesLinearOracle(
                        "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s " + tol + " WHERE s.v > 0 LIMIT -10"
                );
            }

            // 4. Exercise isTestStart hitting tolerance cutoff directly on emptyAfter across toTop().
            execute("DROP TABLE s");
            execute("DROP TABLE m");
            execute("CREATE TABLE s (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s VALUES
                      (0, 999, '2021-01-01T00:00:00.000000Z'),
                      (1, 0,   '2021-01-01T01:00:00.000000Z'),
                      (2, 0,   '2021-01-01T02:00:00.000000Z'),
                      (3, 0,   '2021-01-01T03:00:00.000000Z'),
                      (4, 0,   '2021-01-01T04:00:00.000000Z')
                    """);
            execute("CREATE TABLE m (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                      (1, '2021-01-01T01:30:00.000000Z'),
                      (2, '2021-01-01T02:30:00.000000Z'),
                      (3, '2021-01-01T03:30:00.000000Z'),
                      (4, '2021-01-01T04:30:00.000000Z')
                    """);
            assertMatchesLinearOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s TOLERANCE 2h"
            );

            // 5. Exercise cross-frame emptyGap merging across toTop() passes under narrow and wide tolerance.
            execute("DROP TABLE s");
            execute("DROP TABLE m");
            execute("CREATE TABLE s (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s VALUES
                      (0, 999, '2021-01-01T00:00:00.000000Z'),
                      (1, 0,   '2021-01-01T01:00:00.000000Z'),
                      (2, 0,   '2021-01-01T03:00:00.000000Z'),
                      (3, 0,   '2021-01-02T01:00:00.000000Z'),
                      (4, 0,   '2021-01-02T02:00:00.000000Z')
                    """);
            execute("CREATE TABLE m (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                      (1, '2021-01-01T01:30:00.000000Z'),
                      (2, '2021-01-01T03:30:00.000000Z'),
                      (3, '2021-01-02T01:30:00.000000Z'),
                      (4, '2021-01-02T02:30:00.000000Z')
                    """);
            assertMatchesLinearOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s TOLERANCE 2h"
            );
            execute("DROP TABLE m");
            execute("CREATE TABLE m (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                      (1, '2021-01-01T01:30:00.000000Z'),
                      (2, '2021-01-01T03:30:00.000000Z'),
                      (4, '2021-01-02T02:30:00.000000Z')
                    """);
            assertMatchesLinearOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s TOLERANCE 2h"
            );
            assertMatchesLinearOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s TOLERANCE 26h"
            );

            // 6. Exercise same-frame globalNoMatch and passNoMatch promotion on PARTITION BY NONE.
            execute("DROP TABLE s");
            execute("DROP TABLE m");
            execute("CREATE TABLE s (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY NONE");
            execute("""
                    INSERT INTO s VALUES
                      (0, 0, '2021-01-01T00:00:00.000000Z'),
                      (1, 0, '2021-01-01T01:00:00.000000Z'),
                      (2, 0, '2021-01-01T05:00:00.000000Z'),
                      (3, 0, '2021-01-01T06:00:00.000000Z'),
                      (4, 0, '2021-01-01T07:00:00.000000Z')
                    """);
            execute("CREATE TABLE m (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY NONE");
            execute("""
                    INSERT INTO m VALUES
                      (1, '2021-01-01T00:30:00.000000Z'),
                      (2, '2021-01-01T05:30:00.000000Z'),
                      (3, '2021-01-01T06:30:00.000000Z'),
                      (4, '2021-01-01T07:30:00.000000Z')
                    """);
            assertMatchesLinearOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s TOLERANCE 4h"
            );
            assertMatchesLinearOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s TOLERANCE 5h"
            );

            // 7. Exercise promoteGlobalNoMatch absorbing emptyGap when emptyUntil == globalNoMatch:
            //    frame 1 sets emptyGap=((0,0),(0,3)) under TOLERANCE 40h, and frame 0 reaches !prev()
            //    from the same initial slave row (0,2).
            execute("DROP TABLE s");
            execute("DROP TABLE m");
            execute("CREATE TABLE s (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s VALUES
                      (0, 0, '2021-01-01T00:00:00.000000Z'),
                      (1, 0, '2021-01-01T12:00:00.000000Z'),
                      (2, 0, '2021-01-01T13:00:00.000000Z')
                    """);
            execute("CREATE TABLE m (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                      (1, '2021-01-02T00:00:00.000000Z'),
                      (2, '2021-01-03T00:00:00.000000Z')
                    """);
            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s TOLERANCE 40h WHERE s.v > 0 LIMIT -10"
            );
        });
    }

    @Test
    public void testEmptyGapBeforePassNoMatchInBackwardSearch() throws Exception {
        assertMemoryLeak(() -> {
            // Regression test: Phase 1 records emptyGap=((0,0),(1,2)) while dropping m2 via a post-join
            // filter/INNER JOIN/UNNEST. Phase 2 replays m1 (setting passNoMatch=(1,1)), skips m2, and
            // replays m3 which steps back from (2,0) into (1,1) inside emptyGap. searchBackwardsFrom()
            // must stop on emptyAfter < passNoMatch instead of jumping backward below passNoMatchFrameIndex.
            execute("CREATE TABLE s (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s VALUES
                      (0, 0, '2021-01-01T00:00:00.000000Z'),
                      (1, 0, '2021-01-02T07:00:00.000000Z'),
                      (2, 0, '2021-01-02T08:00:00.000000Z'),
                      (3, 0, '2021-01-02T09:00:00.000000Z'),
                      (4, 0, '2021-01-03T01:00:00.000000Z')
                    """);
            execute("CREATE TABLE m (id INT, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                      (1, ARRAY[1.0],          '2021-01-02T07:30:00.000000Z'),
                      (2, ARRAY[]::DOUBLE[],   '2021-01-02T08:30:00.000000Z'),
                      (3, ARRAY[3.0],          '2021-01-03T01:30:00.000000Z')
                    """);
            execute("CREATE TABLE t (id INT)");
            execute("INSERT INTO t VALUES (1), (3)");

            final String expectedNullRows = """
                    id\tid1\tv
                    1\tnull\tnull
                    3\tnull\tnull
                    """;

            // 1. Cross-table post-join WHERE (BYPASS WAL).
            assertQuery(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s TOLERANCE 17h "
                            + "WHERE coalesce(s.v, m.id) != 2 LIMIT -2"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlanContaining("Limit", "limit: -2", "Asof Join Frame Lookup", "tolerance: 17h", "filter: v = 999")
                    .withPlanContaining("Filtered AsOf Join Fast")
                    .withPlanMatching(LAST_ROWS_READ)
                    .returns(expectedNullRows);

            // 2. INNER JOIN above ASOF JOIN (BYPASS WAL).
            assertQuery(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s TOLERANCE 17h "
                            + "JOIN t ON m.id = t.id LIMIT -2"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlanContaining("Limit", "limit: -2", "Hash Join", "Asof Join Frame Lookup", "tolerance: 17h", "filter: v = 999")
                    .withPlanContaining("Filtered AsOf Join Fast")
                    .withPlanMatching(LAST_ROWS_READ)
                    .returns(expectedNullRows);

            // 3. UNNEST dropping middle row m2 (BYPASS WAL).
            assertQuery(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s TOLERANCE 17h "
                            + "CROSS JOIN UNNEST(m.arr) u(x) LIMIT -2"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlanContaining("Limit", "limit: -2", "Unnest", "Asof Join Frame Lookup", "tolerance: 17h", "filter: v = 999")
                    .withPlanContaining("Filtered AsOf Join Fast")
                    .withPlanMatching(LAST_ROWS_READ)
                    .returns(expectedNullRows);

            // 4. WAL tables.
            execute("CREATE TABLE s_wal (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO s_wal VALUES
                      (0, 0, '2021-01-01T00:00:00.000000Z'),
                      (1, 0, '2021-01-02T07:00:00.000000Z'),
                      (2, 0, '2021-01-02T08:00:00.000000Z'),
                      (3, 0, '2021-01-02T09:00:00.000000Z'),
                      (4, 0, '2021-01-03T01:00:00.000000Z')
                    """);
            execute("CREATE TABLE m_wal (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO m_wal VALUES
                      (1, '2021-01-02T07:30:00.000000Z'),
                      (2, '2021-01-02T08:30:00.000000Z'),
                      (3, '2021-01-03T01:30:00.000000Z')
                    """);
            drainWalQueue();
            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m_wal m ASOF JOIN (SELECT * FROM s_wal WHERE v = 999) s TOLERANCE 17h "
                            + "WHERE coalesce(s.v, m.id) != 2 LIMIT -2"
            );

            // 5. Parquet slave with unprunable filter expression.
            execute("CREATE TABLE s_pq (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s_pq VALUES
                      (0, 0, '2021-01-01T00:00:00.000000Z'),
                      (1, 0, '2021-01-02T07:00:00.000000Z'),
                      (2, 0, '2021-01-02T08:00:00.000000Z'),
                      (3, 0, '2021-01-02T09:00:00.000000Z'),
                      (4, 0, '2021-01-03T01:00:00.000000Z')
                    """);
            execute("ALTER TABLE s_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s_pq WHERE (v + 0) = 999) s TOLERANCE 17h "
                            + "JOIN t ON m.id = t.id LIMIT -2"
            );

            // 6. TOLERANCE > partition duration (25h > 1 day) on contiguous daily partitions.
            execute("CREATE TABLE s_gt (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s_gt VALUES
                      (0, 0, '2021-01-01T00:00:00.000000Z'),
                      (1, 0, '2021-01-02T07:00:00.000000Z'),
                      (2, 0, '2021-01-02T08:00:00.000000Z'),
                      (3, 0, '2021-01-02T09:00:00.000000Z'),
                      (4, 0, '2021-01-03T09:00:00.000000Z')
                    """);
            execute("CREATE TABLE m_gt (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m_gt VALUES
                      (1, '2021-01-02T07:30:00.000000Z'),
                      (2, '2021-01-02T08:30:00.000000Z'),
                      (3, '2021-01-03T09:30:00.000000Z')
                    """);
            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m_gt m ASOF JOIN (SELECT * FROM s_gt WHERE v = 999) s TOLERANCE 25h "
                            + "WHERE coalesce(s.v, m.id) != 2 LIMIT -2"
            );

            // 7. Same-frame (PARTITION BY NONE) slave where emptyAfter < passNoMatch inside searchBackwardsFrom().
            execute("CREATE TABLE s_none (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY NONE");
            execute("""
                    INSERT INTO s_none VALUES
                      (0, 0, '2021-01-01T00:00:00.000000Z'),
                      (1, 0, '2021-01-02T07:00:00.000000Z'),
                      (2, 0, '2021-01-02T08:00:00.000000Z'),
                      (3, 0, '2021-01-02T09:00:00.000000Z'),
                      (4, 0, '2021-01-03T01:00:00.000000Z')
                    """);
            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s_none WHERE v = 999) s TOLERANCE 17h "
                            + "JOIN t ON m.id = t.id LIMIT -2"
            );

            // 8. Control (false branch of guard): m1 matches (0,0) so passNoMatch stays (0,0) == emptyAfter;
            //    m3 still takes the cross-frame emptyGap jump to (0,0) and checks tolerance/filter accurately.
            execute("CREATE TABLE s_match (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s_match VALUES
                      (0, 999, '2021-01-01T15:00:00.000000Z'),
                      (1, 0,   '2021-01-02T07:00:00.000000Z'),
                      (2, 0,   '2021-01-02T08:00:00.000000Z'),
                      (3, 0,   '2021-01-02T09:00:00.000000Z'),
                      (4, 0,   '2021-01-03T01:00:00.000000Z')
                    """);
            assertQuery(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s_match WHERE v = 999) s TOLERANCE 17h "
                            + "JOIN t ON m.id = t.id LIMIT -2"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlanContaining("Limit", "limit: -2", "Hash Join", "Asof Join Frame Lookup", "tolerance: 17h", "filter: v = 999")
                    .withPlanContaining("Filtered AsOf Join Fast")
                    .withPlanMatching(LAST_ROWS_READ)
                    .returns("""
                            id\tid1\tv
                            1\t0\t999
                            3\tnull\tnull
                            """);
        });
    }

    @Test
    public void testExecutionModesWalParquetSerialAndJit() throws Exception {
        assertMemoryLeak(() -> {
            final long sStep = (12L * DAY_MICROS) / 2_400L;
            final long mStep = (12L * DAY_MICROS) / 1_200L;

            // 1. Native + Parquet slave (> 4 Parquet partitions exceeding MONOTONIC 4-buffer cap),
            //    with absent value v=500 inside [0, 999] so Parquet min/max stats cannot prune row groups.
            execute("CREATE TABLE s_pq AS ("
                    + "SELECT x::INT id, CASE WHEN (x % 1000) = 500 THEN 501 ELSE (x % 1000)::INT END v, "
                    + "timestamp_sequence('2020-01-01T00:00:00.000000Z', " + sStep + ") ts "
                    + "FROM long_sequence(2400)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m_pq AS ("
                    + "SELECT x::INT id, "
                    + "timestamp_sequence('2021-01-01T00:00:00.000000Z', " + mStep + ") ts "
                    + "FROM long_sequence(1200)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE s_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m_pq m ASOF JOIN (SELECT * FROM s_pq WHERE v = 500) s WHERE s.v > 0 LIMIT -10"
            );
            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m_pq m ASOF JOIN (SELECT * FROM s_pq WHERE (v + 0) = 500) s WHERE s.v > 0 LIMIT -10"
            );
            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m_pq m ASOF JOIN (SELECT * FROM s_pq WHERE v = 501) s WHERE s.v > 0 LIMIT -5"
            );
            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m_pq m ASOF JOIN (SELECT * FROM s_pq WHERE v = 500) s TOLERANCE 500d WHERE s.v > 0 LIMIT -10"
            );

            // 2. WAL tables.
            execute("CREATE TABLE s_wal (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE m_wal (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO s_wal SELECT x::INT id, (x % 10)::INT v, "
                    + "timestamp_sequence('2021-01-01T00:00:00.000000Z', " + sStep + ") ts FROM long_sequence(1200)");
            execute("INSERT INTO m_wal SELECT x::INT id, "
                    + "timestamp_sequence('2021-01-01T00:00:00.000000Z', " + sStep + ") ts FROM long_sequence(1200)");
            drainWalQueue();

            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m_wal m ASOF JOIN (SELECT * FROM s_wal WHERE v = 999) s WHERE s.v > 0 LIMIT -10"
            );
            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m_wal m ASOF JOIN (SELECT * FROM s_wal WHERE v = 1) s WHERE s.v > 0 LIMIT -5"
            );

            // 3. Master scans (Last Rows vs the parallel filter),
            //    serial vs parallel filter, and JIT on vs off.
            final boolean prevParallel = sqlExecutionContext.isParallelFilterEnabled();
            final int prevJit = sqlExecutionContext.getJitMode();
            try {
                for (int jit : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jit);
                    sqlExecutionContext.setParallelFilterEnabled(true);
                    // Unfiltered master and filtered master.
                    assertTailWindowMatchesOracle(
                            "SELECT m.id, s.id, s.v FROM m_pq m ASOF JOIN (SELECT * FROM s_pq WHERE v = 500) s WHERE s.v > 0 LIMIT -10"
                    );
                    assertTailWindowMatchesOracle(
                            "SELECT m.id, s.id, s.v FROM m_pq m ASOF JOIN (SELECT * FROM s_pq WHERE v = 500) s WHERE m.id > 0 AND s.v > 0 LIMIT -10"
                    );
                    assertTailWindowMatchesOracle(
                            "SELECT m.id, s.id, s.v FROM m_wal m ASOF JOIN (SELECT * FROM s_wal WHERE v = 1) s WHERE m.id > 0 AND s.v > 0 LIMIT -5"
                    );
                    // Serial mode (parallelFilterEnabled=false) still produces exact oracle results.
                    sqlExecutionContext.setParallelFilterEnabled(false);
                    assertMatchesLinearOracle(
                            "SELECT m.id, s.id, s.v FROM m_pq m ASOF JOIN (SELECT * FROM s_pq WHERE v = 500) s WHERE s.v > 0 LIMIT -10"
                    );
                    assertMatchesLinearOracle(
                            "SELECT m.id, s.id, s.v FROM m_wal m ASOF JOIN (SELECT * FROM s_wal WHERE v = 1) s WHERE s.v > 0 LIMIT -5"
                    );
                }
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(prevParallel);
                sqlExecutionContext.setJitMode(prevJit);
            }
        });
    }

    @Test
    public void testFaultInjectionAndCircuitBreakerRecovery() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            final long step = (10L * DAY_MICROS) / 2_000L;
            execute("CREATE TABLE s AS ("
                    + "SELECT x::INT id, (x % 10)::INT v, "
                    + "timestamp_sequence('2020-01-01T00:00:00.000000Z', " + step + ") ts "
                    + "FROM long_sequence(2000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m AS ("
                    + "SELECT x::INT id, "
                    + "timestamp_sequence('2021-01-01T00:00:00.000000Z', " + step + ") ts "
                    + "FROM long_sequence(2000)) TIMESTAMP(ts) PARTITION BY DAY");

            final String faultSql = "SELECT m.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999 AND "
                    + TestFaultFunctionFactory.CALL + ") s WHERE s.v > 0 LIMIT -5";
            final String faultFirstSql = "SELECT m.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE "
                    + TestFaultFunctionFactory.CALL + " AND v = 999) s WHERE s.v > 0 LIMIT -5";
            TestFaultFunctionFactory.armToFailAfter(50);
            try {
                try (RecordCursorFactory factory = select(faultFirstSql);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // drain until fault triggers
                    }
                    Assert.fail("Expected fault exception mid-backward-scan");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "test_fault: injected failure");
                }
            } finally {
                TestFaultFunctionFactory.disarm();
            }

            // Table and engine must remain healthy and return exact results after fault recovery.
            // test_fault() is a non-replayable server call, so BATCH uses Asof Join Sweep instead of Frame Lookup.
            assertQuery(faultSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlanContaining("Limit", "limit: -5", "Asof Join Sweep", "filter: v = 999 AND test_fault()")
                    .withPlanContaining("Filtered AsOf Join Fast")
                    .withPlanMatching(LAST_ROWS_READ)
                    .returns("id\tv\n");

            // Circuit breaker interruption during backward scan must abort cleanly without leaking.
            try (NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(
                    engine,
                    new DefaultSqlExecutionCircuitBreakerConfiguration() {
                        @Override
                        public boolean checkConnection() {
                            return false;
                        }

                        @Override
                        public long getQueryTimeout() {
                            return SqlExecutionCircuitBreaker.TIMEOUT_FAIL_ON_FIRST_CHECK;
                        }
                    }
            )) {
                breaker.resetTimer();
                final SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1);
                ctx.with(sqlExecutionContext.getSecurityContext(), bindVariableService, null, -1, breaker);
                try (RecordCursorFactory factory = engine.select(
                        "SELECT m.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s WHERE s.v > 0 LIMIT -5",
                        ctx);
                     RecordCursor cursor = factory.getCursor(ctx)) {
                    while (cursor.hasNext()) {
                        // drain
                    }
                    Assert.fail("Expected circuit breaker timeout");
                } catch (CairoException e) {
                    Assert.assertTrue("expected interruption", e.isInterruption());
                } finally {
                    Misc.free(ctx);
                }
            }
        });
    }

    @Test
    public void testFilterStealingShapesAndSqlContexts() throws Exception {
        assertMemoryLeak(() -> {
            final long step = (10L * DAY_MICROS) / 1_000L;
            execute("CREATE TABLE s AS ("
                    + "SELECT x::INT id, ('SYM_' || (x % 20))::SYMBOL sym, (x % 10)::INT v, "
                    + "timestamp_sequence('2021-01-01T00:00:00.000000Z', " + step + ") ts "
                    + "FROM long_sequence(1000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE s ALTER COLUMN sym ADD INDEX");
            execute("CREATE TABLE m AS ("
                    + "SELECT x::INT id, "
                    + "timestamp_sequence('2021-01-01T00:00:00.000000Z', " + step + ") ts "
                    + "FROM long_sequence(1000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE d AS (SELECT x::INT id FROM long_sequence(5))");
            execute("CREATE VIEW v_s AS (SELECT * FROM s WHERE v = 999)");

            // Sub-query, CTE, view, inline (s WHERE ...), reordered projection (SelectedTimeFrameCursor),
            // LIKE via AdaptiveSymbolPattern, false RuntimeConstGate, subsequent JOIN, UNNEST.
            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s WHERE s.v > 0 LIMIT -10"
            );
            assertTailWindowMatchesOracle(
                    "WITH fs AS (SELECT * FROM s WHERE v = 999) SELECT m.id, fs.id, fs.v FROM m ASOF JOIN fs WHERE fs.v > 0 LIMIT -10",
                    "WITH fs AS (SELECT * FROM s WHERE v = 999) SELECT /*+ asof_linear(m fs) */ m.id, fs.id, fs.v FROM m ASOF JOIN fs WHERE fs.v > 0 LIMIT -10"
            );
            assertTailWindowMatchesOracle(
                    "SELECT m.id, v_s.id, v_s.v FROM m ASOF JOIN v_s WHERE v_s.v > 0 LIMIT -10",
                    "SELECT /*+ asof_linear(m v_s) */ m.id, v_s.id, v_s.v FROM m ASOF JOIN v_s WHERE v_s.v > 0 LIMIT -10"
            );
            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (s WHERE v = 999) s WHERE s.v > 0 LIMIT -10"
            );
            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT v, id, ts FROM s WHERE v = 999) s WHERE s.v > 0 LIMIT -10"
            );
            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE sym LIKE '%zzz%') s WHERE s.v > 0 LIMIT -10"
            );
            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE now() < '1970-01-01T00:00:00.000000Z') s WHERE s.v > 0 LIMIT -10"
            );
            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s JOIN d ON (id) LIMIT -10"
            );
            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s CROSS JOIN UNNEST(ARRAY[1]) u(u) LIMIT -10"
            );

            // False RuntimeConstGate via bind variable ($1 = 0, WHERE $1 = 1).
            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE $1 = 1) s WHERE s.v > 0 LIMIT -10"
            );
            bindVariableService.clear();

            // Column added after data exists (ExtraNullColumnTimeFrameCursor + all-NULL column).
            execute("ALTER TABLE s ADD COLUMN extra INT");
            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.extra FROM m ASOF JOIN (SELECT * FROM s WHERE extra = 1) s WHERE s.extra > 0 LIMIT -10"
            );

            // Empty table and single-row table boundaries.
            execute("CREATE TABLE m_empty (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s_empty (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertQuery("SELECT m.id, s.v FROM m_empty m ASOF JOIN (SELECT * FROM s_empty WHERE v = 999) s WHERE s.v > 0 LIMIT -5")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("id\tv\n");
            execute("CREATE TABLE m_one (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s_one (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m_one VALUES (1, '2021-01-01T00:00:01.000000Z')");
            execute("INSERT INTO s_one VALUES (1, 0, '2021-01-01T00:00:00.000000Z')");
            assertTailWindowMatchesOracle(
                    "SELECT m.id, s.id, s.v FROM m_one m ASOF JOIN (SELECT * FROM s_one WHERE v = 999) s WHERE s.v IS NULL LIMIT -5"
            );
        });
    }

    @Test
    public void testRandomizedDifferentialOracle() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final String[] tolerances = {"", "TOLERANCE 1U", "TOLERANCE 1s", "TOLERANCE 6h", "TOLERANCE 1d", "TOLERANCE 3d", "TOLERANCE 30d"};
            final String[] limits = {"LIMIT -1", "LIMIT -5", "LIMIT -17", "LIMIT -100", "LIMIT -15, -3", "LIMIT 10", ""};

            for (int trial = 0; trial < 25; trial++) {
                execute("DROP TABLE IF EXISTS m");
                execute("DROP TABLE IF EXISTS s");
                execute("DROP TABLE IF EXISTS d");

                final boolean isPartNone = rnd.nextInt(5) == 0;
                final int days = isPartNone ? 1 : 2 + rnd.nextInt(12);
                final int sRows = 5 + rnd.nextInt(1_500);
                final int mRows = 5 + rnd.nextInt(800);
                final int shape = rnd.nextInt(4);

                final String partClause = isPartNone ? "PARTITION BY NONE" : "PARTITION BY DAY";
                execute("CREATE TABLE s (id INT, v INT, w INT, ts TIMESTAMP) TIMESTAMP(ts) " + partClause);
                execute("CREATE TABLE m (id INT, ts TIMESTAMP) TIMESTAMP(ts) " + partClause);
                execute("CREATE TABLE d (id INT)");

                final long baseTs = 1_609_459_200_000_000L;
                final long sSpan = days * DAY_MICROS;
                final long sStart = (shape == 1) ? baseTs - 30 * DAY_MICROS : baseTs;
                final int matchMode = rnd.nextInt(6);

                final StringBuilder sIns = new StringBuilder("INSERT INTO s VALUES ");
                long curTs = sStart;
                for (int i = 0; i < sRows; i++) {
                    if (i > 0) {
                        sIns.append(',');
                        final long delta = (shape == 3 && rnd.nextInt(4) == 0) ? 0
                                : (shape == 2 && rnd.nextInt(20) == 0) ? 3 * DAY_MICROS
                                  : rnd.nextLong(Math.max(1, sSpan / sRows * 2));
                        curTs += delta;
                    }
                    final int v = switch (matchMode) {
                        case 0 -> 0;
                        case 1 -> (i == 0) ? 999 : 0;
                        case 2 -> (i == sRows - 1) ? 999 : 0;
                        case 3 -> (rnd.nextInt(100) == 0) ? 999 : 0;
                        case 4 -> (rnd.nextInt(3) == 0) ? 999 : 0;
                        default -> (i >= sRows / 3 && i <= sRows / 3 + 5) ? 999 : 0;
                    };
                    final int w = rnd.nextInt(10);
                    sIns.append('(').append(i).append(',').append(v).append(',').append(w).append(',').append(curTs).append(')');
                }
                execute(sIns);

                final StringBuilder mIns = new StringBuilder("INSERT INTO m VALUES ");
                curTs = baseTs;
                for (int i = 0; i < mRows; i++) {
                    if (i > 0) {
                        mIns.append(',');
                        final long delta = (shape == 3 && rnd.nextInt(4) == 0) ? 0
                                : rnd.nextLong(Math.max(1, sSpan / mRows * 2));
                        curTs += delta;
                    }
                    mIns.append('(').append(i).append(',').append(curTs).append(')');
                }
                execute(mIns);

                if (rnd.nextBoolean()) {
                    execute("INSERT INTO d VALUES (0), (1), (" + (mRows / 2) + "), (" + (mRows - 1) + ")");
                }
                if (!isPartNone && rnd.nextInt(3) == 0) {
                    execute("ALTER TABLE s CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                }

                for (int q = 0; q < 6; q++) {
                    final String tol = tolerances[rnd.nextInt(tolerances.length)];
                    final String lim = limits[rnd.nextInt(limits.length)];
                    final boolean isReorderedProj = rnd.nextBoolean();
                    final String slaveSub = isReorderedProj
                            ? "(SELECT w, v, id, ts FROM s WHERE v = 999) s"
                            : "(SELECT * FROM s WHERE v = 999) s";
                    final String postClause = switch (rnd.nextInt(5)) {
                        case 0 -> "WHERE s.v > 0";
                        case 1 -> "WHERE s.v IS NULL";
                        case 2 -> "WHERE s.w > 5";
                        case 3 -> "JOIN d ON (id)";
                        default -> "WHERE m.id % 7 = 0 AND (s.v IS NULL OR s.w >= 3)";
                    };
                    final String fastSql = "SELECT m.id, s.id, s.v FROM m ASOF JOIN " + slaveSub + " " + tol + " " + postClause + " " + lim;
                    final String refSql = "SELECT /*+ asof_linear(m s) */ m.id, s.id, s.v FROM m ASOF JOIN " + slaveSub + " " + tol + " " + postClause + " " + lim;
                    final String expected = queryToString(refSql);
                    final String actual = queryToString(fastSql);
                    if (!expected.equals(actual)) {
                        Assert.fail("seed0=" + rnd.getSeed0() + " seed1=" + rnd.getSeed1() + " trial=" + trial + " q=" + q + " sql=" + fastSql
                                + "\nexpected:\n" + expected + "\nactual:\n" + actual);
                    }
                }
            }
        });
    }

    @Test
    public void testTailWindowEvalCountBoundedLinear() throws Exception {
        assertMemoryLeak(() -> {
            final Path customRoot = Files.createTempDirectory("filtered-asof-tw-eval-");
            final CairoConfiguration cfg = new DefaultCairoConfiguration(customRoot.toString()) {
                @Override
                public int getInactiveReaderMaxOpenPartitions() {
                    return 10_000;
                }
            };
            CairoEngine customEngine = null;
            WorkerPool pool = null;
            SqlExecutionContextImpl ctx = null;
            try {
                customEngine = new CairoEngine(cfg) {
                    @Override
                    public Iterable<FunctionFactory> getFunctionFactories() {
                        final List<FunctionFactory> list = new ArrayList<>();
                        for (FunctionFactory f : new FunctionFactoryCacheBuilder().scan(LOG).build()) {
                            list.add(f);
                        }
                        list.add(new CountingEqFunctionFactory());
                        return list;
                    }
                };
                pool = new WorkerPool(new WorkerPoolConfiguration() {
                    @Override
                    public String getPoolName() {
                        return "filtered-asof-tw-eval";
                    }

                    @Override
                    public int getWorkerCount() {
                        return 2;
                    }
                });
                WorkerPoolUtils.setupQueryJobs(pool, customEngine);
                pool.start();
                ctx = new SqlExecutionContextImpl(customEngine, 2);
                ctx.with(
                        cfg.getFactoryProvider().getSecurityContextFactory().getRootContext(),
                        new BindVariableServiceImpl(cfg),
                        null,
                        -1,
                        null
                );

                final int days = 50;
                final int sRows = 10_000;
                final int mRows = 5_000;
                final long sStep = (days * DAY_MICROS) / sRows;
                final long mStep = (days * DAY_MICROS) / mRows;

                // 1. Preceding slave (F=50, S=10k): must evaluate each slave row at most once (10k, not 500k).
                customEngine.execute("CREATE TABLE s_prec AS ("
                        + "SELECT x::INT id, (x % 10)::INT v, "
                        + "timestamp_sequence('2020-01-01T00:00:00.000000Z', " + sStep + ") ts "
                        + "FROM long_sequence(" + sRows + ")) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                customEngine.execute("CREATE TABLE m_prec AS ("
                        + "SELECT x::INT id, "
                        + "timestamp_sequence('2021-01-01T00:00:00.000000Z', " + mStep + ") ts "
                        + "FROM long_sequence(" + mRows + ")) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                final EvalStats precStats = runCounted(
                        customEngine,
                        ctx,
                        "SELECT m.id, s.v FROM m_prec m ASOF JOIN (SELECT * FROM s_prec WHERE count_eq(v, 999)) s WHERE s.v > 0 LIMIT -10"
                );
                Assert.assertEquals(0, precStats.rows);
                Assert.assertTrue(precStats.isFast);
                Assert.assertTrue(precStats.isTailWindow);
                Assert.assertEquals("preceding slave should scan S rows once", sRows, precStats.evals);

                // 2. Interleaved slave (F=50, S=10k): no-match, wide TOLERANCE 20d, non-empty IS NULL, 1 match last day, subsequent JOIN, dense match.
                customEngine.execute("CREATE TABLE s_inter AS ("
                        + "SELECT x::INT id, (x % 10)::INT v, "
                        + "timestamp_sequence('2021-01-01T00:00:00.000000Z', " + sStep + ") ts "
                        + "FROM long_sequence(" + sRows + ")) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                customEngine.execute("CREATE TABLE m_inter AS ("
                        + "SELECT x::INT id, "
                        + "timestamp_sequence('2021-01-01T00:00:00.000000Z', " + sStep + ") ts "
                        + "FROM long_sequence(" + sRows + ")) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                customEngine.execute("CREATE TABLE m_sparse AS ("
                        + "SELECT x::INT id, "
                        + "timestamp_sequence('2021-01-01T00:00:00.000000Z', " + (days * DAY_MICROS / 500) + ") ts "
                        + "FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                customEngine.execute("CREATE TABLE s_last AS ("
                        + "SELECT x::INT id, CASE WHEN x = " + sRows + " THEN 999 ELSE (x % 10)::INT END v, "
                        + "timestamp_sequence('2021-01-01T00:00:00.000000Z', " + sStep + ") ts "
                        + "FROM long_sequence(" + sRows + ")) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                customEngine.execute("CREATE TABLE d_early AS (SELECT x::INT id FROM long_sequence(5))", ctx);

                final EvalStats interStats = runCounted(
                        customEngine,
                        ctx,
                        "SELECT m.id, s.v FROM m_inter m ASOF JOIN (SELECT * FROM s_inter WHERE count_eq(v, 999)) s WHERE s.v > 0 LIMIT -10"
                );
                Assert.assertEquals(0, interStats.rows);
                Assert.assertTrue(interStats.isFast && interStats.isTailWindow);
                Assert.assertEquals("interleaved no-match should evaluate S rows once", sRows, interStats.evals);

                final EvalStats tolStats = runCounted(
                        customEngine,
                        ctx,
                        "SELECT m.id, s.v FROM m_inter m ASOF JOIN (SELECT * FROM s_inter WHERE count_eq(v, 999)) s TOLERANCE 20d WHERE s.v > 0 LIMIT -10"
                );
                Assert.assertEquals(0, tolStats.rows);
                Assert.assertTrue(tolStats.isFast && tolStats.isTailWindow);
                Assert.assertEquals("wide TOLERANCE 20d should evaluate S rows once", sRows, tolStats.evals);

                final EvalStats nullStats = runCounted(
                        customEngine,
                        ctx,
                        "SELECT m.id, s.v FROM m_sparse m ASOF JOIN (SELECT * FROM s_inter WHERE count_eq(v, 999)) s WHERE s.v IS NULL LIMIT -500"
                );
                Assert.assertEquals(500, nullStats.rows);
                Assert.assertTrue(nullStats.isFast && nullStats.isTailWindow);
                Assert.assertTrue("non-empty IS NULL evals=" + nullStats.evals, nullStats.evals <= sRows);

                final EvalStats oneLastStats = runCounted(
                        customEngine,
                        ctx,
                        "SELECT m.id, s.v FROM m_inter m ASOF JOIN (SELECT * FROM s_last WHERE count_eq(v, 999)) s WHERE s.v > 0 LIMIT -10"
                );
                Assert.assertTrue(oneLastStats.rows > 0);
                Assert.assertTrue(oneLastStats.isFast && oneLastStats.isTailWindow);
                Assert.assertTrue("1 match on last day evals=" + oneLastStats.evals, oneLastStats.evals <= sRows + 50);

                final EvalStats joinStats = runCounted(
                        customEngine,
                        ctx,
                        "SELECT m.id, s.v FROM m_inter m ASOF JOIN (SELECT * FROM s_inter WHERE count_eq(v, 999)) s JOIN d_early d ON (id) LIMIT -10"
                );
                Assert.assertEquals(5, joinStats.rows);
                Assert.assertTrue(joinStats.isFast && joinStats.isTailWindow);
                Assert.assertEquals("subsequent JOIN evals", sRows, joinStats.evals);

                // Dense-match control must keep tail-window early stop (far fewer than S evals).
                final EvalStats denseStats = runCounted(
                        customEngine,
                        ctx,
                        "SELECT m.id, s.v FROM m_inter m ASOF JOIN (SELECT * FROM s_inter WHERE count_eq(v, 1)) s WHERE s.v > 0 LIMIT -10"
                );
                Assert.assertEquals(10, denseStats.rows);
                Assert.assertTrue(denseStats.isFast && denseStats.isTailWindow);
                Assert.assertTrue("dense match should stop early, evals=" + denseStats.evals, denseStats.evals < 2_500);

                // 3. Early match + future slave row (lookaheadTimestamp trap): must stay O(M + S), not O(F * S).
                customEngine.execute("CREATE TABLE s_early AS ("
                        + "SELECT x::INT id, CASE WHEN x = 1 THEN 999 ELSE 0 END v, 0::INT w, "
                        + "timestamp_sequence('2020-01-01T00:00:00.000000Z', " + sStep + ") ts "
                        + "FROM long_sequence(" + sRows + ")) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                customEngine.execute("INSERT INTO s_early VALUES (10001, 0, 0, '2022-01-01T00:00:00.000000Z')", ctx);
                final EvalStats earlyStats = runCounted(
                        customEngine,
                        ctx,
                        "SELECT m.id, s.v FROM m_prec m ASOF JOIN (SELECT * FROM s_early WHERE count_eq(v, 999)) s WHERE s.w > 100 LIMIT -10"
                );
                Assert.assertEquals(0, earlyStats.rows);
                Assert.assertTrue(earlyStats.isFast && earlyStats.isTailWindow);
                Assert.assertTrue("early match trap evals=" + earlyStats.evals, earlyStats.evals <= sRows + mRows + 100);

                // 4. Spaced matches dropped by post-join WHERE: backward disjoint gap replacement stays O(M + S).
                customEngine.execute("CREATE TABLE s_spaced AS ("
                        + "SELECT x::INT id, CASE WHEN x % 2000 = 1 THEN 999 ELSE 0 END v, 0::INT w, "
                        + "timestamp_sequence('2021-01-01T00:00:00.000000Z', " + sStep + ") ts "
                        + "FROM long_sequence(" + sRows + ")) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                final EvalStats spacedStats = runCounted(
                        customEngine,
                        ctx,
                        "SELECT m.id, s.v FROM m_inter m ASOF JOIN (SELECT * FROM s_spaced WHERE count_eq(v, 999)) s WHERE s.w > 100 LIMIT -10"
                );
                Assert.assertEquals(0, spacedStats.rows);
                Assert.assertTrue(spacedStats.isFast && spacedStats.isTailWindow);
                Assert.assertTrue("spaced matches evals=" + spacedStats.evals, spacedStats.evals <= 2 * sRows + 100);
                final EvalStats forwardStats = runCounted(
                        customEngine,
                        ctx,
                        "SELECT m.id, s.v FROM m_inter m ASOF JOIN (SELECT * FROM s_spaced WHERE count_eq(v, 999)) s"
                );
                Assert.assertEquals(sRows, forwardStats.rows);
                Assert.assertTrue(forwardStats.isFast && !forwardStats.hasScanLimit);
                // The master row after each of the 5 matches tests the matching row again.
                Assert.assertEquals("a read without a LIMIT should evaluate S rows once", sRows + 5, forwardStats.evals);

                // 5. Pathological disjoint tolerance gap: later 1-row gap must not evict earlier 5k-row frontier.
                customEngine.execute("CREATE TABLE s_disjoint (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                customEngine.execute("INSERT INTO s_disjoint VALUES (0, 0, '1999-01-01T00:00:00.000000Z')", ctx);
                customEngine.execute("INSERT INTO s_disjoint SELECT x::INT id, 0::INT v, "
                        + "timestamp_sequence('2020-01-01T00:00:00.000000Z', 0) ts FROM long_sequence(5000)", ctx);
                customEngine.execute("INSERT INTO s_disjoint VALUES "
                        + "(5001, 0, '2020-01-01T00:00:40.000000Z'), (5002, 0, '2020-01-01T00:00:59.000000Z')", ctx);
                customEngine.execute("CREATE TABLE m_disjoint AS ("
                        + "SELECT x::INT id, timestamp_sequence('2020-01-01T00:00:01.000000Z', 0) ts "
                        + "FROM long_sequence(5000)) TIMESTAMP(ts) PARTITION BY NONE", ctx);
                customEngine.execute("INSERT INTO m_disjoint VALUES (5001, '2020-01-01T00:01:00.000000Z')", ctx);
                final EvalStats disjointStats = runCounted(
                        customEngine,
                        ctx,
                        "SELECT m.id, s.v FROM m_disjoint m ASOF JOIN (SELECT * FROM s_disjoint WHERE count_eq(v, 999)) s TOLERANCE 10s WHERE s.v > 0 LIMIT -10"
                );
                Assert.assertEquals(0, disjointStats.rows);
                Assert.assertTrue(disjointStats.isFast && disjointStats.isTailWindow);
                Assert.assertTrue("disjoint tolerance gap evals=" + disjointStats.evals, disjointStats.evals <= 5_500);

                // 6. PARTITION BY NONE with progressive ramped backward frames.
                customEngine.execute("CREATE TABLE s_none AS ("
                        + "SELECT x::INT id, (x % 10)::INT v, "
                        + "timestamp_sequence('2021-01-01T00:00:00.000000Z', 1000000) ts "
                        + "FROM long_sequence(20000)) TIMESTAMP(ts) PARTITION BY NONE", ctx);
                customEngine.execute("CREATE TABLE m_none AS ("
                        + "SELECT x::INT id, "
                        + "timestamp_sequence('2021-01-01T00:00:00.000000Z', 1000000) ts "
                        + "FROM long_sequence(20000)) TIMESTAMP(ts) PARTITION BY NONE", ctx);
                final EvalStats noneStats = runCounted(
                        customEngine,
                        ctx,
                        "SELECT m.id, s.v FROM m_none m ASOF JOIN (SELECT * FROM s_none WHERE count_eq(v, 999)) s WHERE s.v > 0 LIMIT -10"
                );
                Assert.assertEquals(0, noneStats.rows);
                Assert.assertTrue(noneStats.isFast && noneStats.isTailWindow);
                Assert.assertEquals("PARTITION BY NONE should evaluate S rows once", 20_000, noneStats.evals);
            } finally {
                Misc.free(ctx);
                if (pool != null) {
                    pool.halt();
                }
                Misc.free(customEngine);
                try (Stream<Path> paths = Files.walk(customRoot)) {
                    for (Path p : paths.sorted(Comparator.reverseOrder()).toList()) {
                        Files.deleteIfExists(p);
                    }
                }
            }
        });
    }

    @Test
    public void testToleranceCutoffDoesNotPoisonEarlierFrames() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 100);
            execute("CREATE TABLE s (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s VALUES
                      (1, 999, '2021-01-01T00:00:00.000000Z'),
                      (2, 0,   '2021-01-02T00:00:00.000000Z'),
                      (3, 0,   '2021-01-02T12:00:00.000000Z'),
                      (4, 0,   '2021-01-03T00:01:00.000000Z'),
                      (5, 0,   '2021-01-03T00:02:00.000000Z'),
                      (6, 0,   '2021-01-03T00:03:00.000000Z')
                    """);
            execute("CREATE TABLE m (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                      (10, '2021-01-01T00:05:00.000000Z'),
                      (20, '2021-01-02T12:05:00.000000Z'),
                      (30, '2021-01-03T00:01:30.000000Z'),
                      (31, '2021-01-03T00:02:30.000000Z'),
                      (32, '2021-01-03T00:03:30.000000Z')
                    """);

            // Day-2 rows hit TOLERANCE 1d cutoff (row 30) and per-pass passNoMatch (rows 31, 32).
            // Earlier backward frame day 0 MUST still find match (10, 1, 999).
            assertQuery("SELECT m.id, s.id, s.v FROM m ASOF JOIN (SELECT * FROM s WHERE v = 999) s TOLERANCE 1d WHERE s.v > 0 LIMIT -10")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlanContaining("Limit", "limit: -10", "Asof Join Frame Lookup", "tolerance: 1d", "filter: v = 999")
                    .withPlanContaining("Filtered AsOf Join Fast")
                    .withPlanMatching(LAST_ROWS_READ)
                    .returns("""
                            id\tid1\tv
                            10\t1\t999
                            """);
        });
    }

    private static String drainCursor(RecordCursor cursor) {
        final StringBuilder sb = new StringBuilder();
        final Record rec = cursor.getRecord();
        while (cursor.hasNext()) {
            sb.append(rec.getInt(0)).append(',').append(rec.getInt(1)).append(',').append(rec.getInt(2)).append('\n');
        }
        return sb.toString();
    }

    private static String planOf(RecordCursorFactory factory, SqlExecutionContext ctx) {
        final TextPlanSink sink = new TextPlanSink();
        sink.of(factory, ctx);
        final StringSink out = new StringSink();
        for (int i = 1, n = sink.getLineCount(); i <= n; i++) {
            out.put(sink.getLine(i)).put('\n');
        }
        return out.toString();
    }

    private static EvalStats runCounted(CairoEngine customEngine, SqlExecutionContext ctx, String sql) throws SqlException {
        CountingEqFunctionFactory.EVALS.set(0);
        long rows = 0;
        final String plan;
        try (RecordCursorFactory factory = customEngine.select(sql, ctx);
             RecordCursor cursor = factory.getCursor(ctx)) {
            plan = planOf(factory, ctx);
            while (cursor.hasNext()) {
                rows++;
            }
        }
        return new EvalStats(
                rows,
                CountingEqFunctionFactory.EVALS.get(),
                plan.contains("Filtered AsOf Join Fast"),
                LAST_ROWS_READ.matcher(plan).find(),
                plan.contains(SCAN_LIMIT)
        );
    }

    private void assertMatchesLinearOracle(String fastSql) throws SqlException {
        final String refSql = fastSql.replaceFirst("(?i)^SELECT ", "SELECT /*+ asof_linear(m s) */ ");
        final String expected = queryToString(refSql);
        final String actual = queryToString(fastSql);
        Assert.assertEquals("sql=" + fastSql, expected, actual);
    }

    private void assertTailWindowMatchesOracle(String fastSql) throws SqlException {
        assertTailWindowMatchesOracle(
                fastSql,
                fastSql.replaceFirst("(?i)^SELECT ", "SELECT /*+ asof_linear(m s) */ ")
        );
    }

    private void assertTailWindowMatchesOracle(String fastSql, String refSql) throws SqlException {
        final String expected = queryToString(refSql);
        final String actual;
        final String plan;
        try (RecordCursorFactory factory = select(fastSql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            plan = planOf(factory, sqlExecutionContext);
            actual = drainCursor(cursor);
            cursor.toTop();
            Assert.assertEquals("second toTop() pass mismatch for " + fastSql, actual, drainCursor(cursor));
        }
        if (!isBatchEngine()) {
            Assert.assertTrue("expected Filtered AsOf Join Fast in plan:\n" + plan, plan.contains("Filtered AsOf Join Fast"));
            Assert.assertTrue("expected a read of the last rows in plan:\n" + plan, LAST_ROWS_READ.matcher(plan).find());
        } else {
            // BATCH does not yet implement backward tail-windowing over joins; verify Limit sits over Asof Join.
            Assert.assertTrue("expected Asof Join in plan:\n" + plan, plan.contains("Asof Join"));
            Assert.assertTrue("expected Limit in plan:\n" + plan, plan.contains("Limit"));
        }
        Assert.assertEquals("sql=" + fastSql, expected, actual);
    }

    private String drainFactory(RecordCursorFactory factory, boolean verifySecondToTop) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final String first = drainCursor(cursor);
            if (verifySecondToTop) {
                cursor.toTop();
                final String second = drainCursor(cursor);
                Assert.assertEquals("second toTop() pass differed", first, second);
            }
            return first;
        }
    }

    private String queryToString(String sql) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            return drainFactory(factory, true);
        }
    }

    private static final class CountingEqFunctionFactory implements FunctionFactory {
        private static final AtomicLong EVALS = new AtomicLong();

        @Override
        public String getSignature() {
            return "count_eq(II)";
        }

        @Override
        public boolean isBoolean() {
            return true;
        }

        @Override
        public Function newInstance(
                int position,
                ObjList<Function> args,
                IntList argPositions,
                CairoConfiguration configuration,
                SqlExecutionContext sqlExecutionContext
        ) {
            return new CountingEqFunction(args.getQuick(0), args.getQuick(1));
        }

        private static final class CountingEqFunction extends BooleanFunction implements BinaryFunction {
            private final Function left;
            private final Function right;

            CountingEqFunction(Function left, Function right) {
                this.left = left;
                this.right = right;
            }

            @Override
            public boolean getBool(Record rec) {
                EVALS.incrementAndGet();
                return left.getInt(rec) == right.getInt(rec);
            }

            @Override
            public Function getLeft() {
                return left;
            }

            @Override
            public String getName() {
                return "count_eq";
            }

            @Override
            public Function getRight() {
                return right;
            }
        }
    }

    private record EvalStats(long rows, long evals, boolean isFast, boolean isTailWindow, boolean hasScanLimit) {
    }
}
