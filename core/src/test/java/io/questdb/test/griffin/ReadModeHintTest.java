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

package io.questdb.test.griffin;

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlHints;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.griffin.plan.logical.PlanHints;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.ObjList;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Exhaustive tests for {@code read_mode(...)} plan hints: statement-level and per-table targeted forms,
 * overrides of all three server defaults ({@code mmap}, {@code io}, {@code direct_io}), Native and Parquet
 * partitions, physical fallback notes, LEGACY guard, syntax/validation errors, OrderPlanning, composition
 * with {@code query_engine}, {@code parallel}, and {@code runtime_filter}, and compiler pool reuse.
 */
public class ReadModeHintTest extends AbstractBatchPlanTest {
    private static final String INVALID_MODE = " ignored: expected 'mmap', 'io', or 'direct_io'";
    private static final String NOT_OUTERMOST = " ignored: " + PlanHints.READ_MODE_NOT_OUTERMOST;

    @Test
    public void testCompilerPoolReuseZeroStaleState() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        assertMemoryLeak(() -> {
            createFactTables();
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);

                // 1. Hinted query applies direct_io
                final List<String> built = Collections.synchronizedList(new ArrayList<>());
                engine.getBatchTestHooks().setCompileObserver(new ScanRecorder(built));
                try {
                    try (RecordCursorFactory ignored = compiler.compile("SELECT /*+ read_mode(direct_io) */ count() FROM fact", sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertEquals(List.of("fact:EXPLICIT:READ_MODE:direct"), built);
                        Assert.assertTrue(compiler.getPlanHintsForTesting().isDeclared(SqlHints.READ_MODE_HINT));
                    }

                    // 2. Unhinted query reverts cleanly to server default mmap
                    built.clear();
                    try (RecordCursorFactory ignored = compiler.compile("SELECT count() FROM fact", sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertEquals(List.of("fact:MAPPED:READ_MODE:buffered"), built);
                        Assert.assertFalse(compiler.getPlanHintsForTesting().isDeclared(SqlHints.READ_MODE_HINT));
                    }

                    // 3. Compilation error on hinted query does not poison subsequent unhinted query
                    Assert.assertThrows(SqlException.class,
                            () -> compiler.compile("SELECT /*+ read_mode(direct_io) */ no_such_col FROM fact", sqlExecutionContext));
                    built.clear();
                    try (RecordCursorFactory ignored = compiler.compile("SELECT count() FROM fact", sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertEquals(List.of("fact:MAPPED:READ_MODE:buffered"), built);
                    }
                } finally {
                    engine.getBatchTestHooks().setCompileObserver(null);
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testCompositionWithQueryEngineParallelAndRuntimeFilterOnParquet() throws Exception {
        // Server defaults: LEGACY engine, mmap read mode, direct_io disabled
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "legacy");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE pfact AS (
                        SELECT
                            x::INT id,
                            (x % 50)::INT k,
                            ('v_' || (x % 20))::VARCHAR v,
                            timestamp_sequence('2024-01-01', 10_000_000L) ts
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO pfact VALUES (2001, 1, 'sentinel', '2024-01-05T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE pfact CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-05'", context);
            engine.execute("CREATE TABLE pdim (k INT, tag VARCHAR)", context);
            engine.execute("INSERT INTO pdim VALUES (3, 'hot'), (7, 'warm')", context);

            final String sql = "SELECT /*+ query_engine(batch) read_mode((direct_io f) (mmap d)) parallel(4) leading(f d) runtime_filter((d f)) */"
                    + " f.id, d.tag FROM pfact f JOIN pdim d ON f.k = d.k WHERE f.id > 0 ORDER BY f.id, d.tag";

            final StringSink expected = new StringSink();
            expected.put("id\ttag\n");
            for (int x = 1; x <= 2_000; x++) {
                final int k = x % 50;
                if (k == 3) {
                    expected.put(x).put("\thot\n");
                } else if (k == 7) {
                    expected.put(x).put("\twarm\n");
                }
            }
            context.setQueryEngine(QueryEngine.LEGACY);

            final List<String> built = Collections.synchronizedList(new ArrayList<>());
            engine.getBatchTestHooks().setCompileObserver(new ScanRecorder(built));
            try {
                // Execute directly from LEGACY context: query_engine(batch) enables BATCH + direct_io + runtime_filter
                final StringSink actual = new StringSink();
                TestUtils.printSql(compiler, context, sql, actual);
                TestUtils.assertEquals(expected, actual);
                Assert.assertEquals(QueryEngine.LEGACY, context.getQueryEngine());
                Assert.assertEquals(sorted("d:MAPPED:READ_MODE:buffered", "f:EXPLICIT:READ_MODE:direct"), sorted(built));

                // EXPLAIN shows BATCH plan with direct_io on pfact, no read detail on pdim, runtime filter, zero ignored notes
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                final String planText = plan.toString();
                Assert.assertTrue(planText, planText.contains("| Id |"));
                Assert.assertTrue(planText, planText.contains("read: direct_io"));
                Assert.assertFalse(planText, planText.contains(" ignored: "));

                // EXPLAIN ANALYZE proves pfact ran direct_io over Parquet and pdim ran mmap over native
                final StringSink analyzed = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN ANALYZE " + sql, analyzed);
                final String analyzedText = analyzed.toString();
                Assert.assertTrue(analyzedText, analyzedText.contains("read mode: direct_io (native, parquet)"));
                Assert.assertTrue(analyzedText, analyzedText.contains("read mode: mmap (native)"));
                Assert.assertFalse(analyzedText, analyzedText.contains(" ignored: "));

                // EXPLAIN (ANALYZE, FORMAT JSON) confirms JSON readMode fields
                final StringSink json = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) " + sql, json);
                final String jsonText = json.toString();
                Assert.assertTrue(jsonText, jsonText.contains("\"readMode\": \"direct_io\""));
                Assert.assertTrue(jsonText, jsonText.contains("\"readMode\": \"mmap\""));
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
            }
        });
    }

    @Test
    public void testDuplicatesConflictsUnmatchedAndInnerPlacement() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        assertMemoryLeak(() -> {
            createFactTables();
            final String joinSql = " f.id, d.name FROM fact f JOIN dim d ON f.k = d.k ORDER BY f.id, d.name";
            final String expected = expectedFactDimJoinRows();
            TestUtils.assertEquals(expected, rows(QueryEngine.BATCH, "SELECT" + joinSql));

            // 1. Unmatched table name (full miss and partial miss)
            assertHintNotesAndBuilds(
                    "SELECT /*+ read_mode(direct_io ghost) */" + joinSql,
                    expected,
                    List.of("d:MAPPED:READ_MODE:buffered", "f:MAPPED:READ_MODE:buffered"),
                    "read_mode(direct_io ghost) ignored: " + PlanHints.READ_MODE_UNMATCHED_TABLE
            );
            assertHintNotesAndBuilds(
                    "SELECT /*+ read_mode(direct_io f ghost) */" + joinSql,
                    expected,
                    List.of("d:MAPPED:READ_MODE:buffered", "f:EXPLICIT:READ_MODE:direct"),
                    "read_mode(direct_io ghost) ignored: " + PlanHints.READ_MODE_UNMATCHED_TABLE
            );

            // 2. Statement with no table scan at all
            assertNotes("SELECT /*+ read_mode(io) */ 1", "read_mode(io) ignored: " + PlanHints.READ_MODE_NO_SCAN);
            TestUtils.assertEquals("1\n1\n", rows(QueryEngine.BATCH, "SELECT /*+ read_mode(io) */ 1"));

            // 3. Duplicate target with same mode (flat and grouped)
            assertHintNotesAndBuilds(
                    "SELECT /*+ read_mode(direct_io f f) */" + joinSql,
                    expected,
                    List.of("d:MAPPED:READ_MODE:buffered", "f:EXPLICIT:READ_MODE:direct"),
                    "read_mode(direct_io f) ignored: " + PlanHints.READ_MODE_DUPLICATE_TARGET
            );
            assertHintNotesAndBuilds(
                    "SELECT /*+ read_mode((direct_io f) (direct_io F)) */" + joinSql,
                    expected,
                    List.of("d:MAPPED:READ_MODE:buffered", "f:EXPLICIT:READ_MODE:direct"),
                    "read_mode(direct_io f) ignored: " + PlanHints.READ_MODE_DUPLICATE_TARGET
            );

            // 4. Conflicting modes for same target (last wins, earlier gets clear note)
            assertHintNotesAndBuilds(
                    "SELECT /*+ read_mode((direct_io f) (io f)) */" + joinSql,
                    expected,
                    List.of("d:MAPPED:READ_MODE:buffered", "f:EXPLICIT:READ_MODE:buffered"),
                    "read_mode(direct_io f) ignored: " + PlanHints.READ_MODE_OVERRIDDEN_TARGET
            );
            assertHintNotesAndBuilds(
                    "SELECT /*+ read_mode((direct_io f) (mmap f)) */" + joinSql,
                    expected,
                    List.of("d:MAPPED:READ_MODE:buffered", "f:MAPPED:READ_MODE:buffered"),
                    "read_mode(direct_io f) ignored: " + PlanHints.READ_MODE_OVERRIDDEN_TARGET
            );

            // 5. Duplicate/conflicting statement defaults inside one grouped hint (last wins)
            assertHintNotesAndBuilds(
                    "SELECT /*+ read_mode((io) (direct_io)) */" + joinSql,
                    expected,
                    List.of("d:EXPLICIT:READ_MODE:direct", "f:EXPLICIT:READ_MODE:direct"),
                    "read_mode(io) ignored: " + PlanHints.READ_MODE_OVERRIDDEN_DEFAULT
            );
            assertHintNotesAndBuilds(
                    "SELECT /*+ read_mode((io) (io)) */" + joinSql,
                    expected,
                    List.of("d:EXPLICIT:READ_MODE:buffered", "f:EXPLICIT:READ_MODE:buffered"),
                    "read_mode(io) ignored: " + PlanHints.READ_MODE_OVERRIDDEN_DEFAULT
            );

            // 6. Duplicate read_mode(...) hints on same SELECT (last wins, valid survives trailing invalid)
            assertHintNotesAndBuilds(
                    "SELECT /*+ read_mode(io) read_mode(direct_io) */" + joinSql,
                    expected,
                    List.of("d:EXPLICIT:READ_MODE:direct", "f:EXPLICIT:READ_MODE:direct"),
                    "read_mode(io) ignored: the SELECT has another one after it"
            );
            assertHintNotesAndBuilds(
                    "SELECT /*+ read_mode(direct_io f) read_mode(bogus) */" + joinSql,
                    expected,
                    List.of("d:MAPPED:READ_MODE:buffered", "f:EXPLICIT:READ_MODE:direct"),
                    "read_mode(bogus)" + INVALID_MODE
            );

            // 7. Inner SELECT placement (derived table, CTE, subquery, UNION second branch, view)
            assertHintNotesAndBuilds(
                    "SELECT * FROM (SELECT /*+ read_mode(io) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k) ORDER BY id, name",
                    expected,
                    List.of("d:MAPPED:READ_MODE:buffered", "f:MAPPED:READ_MODE:buffered"),
                    "read_mode(io)" + NOT_OUTERMOST
            );
            assertHintNotesAndBuilds(
                    "SELECT /*+ read_mode(direct_io) */ * FROM (SELECT /*+ read_mode(io) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k) ORDER BY id, name",
                    expected,
                    List.of("d:EXPLICIT:READ_MODE:direct", "f:EXPLICIT:READ_MODE:direct"),
                    "read_mode(io)" + NOT_OUTERMOST
            );
            assertHintNotesAndBuilds(
                    "WITH c AS (SELECT /*+ read_mode(io) */ id, k FROM fact) SELECT c.id, d.name FROM c JOIN dim d ON c.k = d.k ORDER BY c.id, d.name",
                    expected,
                    List.of("d:MAPPED:READ_MODE:buffered", "fact:MAPPED:READ_MODE:buffered"),
                    "read_mode(io)" + NOT_OUTERMOST
            );
            assertNotes(
                    "SELECT id FROM fact WHERE k IN (SELECT /*+ read_mode(direct_io) */ k FROM dim)",
                    "read_mode(direct_io)" + NOT_OUTERMOST
            );
            assertNotes(
                    "SELECT /*+ read_mode(direct_io) */ id FROM fact UNION ALL SELECT /*+ read_mode(mmap) */ k FROM dim",
                    "read_mode(mmap)" + NOT_OUTERMOST
            );
            execute("CREATE VIEW v_rm AS (SELECT /*+ read_mode(io) */ id, k FROM fact)");
            drainWalAndViewQueues();
            assertNotes("SELECT * FROM v_rm", "read_mode(io)" + NOT_OUTERMOST);
            assertNotes("SELECT /*+ read_mode(direct_io) */ * FROM v_rm", "read_mode(io)" + NOT_OUTERMOST);
        });
    }

    @Test
    public void testInvalidModesAndMalformedSyntaxExactPositions() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            final String base = " f.id, d.name FROM fact f JOIN dim d ON f.k = d.k ORDER BY f.id, d.name";
            final String expected = expectedFactDimJoinRows();

            // Empty / bare / invalid mode names never throw and never break subsequent hints
            for (String[] tc : new String[][]{
                    {"read_mode", "read_mode()" + INVALID_MODE},
                    {"read_mode()", "read_mode()" + INVALID_MODE},
                    {"read_mode(unknown)", "read_mode(unknown)" + INVALID_MODE},
                    {"read_mode(unknown f)", "read_mode(unknown f)" + INVALID_MODE},
                    {"read_mode((unknown f) (io d))", "read_mode((unknown f) (io d))" + INVALID_MODE},
                    {"read_mode((io f) (bad d))", "read_mode((io f) (bad d))" + INVALID_MODE},
                    {"read_mode(123)", "read_mode(123)" + INVALID_MODE}
            }) {
                final String sql = "SELECT /*+ " + tc[0] + " */" + base;
                assertNotes(sql, tc[1]);
                TestUtils.assertEquals(sql, expected, rows(QueryEngine.BATCH, sql));
                assertRowsOnly(sql, expected);
            }

            // Invalid mode does not drop a valid hint after it in the same block
            final String survivesAfter = "SELECT /*+ read_mode(bad) parallel(2) */" + base;
            final String planAfter = explain(QueryEngine.BATCH, survivesAfter);
            Assert.assertTrue(planAfter, planAfter.contains("read_mode(bad)" + INVALID_MODE));
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final CompiledQuery cq = compiler.compile(survivesAfter, sqlExecutionContext);
                try (RecordCursorFactory ignored = cq.getRecordCursorFactory()) {
                    Assert.assertEquals(2, compiler.getPlanHintsForTesting().getWorkerLimit());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }

            // Malformed syntax with exact character positions
            assertSyntaxError("read_mode(io^, f)", "read_mode ignored: unexpected ','");
            assertSyntaxError("read_mode(io^.f)", "read_mode ignored: unexpected '.'");
            assertSyntaxError("read_mode(^'io')", "read_mode ignored: unexpected ''io''");
            assertSyntaxError("read_mode((^))", "read_mode ignored: expected 'mmap', 'io', or 'direct_io'");
            assertSyntaxError("read_mode((io f) (^))", "read_mode ignored: expected 'mmap', 'io', or 'direct_io'");
            assertSyntaxError("read_mode((^(io f)))", "read_mode ignored: unexpected '('");
            assertSyntaxError("read_mode(io ^(mmap f))", "read_mode ignored: unexpected '('");
            assertSyntaxError("read_mode((io f) ^mmap)", "read_mode ignored: unexpected 'mmap'");
            assertSyntaxError("read_mode(io^@q1)", "read_mode ignored: table name expected before '@'");
            assertSyntaxError("read_mode((io^@q1 f))", "read_mode ignored: table name expected before '@'");
            assertSyntaxError("read_mode(io ^@q1)", "read_mode ignored: table name expected before '@'");
            assertSyntaxError("read_mode((io f)^@q1)", "read_mode ignored: table name expected before '@'");
            assertSyntaxError("read_mode(io f@^)", "read_mode ignored: sub-query name expected after '@'");
            assertSyntaxError("read_mode(io f@q1^@q2)", "read_mode ignored: table name expected before '@'");
            assertSyntaxError("read_mode(io f ^", "read_mode ignored: ')' expected");
            assertSyntaxError("read_mode((io f ^", "read_mode ignored: ')' expected");

            // Syntax error drops hints after it in the same block with standard note
            assertSyntaxError("read_mode(io^, f) parallel(2)",
                    "read_mode ignored: unexpected ','",
                    "parallel ignored: syntax error in the hints before it");

            // Hostile quoted identifiers with doubled quotes and parens never crash
            for (String hostile : new String[]{
                    "SELECT /*+ read_mode(direct_io \"a\"\" )\") */ 1",
                    "SELECT /*+ read_mode((direct_io \"a\"\" )\"@\"b\"\" \")) */ 1",
                    "SELECT /*+ read_mode(\"a\"\" )\") */ 1"
            }) {
                assertRowsOnly(hostile, "1\n1\n");
                TestUtils.assertEquals(hostile, "1\n1\n", rows(QueryEngine.BATCH, hostile));
                Assert.assertTrue(hostile, explain(QueryEngine.BATCH, hostile).contains(" ignored: "));
            }
        });
    }

    @Test
    public void testLegacyEngineRecordsBatchOnly() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            final String join = " f.id, d.name FROM fact f JOIN dim d ON f.k = d.k ORDER BY f.id, d.name";
            assertLegacyNotes("SELECT /*+ read_mode(io) */" + join, "read_mode(io) ignored: " + PlanHints.BATCH_ONLY);
            assertLegacyNotes("SELECT /*+ read_mode(direct_io f) */" + join, "read_mode(direct_io f) ignored: " + PlanHints.BATCH_ONLY);
            assertLegacyNotes("SELECT /*+ read_mode((direct_io f) (mmap d)) */" + join,
                    "read_mode(direct_io f) ignored: " + PlanHints.BATCH_ONLY,
                    "read_mode(mmap d) ignored: " + PlanHints.BATCH_ONLY);
            assertLegacyNotes("SELECT /*+ read_mode((io) (direct_io f)) */" + join,
                    "read_mode(io) ignored: " + PlanHints.BATCH_ONLY,
                    "read_mode(direct_io f) ignored: " + PlanHints.BATCH_ONLY);

            // Outer read_mode gets BATCH_ONLY while inner read_mode preserves NOT_OUTERMOST
            assertLegacyNotes(
                    "SELECT /*+ read_mode(direct_io) */ * FROM (SELECT /*+ read_mode(io) */ f.id FROM fact f) ORDER BY id",
                    "read_mode(io)" + NOT_OUTERMOST,
                    "read_mode(direct_io) ignored: " + PlanHints.BATCH_ONLY
            );
        });
    }

    @Test
    public void testOrderPlanningHonorsReadModeHint() throws Exception {
        final String expectedOrd = """
                a\tts
                3\t2024-01-02T00:00:01.000000Z
                1\t2024-01-01T00:00:01.000000Z
                2\t2024-01-01T00:00:01.000000Z
                """;
        // Under mmap default, ORDER BY ts DESC, a uses backward scan; read_mode(io) disables it.
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ord (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ord VALUES (1, '2024-01-01T00:00:01'), (2, '2024-01-01T00:00:01'), (3, '2024-01-02T00:00:01')");
            final String plainMmap = explain(QueryEngine.BATCH, "SELECT a, ts FROM ord ORDER BY ts DESC, a");
            final String hintedIo = explain(QueryEngine.BATCH, "SELECT /*+ read_mode(io) */ a, ts FROM ord ORDER BY ts DESC, a");
            Assert.assertTrue(plainMmap, plainMmap.contains("order: ts desc"));
            Assert.assertFalse(hintedIo, hintedIo.contains("order: ts desc"));
            Assert.assertTrue(hintedIo, hintedIo.contains("read: io"));
            TestUtils.assertEquals(expectedOrd, rows(QueryEngine.BATCH, "SELECT a, ts FROM ord ORDER BY ts DESC, a"));
            TestUtils.assertEquals(expectedOrd, rows(QueryEngine.BATCH, "SELECT /*+ read_mode(io) */ a, ts FROM ord ORDER BY ts DESC, a"));
        });

        // Under io default, ORDER BY ts DESC, a avoids backward scan; read_mode(mmap) enables it.
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ord2 (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ord2 VALUES (1, '2024-01-01T00:00:01'), (2, '2024-01-01T00:00:01'), (3, '2024-01-02T00:00:01')");
            final String plainIo = explain(QueryEngine.BATCH, "SELECT a, ts FROM ord2 ORDER BY ts DESC, a");
            final String hintedMmap = explain(QueryEngine.BATCH, "SELECT /*+ read_mode(mmap) */ a, ts FROM ord2 ORDER BY ts DESC, a");
            Assert.assertFalse(plainIo, plainIo.contains("order: ts desc"));
            Assert.assertTrue(hintedMmap, hintedMmap.contains("order: ts desc"));
            Assert.assertFalse(hintedMmap, hintedMmap.contains("read: io"));
            TestUtils.assertEquals(expectedOrd, rows(QueryEngine.BATCH, "SELECT a, ts FROM ord2 ORDER BY ts DESC, a"));
            TestUtils.assertEquals(expectedOrd, rows(QueryEngine.BATCH, "SELECT /*+ read_mode(mmap) */ a, ts FROM ord2 ORDER BY ts DESC, a"));
        });
    }

    @Test
    public void testPerTableTargetedAndQbNameScoping() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        runParallel((engine, compiler, context) -> {
            engine.execute("CREATE TABLE fact AS (SELECT x::INT id, (x % 7)::INT k, (x % 3)::INT g, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE dim (k INT, name VARCHAR)", context);
            engine.execute("INSERT INTO dim VALUES (0, 'a'), (1, 'b'), (2, 'c'), (3, 'd')", context);
            engine.execute("CREATE TABLE tag (g INT, t SYMBOL)", context);
            engine.execute("INSERT INTO tag VALUES (0, 'x'), (1, 'y'), (2, 'z')", context);

            // 1. Single targeted table: fact uses direct_io, dim stays on default mmap
            final String targeted = "SELECT /*+ read_mode(direct_io fact) */ fact.id, dim.name FROM fact JOIN dim ON fact.k = dim.k ORDER BY fact.id, dim.name";
            assertScanModesAndAnalyze(engine, compiler, context, targeted,
                    List.of("dim:MAPPED:READ_MODE:buffered", "fact:EXPLICIT:READ_MODE:direct"),
                    new String[]{"read mode: direct_io (native)", "read mode: mmap (native)"});

            // 2. Grouped mixed modes in one join: fact=direct_io, dim=mmap (even when server default is io!)
            final String grouped = "SELECT /*+ read_mode((direct_io f) (mmap d)) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k ORDER BY f.id, d.name";
            assertScanModesAndAnalyze(engine, compiler, context, grouped,
                    List.of("d:MAPPED:READ_MODE:buffered", "f:EXPLICIT:READ_MODE:direct"),
                    new String[]{"read mode: direct_io (native)", "read mode: mmap (native)"});

            // 3. Flat multi-target list: io on both fact and dim, tag stays on default mmap
            final String multiTarget = "SELECT /*+ read_mode(io f d) */ f.id, d.name, t.t FROM fact f JOIN dim d ON f.k = d.k JOIN tag t ON f.g = t.g ORDER BY f.id, d.name, t.t";
            assertScanModesAndAnalyze(engine, compiler, context, multiTarget,
                    List.of("d:EXPLICIT:READ_MODE:buffered", "f:EXPLICIT:READ_MODE:buffered", "t:MAPPED:READ_MODE:buffered"),
                    new String[]{"read mode: io (native)", "read mode: mmap (native)"});

            // 4. Statement default + per-table overrides: (io) default, (direct_io f), (mmap d) -> tag gets io!
            final String mixedDefault = "SELECT /*+ read_mode((io) (direct_io f) (mmap d)) */ f.id, d.name, t.t FROM fact f JOIN dim d ON f.k = d.k JOIN tag t ON f.g = t.g ORDER BY f.id, d.name, t.t";
            assertScanModesAndAnalyze(engine, compiler, context, mixedDefault,
                    List.of("d:MAPPED:READ_MODE:buffered", "f:EXPLICIT:READ_MODE:direct", "t:EXPLICIT:READ_MODE:buffered"),
                    new String[]{"read mode: direct_io (native)", "read mode: io (native)", "read mode: mmap (native)"});

            // 5. @qb_name targeting: self-join with f@q1 direct_io and outer f mmap
            final String qbTargeted = "SELECT /*+ read_mode((direct_io f@q1) (mmap f)) */ f.id, sub.id sid"
                    + " FROM fact f JOIN (SELECT /*+ qb_name(q1) */ f.id, f.k FROM fact f WHERE f.id <= 20) sub ON f.k = sub.k"
                    + " WHERE f.id <= 20 ORDER BY f.id, sub.id";
            assertScanModesAndAnalyze(engine, compiler, context, qbTargeted,
                    List.of("f:EXPLICIT:READ_MODE:direct", "f:MAPPED:READ_MODE:buffered"),
                    new String[]{"read mode: direct_io (native)", "read mode: mmap (native)"});

            // 6. @qb_name inside CTE
            final String cteTargeted = "WITH c AS (SELECT /*+ qb_name(c1) */ f.id, f.k FROM fact f WHERE f.id <= 30)"
                    + " SELECT /*+ read_mode((direct_io f@c1) (mmap d)) */ c.id, d.name FROM c JOIN dim d ON c.k = d.k ORDER BY c.id, d.name";
            assertScanModesAndAnalyze(engine, compiler, context, cteTargeted,
                    List.of("d:MAPPED:READ_MODE:buffered", "f:EXPLICIT:READ_MODE:direct"),
                    new String[]{"read mode: direct_io (native)", "read mode: mmap (native)"});

            // 7. Quoted aliases and qb_names with spaces, special chars, and doubled quotes
            final String quotedSql = "SELECT /*+ read_mode((direct_io \"f\"\" )\"@\"q\"\" \") (io \"d-1\")) */ \"s\".id, \"d-1\".name"
                    + " FROM (SELECT /*+ qb_name(\"q\"\" \") */ \"f\"\" )\".id, \"f\"\" )\".k FROM fact \"f\"\" )\" WHERE \"f\"\" )\".id <= 10) \"s\""
                    + " JOIN dim \"d-1\" ON \"s\".k = \"d-1\".k ORDER BY 1, 2";
            assertScanModesAndAnalyze(engine, compiler, context, quotedSql,
                    List.of("d-1:EXPLICIT:READ_MODE:buffered", "f\"\" ):EXPLICIT:READ_MODE:direct"),
                    new String[]{"read mode: direct_io (native)", "read mode: io (native)"});

            // 8. Case-insensitive, whitespace, comments, before DISTINCT
            final String styled = "SELECT /*+ READ_MODE ( ( DIRECT_IO /* big */ F ) -- dim\n ( MMAP D ) ) */ DISTINCT f.k, d.name"
                    + " FROM fact f JOIN dim d ON f.k = d.k ORDER BY f.k, d.name";
            assertScanModesAndAnalyze(engine, compiler, context, styled,
                    """
                            k\tname
                            0\ta
                            1\tb
                            2\tc
                            3\td
                            """,
                    List.of("d:MAPPED:READ_MODE:buffered", "f:EXPLICIT:READ_MODE:direct"),
                    new String[]{"read mode: direct_io (native)", "read mode: mmap (native)"});
        });
    }

    @Test
    public void testPhysicalFallbackReasonsEmitClearNotes() throws Exception {
        // Server default mmap: read_mode(direct_io) explicitly requests direct I/O and hits every physical fallback reason cleanly
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT rnd_symbol('k1', 'k2', 'k3') s, x a, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(2_000)
                    ), INDEX(s) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("CREATE TABLE u AS (SELECT x b, (x * 7_000_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE cat AS (SELECT x a, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(4_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("ALTER TABLE cat CONVERT PARTITION TO PARQUET LIST '1970-01-01T00'", context);
            try (TableWriter writer = engine.getWriter(engine.verifyTableName("cat"), "test")) {
                writer.getTxWriter().setPartitionRemote(0, true);
                writer.getTxWriter().setPartitionParquetGenerated(0, false);
                writer.bumpPartitionTableVersion();
            }
            engine.execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
            engine.execute("CREATE TABLE e AS (SELECT x, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(200))", context);
            writeParquet(engine, "e", "rm_e.parquet");

            // 1. INDEX_READ
            assertFallback(engine, compiler, context,
                    "SELECT /*+ read_mode(direct_io) */ a FROM t WHERE s = 'k1' ORDER BY a",
                    List.of("t:MAPPED:INDEX_READ:buffered"),
                    "read_mode(direct_io) ignored: scan reads through an index");

            // 2. JOIN_FRAMES (targeted to slave u -> full ignored note)
            assertFallback(engine, compiler, context,
                    "SELECT /*+ read_mode(direct_io u) */ t.a, u.b FROM t ASOF JOIN u",
                    List.of("t:MAPPED:READ_MODE:buffered", "u:MAPPED:JOIN_FRAMES:buffered"),
                    "read_mode(direct_io u) ignored: a join reads the scan's page frames");

            // 3. JOIN_FRAMES (statement-wide -> t runs direct_io, u falls back with partial note!)
            assertFallback(engine, compiler, context,
                    "SELECT /*+ read_mode(direct_io) */ t.a, u.b FROM t ASOF JOIN u",
                    List.of("t:EXPLICIT:READ_MODE:direct", "u:MAPPED:JOIN_FRAMES:buffered"),
                    "read_mode(direct_io): u fell back to mmap (a join reads the scan's page frames)");

            // 3b. Multi-scan total fallback with non-uniform reasons (INDEX_READ on t + JOIN_FRAMES on u)
            assertFallback(engine, compiler, context,
                    "SELECT /*+ read_mode(direct_io) */ t.a, u.b FROM t ASOF JOIN u WHERE t.s = 'k1' ORDER BY t.a",
                    List.of("t:MAPPED:INDEX_READ:buffered", "u:MAPPED:JOIN_FRAMES:buffered"),
                    "read_mode(direct_io) ignored on t: scan reads through an index",
                    "read_mode(direct_io) ignored on u: a join reads the scan's page frames");

            // 4. SCAN_FRAMES
            assertFallback(engine, compiler, context,
                    "SELECT /*+ read_mode(direct_io) */ a, ts FROM (SELECT a, ts FROM t ORDER BY ts DESC LIMIT 500) ORDER BY a % 7, a",
                    List.of("t:MAPPED:SCAN_FRAMES:buffered"),
                    "read_mode(direct_io) ignored: an operator over the scan reads its page frames");

            // 5. PAGE_FRAME_CONSUMER (touch)
            assertFallback(engine, compiler, context,
                    "SELECT /*+ read_mode(direct_io) */ touch(SELECT a, ts FROM t)",
                    List.of("t:MAPPED:PAGE_FRAME_CONSUMER:buffered"),
                    "read_mode(direct_io) ignored: consumer reads the scan's page frames");

            // 6. read_parquet supports explicit io and direct_io with zero fallback notes
            assertFallback(engine, compiler, context,
                    "SELECT /*+ read_mode(direct_io) */ x FROM read_parquet('rm_e.parquet') ORDER BY x",
                    List.of("read_parquet:EXPLICIT:READ_MODE:direct"));
            assertFallback(engine, compiler, context,
                    "SELECT /*+ read_mode(io) */ x FROM read_parquet('rm_e.parquet') ORDER BY x",
                    List.of("read_parquet:EXPLICIT:READ_MODE:buffered"));
            // read_mode(mmap) on read_parquet succeeds with zero notes
            assertFallback(engine, compiler, context,
                    "SELECT /*+ read_mode(mmap) */ x FROM read_parquet('rm_e.parquet') ORDER BY x",
                    List.of("read_parquet:MAPPED:READ_MODE:buffered"));
            // touch(read_parquet) requires page frames and falls back cleanly
            assertFallback(engine, compiler, context,
                    "SELECT /*+ read_mode(direct_io) */ touch(SELECT x FROM read_parquet('rm_e.parquet'))",
                    List.of("read_parquet:MAPPED:PAGE_FRAME_CONSUMER:buffered"),
                    "read_mode(direct_io) ignored: consumer reads the scan's page frames");

            // 7. CATALOG_PARTITIONS
            assertFallback(engine, compiler, context,
                    "SELECT /*+ read_mode(direct_io) */ a FROM cat ORDER BY a",
                    List.of("cat:MAPPED:CATALOG_PARTITIONS:buffered"),
                    "read_mode(direct_io) ignored: table has catalog partitions that require mapped frames");

            // 8. WAITING_INTERVALS
            assertFallback(engine, compiler, context,
                    "SELECT /*+ read_mode(direct_io) */ a FROM t WHERE ts > CASE WHEN wait_wal_table('waiting') THEN 10::TIMESTAMP END ORDER BY a",
                    List.of("t:MAPPED:WAITING_INTERVALS:buffered"),
                    "read_mode(direct_io) ignored: scan intervals may wait for WAL progress");

            // 9. FORMAT_CHANGE_TOLERATED
            context.setPartitionFormatChangeTolerated(true);
            try {
                assertFallback(engine, compiler, context,
                        "SELECT /*+ read_mode(direct_io) */ a FROM t ORDER BY a",
                        List.of("t:MAPPED:FORMAT_CHANGE_TOLERATED:buffered"),
                        "read_mode(direct_io) ignored: plan tolerates partition format changes");
            } finally {
                context.setPartitionFormatChangeTolerated(false);
            }

            // 10. LIVE_VIEW
            engine.execute("CREATE TABLE lv_base (ts TIMESTAMP, x LONG, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
            engine.execute("CREATE LIVE VIEW lv_rm FLUSH EVERY 100ms START FROM NOW AS "
                    + "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000 PRECEDING AND CURRENT ROW) AS rn FROM lv_base", context);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                engine.execute("INSERT INTO lv_base VALUES ('2026-01-01T00:00:01.000000Z', 1, 'a'), ('2026-01-01T00:00:02.000000Z', 2, 'a')", context);
                drainWalQueue(engine);
                for (int i = 0; i < 64 && job.run(); i++) {
                    // drain live view refresh
                }
                drainWalQueue(engine);
            }
            assertFallback(engine, compiler, context,
                    "SELECT /*+ read_mode(direct_io) */ ts, x, rn FROM lv_rm ORDER BY ts",
                    "ts\tx\trn\n",
                    List.of("lv_rm:MAPPED:LIVE_VIEW:buffered"),
                    "read_mode(direct_io) ignored: scan reads a live view");

            // 11. ROW_IDS (rowIdTable compile mode)
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final List<String> rowIdBuilds = Collections.synchronizedList(new ArrayList<>());
            engine.getBatchTestHooks().setCompileObserver(new ScanRecorder(rowIdBuilds));
            try (SqlCompilerImpl rowIdCompiler = new SqlCompilerImpl(engine)) {
                final CompiledQuery cq = rowIdCompiler.compile("SELECT /*+ read_mode(direct_io) */ a FROM t", context, engine.verifyTableName("t"));
                try (RecordCursorFactory ignored = cq.getRecordCursorFactory()) {
                    Assert.assertEquals(List.of("t:MAPPED:ROW_IDS:buffered"), rowIdBuilds);
                    final ObjList<String> notes = new ObjList<>();
                    rowIdCompiler.getPlanHintsForTesting().addNotes(notes);
                    Assert.assertEquals(1, notes.size());
                    Assert.assertEquals("read_mode(direct_io) ignored: scan requires row ids", notes.getQuick(0));
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testPivotSubqueryReadModeOutcomesPreserved() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE piv_data (ts TIMESTAMP, k SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO piv_data VALUES"
                    + " ('2026-01-01T00:00:00.000000Z', 'a', 10),"
                    + " ('2026-01-01T00:00:00.000000Z', 'b', 20),"
                    + " ('2026-01-01T01:00:00.000000Z', 'a', 30),"
                    + " ('2026-01-01T01:00:00.000000Z', 'b', 40)");
            execute("CREATE TABLE piv_keys (k SYMBOL)");
            execute("INSERT INTO piv_keys VALUES ('a'), ('b')");

            final String pivotSql = "SELECT /*+ read_mode(direct_io piv_keys) */ * FROM piv_data "
                    + "PIVOT (sum(v) FOR k IN (SELECT k FROM piv_keys) GROUP BY ts) ORDER BY ts";
            final String expectedRows = """
                    ts\ta\tb
                    2026-01-01T00:00:00.000000Z\t10\t20
                    2026-01-01T01:00:00.000000Z\t30\t40
                    """;
            TestUtils.assertEquals(expectedRows, rows(QueryEngine.BATCH, withoutHints(pivotSql)));
            assertHintNotesAndBuilds(
                    pivotSql,
                    expectedRows,
                    List.of("piv_data:MAPPED:READ_MODE:buffered", "piv_keys:EXPLICIT:READ_MODE:direct")
            );
        });
    }

    @Test
    public void testStatementLevelOverridesAllThreeServerDefaultsOnNativeAndParquet() throws Exception {
        final String[] serverDefaults = {
                "mmap",
                "io",
                "direct_io"
        };
        for (int defIdx = 0; defIdx < serverDefaults.length; defIdx++) {
            final String def = serverDefaults[defIdx];
            final String natTbl = "nat_" + defIdx;
            final String pqTbl = "pq_" + defIdx;
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, def);
            runParallel((engine, compiler, context) -> {
                engine.execute("CREATE TABLE " + natTbl + " AS ("
                        + " SELECT x, ('s_' || x)::VARCHAR s, timestamp_sequence('2024-01-01', 3_600_000_000L) ts"
                        + " FROM long_sequence(2_000)"
                        + ") TIMESTAMP(ts) PARTITION BY DAY", context);
                // Add a column after data exists to verify column-top handling across all read modes
                engine.execute("ALTER TABLE " + natTbl + " ADD COLUMN extra INT", context);
                engine.execute("INSERT INTO " + natTbl + " VALUES (2001, 'after', '2024-05-01T00:00:00.000000Z', 42)", context);

                engine.execute("CREATE TABLE " + pqTbl + " AS ("
                        + " SELECT x, ('p_' || (x % 10))::VARCHAR s, timestamp_sequence('2024-01-01', 10_000_000L) ts"
                        + " FROM long_sequence(2_000)"
                        + ") TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("INSERT INTO " + pqTbl + " VALUES (0, 'sentinel', '2024-01-05T00:00:00.000000Z')", context);
                engine.execute("ALTER TABLE " + pqTbl + " CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-05'", context);

                for (String hintMode : new String[]{"mmap", "io", "direct_io"}) {
                    final String expectedBuild = switch (hintMode) {
                        case "mmap" -> "MAPPED:READ_MODE:buffered";
                        case "io" -> "EXPLICIT:READ_MODE:buffered";
                        default -> "EXPLICIT:READ_MODE:direct";
                    };
                    // Native table
                    final String natSql = "SELECT /*+ read_mode(" + hintMode + ") */ sum(x), count(extra) FROM " + natTbl;
                    assertScanModesAndAnalyze(engine, compiler, context, natSql,
                            "sum\tcount\n2003001\t1\n",
                            List.of(natTbl + ":" + expectedBuild),
                            new String[]{"read mode: " + hintMode + " (native)"});
                    assertStaticExplainReadDetail(compiler, context, natSql, hintMode);
                    assertJsonReadMode(compiler, context, natSql, hintMode);

                    // Pure Parquet partition
                    final String pqSql = "SELECT /*+ read_mode(" + hintMode + ") */ sum(x), count(s) FROM " + pqTbl + " WHERE ts IN '2024-01-01'";
                    assertScanModesAndAnalyze(engine, compiler, context, pqSql,
                            "sum\tcount\n2001000\t2000\n",
                            List.of(pqTbl + ":" + expectedBuild),
                            new String[]{"read mode: " + hintMode + " (parquet)"});
                    assertStaticExplainReadDetail(compiler, context, pqSql, hintMode);
                    assertJsonReadMode(compiler, context, pqSql, hintMode);

                    // Mixed native + Parquet
                    final String mixedSql = "SELECT /*+ read_mode(" + hintMode + ") */ sum(x) FROM " + pqTbl;
                    assertScanModesAndAnalyze(engine, compiler, context, mixedSql,
                            "sum\n2001000\n",
                            List.of(pqTbl + ":" + expectedBuild),
                            new String[]{"read mode: " + hintMode + " (native, parquet)"});
                }
            });
        }
    }

    private static void assertFallback(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            List<String> expectedBuilds,
            String... expectedNotes
    ) throws Exception {
        assertFallback(engine, compiler, context, sql, null, expectedBuilds, expectedNotes);
    }

    private static void assertFallback(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            @Nullable String explicitExpected,
            List<String> expectedBuilds,
            String... expectedNotes
    ) throws Exception {
        final StringSink expectedRows = new StringSink();
        withQueryEngine(QueryEngine.BATCH, context, () -> TestUtils.printSql(compiler, context, withoutHints(sql), expectedRows));
        if (explicitExpected != null) {
            TestUtils.assertEquals(sql, explicitExpected, expectedRows);
        }

        final List<String> built = Collections.synchronizedList(new ArrayList<>());
        engine.getBatchTestHooks().setCompileObserver(new ScanRecorder(built));
        try {
            withQueryEngine(QueryEngine.BATCH, context, () -> {
                final StringSink planSink = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + sql, planSink);
                final String plan = planSink.toString();
                final StringBuilder expectedNoteBlock = new StringBuilder();
                for (String note : expectedNotes) {
                    expectedNoteBlock.append("  - ").append(note).append('\n');
                }
                final StringBuilder actualNoteBlock = new StringBuilder();
                plan.lines().filter(line -> line.contains("read_mode(")).forEach(line -> actualNoteBlock.append(line).append('\n'));
                Assert.assertEquals(sql + '\n' + plan, expectedNoteBlock.toString(), actualNoteBlock.toString());

                built.clear();
                final StringSink actualRows = new StringSink();
                TestUtils.printSql(compiler, context, sql, actualRows);
                TestUtils.assertEquals(sql, expectedRows, actualRows);
                Assert.assertEquals(sql, sorted(expectedBuilds), sorted(built));
            });
        } finally {
            engine.getBatchTestHooks().setCompileObserver(null);
        }
    }

    private static void assertJsonReadMode(SqlCompiler compiler, SqlExecutionContext context, String sql, String expectedMode) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink json = new StringSink();
            TestUtils.printSql(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) " + sql, json);
            final String text = json.toString();
            Assert.assertTrue(sql + '\n' + text, text.contains("\"readMode\": \"" + expectedMode + "\""));
            Assert.assertFalse(sql + '\n' + text, text.contains(" ignored: "));
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertScanModesAndAnalyze(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            List<String> expectedBuilds,
            String[] expectedAnalyzeFragments
    ) throws Exception {
        assertScanModesAndAnalyze(engine, compiler, context, sql, null, expectedBuilds, expectedAnalyzeFragments);
    }

    private static void assertScanModesAndAnalyze(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            @Nullable String explicitExpected,
            List<String> expectedBuilds,
            String[] expectedAnalyzeFragments
    ) throws Exception {
        final StringSink expectedRows = new StringSink();
        withQueryEngine(QueryEngine.BATCH, context, () -> TestUtils.printSql(compiler, context, withoutHints(sql), expectedRows));
        if (explicitExpected != null) {
            TestUtils.assertEquals(sql, explicitExpected, expectedRows);
        }

        final List<String> built = Collections.synchronizedList(new ArrayList<>());
        engine.getBatchTestHooks().setCompileObserver(new ScanRecorder(built));
        try {
            withQueryEngine(QueryEngine.BATCH, context, () -> {
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    Assert.assertEquals(sql + ": first execution", sorted(expectedBuilds), sorted(built));
                    built.clear();
                    try (
                            RecordCursor first = factory.getCursor(context);
                            RecordCursor concurrent = factory.getCursor(context)
                    ) {
                        Assert.assertEquals(sql + ": concurrent execution", sorted(expectedBuilds), sorted(built));
                        TestUtils.assertCursor(expectedRows, first, factory.getMetadata(), true, new StringSink());
                        TestUtils.assertCursor(expectedRows, concurrent, factory.getMetadata(), true, new StringSink());
                    }
                }
                final StringSink analyzed = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN ANALYZE " + sql, analyzed);
                final String analyzedText = analyzed.toString();
                for (String fragment : expectedAnalyzeFragments) {
                    Assert.assertTrue(sql + '\n' + analyzedText, analyzedText.contains(fragment));
                }
                Assert.assertFalse(sql + '\n' + analyzedText, analyzedText.contains(" ignored: "));
                Assert.assertFalse(sql + '\n' + analyzedText, analyzedText.contains("read: io\n"));
                Assert.assertFalse(sql + '\n' + analyzedText, analyzedText.contains("read: direct_io\n"));
            });
        } finally {
            engine.getBatchTestHooks().setCompileObserver(null);
        }
    }

    private static void assertStaticExplainReadDetail(SqlCompiler compiler, SqlExecutionContext context, String sql, String hintMode) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink plan = new StringSink();
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
            final String text = plan.toString();
            Assert.assertFalse(sql + '\n' + text, text.contains(" ignored: "));
            if ("mmap".equals(hintMode)) {
                Assert.assertFalse(sql + '\n' + text, text.contains("read: "));
            } else {
                Assert.assertTrue(sql + '\n' + text, text.contains("read: " + hintMode));
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void runParallel(CustomisableRunnable runnable) throws Exception {
        assertMemoryLeak(() -> executeWithPool(new TestWorkerPool("read-mode-hint", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), runnable));
    }

    private static List<String> sorted(List<String> items) {
        final List<String> copy;
        synchronized (items) {
            copy = new ArrayList<>(items);
        }
        Collections.sort(copy);
        return copy;
    }

    private static List<String> sorted(String... items) {
        final List<String> copy = new ArrayList<>(List.of(items));
        Collections.sort(copy);
        return copy;
    }

    private static void writeParquet(CairoEngine engine, String table, String file) throws Exception {
        if (inputRoot == null) {
            inputRoot = temp.newFolder().getAbsolutePath();
        }
        try (Path path = new Path(); PartitionDescriptor descriptor = new PartitionDescriptor(); TableReader reader = engine.getReader(table)) {
            PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
            PartitionEncoder.encodeWithOptions(descriptor, path.of(inputRoot).concat(file), ParquetCompression.COMPRESSION_UNCOMPRESSED,
                    true, false, 0, 0, ParquetVersion.PARQUET_VERSION_V1, 0.0);
        }
    }

    private static String expectedFactDimJoinRows() {
        final StringSink expected = new StringSink();
        expected.put("id\tname\n");
        for (int x = 1; x <= 300; x++) {
            if (x % 11 == 0) {
                expected.put(x).put("\tc\n");
            } else {
                switch (x % 7) {
                    case 0 -> expected.put(x).put("\ta\n");
                    case 1 -> expected.put(x).put("\ta\n").put(x).put("\tb\n").put(x).put("\tb\n");
                    case 2 -> expected.put(x).put("\tb\n");
                    case 3 -> expected.put(x).put("\t\n");
                    default -> {
                    }
                }
            }
        }
        return expected.toString();
    }

    private void assertHintNotesAndBuilds(String sql, String expectedRows, List<String> expectedBuilds, String... expectedNotes) throws Exception {
        assertNotes(sql, expectedNotes);
        final List<String> built = Collections.synchronizedList(new ArrayList<>());
        engine.getBatchTestHooks().setCompileObserver(new ScanRecorder(built));
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
             RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            Assert.assertEquals(sql, sorted(expectedBuilds), sorted(built));
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                TestUtils.assertCursor(expectedRows, cursor, factory.getMetadata(), true, new StringSink());
            }
        } finally {
            engine.getBatchTestHooks().setCompileObserver(null);
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private void assertLegacyNotes(String sql, String... expectedNotes) throws Exception {
        withQueryEngine(QueryEngine.LEGACY, () -> {
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final CompiledQuery cq = compiler.compile(sql, sqlExecutionContext);
                try (RecordCursorFactory ignored = cq.getRecordCursorFactory()) {
                    final ObjList<String> actual = new ObjList<>();
                    compiler.getPlanHintsForTesting().addNotes(actual);
                    Assert.assertEquals(sql + " -> " + actual, expectedNotes.length, actual.size());
                    for (int i = 0; i < expectedNotes.length; i++) {
                        Assert.assertEquals(sql, expectedNotes[i], actual.getQuick(i));
                    }
                }
                final StringSink unhinted = new StringSink();
                final StringSink hinted = new StringSink();
                TestUtils.printSql(compiler, sqlExecutionContext, withoutHints(sql), unhinted);
                TestUtils.printSql(compiler, sqlExecutionContext, sql, hinted);
                TestUtils.assertEquals(sql, unhinted, hinted);
            }
        });
    }

    private void assertNotes(String sql, String... notes) throws Exception {
        final String plan = explain(QueryEngine.BATCH, sql);
        final StringBuilder expected = new StringBuilder();
        for (String note : notes) {
            if (!note.isEmpty()) {
                expected.append("  - ").append(note).append('\n');
            }
        }
        final StringBuilder actual = new StringBuilder();
        plan.lines().filter(line -> line.contains(" ignored: ")).forEach(line -> actual.append(line).append('\n'));
        Assert.assertEquals(sql + '\n' + plan, expected.toString(), actual.toString());
    }

    private void assertSyntaxError(String hints, String... notes) throws Exception {
        final int position = "EXPLAIN SELECT /*+ ".length() + hints.indexOf('^');
        for (int i = 0; i < notes.length; i++) {
            notes[i] += " [position=" + position + ']';
        }
        final String sql = "SELECT /*+ " + hints.replace("^", "") + "*/ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k ORDER BY f.id, d.name";
        assertNotes(sql, notes);
        final String expected = expectedFactDimJoinRows();
        TestUtils.assertEquals(sql, expected, rows(QueryEngine.BATCH, sql));
        assertRowsOnly(sql, expected);
    }

    private record ScanRecorder(List<String> built) implements BatchTestHooks.CompileObserver {
        @Override
        public void onGenerate() {
        }

        @Override
        public void onScanBuild(ReadPathPolicy.Path path, ReadPathPolicy.Reason reason, boolean isDirectIo, @Nullable CharSequence scanName) {
            built.add((scanName != null ? scanName.toString() : "") + ':' + path.name() + ':' + reason.name() + ':' + (isDirectIo ? "direct" : "buffered"));
        }
    }
}
