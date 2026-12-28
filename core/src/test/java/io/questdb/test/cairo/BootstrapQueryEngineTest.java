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

package io.questdb.test.cairo;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.read.ColumnReadMode;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.cairo.TestExecutionMode.EngineMode;
import io.questdb.test.cairo.TestExecutionMode.ReadMode;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;
import org.postgresql.PGStatement;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The bootstrap configuration path from {@link TestQueryEngineSwitchTest}'s javadoc:
 * {@link AbstractBootstrapTest#createDummyConfiguration(String...)} writes {@code cairo.sql.query.engine}
 * into {@code server.conf} so end-to-end server, HTTP, PGWire and QWP suites obey
 * {@code -Dquestdb.test.query.engine}, while explicit {@code extra} overrides still win.
 */
public class BootstrapQueryEngineTest extends AbstractBootstrapTest {

    @Test
    public void testBootstrapServerConfNamesTheSuiteQueryEngine() throws Exception {
        createDummyConfiguration();

        final String propertyPath = PropertyKey.CAIRO_SQL_QUERY_ENGINE.getPropertyPath();
        final String value = readProperty(propertyPath);

        Assert.assertNotNull(
                "the generated server.conf must name " + propertyPath + ", otherwise every "
                        + "AbstractBootstrapTest suite silently runs the SHIPPED default",
                value
        );
        Assert.assertEquals(
                "the generated server.conf must carry the suite query engine",
                Overrides.getTestQueryEngine().getName(),
                value
        );
        Assert.assertEquals(
                "the value must resolve to the active suite query engine, was: " + value,
                Overrides.getTestQueryEngine(),
                QueryEngine.of(value)
        );
    }

    @Test
    public void testExplicitExtraOverridesTheSuiteQueryEngine() throws Exception {
        final String propertyPath = PropertyKey.CAIRO_SQL_QUERY_ENGINE.getPropertyPath();
        final QueryEngine other = Overrides.isBatchTestEngine() ? QueryEngine.LEGACY : QueryEngine.BATCH;
        createDummyConfiguration(propertyPath + "=" + other.getName());

        Assert.assertEquals(
                "an explicit extra must win over the suite default",
                other.getName(),
                readProperty(propertyPath)
        );
    }

    @Test
    public void testBootstrapBatchReadModeAndDirectIoProperties() throws Exception {
        final String modeKey = PropertyKey.CAIRO_SQL_BATCH_READ_MODE.getPropertyPath();
        final String directKey = PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED.getPropertyPath();

        try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.BATCH, ReadMode.DIRECT_IO, 42L, "BootstrapDirect#test")) {
            createDummyConfiguration();
            Assert.assertEquals("io", readProperty(modeKey));
            Assert.assertEquals("true", readProperty(directKey));
        }

        try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.RANDOM, ReadMode.RANDOM, 42L, "BootstrapRandom#test")) {
            createDummyConfiguration();
            Assert.assertEquals("mmap", readProperty(modeKey));
            Assert.assertNull(readProperty(directKey));
            Assert.assertFalse(TestExecutionMode.isReadModePinned());

            // Explicit extra pins only the server built from that server.conf, without mutating global TestExecutionMode.
            createDummyConfiguration(modeKey + "=io");
            Assert.assertEquals("io", readProperty(modeKey));
            Assert.assertFalse(TestExecutionMode.isReadModePinned());
        }
    }

    @Test
    public void testPgWirePerQueryRandomEngineAndReadModeWithPinPrecedence() throws Exception {
        assertMemoryLeak(() -> {
            try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.RANDOM, ReadMode.RANDOM, 42L, "PgRandom#test")) {
                createDummyConfiguration();
                try (TestServerMain serverMain = new TestServerMain(getServerMainArgs())) {
                    serverMain.start();
                    serverMain.execute("CREATE TABLE t AS (SELECT x v FROM long_sequence(5))");
                    final int pgPort = serverMain.getPgWireServerPort();

                    // 1. Single unpinned PGWire connection randomizes BOTH LEGACY/BATCH and MMAP/IO/DIRECT_IO per query.
                    int legacyCount = 0;
                    int batchCount = 0;
                    final EnumSet<ScanReadMode> batchReadModes = EnumSet.noneOf(ScanReadMode.class);
                    try (Connection conn = getConnection("admin", "quest", pgPort);
                         Statement stmt = conn.createStatement()) {
                        for (int i = 0; i < 40; i++) {
                            final String plan = explainOverPg(stmt, "EXPLAIN SELECT v FROM t");
                            if (plan.contains("Table Scan")) {
                                batchCount++;
                                if (plan.contains("read: direct_io")) {
                                    batchReadModes.add(ScanReadMode.DIRECT_IO);
                                } else if (plan.contains("read: io")) {
                                    batchReadModes.add(ScanReadMode.IO);
                                } else {
                                    batchReadModes.add(ScanReadMode.MMAP);
                                }
                            } else {
                                TestUtils.assertContains(plan, "PageFrame");
                                legacyCount++;
                            }
                        }
                    }
                    Assert.assertTrue("expected LEGACY queries on single PGWire connection, got " + legacyCount, legacyCount > 0);
                    Assert.assertTrue("expected BATCH queries on single PGWire connection, got " + batchCount, batchCount > 0);
                    Assert.assertEquals("expected MMAP, IO, and DIRECT_IO on single PGWire connection, got " + batchReadModes, 3, batchReadModes.size());

                    // 2. PGWire startup option (-c query_engine=legacy) pins the session and overrides randomization.
                    try (Connection pinnedConn = DriverManager.getConnection(
                            getPgConnectionUri(pgPort) + "?options=-cquery_engine%3Dlegacy", "admin", "quest");
                         Statement stmt = pinnedConn.createStatement()) {
                        for (int i = 0; i < 12; i++) {
                            final String plan = explainOverPg(stmt, "EXPLAIN SELECT v FROM t");
                            TestUtils.assertContains(plan, "PageFrame");
                        }
                    }

                    // 3. SQL /*+ query_engine(batch) */ hint overrides randomization on an unpinned PGWire connection.
                    try (Connection conn = getConnection("admin", "quest", pgPort);
                         Statement stmt = conn.createStatement()) {
                        for (int i = 0; i < 12; i++) {
                            final String plan = explainOverPg(stmt, "EXPLAIN SELECT /*+ query_engine(batch) */ v FROM t");
                            TestUtils.assertContains(plan, "Table Scan");
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testPgWireInterleavedPreparedStatementRecompilePreservesEngineAndSelectCache() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicInteger batchRows = new AtomicInteger();
            final AtomicInteger legacyRows = new AtomicInteger();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record row, int count) {
                    (row instanceof BatchRecord ? batchRows : legacyRows).incrementAndGet();
                    return true;
                }
            });
            try {
                // Verify both directions: S1 parsed on LEGACY (interleaved with BATCH Q2) and S1 parsed on BATCH
                // (interleaved with LEGACY Q2). After DDL invalidates S1, re-executing S1 must recompile under S1's
                // original engine and populate selectCache under that same engine without poisoning pinned sessions.
                final EnumSet<QueryEngine> coveredFirstEngines = EnumSet.noneOf(QueryEngine.class);
                for (long seed = 1L; seed <= 30L && coveredFirstEngines.size() < 2; seed++) {
                    final String testId = "PgInterleaved#seed" + seed;
                    try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.RANDOM, ReadMode.MMAP, seed, testId)) {
                        createDummyConfiguration(
                                "pg.select.cache.enabled=true",
                                "debug.enable.test.factories=true"
                        );
                        try (TestServerMain serverMain = new TestServerMain(getServerMainArgs())) {
                            serverMain.start();
                            final String tableName = "t_seed_" + seed;
                            serverMain.execute("CREATE TABLE " + tableName + " AS (SELECT x v FROM long_sequence(3))");
                            final int pgPort = serverMain.getPgWireServerPort();
                            final String sql = "SELECT v + ? FROM " + tableName + " WHERE test_latched_counter()";

                            final QueryEngine firstEngine;
                            try (Connection conn = getConnection("admin", "quest", pgPort);
                                 PreparedStatement s1 = conn.prepareStatement(sql);
                                 Statement q2 = conn.createStatement()) {
                                s1.unwrap(PGStatement.class).setPrepareThreshold(1);

                                // Parse + execute S1 and observe which engine it compiled on.
                                batchRows.set(0);
                                legacyRows.set(0);
                                s1.setLong(1, 10L);
                                assertLongResults(s1, 11L, 12L, 13L);
                                firstEngine = batchRows.get() > 0 ? QueryEngine.BATCH : QueryEngine.LEGACY;
                                assertEngineRowCounts(firstEngine, 3, batchRows.get(), legacyRows.get());
                                if (coveredFirstEngines.contains(firstEngine)) {
                                    continue;
                                }

                                // Run Q2 on the same connection until conn's context engine flips to the opposite engine.
                                final QueryEngine oppositeEngine = firstEngine == QueryEngine.LEGACY ? QueryEngine.BATCH : QueryEngine.LEGACY;
                                final String expectedPlanMarker = oppositeEngine == QueryEngine.BATCH ? "Table Scan" : "PageFrame";
                                boolean isFlippedToOpposite = false;
                                for (int i = 0; i < 30; i++) {
                                    final String plan = explainOverPg(q2, "EXPLAIN SELECT v FROM " + tableName);
                                    if (plan.contains(expectedPlanMarker)) {
                                        isFlippedToOpposite = true;
                                        break;
                                    }
                                }
                                Assert.assertTrue("expected Q2 to flip connection context to " + oppositeEngine, isFlippedToOpposite);

                                // DDL invalidates S1's cached table metadata so re-executing S1 triggers
                                // TableReferenceOutOfDateException -> compileNewSQL(...) while conn's context
                                // holds oppositeEngine.
                                serverMain.execute("ALTER TABLE " + tableName + " ADD COLUMN extra INT");

                                batchRows.set(0);
                                legacyRows.set(0);
                                s1.setLong(1, 20L);
                                assertLongResults(s1, 21L, 22L, 23L);
                                assertEngineRowCounts(firstEngine, 3, batchRows.get(), legacyRows.get());
                            }

                            // A second connection pinned to firstEngine hits selectCache for sql and must receive
                            // a factory compiled for firstEngine (never poisoned by oppositeEngine).
                            try (Connection pinned = DriverManager.getConnection(
                                    getPgConnectionUri(pgPort) + "?options=-cquery_engine%3D" + firstEngine.getName(),
                                    "admin",
                                    "quest"
                            );
                                 PreparedStatement cachedStmt = pinned.prepareStatement(sql)) {
                                cachedStmt.unwrap(PGStatement.class).setPrepareThreshold(1);
                                batchRows.set(0);
                                legacyRows.set(0);
                                cachedStmt.setLong(1, 30L);
                                assertLongResults(cachedStmt, 31L, 32L, 33L);
                                assertEngineRowCounts(firstEngine, 3, batchRows.get(), legacyRows.get());
                            }
                            coveredFirstEngines.add(firstEngine);
                        }
                    }
                }
                Assert.assertEquals("must verify both LEGACY and BATCH interleaved recompiles", 2, coveredFirstEngines.size());
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testTestServerMainRandomizesAndHonorsPinnedReadMode() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Unpinned random read mode wraps TestServerMain's CairoConfiguration so resolveBatchReadMode draws all 3 modes
            //    and direct getBatchReadMode()/isBatchReadDirectIoEnabled() agree with resolveBatchReadMode() once observed.
            try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.BATCH, ReadMode.RANDOM, 42L, "BootstrapRandServer#test")) {
                createDummyConfiguration();
                try (TestServerMain serverMain = new TestServerMain(getServerMainArgs())) {
                    final CairoConfiguration cfg = serverMain.getEngine().getConfiguration();
                    final EnumSet<ScanReadMode> seen = EnumSet.noneOf(ScanReadMode.class);
                    for (int i = 0; i < 30; i++) {
                        seen.add(cfg.resolveBatchReadMode());
                    }
                    Assert.assertEquals("expected MMAP, IO, and DIRECT_IO draws on TestServerMain", 3, seen.size());

                    final ScanReadMode lastDrawn = cfg.resolveBatchReadMode();
                    final ColumnReadMode observedCol = cfg.getBatchReadMode();
                    final boolean isObservedDirect = cfg.isBatchReadDirectIoEnabled();
                    final ScanReadMode observedScan = observedCol == ColumnReadMode.MMAP
                            ? ScanReadMode.MMAP
                            : (isObservedDirect ? ScanReadMode.DIRECT_IO : ScanReadMode.IO);
                    Assert.assertEquals(lastDrawn, observedScan);
                    for (int i = 0; i < 10; i++) {
                        Assert.assertEquals(lastDrawn, cfg.resolveBatchReadMode());
                    }
                }
            }

            // 2. Explicit extra overrides with '=', whitespace around '=', and ':' delimiters pin ONLY that server
            //    (including pinning to 'mmap'), and do NOT leak into a subsequent unpinned server in the same test.
            try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.BATCH, ReadMode.RANDOM, 42L, "BootstrapPinnedServer#test")) {
                createDummyConfiguration(PropertyKey.CAIRO_SQL_BATCH_READ_MODE.getPropertyPath() + " = mmap");
                try (TestServerMain serverMain = new TestServerMain(getServerMainArgs())) {
                    for (int i = 0; i < 16; i++) {
                        Assert.assertEquals(
                                ScanReadMode.MMAP,
                                serverMain.getEngine().getConfiguration().resolveBatchReadMode()
                        );
                    }
                }

                createDummyConfiguration(PropertyKey.CAIRO_SQL_BATCH_READ_MODE.getPropertyPath() + ": io");
                try (TestServerMain serverMain = new TestServerMain(getServerMainArgs())) {
                    final CairoConfiguration pinnedCfg = serverMain.getEngine().getConfiguration();
                    for (int i = 0; i < 16; i++) {
                        Assert.assertEquals(ScanReadMode.IO, pinnedCfg.resolveBatchReadMode());
                    }
                    // Non-randomized resolveBatchReadMode() and resolveSqlQueryEngine() still record active context.
                    Assert.assertEquals(QueryEngine.BATCH, pinnedCfg.resolveSqlQueryEngine(QueryEngine.BATCH));
                    Assert.assertEquals(ScanReadMode.IO, pinnedCfg.resolveBatchReadMode());
                    TestUtils.assertContains(TestExecutionMode.formatContext(), "engine=batch, readMode=io");
                }

                // A hand-written custom server.conf pinning mmap without createDummyConfiguration markers is respected.
                final Path confFile = Paths.get(root, "conf", "server.conf");
                Files.writeString(
                        confFile,
                        PropertyKey.CAIRO_SQL_BATCH_READ_MODE.getPropertyPath() + "=mmap\n"
                                + PropertyKey.HTTP_ENABLED.getPropertyPath() + "=false\n"
                                + PropertyKey.HTTP_MIN_ENABLED.getPropertyPath() + "=false\n"
                                + PropertyKey.PG_ENABLED.getPropertyPath() + "=false\n"
                                + PropertyKey.LINE_TCP_ENABLED.getPropertyPath() + "=false\n",
                        StandardCharsets.UTF_8
                );
                try (TestServerMain serverMain = new TestServerMain(getServerMainArgs())) {
                    for (int i = 0; i < 16; i++) {
                        Assert.assertEquals(
                                ScanReadMode.MMAP,
                                serverMain.getEngine().getConfiguration().resolveBatchReadMode()
                        );
                    }
                }

                // Subsequent unpinned server in the same test still randomizes freely (zero cross-server pin leak).
                createDummyConfiguration();
                try (TestServerMain serverMain = new TestServerMain(getServerMainArgs())) {
                    final EnumSet<ScanReadMode> seen = EnumSet.noneOf(ScanReadMode.class);
                    for (int i = 0; i < 30; i++) {
                        seen.add(serverMain.getEngine().getConfiguration().resolveBatchReadMode());
                    }
                    Assert.assertEquals("pin from earlier server must not leak to unpinned server", 3, seen.size());
                }
            }
        });
    }

    private static void assertEngineRowCounts(QueryEngine expectedEngine, int expectedRows, int batchRows, int legacyRows) {
        if (expectedEngine == QueryEngine.BATCH) {
            Assert.assertEquals("expected BATCH execution rows", expectedRows, batchRows);
            Assert.assertEquals("unexpected LEGACY execution rows", 0, legacyRows);
        } else {
            Assert.assertEquals("expected LEGACY execution rows", expectedRows, legacyRows);
            Assert.assertEquals("unexpected BATCH execution rows", 0, batchRows);
        }
    }

    private static void assertLongResults(PreparedStatement stmt, long... expected) throws Exception {
        try (ResultSet rs = stmt.executeQuery()) {
            for (long value : expected) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals(value, rs.getLong(1));
            }
            Assert.assertFalse(rs.next());
        }
    }

    private static String explainOverPg(Statement stmt, String sql) throws Exception {
        final StringBuilder sb = new StringBuilder();
        try (ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                sb.append(rs.getString(1)).append('\n');
            }
        }
        return sb.toString();
    }

    private static String readProperty(String propertyPath) throws Exception {
        final Path confFile = Paths.get(root, "conf").resolve("server.conf");
        final List<String> lines = Files.readAllLines(confFile);
        String value = null;
        for (int i = 0, n = lines.size(); i < n; i++) {
            final String line = lines.get(i);
            if (line.startsWith(propertyPath + "=")) {
                // Last occurrence wins, matching the parser: `extra` is written after the defaults.
                value = line.substring(propertyPath.length() + 1).trim();
            }
        }
        return value;
    }
}
