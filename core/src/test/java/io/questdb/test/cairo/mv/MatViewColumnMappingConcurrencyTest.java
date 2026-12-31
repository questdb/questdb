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

package io.questdb.test.cairo.mv;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.mv.MatViewColumnMapping;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateStoreImpl;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.std.Chars;
import io.questdb.std.FilesFacade;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Concurrency and seam tests for materialized view column mapping publication
 * ({@code materialized_views().unmapped_view_columns} and {@code ignored_query_columns}).
 */
public class MatViewColumnMappingConcurrencyTest extends AbstractCairoTest {

    @Test
    public void testAddColumnDuringAlterAsValidated() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            final MatViewState state = viewState("mv");
            state.setOnAlterValidatedForTesting(() -> {
                try {
                    execute("ALTER MATERIALIZED VIEW mv ADD COLUMN y INT");
                } catch (SqlException e) {
                    throw new RuntimeException(e);
                }
            });
            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz FROM base SAMPLE BY 1h)");
            drainWalAndMatViewQueues();
            assertMapping("mv", "y", "");
        });
    }

    @Test
    public void testAddColumnDuringAlterAsWithNewIgnoredQueryCol() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            final MatViewState state = viewState("mv");
            state.setOnAlterValidatedForTesting(() -> {
                try {
                    execute("ALTER MATERIALIZED VIEW mv ADD COLUMN y INT");
                } catch (SqlException e) {
                    throw new RuntimeException(e);
                }
            });
            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS extra_q FROM base SAMPLE BY 1h)");
            drainWalAndMatViewQueues();
            assertMapping("mv", "y", "extra_q");
        });
    }

    @Test
    public void testAddColumnDuringRefreshCompile() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            execute("ALTER TABLE base ADD COLUMN extra INT");
            execute("INSERT INTO base (k, px, sz, ts) VALUES ('b', 20.0, 7, '2024-01-01T01:10:00.000000Z')");
            drainWalQueue();

            final AtomicBoolean fired = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnBeforeCompileForTesting(() -> {
                    if (fired.compareAndSet(false, true)) {
                        try {
                            execute("ALTER MATERIALIZED VIEW mv ADD COLUMN y INT");
                        } catch (SqlException e) {
                            throw new RuntimeException(e);
                        }
                    }
                });
                drainMatViewQueue(job);
            }
            Assert.assertTrue(fired.get());
            drainWalAndMatViewQueues();
            assertMapping("mv", "y", "");
        });
    }

    @Test
    public void testAddColumnMatchingNewSqlDuringAlterAsValidated() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            final MatViewState state = viewState("mv");
            state.setOnAlterValidatedForTesting(() -> {
                try {
                    execute("ALTER MATERIALIZED VIEW mv ADD COLUMN y LONG");
                } catch (SqlException e) {
                    throw new RuntimeException(e);
                }
            });
            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS y FROM base SAMPLE BY 1h)");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");
        });
    }

    @Test
    public void testAddColumnUncompilableSqlRacingAlterAs() throws Exception {
        // ADD COLUMN compiled while old view SQL fails to compile (compiledSummary == null),
        // then ALTER ... AS installs valid SQL with extra_q, then the compiled ADD COLUMN executes.
        // Cross Case A must preserve the newer SQL's summary plus the added column.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            // Break the current SQL by dropping px from base
            execute("ALTER TABLE base DROP COLUMN px");
            drainWalAndMatViewQueues();

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // Compiles ADD COLUMN while view SQL does not compile -> compiledSummary == null
                final CompiledQuery addColumn = compiler.compile("ALTER MATERIALIZED VIEW mv ADD COLUMN y INT", sqlExecutionContext);

                // Fix SQL with ALTER ... AS (drops reference to px, adds extra_q)
                execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, sum(sz) AS sz, count() AS extra_q FROM base SAMPLE BY 1h)");
                drainWalAndMatViewQueues();
                assertMapping("mv", "px", "extra_q");

                // Now execute the previously compiled ADD COLUMN y INT
                try (OperationFuture future = addColumn.execute(sqlExecutionContext, null, false)) {
                    future.await();
                }
                drainWalAndMatViewQueues();
                assertMapping("mv", "px,y", "extra_q");
            }
        });
    }

    @Test
    public void testAlterAsDuringRefreshCompile() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            execute("ALTER TABLE base ADD COLUMN extra INT");
            execute("INSERT INTO base (k, px, sz, ts) VALUES ('b', 20.0, 7, '2024-01-01T01:10:00.000000Z')");
            drainWalQueue();

            final AtomicBoolean fired = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnBeforeCompileForTesting(() -> {
                    if (fired.compareAndSet(false, true)) {
                        try {
                            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS extra_q FROM base SAMPLE BY 1h)");
                        } catch (SqlException e) {
                            throw new RuntimeException(e);
                        }
                    }
                });
                drainMatViewQueue(job);
            }
            Assert.assertTrue(fired.get());
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "extra_q");
        });
    }

    private static final String L65 = "long_col_" + "y".repeat(56);

    @Test
    public void testAlterAsSwitchToPositionalDuringAddColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, " + L65 + " SYMBOL, px DOUBLE, sz LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, " + L65 + " AS " + L65 + ", last(px) AS px, sum(sz) AS sz FROM base SAMPLE BY 1h) PARTITION BY DAY");
            execute("INSERT INTO base VALUES ('2024-01-01T00:10:00.000000Z', 'a', 10.0, 5)");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            final MatViewState state = viewState("mv");
            state.setOnAlterValidatedForTesting(() -> {
                try {
                    execute("ALTER MATERIALIZED VIEW mv ADD COLUMN y INT");
                } catch (SqlException e) {
                    throw new RuntimeException(e);
                }
            });
            // Unaliased L65 relies on generated column names (positional copy); concurrent ADD COLUMN invalidates the validated positional summary
            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, " + L65 + ", max(px) AS px, sum(sz) AS sz FROM base SAMPLE BY 1h)");
            // After resummarize on positional Summary.EMPTY, mapping becomes unknown (NULL), NOT stale ("", "")
            assertMappingUnknown("mv");
            drainWalAndMatViewQueues();
            assertMappingUnknown("mv");
        });
    }

    @Test
    public void testAlterAsWithBaseConcurrentAddColumn() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("CREATE TABLE base2 (k SYMBOL, px DOUBLE, sz LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            execute("INSERT INTO base2 VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            final MatViewState state = viewState("mv");
            state.setOnAlterValidatedForTesting(() -> {
                try {
                    execute("ALTER MATERIALIZED VIEW mv ADD COLUMN y INT");
                } catch (SqlException e) {
                    throw new RuntimeException(e);
                }
            });
            execute("ALTER MATERIALIZED VIEW mv WITH BASE base2 AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS extra_b2 FROM base2 SAMPLE BY 1h)");
            assertMapping("mv", "y", "extra_b2");
            drainWalAndMatViewQueues();
            assertMapping("mv", "y", "extra_b2");
        });
    }

    @Test
    public void testDropColumnDuringAlterAsValidated() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            final MatViewState state = viewState("mv");
            state.setOnAlterValidatedForTesting(() -> {
                try {
                    execute("ALTER MATERIALIZED VIEW mv DROP COLUMN sz");
                } catch (SqlException e) {
                    throw new RuntimeException(e);
                }
            });
            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz FROM base SAMPLE BY 1h)");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "sz");
        });
    }

    @Test
    public void testDropColumnSzDuringRefreshCompile() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            execute("ALTER TABLE base ADD COLUMN extra INT");
            execute("INSERT INTO base (k, px, sz, ts) VALUES ('b', 20.0, 7, '2024-01-01T01:10:00.000000Z')");
            drainWalQueue();

            final AtomicBoolean fired = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnBeforeCompileForTesting(() -> {
                    if (fired.compareAndSet(false, true)) {
                        try {
                            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN sz");
                        } catch (SqlException e) {
                            throw new RuntimeException(e);
                        }
                    }
                });
                drainMatViewQueue(job);
            }
            Assert.assertTrue(fired.get());
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "sz");
        });
    }

    @Test
    public void testDropColumnYDuringRefreshCompile() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("ALTER MATERIALIZED VIEW mv ADD COLUMN y INT");
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "y", "");

            execute("ALTER TABLE base ADD COLUMN extra INT");
            execute("INSERT INTO base (k, px, sz, ts) VALUES ('b', 20.0, 7, '2024-01-01T01:10:00.000000Z')");
            drainWalQueue();

            final AtomicBoolean fired = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnBeforeCompileForTesting(() -> {
                    if (fired.compareAndSet(false, true)) {
                        try {
                            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN y");
                        } catch (SqlException e) {
                            throw new RuntimeException(e);
                        }
                    }
                });
                drainMatViewQueue(job);
            }
            Assert.assertTrue(fired.get());
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");
        });
    }

    @Test
    public void testPreparedAddColumnReuseAfterAlterAs() throws Exception {
        // Re-executing a prepared ADD COLUMN statement after DROP COLUMN + ALTER ... AS
        // clones AlterOperation via deepClone(). It must preserve compiledMatViewDefinitionSeqTxn
        // so Cross Case A preserves the newer SQL's mapping rather than clobbering it with the old SQL.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery preparedAdd = compiler.compile("ALTER MATERIALIZED VIEW mv ADD COLUMN z INT", sqlExecutionContext);
                try (OperationFuture future = preparedAdd.execute(sqlExecutionContext, null, false)) {
                    future.await();
                }
                drainWalAndMatViewQueues();
                assertMapping("mv", "z", "");

                execute("ALTER MATERIALIZED VIEW mv DROP COLUMN z");
                drainWalAndMatViewQueues();
                assertMapping("mv", "", "");

                execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS extra_q FROM base SAMPLE BY 1h)");
                drainWalAndMatViewQueues();
                assertMapping("mv", "", "extra_q");

                // Re-execute the prepared ADD COLUMN z INT (compiled against the earlier SQL) via deepClone()
                // as pg-wire/async execution does, verifying compiledMatViewDefinitionSeqTxn survives deepClone().
                final AlterOperation clonedAdd = preparedAdd.getAlterOperation().deepClone();
                clonedAdd.withContext(sqlExecutionContext);
                try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("mv"))) {
                    walWriter.apply(clonedAdd, true);
                }
                drainWalAndMatViewQueues();
                assertMapping("mv", "z", "extra_q");
            }
        });
    }

    @Test
    public void testRefreshCompileFailureDoesNotWipeConcurrentAlterAs() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            execute("ALTER TABLE base ADD COLUMN extra INT");
            execute("INSERT INTO base (k, px, sz, ts) VALUES ('b', 20.0, 7, '2024-01-01T01:10:00.000000Z')");
            drainWalQueue();

            final AtomicBoolean fired = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnBeforeCompileForTesting(() -> {
                    if (fired.compareAndSet(false, true)) {
                        try {
                            // Drop px from base so the in-flight refresh's old SQL fails to compile,
                            // while concurrently fixing the view with ALTER ... AS
                            execute("ALTER TABLE base DROP COLUMN px");
                            drainWalQueue();
                            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, sum(sz) AS sz, count() AS extra_q FROM base SAMPLE BY 1h)");
                        } catch (SqlException e) {
                            throw new RuntimeException(e);
                        }
                    }
                });
                drainMatViewQueue(job);
            }
            Assert.assertTrue(fired.get());
            // Immediately after the failing refresh (before any new refresh), the newer ALTER ... AS mapping must survive
            assertMapping("mv", "px", "extra_q");
            drainWalAndMatViewQueues();
            assertMapping("mv", "px", "extra_q");
        });
    }

    @Test
    public void testRefreshTransientTableBusyDoesNotWipeMapping() throws Exception {
        assertMemoryLeak(() -> {
            final CairoConfiguration poolConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public int getPoolSegmentSize() {
                    return 2;
                }

                @Override
                public int getReaderPoolMaxSegments() {
                    return 1;
                }
            };
            try (
                    CairoEngine localEngine = new CairoEngine(poolConfig);
                    SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(localEngine, 1)
            ) {
                localEngine.load();
                localEngine.execute("CREATE TABLE base (k SYMBOL, px DOUBLE, sz LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                localEngine.execute("CREATE TABLE ref_syms (k SYMBOL)", ctx);
                localEngine.execute("INSERT INTO ref_syms VALUES ('a'), ('b')", ctx);
                localEngine.execute("CREATE MATERIALIZED VIEW mv WITH BASE base AS ("
                        + "SELECT b.ts, b.k, last(b.px) AS px, sum(b.sz) AS sz "
                        + "FROM base b JOIN ref_syms r ON (k) SAMPLE BY 1h) PARTITION BY DAY", ctx);
                localEngine.execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')", ctx);
                drainWalAndMatViewQueues(localEngine);
                assertMapping(localEngine, "mv", "", "");

                // Force fresh compile on next incremental refresh (via view schema change + new base row)
                localEngine.execute("ALTER MATERIALIZED VIEW mv ADD COLUMN y INT", ctx);
                localEngine.execute("INSERT INTO base VALUES ('b', 20.0, 7, '2024-01-01T01:10:00.000000Z')", ctx);
                drainWalQueue(localEngine);
                assertMapping(localEngine, "mv", "y", "");

                // Exhaust the 2-entry reader pool for joined non-WAL table ref_syms so compiler.compile hits table busy
                final TableToken refToken = localEngine.verifyTableName("ref_syms");
                try (
                        TableReader ignored1 = localEngine.getReader(refToken);
                        TableReader ignored2 = localEngine.getReader(refToken)
                ) {
                    drainMatViewQueue(localEngine);
                    // Transient table busy in insertAsSelect compile must NOT wipe the valid mapping to NULL
                    assertMapping(localEngine, "mv", "y", "");

                    // Also exercise preflightMaterialization (FULL refresh forces fresh factory compile)
                    localEngine.execute("REFRESH MATERIALIZED VIEW mv FULL", ctx);
                    drainMatViewQueue(localEngine);
                    assertMapping(localEngine, "mv", "y", "");
                }
            }
        });
    }

    @Test
    public void testResumeWalFromTxnSkipClearsSkippedAlterMappingAndCachedRefreshRestoresIt() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            // Suspend view WAL, then sequence an ALTER ... AS with ignored column skipped_col
            execute("ALTER MATERIALIZED VIEW mv SUSPEND WAL");
            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS skipped_col FROM base SAMPLE BY 1h)");
            assertMapping("mv", "", "skipped_col");

            final TableToken mvToken = engine.verifyTableName("mv");
            final long seqTxn = engine.getTableSequencerAPI().lastTxn(mvToken);
            // Skip the unapplied MAT_VIEW_DEFINITION event via RESUME WAL FROM TXN
            execute("ALTER MATERIALIZED VIEW mv RESUME WAL FROM TRANSACTION " + (seqTxn + 1));
            drainWalQueue();
            // Skipped definition's mapping must be cleared to unknown (NULL), not stuck at skipped_col
            assertMappingUnknown("mv");

            // Incremental refresh reuses the cached cursorFactory and must restore the active SQL's mapping
            execute("INSERT INTO base VALUES ('b', 20.0, 7, '2024-01-01T01:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            // Repeat with RANGE refresh reusing the cached cursorFactory
            execute("ALTER MATERIALIZED VIEW mv SUSPEND WAL");
            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, min(px) AS px, sum(sz) AS sz, count() AS skipped_col2 FROM base SAMPLE BY 1h)");
            assertMapping("mv", "", "skipped_col2");
            final long seqTxn2 = engine.getTableSequencerAPI().lastTxn(mvToken);
            execute("ALTER MATERIALIZED VIEW mv RESUME WAL FROM TRANSACTION " + (seqTxn2 + 1));
            drainWalQueue();
            assertMappingUnknown("mv");

            execute("REFRESH MATERIALIZED VIEW mv RANGE FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-01T02:00:00.000000Z'");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");
        });
    }

    @Test
    public void testStaleAlterWithoutBaseSkipped() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("CREATE TABLE base2 (k SYMBOL, px DOUBLE, sz LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            execute("INSERT INTO base2 VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            final MatViewState state = viewState("mv");
            state.setOnAlterValidatedForTesting(() -> {
                try {
                    execute("ALTER MATERIALIZED VIEW mv WITH BASE base2 AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS from_base2 FROM base2 SAMPLE BY 1h)");
                    drainWalQueue();
                    execute("REFRESH MATERIALIZED VIEW mv RESUME SKIP BACKLOG");
                    drainWalAndMatViewQueues();
                } catch (SqlException e) {
                    throw new RuntimeException(e);
                }
            });
            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, min(px) AS px, sum(sz) AS sz, count() AS stale_col FROM base SAMPLE BY 1h)");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "from_base2");
        });
    }

    @Test
    public void testAddColumnAfterAlterSequencedTriggersGoActiveRetry() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            final MatViewState state = viewState("mv");
            final AtomicBoolean fired = new AtomicBoolean();
            state.setOnAlterDefinitionSequencedForTesting(() -> {
                if (fired.compareAndSet(false, true)) {
                    try {
                        // Advances view structureVersion AFTER ALTER ... AS sequenced its event
                        execute("ALTER MATERIALIZED VIEW mv ADD COLUMN y INT");
                    } catch (SqlException e) {
                        throw new RuntimeException(e);
                    }
                }
            });
            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS extra_q FROM base SAMPLE BY 1h)");
            Assert.assertTrue(fired.get());
            // Immediately after ALTER ... AS returns, Cross Case B goActive() retry must have published combined summary
            assertMapping("mv", "y", "extra_q");
            drainWalAndMatViewQueues();
            assertMapping("mv", "y", "extra_q");
        });
    }

    @Test
    public void testDropColumnAfterAlterSequencedTriggersGoActiveRetry() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            final MatViewState state = viewState("mv");
            final AtomicBoolean fired = new AtomicBoolean();
            state.setOnAlterDefinitionSequencedForTesting(() -> {
                if (fired.compareAndSet(false, true)) {
                    try {
                        execute("ALTER MATERIALIZED VIEW mv DROP COLUMN sz");
                    } catch (SqlException e) {
                        throw new RuntimeException(e);
                    }
                }
            });
            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS extra_q FROM base SAMPLE BY 1h)");
            Assert.assertTrue(fired.get());
            assertMapping("mv", "", "sz,extra_q");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "sz,extra_q");
        });
    }

    @Test
    public void testAlterGoActiveFailureFallbackClearsMappingAndIncrementalRefreshRestores() throws Exception {
        // Cross Case B where walWriter.goActive() fails via TestFilesFacadeImpl.openRW on the newly added
        // column file: ALTER ... AS succeeds, mapping becomes unknown (NULL) rather than stale, no leak,
        // and a subsequent up-to-date incremental refresh (with the same SQL text cached at old V) frees and
        // recompiles its cached factory in preflightMaterialization to restore the exact mapping.
        final AtomicBoolean failOpenColumnY = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (failOpenColumnY.get() && Utf8s.endsWithAscii(name, "y.d")) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public FilesFacade getFilesFacade() {
                    return ff;
                }
            };
            try (
                    CairoEngine localEngine = new CairoEngine(cfg);
                    SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(localEngine, 1)
            ) {
                localEngine.load();
                localEngine.execute("CREATE TABLE base (k SYMBOL, px DOUBLE, sz LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                final String sameSql = "SELECT ts, k, last(px) AS px, sum(sz) AS sz FROM base SAMPLE BY 1h";
                localEngine.execute("CREATE MATERIALIZED VIEW mv AS (" + sameSql + ") PARTITION BY DAY", ctx);
                localEngine.execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')", ctx);
                drainWalAndMatViewQueues(localEngine);
                assertMapping(localEngine, "mv", "", "");

                final MatViewState state = localEngine.getMatViewStateStore().getViewState(localEngine.verifyTableName("mv"));
                Assert.assertNotNull(state);
                final AtomicBoolean fired = new AtomicBoolean();
                state.setOnAlterDefinitionSequencedForTesting(() -> {
                    if (fired.compareAndSet(false, true)) {
                        try {
                            // ADD COLUMN y INT succeeds and creates y.d on its own WalWriter; then arm failure for ALTER's goActive()
                            localEngine.execute("ALTER MATERIALIZED VIEW mv ADD COLUMN y INT", ctx);
                            failOpenColumnY.set(true);
                        } catch (SqlException e) {
                            throw new RuntimeException(e);
                        }
                    }
                });
                // Release idle WAL writers so ALTER ... AS opens a fresh WalWriter (segmentRowCount == 0),
                // ensuring walWriter.goActive() opens y.d immediately and hits the injected openRW failure.
                localEngine.releaseIdleWalWriters();
                // Re-alter with the SAME SQL text so cursorFactory cached at V=0 still matches viewSql!
                localEngine.execute("ALTER MATERIALIZED VIEW mv AS (" + sameSql + ")", ctx);
                failOpenColumnY.set(false);
                Assert.assertTrue(fired.get());
                // goActive() threw -> fallback cleared mapping to unknown (NULL), not stale ("", "")
                assertMapping(localEngine, "mv", null, null);

                // Drain view WAL (applies ADD COLUMN y and same-SQL definition) and trigger an up-to-date incremental refresh
                drainWalQueue(localEngine);
                localEngine.execute("REFRESH MATERIALIZED VIEW mv INCREMENTAL", ctx);
                drainWalAndMatViewQueues(localEngine);
                // preflightMaterialization freed stale-V cached factory and recompiled -> exact mapping restored
                assertMapping(localEngine, "mv", "y", "");

                // Repeat with a DIFFERENT SQL text after dropping y so extra_q is at a free slot
                localEngine.execute("ALTER MATERIALIZED VIEW mv DROP COLUMN y", ctx);
                drainWalAndMatViewQueues(localEngine);
                assertMapping(localEngine, "mv", "", "");
                fired.set(false);
                state.setOnAlterDefinitionSequencedForTesting(() -> {
                    if (fired.compareAndSet(false, true)) {
                        try {
                            localEngine.execute("ALTER MATERIALIZED VIEW mv ADD COLUMN y2 INT", ctx);
                        } catch (SqlException e) {
                            throw new RuntimeException(e);
                        }
                    }
                });
                localEngine.execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS extra_q FROM base SAMPLE BY 1h)", ctx);
                Assert.assertTrue(fired.get());
                assertMapping(localEngine, "mv", "y2", "extra_q");
                drainWalAndMatViewQueues(localEngine);
                assertMapping(localEngine, "mv", "y2", "extra_q");
            }
        });
    }

    @Test
    public void testAlterGoActiveNoAdvanceFallback() throws Exception {
        // Exercises the nextStructureVersion <= structureVersion defensive fallback in MatViewAlter:
        // cur.structureVersion is ahead of the sequencer (e.g. concurrent update) so goActive() does not advance walWriter.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            final MatViewState state = viewState("mv");
            final AtomicBoolean fired = new AtomicBoolean();
            state.setOnAlterDefinitionSequencedForTesting(() -> {
                if (fired.compareAndSet(false, true)) {
                    // Bump stored structureVersion ahead of sequencer without a sequencer structural txn
                    state.updateColumnMappingSummary(state.getColumnMappingSummary(), -1, 100);
                }
            });
            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS extra_q FROM base SAMPLE BY 1h)");
            Assert.assertTrue(fired.get());
            // Fallback clears mapping to unknown (NULL) cleanly without looping or failing ALTER ... AS
            assertMappingUnknown("mv");
            drainWalAndMatViewQueues();
            assertMappingUnknown("mv");
        });
    }

    @Test
    public void testResumeWalFromTxnSkipBeforeAlterPublishes() throws Exception {
        // Skip-before-publish: RESUME WAL FROM TXN skips the sequenced MAT_VIEW_DEFINITION event
        // BEFORE MatViewAlter executes its CAS. Active mapping is preserved, late ALTER is rejected
        // as superseded without wedging definitionSeqTxn, and subsequent DDL/refreshes work normally.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            execute("ALTER MATERIALIZED VIEW mv SUSPEND WAL");
            final TableToken mvToken = engine.verifyTableName("mv");
            final MatViewState state = viewState("mv");
            final AtomicBoolean fired = new AtomicBoolean();
            state.setOnAlterDefinitionSequencedForTesting(() -> {
                if (fired.compareAndSet(false, true)) {
                    try {
                        final long seqTxn = engine.getTableSequencerAPI().lastTxn(mvToken);
                        execute("ALTER MATERIALIZED VIEW mv RESUME WAL FROM TRANSACTION " + (seqTxn + 1));
                        drainWalQueue();
                    } catch (SqlException e) {
                        throw new RuntimeException(e);
                    }
                }
            });
            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS skipped_col FROM base SAMPLE BY 1h)");
            Assert.assertTrue(fired.get());
            // Active mapping ("", "") must survive (not overwritten by skipped_col and not wedged)
            assertMapping("mv", "", "");

            // Subsequent ADD COLUMN and incremental refresh must work normally
            execute("ALTER MATERIALIZED VIEW mv ADD COLUMN y INT");
            assertMapping("mv", "y", "");
            execute("INSERT INTO base VALUES ('b', 20.0, 7, '2024-01-01T01:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "y", "");
        });
    }

    @Test
    public void testStaleAlterWithoutBaseSkippedBeforeAlterPublishes() throws Exception {
        // Stale non-base-change ALTER ... AS validates against base while WITH BASE base2 is sequenced
        // during onAlterValidatedForTesting (still unapplied so baseTableName check passes), then WAL apply
        // applies WITH BASE base2 and skips the stale event during onAlterDefinitionSequencedForTesting.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("CREATE TABLE base2 (k SYMBOL, px DOUBLE, sz LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            execute("INSERT INTO base2 VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            final MatViewState state = viewState("mv");
            final AtomicBoolean validatedFired = new AtomicBoolean();
            final AtomicBoolean sequencedFired = new AtomicBoolean();
            state.setOnAlterValidatedForTesting(() -> {
                if (validatedFired.compareAndSet(false, true)) {
                    try {
                        // Sequence WITH BASE base2 WITHOUT draining WAL: viewDefinition.baseTableName is still "base"!
                        execute("ALTER MATERIALIZED VIEW mv WITH BASE base2 AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS from_base2 FROM base2 SAMPLE BY 1h)");
                    } catch (SqlException e) {
                        throw new RuntimeException(e);
                    }
                    // Arm sequenced seam for the outer stale ALTER ... AS (the inner WITH BASE already finished)
                    state.setOnAlterDefinitionSequencedForTesting(() -> {
                        if (sequencedFired.compareAndSet(false, true)) {
                            // Applies WITH BASE base2 AND skips the stale non-base-change event before outer CAS!
                            drainWalQueue();
                        }
                    });
                }
            });
            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, min(px) AS px, sum(sz) AS sz, count() AS stale_col FROM base SAMPLE BY 1h)");
            Assert.assertTrue(validatedFired.get());
            Assert.assertTrue(sequencedFired.get());
            // base2's mapping survives; stale_col is rejected as skipped and does not wedge definitionSeqTxn
            assertMapping("mv", "", "from_base2");

            // RESUME SKIP BACKLOG + subsequent DDL and refresh update mapping normally
            execute("REFRESH MATERIALIZED VIEW mv RESUME SKIP BACKLOG");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "from_base2");
            execute("ALTER MATERIALIZED VIEW mv ADD COLUMN y INT");
            drainWalAndMatViewQueues();
            assertMapping("mv", "y", "from_base2");
        });
    }

    @Test
    public void testDelayedAlterAfterApplyAndRefreshCompile() throws Exception {
        // Delayed MatViewAlter pauses in onAlterDefinitionSequencedForTesting while WAL apply installs its
        // definition and a refresh compiles (case 1: succeeds; case 2: fails after base column drop).
        // When MatViewAlter resumes, isCompiled == true rejects its delayed CAS so it cannot overwrite the refresh result.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            final MatViewState state = viewState("mv");
            final AtomicBoolean fired = new AtomicBoolean();
            state.setOnAlterDefinitionSequencedForTesting(() -> {
                if (fired.compareAndSet(false, true)) {
                    try {
                        // Apply the ALTER ... AS definition, drop px from base, and run a refresh that FAILS to compile it
                        drainWalQueue();
                        execute("ALTER TABLE base DROP COLUMN px");
                        execute("INSERT INTO base (k, sz, ts) VALUES ('b', 7, '2024-01-01T01:10:00.000000Z')");
                        drainWalAndMatViewQueues();
                        // Refresh failed to compile -> mapping is unknown (NULL) with isCompiled = true
                        Assert.assertNull(state.getColumnMappingSummary());
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }
            });
            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS delayed_col FROM base SAMPLE BY 1h)");
            Assert.assertTrue(fired.get());
            // Delayed ALTER ... AS must NOT overwrite the post-apply compile failure back to delayed_col
            assertMappingUnknown("mv");
        });
    }

    @Test
    public void testConcurrentAlterAsRacingInSequencedSeam() throws Exception {
        // ALTER #1 pauses in onAlterDefinitionSequencedForTesting while WAL applies #1 and ALTER #2
        // sequences and publishes at seqTxn2 > seqTxn1. When #1 resumes, it receives ALTER_MAPPING_SUPERSEDED.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            final MatViewState state = viewState("mv");
            final AtomicBoolean fired = new AtomicBoolean();
            state.setOnAlterDefinitionSequencedForTesting(() -> {
                if (fired.compareAndSet(false, true)) {
                    try {
                        drainWalQueue();
                        execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, min(px) AS px, sum(sz) AS sz, count() AS second_q FROM base SAMPLE BY 1h)");
                    } catch (SqlException e) {
                        throw new RuntimeException(e);
                    }
                }
            });
            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS first_q FROM base SAMPLE BY 1h)");
            Assert.assertTrue(fired.get());
            assertMapping("mv", "", "second_q");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "second_q");
        });
    }

    @Test
    public void testMidRefreshRebuildCopierRacingConcurrentDdl() throws Exception {
        setProperty(PropertyKey.CAIRO_MAT_VIEW_INSERT_AS_SELECT_BATCH_SIZE, 1);
        assertMemoryLeak(() -> {
            createBaseAndView();
            // Insert rows across 3 distinct hours so batchSize=1 forces multiple batch commits and copier rebuilds
            execute("""
                    INSERT INTO base VALUES
                    ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z'),
                    ('a', 20.0, 6, '2024-01-01T01:10:00.000000Z'),
                    ('a', 30.0, 7, '2024-01-01T02:10:00.000000Z')
                    """);
            drainWalQueue();

            final AtomicInteger batchCommits = new AtomicInteger();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnBatchCommittedForTesting(() -> {
                    final int n = batchCommits.incrementAndGet();
                    try {
                        if (n == 1) {
                            // ADD COLUMN between batch 1 and batch 2 triggers rebuildRecordToRowCopier
                            execute("ALTER MATERIALIZED VIEW mv ADD COLUMN y INT");
                        } else if (n == 2) {
                            // DROP y then ALTER ... AS between batch 2 and batch 3; rebuildRecordToRowCopier at old D must not clobber it
                            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN y");
                            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS extra_q FROM base SAMPLE BY 1h)");
                        }
                    } catch (SqlException e) {
                        throw new RuntimeException(e);
                    }
                });
                drainMatViewQueue(job);
            }
            Assert.assertTrue("expected at least 2 mid-refresh batch commits", batchCommits.get() >= 2);
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "extra_q");
        });
    }

    @Test
    public void testGapCommitRebuildCopierRacingConcurrentDdl() throws Exception {
        // Exercises the gap-commit rebuildRecordToRowCopier branch in insertAsSelect() when two disjoint
        // timestamp ranges (separated by a wide gap, well below batchSize) trigger a mid-refresh gap commit.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            execute("INSERT INTO base VALUES ('a', 40.0, 8, '2024-01-02T00:10:00.000000Z')");
            drainWalQueue();
            execute("INSERT INTO base VALUES ('a', 50.0, 9, '2024-03-01T00:10:00.000000Z')");
            drainWalQueue();
            execute("INSERT INTO base VALUES ('a', 60.0, 10, '2024-05-01T00:10:00.000000Z')");
            drainWalQueue();

            final AtomicBoolean gapFired = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnBatchCommittedForTesting(() -> {
                    if (gapFired.compareAndSet(false, true)) {
                        try {
                            execute("ALTER MATERIALIZED VIEW mv ADD COLUMN gap_col INT");
                        } catch (SqlException e) {
                            throw new RuntimeException(e);
                        }
                    }
                });
                drainMatViewQueue(job);
            }
            Assert.assertTrue("expected gap commit seam to fire", gapFired.get());
            drainWalAndMatViewQueues();
            assertMapping("mv", "gap_col", "");
        });
    }

    @Test
    public void testInsertAsSelectSqlExceptionCompileFailureClearsMapping() throws Exception {
        // Exercises catch (SqlException e) (non-busy) inside insertAsSelect(): dropping a column on a
        // joined non-WAL table during onBeforeCompileForTesting makes compiler.compile() throw SqlException,
        // clearing the mapping to NULL at equal (D, V) without wiping a concurrent newer ADD COLUMN.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, px DOUBLE, sz LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE ref_join (k SYMBOL, tag INT)");
            execute("INSERT INTO ref_join VALUES ('a', 1), ('b', 2)");
            execute("CREATE MATERIALIZED VIEW mv WITH BASE base AS ("
                    + "SELECT b.ts, b.k, last(b.px) AS px, sum(b.sz) AS sz "
                    + "FROM base b JOIN ref_join r ON (k) WHERE r.tag > 0 SAMPLE BY 1h) PARTITION BY DAY");
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            // Force fresh compile inside insertAsSelect (metadata version change via ADD COLUMN)
            execute("ALTER MATERIALIZED VIEW mv ADD COLUMN y INT");
            execute("INSERT INTO base VALUES ('b', 20.0, 6, '2024-01-01T01:10:00.000000Z')");
            drainWalQueue();
            assertMapping("mv", "y", "");

            final AtomicBoolean fired = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnBeforeCompileForTesting(() -> {
                    if (fired.compareAndSet(false, true)) {
                        try {
                            // Break the joined table so insertAsSelect's compiler.compile() throws non-busy SqlException
                            execute("ALTER TABLE ref_join DROP COLUMN tag");
                        } catch (SqlException e) {
                            throw new RuntimeException(e);
                        }
                    }
                });
                drainMatViewQueue(job);
            }
            Assert.assertTrue(fired.get());
            assertMappingUnknown("mv");
        });
    }

    @Test
    public void testResumeFailureAndSuccessWithConcurrentDdl() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            // Case 1: RESUME fails compile -> clears mapping to unknown (NULL)
            execute("ALTER TABLE base DROP COLUMN px");
            drainWalQueue();
            engine.getMatViewStateStore().enqueueInvalidate(engine.verifyTableName("mv"), "force invalid for compile fail");
            drainWalAndMatViewQueues();
            // Mapping is still valid ("", "") because invalidation did not recompile
            assertMapping("mv", "", "");
            try {
                execute("REFRESH MATERIALIZED VIEW mv RESUME SKIP BACKLOG");
                Assert.fail("RESUME must fail when SQL does not compile");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "materialized view SQL does not compile");
            }
            assertMappingUnknown("mv");

            // Restore px, verify RESUME succeeds and populates mapping
            execute("ALTER TABLE base ADD COLUMN px DOUBLE");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW mv RESUME SKIP BACKLOG");
            assertMapping("mv", "", "");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            // Case 2: RESUME fails copier type check (inconvertible types: BOOLEAN -> DOUBLE) -> clears mapping to NULL
            execute("ALTER TABLE base ALTER COLUMN px TYPE BOOLEAN");
            drainWalQueue();
            engine.getMatViewStateStore().enqueueInvalidate(engine.verifyTableName("mv"), "force invalid for resume test");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");
            try {
                execute("REFRESH MATERIALIZED VIEW mv RESUME SKIP BACKLOG");
                Assert.fail("RESUME must fail on inconvertible column types");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "does not match the view's columns");
            }
            assertMappingUnknown("mv");

            // Restore compatible type and verify RESUME restores mapping
            execute("ALTER TABLE base ALTER COLUMN px TYPE DOUBLE");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW mv RESUME SKIP BACKLOG");
            assertMapping("mv", "", "");
        });
    }

    @Test
    public void testCachedFactoryRestoresMappingInInsertAsSelectAndPeriodRefresh() throws Exception {
        assertMemoryLeak(() -> {
            // Part 1: skip lands between preflightMaterialization and insertAsSelect (during onHoldingLockForTesting of FULL refresh)
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            final MatViewState state = viewState("mv");
            final AtomicBoolean cleared = new AtomicBoolean();
            execute("REFRESH MATERIALIZED VIEW mv FULL");
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnHoldingLockForTesting(() -> {
                    if (cleared.compareAndSet(false, true)) {
                        // Simulate a concurrent skipped ALTER clearing summary right after preflightMaterialization cached the factory
                        state.publishAlterColumnMappingSummary(state.getColumnMappingSummary(), 100, 0);
                        state.recordSkippedColumnMappingDefinition(100);
                        Assert.assertNull(state.getColumnMappingSummary());
                    }
                });
                drainMatViewQueue(job);
            }
            Assert.assertTrue(cleared.get());
            // insertAsSelect republished the cached factory's mapping
            assertMapping("mv", "", "");

            // Part 2: PERIOD view with cached factory restores mapping after RESUME WAL FROM TXN skip
            execute("CREATE MATERIALIZED VIEW mv_period REFRESH EVERY 1h PERIOD (LENGTH 1h) AS ("
                    + "SELECT ts, k, last(px) AS px, sum(sz) AS sz FROM base SAMPLE BY 1h) PARTITION BY DAY");
            execute("REFRESH MATERIALIZED VIEW mv_period FULL");
            drainWalAndMatViewQueues();
            assertMapping("mv_period", "", "");

            execute("ALTER MATERIALIZED VIEW mv_period SUSPEND WAL");
            execute("ALTER MATERIALIZED VIEW mv_period AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS skipped_p FROM base SAMPLE BY 1h)");
            assertMapping("mv_period", "", "skipped_p");
            final TableToken periodToken = engine.verifyTableName("mv_period");
            final long seqTxn = engine.getTableSequencerAPI().lastTxn(periodToken);
            execute("ALTER MATERIALIZED VIEW mv_period RESUME WAL FROM TRANSACTION " + (seqTxn + 1));
            drainWalQueue();
            assertMappingUnknown("mv_period");

            execute("REFRESH MATERIALIZED VIEW mv_period RANGE FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-01T02:00:00.000000Z'");
            drainWalAndMatViewQueues();
            assertMapping("mv_period", "", "");
        });
    }

    @Test
    public void testPromoteRehydrationWithAppliedSqlDefinitionSeqTxnAndSkip() throws Exception {
        // Role promote creates a fresh MatViewState from a MatViewDefinition already present in DependentViewGraph
        // whose sqlDefinitionSeqTxn was set (e.g., after ALTER ... AS applied on the replica).
        // Seeding appliedDefinitionSeqTxn from viewDefinition.getSqlDefinitionSeqTxn() ensures a subsequent
        // RESUME WAL FROM TXN or stale skip advancing skippedDefinitionSeqTxn past it does NOT mark the active
        // definition as skipped.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS extra_q FROM base SAMPLE BY 1h)");
            drainWalAndMatViewQueues();

            final TableToken mvToken = engine.verifyTableName("mv");
            final MatViewDefinition graphDef = engine.getDependentViewGraph().getViewDefinition(mvToken);
            Assert.assertNotNull(graphDef);
            final long appliedDefSeqTxn = graphDef.getSqlDefinitionSeqTxn();
            Assert.assertTrue("expected applied sqlDefinitionSeqTxn >= 0", appliedDefSeqTxn >= 0);

            try (MatViewStateStoreImpl promotedStore = new MatViewStateStoreImpl(engine)) {
                engine.hydrateMatViewStateStore(promotedStore);
                final MatViewState promotedState = promotedStore.getViewState(mvToken);
                Assert.assertNotNull(promotedState);
                Assert.assertNull(promotedState.getColumnMappingSummary());

                // Simulate a subsequent RESUME WAL FROM TXN or stale skip advancing skippedDefinitionSeqTxn past appliedDefSeqTxn
                promotedState.recordSkippedColumnMappingDefinition(appliedDefSeqTxn + 10);

                // Refresh for the active definition (appliedDefSeqTxn) must NOT be treated as skipped
                try (
                        RecordCursorFactory qf = select(graphDef.getMatViewSql());
                        WalWriter walWriter = engine.getWalWriter(mvToken)
                ) {
                    final MatViewColumnMapping.Summary expected = MatViewColumnMapping.summarize(qf.getMetadata(), walWriter.getMetadata(), false);
                    Assert.assertTrue(
                            promotedState.updateColumnMappingSummary(expected, appliedDefSeqTxn, walWriter.getMetadata().getMetadataVersion())
                    );
                    Assert.assertSame(expected, promotedState.getColumnMappingSummary());
                    Assert.assertEquals("", promotedState.getColumnMappingSummary().getUnmappedViewColumns());
                    Assert.assertEquals("extra_q", promotedState.getColumnMappingSummary().getIgnoredQueryColumns());
                }
            }
        });
    }

    @Test
    public void testSyncAndUpdateViewDefinitionAdvanceAppliedColumnMappingWaterline() throws Exception {
        // Window P2 / promote can construct a MatViewState from an older MatViewDefinition (sqlDefinitionSeqTxn = -1)
        // and later advance its definition via syncViewDefinition() or updateViewDefinition() (e.g. SET REFRESH LIMIT).
        // Both paths must advance appliedDefinitionSeqTxn so a subsequent RESUME WAL FROM TRANSACTION does not treat
        // the active definition as skipped and freeze materialized_views() column mapping.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            final TableToken mvToken = engine.verifyTableName("mv");
            final MatViewDefinition initialDef = engine.getDependentViewGraph().getViewDefinition(mvToken);
            Assert.assertNotNull(initialDef);
            Assert.assertEquals(-1, initialDef.getSqlDefinitionSeqTxn());

            // 1. syncViewDefinition() path (Window P2 promote)
            try (MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine)) {
                engine.hydrateMatViewStateStore(target);
                final MatViewState promotedState = target.getViewState(mvToken);
                Assert.assertNotNull(promotedState);
                Assert.assertSame(initialDef, promotedState.getViewDefinition());

                // First sync a definition with sqlDefinitionSeqTxn == -1 (e.g. SET REFRESH LIMIT before any ALTER ... AS)
                execute("ALTER MATERIALIZED VIEW mv SET REFRESH LIMIT 4 HOURS");
                drainWalQueue();
                final MatViewDefinition limitOnlyDef = engine.getDependentViewGraph().getViewDefinition(mvToken);
                Assert.assertNotNull(limitOnlyDef);
                Assert.assertEquals(-1, limitOnlyDef.getSqlDefinitionSeqTxn());
                target.syncViewDefinition(mvToken, promotedState, initialDef, limitOnlyDef);
                Assert.assertSame(limitOnlyDef, promotedState.getViewDefinition());

                // Apply ALTER ... AS while promotedState still holds limitOnlyDef (sqlDefinitionSeqTxn = -1)
                execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS extra_sync FROM base SAMPLE BY 1h)");
                drainWalQueue();
                final MatViewDefinition alteredDef = engine.getDependentViewGraph().getViewDefinition(mvToken);
                Assert.assertNotNull(alteredDef);
                final long appliedDefSeqTxn = alteredDef.getSqlDefinitionSeqTxn();
                Assert.assertTrue(appliedDefSeqTxn >= 0);

                // syncViewDefinition advances viewDefinition and appliedDefinitionSeqTxn
                target.syncViewDefinition(mvToken, promotedState, limitOnlyDef, alteredDef);
                Assert.assertSame(alteredDef, promotedState.getViewDefinition());

                // A later WAL skip past appliedDefSeqTxn must not reject refresh summaries for alteredDef
                promotedState.recordSkippedColumnMappingDefinition(appliedDefSeqTxn + 10);
                try (
                        RecordCursorFactory qf = select(alteredDef.getMatViewSql());
                        WalWriter walWriter = engine.getWalWriter(mvToken)
                ) {
                    final MatViewColumnMapping.Summary expected = MatViewColumnMapping.summarize(qf.getMetadata(), walWriter.getMetadata(), false);
                    Assert.assertTrue(
                            promotedState.updateColumnMappingSummary(expected, appliedDefSeqTxn, walWriter.getMetadata().getMetadataVersion())
                    );
                    Assert.assertSame(expected, promotedState.getColumnMappingSummary());
                    Assert.assertEquals("", promotedState.getColumnMappingSummary().getUnmappedViewColumns());
                    Assert.assertEquals("extra_sync", promotedState.getColumnMappingSummary().getIgnoredQueryColumns());
                }
            }

            // 2. updateViewDefinition() path (e.g. SET REFRESH LIMIT carrying sqlDefinitionSeqTxn onto stale state)
            try (MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine)) {
                final MatViewState staleState = target.addViewState(initialDef);
                Assert.assertNotNull(staleState);

                execute("ALTER MATERIALIZED VIEW mv SET REFRESH LIMIT 2 HOURS");
                drainWalQueue();
                final MatViewDefinition limitDef = engine.getDependentViewGraph().getViewDefinition(mvToken);
                Assert.assertNotNull(limitDef);
                final long appliedDefSeqTxn = limitDef.getSqlDefinitionSeqTxn();
                Assert.assertTrue(appliedDefSeqTxn >= 0);

                target.updateViewDefinition(mvToken, limitDef);
                Assert.assertSame(limitDef, staleState.getViewDefinition());

                staleState.recordSkippedColumnMappingDefinition(appliedDefSeqTxn + 10);
                try (
                        RecordCursorFactory qf = select(limitDef.getMatViewSql());
                        WalWriter walWriter = engine.getWalWriter(mvToken)
                ) {
                    final MatViewColumnMapping.Summary expected = MatViewColumnMapping.summarize(qf.getMetadata(), walWriter.getMetadata(), false);
                    Assert.assertTrue(
                            staleState.updateColumnMappingSummary(expected, appliedDefSeqTxn, walWriter.getMetadata().getMetadataVersion())
                    );
                    Assert.assertSame(expected, staleState.getColumnMappingSummary());
                    Assert.assertEquals("", staleState.getColumnMappingSummary().getUnmappedViewColumns());
                    Assert.assertEquals("extra_sync", staleState.getColumnMappingSummary().getIgnoredQueryColumns());
                }
            }
        });
    }

    @Test
    public void testRestartReopenStartsUnknownAndHandlesUnappliedDefinition() throws Exception {
        assertMemoryLeak(() -> {
            final String dbRoot = temp.newFolder().getAbsolutePath();
            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(dbRoot);

            // Boot 1: create view, populate mapping, suspend view WAL, sequence ALTER ... AS (unapplied on disk)
            try (
                    CairoEngine engine1 = new CairoEngine(cfg);
                    SqlExecutionContextImpl ctx1 = TestUtils.createSqlExecutionCtx(engine1, 1)
            ) {
                engine1.load();
                engine1.execute("CREATE TABLE base (k SYMBOL, px DOUBLE, sz LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx1);
                engine1.execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, k, last(px) AS px, sum(sz) AS sz FROM base SAMPLE BY 1h) PARTITION BY DAY", ctx1);
                engine1.execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')", ctx1);
                drainWalAndMatViewQueues(engine1);
                assertMapping(engine1, "mv", "", "");

                engine1.execute("ALTER MATERIALIZED VIEW mv SUSPEND WAL", ctx1);
                engine1.execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS boot_q FROM base SAMPLE BY 1h)", ctx1);
                assertMapping(engine1, "mv", "", "boot_q");
            }

            // Boot 2: reopen on same root -> mapping starts unknown (NULL), RESUME WAL applies unapplied definition, refresh populates it
            try (
                    CairoEngine engine2 = new CairoEngine(cfg);
                    SqlExecutionContextImpl ctx2 = TestUtils.createSqlExecutionCtx(engine2, 1)
            ) {
                engine2.load();
                engine2.buildViewGraphs();
                assertMapping(engine2, "mv", null, null);
                engine2.execute("ALTER MATERIALIZED VIEW mv RESUME WAL", ctx2);
                engine2.execute("INSERT INTO base VALUES ('b', 20.0, 7, '2024-01-01T01:10:00.000000Z')", ctx2);
                drainWalAndMatViewQueues(engine2);
                assertMapping(engine2, "mv", "", "boot_q");

                // Prepare another unapplied ALTER ... AS for Boot 3 to skip
                engine2.execute("ALTER MATERIALIZED VIEW mv SUSPEND WAL", ctx2);
                engine2.execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, min(px) AS px, sum(sz) AS sz, count() AS skipped_boot_q FROM base SAMPLE BY 1h)", ctx2);
            }

            // Boot 3: skip the unapplied definition on boot via RESUME WAL FROM TRANSACTION -> refresh populates boot_q
            try (
                    CairoEngine engine3 = new CairoEngine(cfg);
                    SqlExecutionContextImpl ctx3 = TestUtils.createSqlExecutionCtx(engine3, 1)
            ) {
                engine3.load();
                engine3.buildViewGraphs();
                assertMapping(engine3, "mv", null, null);
                final TableToken mvToken = engine3.verifyTableName("mv");
                final long lastTxn = engine3.getTableSequencerAPI().lastTxn(mvToken);
                // Re-arm in-memory suspended state before skipping the unapplied definition on boot
                engine3.execute("ALTER MATERIALIZED VIEW mv SUSPEND WAL", ctx3);
                engine3.execute("ALTER MATERIALIZED VIEW mv RESUME WAL FROM TRANSACTION " + (lastTxn + 1), ctx3);
                engine3.execute("INSERT INTO base VALUES ('c', 30.0, 8, '2024-01-01T02:10:00.000000Z')", ctx3);
                drainWalAndMatViewQueues(engine3);
                assertMapping(engine3, "mv", "", "boot_q");
            }
        });
    }

    @Test
    public void testRefreshCompileAndCopierNonTransientVsTransientErrors() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            // 1. Non-transient SqlException in preflightMaterialization (FULL refresh on broken SQL) clears mapping to NULL
            execute("ALTER TABLE base DROP COLUMN px");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW mv FULL");
            drainWalAndMatViewQueues();
            assertMappingUnknown("mv");

            // Restore px and recover via FULL refresh
            execute("ALTER TABLE base ADD COLUMN px DOUBLE");
            execute("INSERT INTO base (k, px, sz, ts) VALUES ('a', 10.0, 5, '2024-01-01T01:10:00.000000Z')");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW mv FULL");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            // 2. Non-transient CairoException in getRecordToRowCopier (inconvertible column type BOOLEAN -> DOUBLE) clears mapping to NULL
            execute("ALTER TABLE base ALTER COLUMN px TYPE BOOLEAN");
            execute("INSERT INTO base (k, px, sz, ts) VALUES ('b', true, 6, '2024-01-01T02:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMappingUnknown("mv");
        });
    }

    @Test
    public void testCompileCairoExceptionTransientVsNonTransientInPreflightAndInsertAsSelect() throws Exception {
        // Exercises catch (CairoException e) around compiler.compile() in both preflightMaterialization() (FULL)
        // and insertAsSelect() (incremental after schema change), covering non-transient CairoException (clears
        // mapping), OOM / shutdown interruption (preserves mapping), and non-shutdown interruption (clears mapping).
        final AtomicReference<RuntimeException> injectedOpenRoError = new AtomicReference<>();
        final AtomicReference<Runnable> injectedOpenRoHook = new AtomicReference<>();
        final AtomicInteger injectedHits = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.containsAscii(name, "ref_syms") && Utf8s.endsWithAscii(name, "_meta")) {
                    final Runnable hook = injectedOpenRoHook.get();
                    if (hook != null) {
                        injectedHits.incrementAndGet();
                        hook.run();
                    }
                    final RuntimeException err = injectedOpenRoError.get();
                    if (err != null) {
                        injectedHits.incrementAndGet();
                        throw err;
                    }
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public FilesFacade getFilesFacade() {
                    return ff;
                }
            };
            try (
                    CairoEngine localEngine = new CairoEngine(cfg);
                    SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(localEngine, 1)
            ) {
                localEngine.load();
                localEngine.execute("CREATE TABLE base (k SYMBOL, px DOUBLE, sz LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                localEngine.execute("CREATE TABLE ref_syms (k SYMBOL)", ctx);
                localEngine.execute("INSERT INTO ref_syms VALUES ('a'), ('b')", ctx);
                localEngine.execute("CREATE MATERIALIZED VIEW mv WITH BASE base AS ("
                        + "SELECT b.ts, b.k, last(b.px) AS px, sum(b.sz) AS sz "
                        + "FROM base b JOIN ref_syms r ON (k) SAMPLE BY 1h) PARTITION BY DAY", ctx);
                localEngine.execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')", ctx);
                drainWalAndMatViewQueues(localEngine);
                assertMapping(localEngine, "mv", "", "");

                // 1. Transient CairoException (OOM) in preflightMaterialization -> preserves mapping
                localEngine.releaseInactive();
                injectedHits.set(0);
                localEngine.execute("REFRESH MATERIALIZED VIEW mv FULL", ctx);
                injectedOpenRoError.set(CairoException.nonCritical().put("injected oom").setOutOfMemory(true));
                try {
                    drainMatViewQueue(localEngine);
                } finally {
                    injectedOpenRoError.set(null);
                }
                Assert.assertTrue("expected injected OOM to hit", injectedHits.get() > 0);
                assertMapping(localEngine, "mv", "", "");
                drainWalQueue(localEngine);

                // 2. Transient CairoException (shutdown interruption: isInterruption() && engine.isClosing()) -> preserves mapping
                localEngine.releaseInactive();
                injectedHits.set(0);
                localEngine.execute("REFRESH MATERIALIZED VIEW mv FULL", ctx);
                injectedOpenRoHook.set(() -> localEngine.setClosing(true));
                injectedOpenRoError.set(CairoException.tableDoesNotExist("ref_syms").setInterruption(true));
                try {
                    drainMatViewQueue(localEngine);
                } finally {
                    injectedOpenRoHook.set(null);
                    injectedOpenRoError.set(null);
                    localEngine.setClosing(false);
                }
                Assert.assertTrue("expected injected shutdown interruption to hit", injectedHits.get() > 0);
                assertMapping(localEngine, "mv", "", "");
                drainWalQueue(localEngine);

                // 3. Non-shutdown interruption (isInterruption() && !engine.isClosing()) in preflightMaterialization -> clears mapping
                localEngine.releaseInactive();
                injectedHits.set(0);
                localEngine.execute("REFRESH MATERIALIZED VIEW mv FULL", ctx);
                injectedOpenRoError.set(CairoException.tableDoesNotExist("ref_syms").setInterruption(true));
                try {
                    drainMatViewQueue(localEngine);
                } finally {
                    injectedOpenRoError.set(null);
                }
                Assert.assertTrue("expected injected non-shutdown interruption to hit", injectedHits.get() > 0);
                assertMapping(localEngine, "mv", null, null);
                drainWalQueue(localEngine);

                // Recover via FULL refresh
                localEngine.execute("REFRESH MATERIALIZED VIEW mv FULL", ctx);
                drainWalAndMatViewQueues(localEngine);
                assertMapping(localEngine, "mv", "", "");

                // 4. Non-transient CairoException (tableDoesNotExist) in preflightMaterialization -> clears mapping
                localEngine.releaseInactive();
                injectedHits.set(0);
                localEngine.execute("REFRESH MATERIALIZED VIEW mv FULL", ctx);
                injectedOpenRoError.set(CairoException.tableDoesNotExist("ref_syms"));
                try {
                    drainMatViewQueue(localEngine);
                } finally {
                    injectedOpenRoError.set(null);
                }
                Assert.assertTrue("expected injected tableDoesNotExist to hit", injectedHits.get() > 0);
                assertMapping(localEngine, "mv", null, null);
                drainWalQueue(localEngine);

                // Recover via FULL refresh
                localEngine.execute("REFRESH MATERIALIZED VIEW mv FULL", ctx);
                drainWalAndMatViewQueues(localEngine);
                assertMapping(localEngine, "mv", "", "");

                // 5. Transient OOM in insertAsSelect compile -> preserves mapping
                localEngine.execute("ALTER MATERIALIZED VIEW mv ADD COLUMN y1 INT", ctx);
                localEngine.execute("INSERT INTO base VALUES ('b', 20.0, 6, '2024-01-01T01:10:00.000000Z')", ctx);
                drainWalQueue(localEngine);
                assertMapping(localEngine, "mv", "y1", "");
                localEngine.releaseInactive();
                injectedHits.set(0);
                injectedOpenRoError.set(CairoException.nonCritical().put("injected oom").setOutOfMemory(true));
                try {
                    drainMatViewQueue(localEngine);
                } finally {
                    injectedOpenRoError.set(null);
                }
                Assert.assertTrue("expected injected insertAsSelect OOM to hit", injectedHits.get() > 0);
                assertMapping(localEngine, "mv", "y1", "");

                // 6. Non-transient CairoException in insertAsSelect compile -> clears mapping to NULL
                localEngine.execute("REFRESH MATERIALIZED VIEW mv FULL", ctx);
                drainWalAndMatViewQueues(localEngine);
                assertMapping(localEngine, "mv", "y1", "");
                localEngine.execute("ALTER MATERIALIZED VIEW mv ADD COLUMN y2 INT", ctx);
                localEngine.execute("INSERT INTO base VALUES ('b', 30.0, 7, '2024-01-01T02:10:00.000000Z')", ctx);
                drainWalQueue(localEngine);
                assertMapping(localEngine, "mv", "y1,y2", "");
                localEngine.releaseInactive();
                injectedHits.set(0);
                injectedOpenRoError.set(CairoException.tableDoesNotExist("ref_syms"));
                try {
                    drainMatViewQueue(localEngine);
                } finally {
                    injectedOpenRoError.set(null);
                }
                Assert.assertTrue("expected injected non-transient compile failure to hit", injectedHits.get() > 0);
                assertMapping(localEngine, "mv", null, null);
            }
        });
    }

    @Test
    public void testPositionalViewRefreshValidatesSchema() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, " + L65 + " SYMBOL, px DOUBLE, sz LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, " + L65 + ", last(px) AS px, sum(sz) AS sz FROM base SAMPLE BY 1h) PARTITION BY DAY");
            execute("INSERT INTO base VALUES ('2024-01-01T00:10:00.000000Z', 'a', 10.0, 5)");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");
        });
    }

    @Test
    public void testApplyAndSkipMatViewDefinitionWhenViewStateRemoved() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("CREATE TABLE base2 (k SYMBOL, px DOUBLE, sz LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();

            // Sequence WITH BASE base2 and a stale non-base-change ALTER ... AS against base, then remove viewState before WAL apply
            final TableToken mvToken = engine.verifyTableName("mv");
            final MatViewState state = viewState("mv");
            state.setOnAlterValidatedForTesting(() -> {
                try {
                    execute("ALTER MATERIALIZED VIEW mv WITH BASE base2 AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz FROM base2 SAMPLE BY 1h)");
                } catch (SqlException e) {
                    throw new RuntimeException(e);
                }
            });
            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, min(px) AS px, sum(sz) AS sz FROM base SAMPLE BY 1h)");
            engine.getMatViewStateStore().removeViewState(mvToken);

            // Applies WITH BASE base2 AND skips the stale base event, both with state == null
            drainWalQueue();
            final MatViewDefinition def = engine.getDependentViewGraph().getViewDefinition(mvToken);
            Assert.assertNotNull(def);
            Assert.assertEquals("base2", def.getBaseTableName());
            Assert.assertTrue(def.getSqlDefinitionSeqTxn() >= 0);
        });
    }

    @Test
    public void testConcurrentMultiThreadedBarrierDdlAndRefresh() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            final String sqlPlain = "SELECT ts, k, last(px) AS px, sum(sz) AS sz FROM base SAMPLE BY 1h";
            final String sqlExtra = "SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS extra_q FROM base SAMPLE BY 1h";
            final int threadCount = 4;
            final CyclicBarrier barrier = new CyclicBarrier(threadCount);
            final AtomicBoolean stopped = new AtomicBoolean();
            final AtomicReference<Throwable> failure = new AtomicReference<>();

            final Thread ddlThread = new Thread(() -> {
                try (SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, 1)) {
                    barrier.await();
                    for (int i = 0; i < 15; i++) {
                        try {
                            engine.execute("ALTER MATERIALIZED VIEW mv ADD COLUMN extra_" + i + " INT", ctx);
                        } catch (SqlException | CairoException ignored) {
                        }
                        if (i % 2 == 0) {
                            try {
                                engine.execute("ALTER MATERIALIZED VIEW mv DROP COLUMN extra_" + i, ctx);
                            } catch (SqlException | CairoException ignored) {
                            }
                        }
                    }
                } catch (Throwable th) {
                    failure.compareAndSet(null, th);
                } finally {
                    Path.clearThreadLocals();
                    Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                }
            }, "m1-ddl");

            final Thread alterThread = new Thread(() -> {
                try (SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, 1)) {
                    barrier.await();
                    for (int i = 0; i < 15; i++) {
                        try {
                            final String sql = (i % 2 == 0) ? sqlExtra : sqlPlain;
                            engine.execute("ALTER MATERIALIZED VIEW mv AS (" + sql + ")", ctx);
                        } catch (SqlException | CairoException ignored) {
                        }
                    }
                } catch (Throwable th) {
                    failure.compareAndSet(null, th);
                } finally {
                    Path.clearThreadLocals();
                    Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                }
            }, "m1-alter");

            final Thread ingestThread = new Thread(() -> {
                try (SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, 1)) {
                    barrier.await();
                    for (int i = 0; i < 20; i++) {
                        engine.execute("INSERT INTO base VALUES ('a', " + (10.0 + i) + ", " + i + ", '2024-01-01T0" + (i % 9) + ":10:00.000000Z')", ctx);
                    }
                } catch (Throwable th) {
                    failure.compareAndSet(null, th);
                } finally {
                    Path.clearThreadLocals();
                    Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                }
            }, "m1-ingest");

            final Thread workerThread = new Thread(() -> {
                try (MatViewRefreshJob refreshJob = createMatViewRefreshJob(engine)) {
                    barrier.await();
                    while (!stopped.get()) {
                        drainWalQueue();
                        refreshJob.run();
                    }
                } catch (Throwable th) {
                    failure.compareAndSet(null, th);
                } finally {
                    Path.clearThreadLocals();
                    Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                }
            }, "m1-worker");

            ddlThread.start();
            alterThread.start();
            ingestThread.start();
            workerThread.start();
            ddlThread.join();
            alterThread.join();
            ingestThread.join();
            stopped.set(true);
            workerThread.join();

            if (failure.get() != null) {
                throw new AssertionError("concurrent thread failed", failure.get());
            }
            for (int i = 0; i < 4; i++) {
                drainWalAndMatViewQueues();
            }

            // Independent oracle check: compare materialized_views() against active SQL output columns and live TableReader metadata
            final MatViewState state = viewState("mv");
            Assert.assertNotNull(state.getColumnMappingSummary());
            final String activeSql = state.getViewDefinition().getMatViewSql();
            final String[] queryCols = sqlExtra.equals(activeSql)
                    ? new String[]{"ts", "k", "px", "sz", "extra_q"}
                    : new String[]{"ts", "k", "px", "sz"};
            final ObjList<String> liveViewCols = new ObjList<>();
            try (TableReader reader = engine.getReader("mv")) {
                for (int i = 0, n = reader.getMetadata().getColumnCount(); i < n; i++) {
                    if (reader.getMetadata().getColumnType(i) > -1) {
                        liveViewCols.add(reader.getMetadata().getColumnName(i));
                    }
                }
            }
            final StringSink expectedUnmapped = new StringSink();
            for (int i = 0, n = liveViewCols.size(); i < n; i++) {
                final String vc = liveViewCols.getQuick(i);
                boolean found = false;
                for (String qc : queryCols) {
                    if (Chars.equalsIgnoreCase(vc, qc)) {
                        found = true;
                        break;
                    }
                }
                if (!found) {
                    if (expectedUnmapped.length() > 0) {
                        expectedUnmapped.put(',');
                    }
                    expectedUnmapped.put(vc);
                }
            }
            final StringSink expectedIgnored = new StringSink();
            for (String qc : queryCols) {
                boolean found = false;
                for (int i = 0, n = liveViewCols.size(); i < n; i++) {
                    if (Chars.equalsIgnoreCase(qc, liveViewCols.getQuick(i))) {
                        found = true;
                        break;
                    }
                }
                if (!found) {
                    if (expectedIgnored.length() > 0) {
                        expectedIgnored.put(',');
                    }
                    expectedIgnored.put(qc);
                }
            }
            assertMapping("mv", expectedUnmapped.toString(), expectedIgnored.toString());
        });
    }

    @Test
    public void testAlterOperationDeepClonePreservesNonDefaultCompiledDefinitionSeqTxn() throws Exception {
        // Compiles ADD COLUMN z INT at a non-default applied sqlDefinitionSeqTxn (D1 >= 0, ignored col_a),
        // clears the summary to NULL at D1 via skipped ALTER ... AS + RESUME WAL FROM TRANSACTION,
        // then executes AlterOperation.deepClone(). Because deepClone() copies compiledMatViewDefinitionSeqTxn (D1),
        // updateColumnMappingSummaryOnAddColumn sees D1 <= D1 and publishes ("z", "col_a") from compiledSummary
        // instead of falling into Cross Case A (D1 > -1) and leaving the summary NULL.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS col_a FROM base SAMPLE BY 1h)");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "col_a");

            final long appliedDefSeqTxn = viewState("mv").getViewDefinition().getSqlDefinitionSeqTxn();
            Assert.assertTrue("expected non-default sqlDefinitionSeqTxn >= 0", appliedDefSeqTxn >= 0);

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery preparedAdd = compiler.compile("ALTER MATERIALIZED VIEW mv ADD COLUMN z INT", sqlExecutionContext);

                // Clear summary to NULL while keeping definitionSeqTxn == appliedDefSeqTxn via skipped ALTER ... AS
                execute("ALTER MATERIALIZED VIEW mv SUSPEND WAL");
                execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, min(px) AS px, sum(sz) AS sz, count() AS skipped_q FROM base SAMPLE BY 1h)");
                assertMapping("mv", "", "skipped_q");
                final TableToken mvToken = engine.verifyTableName("mv");
                final long lastTxn = engine.getTableSequencerAPI().lastTxn(mvToken);
                execute("ALTER MATERIALIZED VIEW mv RESUME WAL FROM TRANSACTION " + (lastTxn + 1));
                drainWalQueue();
                assertMappingUnknown("mv");

                final AlterOperation clonedAdd = preparedAdd.getAlterOperation().deepClone();
                clonedAdd.withContext(sqlExecutionContext);
                try (WalWriter walWriter = engine.getWalWriter(mvToken)) {
                    walWriter.apply(clonedAdd, true);
                }
                assertMapping("mv", "z", "col_a");
                drainWalQueue();
                assertMapping("mv", "z", "col_a");
                drainWalAndMatViewQueues();
                assertMapping("mv", "z", "col_a");
            }
        });
    }

    @Test
    public void testCompileReadOnlyAccessPreservesMappingInPreflightAndInsertAsSelect() throws Exception {
        // Injects CairoException.readOnlyAccess() (isAuthorizationError() == true) during compiler.compile()
        // in both preflightMaterialization() (FULL refresh) and insertAsSelect() (incremental refresh after ADD COLUMN),
        // verifying that isTransientColumnMappingError() preserves the existing valid mapping instead of clearing it to NULL.
        final AtomicBoolean throwReadOnlyOnCompile = new AtomicBoolean();
        final AtomicInteger compileHits = new AtomicInteger();
        assertMemoryLeak(() -> {
            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public boolean getSampleByDefaultAlignmentCalendar() {
                    if (throwReadOnlyOnCompile.get()) {
                        compileHits.incrementAndGet();
                        throw CairoException.readOnlyAccess();
                    }
                    return super.getSampleByDefaultAlignmentCalendar();
                }
            };
            try (
                    CairoEngine localEngine = new CairoEngine(cfg);
                    SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(localEngine, 1)
            ) {
                localEngine.load();
                localEngine.execute("CREATE TABLE base (k SYMBOL, px DOUBLE, sz LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                localEngine.execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, k, last(px) AS px, sum(sz) AS sz FROM base SAMPLE BY 1h) PARTITION BY DAY", ctx);
                localEngine.execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')", ctx);
                drainWalAndMatViewQueues(localEngine);
                assertMapping(localEngine, "mv", "", "");

                // 1. preflightMaterialization() (FULL refresh)
                compileHits.set(0);
                localEngine.execute("REFRESH MATERIALIZED VIEW mv FULL", ctx);
                throwReadOnlyOnCompile.set(true);
                try (MatViewRefreshJob job = createMatViewRefreshJob(localEngine)) {
                    while (compileHits.get() == 0 && job.run()) {
                    }
                } finally {
                    throwReadOnlyOnCompile.set(false);
                }
                Assert.assertEquals("expected readOnlyAccess to fire once in preflightMaterialization compile", 1, compileHits.get());
                assertMapping(localEngine, "mv", "", "");

                // Finish deferred FULL refresh cleanly so factory is cached again
                localEngine.execute("REFRESH MATERIALIZED VIEW mv FULL", ctx);
                drainWalAndMatViewQueues(localEngine);
                assertMapping(localEngine, "mv", "", "");

                // 2. insertAsSelect() (incremental refresh after ADD COLUMN invalidates cached copier metadataVersion)
                localEngine.execute("ALTER MATERIALIZED VIEW mv ADD COLUMN y INT", ctx);
                localEngine.execute("INSERT INTO base VALUES ('b', 20.0, 6, '2024-01-01T01:10:00.000000Z')", ctx);
                drainWalQueue(localEngine);
                assertMapping(localEngine, "mv", "y", "");

                compileHits.set(0);
                throwReadOnlyOnCompile.set(true);
                try (MatViewRefreshJob job = createMatViewRefreshJob(localEngine)) {
                    while (compileHits.get() == 0 && job.run()) {
                    }
                } finally {
                    throwReadOnlyOnCompile.set(false);
                }
                Assert.assertTrue("expected readOnlyAccess to fire in insertAsSelect compile", compileHits.get() > 0);
                assertMapping(localEngine, "mv", "y", "");

                // Recover cleanly once writable again
                localEngine.execute("REFRESH MATERIALIZED VIEW mv INCREMENTAL", ctx);
                drainWalAndMatViewQueues(localEngine);
                assertMapping(localEngine, "mv", "y", "");
            }
        });
    }

    @Test
    public void testGapAndBatchCommitRebuildCopierRacingConcurrentAlterAs() throws Exception {
        // Exercises both mid-refresh rebuildRecordToRowCopier sites (gap commit and batch-size commit)
        // when ALTER ... AS and ADD COLUMN run during the first commit seam, so the second commit advances
        // walWriter's metadataVersion to match cur.structureVersion while viewDefinition stays at old definitionSeqTxn.
        // Neither copier rebuild may clobber the newer ALTER ... AS mapping at the same structureVersion.
        assertMemoryLeak(() -> {
            // Part 1: gap-commit rebuildRecordToRowCopier (disjoint timestamp ranges, default batch size)
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            execute("INSERT INTO base VALUES ('a', 40.0, 8, '2024-01-02T00:10:00.000000Z')");
            drainWalQueue();
            execute("INSERT INTO base VALUES ('a', 50.0, 9, '2024-03-01T00:10:00.000000Z')");
            drainWalQueue();
            execute("INSERT INTO base VALUES ('a', 60.0, 10, '2024-05-01T00:10:00.000000Z')");
            drainWalQueue();

            final AtomicInteger gapCommits = new AtomicInteger();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnBatchCommittedForTesting(() -> {
                    if (gapCommits.incrementAndGet() == 1) {
                        try {
                            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS extra_q FROM base SAMPLE BY 1h)");
                            drainWalQueue();
                            execute("ALTER MATERIALIZED VIEW mv ADD COLUMN gap_col INT");
                        } catch (SqlException e) {
                            throw new RuntimeException(e);
                        }
                    }
                });
                drainMatViewQueue(job);
            }
            Assert.assertTrue("expected at least 2 gap commits so the second rebuilds the copier", gapCommits.get() >= 2);
            // Immediately after refresh finishes (before draining WAL/re-refresh), gap-commit rebuild must not have clobbered ("gap_col", "extra_q")
            assertMapping("mv", "gap_col", "extra_q");
            drainWalAndMatViewQueues();
            assertMapping("mv", "gap_col", "extra_q");

            // Part 2: batch-size-commit rebuildRecordToRowCopier (batchSize = 1, contiguous hours)
            final CairoConfiguration batchCfg = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public long getMatViewInsertAsSelectBatchSize() {
                    return 1;
                }
            };
            try (
                    CairoEngine localEngine = new CairoEngine(batchCfg);
                    SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(localEngine, 1)
            ) {
                localEngine.load();
                localEngine.execute("CREATE TABLE base (k SYMBOL, px DOUBLE, sz LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                localEngine.execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, k, last(px) AS px, sum(sz) AS sz FROM base SAMPLE BY 1h) PARTITION BY DAY", ctx);
                localEngine.execute("""
                        INSERT INTO base VALUES
                        ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z'),
                        ('a', 20.0, 6, '2024-01-01T01:10:00.000000Z'),
                        ('a', 30.0, 7, '2024-01-01T02:10:00.000000Z')
                        """, ctx);
                drainWalQueue(localEngine);

                final AtomicInteger batchCommits = new AtomicInteger();
                try (MatViewRefreshJob job = createMatViewRefreshJob(localEngine)) {
                    job.setOnBatchCommittedForTesting(() -> {
                        if (batchCommits.incrementAndGet() == 1) {
                            try {
                                localEngine.execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS batch_q FROM base SAMPLE BY 1h)", ctx);
                                drainWalQueue(localEngine);
                                localEngine.execute("ALTER MATERIALIZED VIEW mv ADD COLUMN batch_col INT", ctx);
                            } catch (SqlException e) {
                                throw new RuntimeException(e);
                            }
                        }
                    });
                    drainMatViewQueue(job);
                }
                Assert.assertTrue("expected at least 2 batch commits so the second rebuilds the copier", batchCommits.get() >= 2);
                assertMapping(localEngine, "mv", "batch_col", "batch_q");
                drainWalAndMatViewQueues(localEngine);
                assertMapping(localEngine, "mv", "batch_col", "batch_q");
            }
        });
    }

    @Test
    public void testGetRecordToRowCopierOomPreservesAndRuntimeExceptionClearsMapping() throws Exception {
        // Throws OutOfMemoryError and a non-CairoException RuntimeException from CairoConfiguration.getCopierType()
        // during getRecordToRowCopier() (non-keyed SAMPLE BY so compiler.compile() does not call getCopierType()).
        // OutOfMemoryError must preserve the existing valid mapping, whereas RuntimeException must clear it to NULL.
        final AtomicBoolean throwOom = new AtomicBoolean();
        final AtomicBoolean throwRuntime = new AtomicBoolean();
        final AtomicInteger copierHits = new AtomicInteger();
        assertMemoryLeak(() -> {
            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public int getCopierType() {
                    if (throwOom.get()) {
                        copierHits.incrementAndGet();
                        throw new OutOfMemoryError("injected copier oom");
                    }
                    if (throwRuntime.get()) {
                        copierHits.incrementAndGet();
                        throw new RuntimeException("injected non-cairo copier failure");
                    }
                    return super.getCopierType();
                }
            };
            try (
                    CairoEngine localEngine = new CairoEngine(cfg);
                    SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(localEngine, 1)
            ) {
                localEngine.load();
                localEngine.execute("CREATE TABLE base (px DOUBLE, sz LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                localEngine.execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, last(px) AS px, sum(sz) AS sz FROM base SAMPLE BY 1h) PARTITION BY DAY", ctx);
                localEngine.execute("INSERT INTO base VALUES (10.0, 5, '2024-01-01T00:10:00.000000Z')", ctx);
                drainWalAndMatViewQueues(localEngine);
                assertMapping(localEngine, "mv", "", "");

                // 1. Transient OutOfMemoryError in getRecordToRowCopier -> preserves existing valid mapping
                copierHits.set(0);
                localEngine.execute("REFRESH MATERIALIZED VIEW mv FULL", ctx);
                throwOom.set(true);
                try (MatViewRefreshJob job = createMatViewRefreshJob(localEngine)) {
                    while (copierHits.get() == 0 && job.run()) {
                    }
                } finally {
                    throwOom.set(false);
                }
                Assert.assertEquals("expected OutOfMemoryError once in getRecordToRowCopier", 1, copierHits.get());
                assertMapping(localEngine, "mv", "", "");
                drainWalQueue(localEngine);

                // Recover view via FULL refresh
                localEngine.execute("REFRESH MATERIALIZED VIEW mv FULL", ctx);
                drainWalAndMatViewQueues(localEngine);
                assertMapping(localEngine, "mv", "", "");

                // 2. Non-transient non-CairoException RuntimeException in getRecordToRowCopier -> clears mapping to NULL
                copierHits.set(0);
                localEngine.execute("REFRESH MATERIALIZED VIEW mv FULL", ctx);
                throwRuntime.set(true);
                try (MatViewRefreshJob job = createMatViewRefreshJob(localEngine)) {
                    while (copierHits.get() == 0 && job.run()) {
                    }
                } finally {
                    throwRuntime.set(false);
                }
                Assert.assertEquals("expected RuntimeException once in getRecordToRowCopier", 1, copierHits.get());
                assertMapping(localEngine, "mv", null, null);
                drainWalQueue(localEngine);

                // Recover view cleanly after disarming
                localEngine.execute("REFRESH MATERIALIZED VIEW mv FULL", ctx);
                drainWalAndMatViewQueues(localEngine);
                assertMapping(localEngine, "mv", "", "");
            }
        });
    }

    @Test
    public void testResumeValidateSqlRacingConcurrentDdl() throws Exception {
        // Races ALTER MATERIALIZED VIEW mv DROP COLUMN sz and ALTER MATERIALIZED VIEW mv AS (...)
        // inside MatViewSqlValidator.validate() during MatViewResume.validateSql() for succeeding,
        // compile-failing, and copier-failing RESUME. Verifies DROP COLUMN never observes pre-compile NULL
        // and neither succeeding nor failing RESUME overwrites a newer (D, V) mapping.
        assertMemoryLeak(() -> {
            // 1a. Succeeding RESUME + concurrent DROP COLUMN sz
            createBaseAndView();
            execute("INSERT INTO base VALUES ('a', 10.0, 5, '2024-01-01T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            engine.getMatViewStateStore().enqueueInvalidate(engine.verifyTableName("mv"), "invalidate for succeeding resume drop race");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            runResumeWithValidateHook("mv", () -> {
                final MatViewState state = viewState("mv");
                Assert.assertNotNull("DROP COLUMN must not observe pre-compile NULL", state.getColumnMappingSummary());
                execute("ALTER MATERIALIZED VIEW mv DROP COLUMN sz");
                final MatViewColumnMapping.Summary afterDrop = state.getColumnMappingSummary();
                Assert.assertNotNull(afterDrop);
                Assert.assertEquals("", afterDrop.getUnmappedViewColumns());
                Assert.assertEquals("sz", afterDrop.getIgnoredQueryColumns());
            }, null);
            assertMapping("mv", "", "sz");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "sz");

            // 1b. Succeeding RESUME + concurrent ALTER ... AS
            execute("DROP MATERIALIZED VIEW mv");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, k, last(px) AS px, sum(sz) AS sz FROM base SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            engine.getMatViewStateStore().enqueueInvalidate(engine.verifyTableName("mv"), "invalidate for succeeding resume alter race");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            runResumeWithValidateHook("mv", () -> execute(
                    "ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, max(px) AS px, sum(sz) AS sz, count() AS extra_q FROM base SAMPLE BY 1h)"
            ), null);
            assertMapping("mv", "", "extra_q");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "extra_q");

            // 2a. Compile-failing RESUME + concurrent DROP COLUMN sz
            execute("DROP MATERIALIZED VIEW mv");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, k, last(px) AS px, sum(sz) AS sz FROM base SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            execute("ALTER TABLE base DROP COLUMN px");
            drainWalQueue();
            engine.getMatViewStateStore().enqueueInvalidate(engine.verifyTableName("mv"), "invalidate for compile-fail resume drop race");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            runResumeWithValidateHook("mv", () -> {
                final MatViewState state = viewState("mv");
                Assert.assertNotNull("DROP COLUMN must not observe pre-compile NULL", state.getColumnMappingSummary());
                execute("ALTER MATERIALIZED VIEW mv DROP COLUMN sz");
                final MatViewColumnMapping.Summary afterDrop = state.getColumnMappingSummary();
                Assert.assertNotNull(afterDrop);
                Assert.assertEquals("", afterDrop.getUnmappedViewColumns());
                Assert.assertEquals("sz", afterDrop.getIgnoredQueryColumns());
            }, "materialized view SQL does not compile");
            assertMapping("mv", "", "sz");
            drainWalQueue();
            assertMapping("mv", "", "sz");

            // 2b. Compile-failing RESUME + concurrent ALTER ... AS
            execute("ALTER TABLE base ADD COLUMN px DOUBLE");
            drainWalQueue();
            execute("DROP MATERIALIZED VIEW mv");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, k, last(px) AS px, sum(sz) AS sz FROM base SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            execute("ALTER TABLE base DROP COLUMN px");
            drainWalQueue();
            engine.getMatViewStateStore().enqueueInvalidate(engine.verifyTableName("mv"), "invalidate for compile-fail resume alter race");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            runResumeWithValidateHook("mv", () -> execute(
                    "ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, sum(sz) AS sz, count() AS extra_q FROM base SAMPLE BY 1h)"
            ), "materialized view SQL does not compile");
            assertMapping("mv", "px", "extra_q");
            drainWalQueue();
            assertMapping("mv", "px", "extra_q");

            // 3a. Copier-failing RESUME + concurrent DROP COLUMN sz
            execute("ALTER TABLE base ADD COLUMN px DOUBLE");
            drainWalQueue();
            execute("DROP MATERIALIZED VIEW mv");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, k, last(px) AS px, sum(sz) AS sz FROM base SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            execute("ALTER TABLE base ALTER COLUMN px TYPE BOOLEAN");
            drainWalQueue();
            engine.getMatViewStateStore().enqueueInvalidate(engine.verifyTableName("mv"), "invalidate for copier-fail resume drop race");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            runResumeWithValidateHook("mv", () -> {
                final MatViewState state = viewState("mv");
                Assert.assertNotNull("DROP COLUMN must not observe pre-compile NULL", state.getColumnMappingSummary());
                execute("ALTER MATERIALIZED VIEW mv DROP COLUMN sz");
                final MatViewColumnMapping.Summary afterDrop = state.getColumnMappingSummary();
                Assert.assertNotNull(afterDrop);
                Assert.assertEquals("", afterDrop.getUnmappedViewColumns());
                Assert.assertEquals("sz", afterDrop.getIgnoredQueryColumns());
            }, "does not match the view's columns");
            assertMapping("mv", "", "sz");
            drainWalQueue();
            assertMapping("mv", "", "sz");

            // 3b. Copier-failing RESUME + concurrent ALTER ... AS
            execute("ALTER TABLE base ALTER COLUMN px TYPE DOUBLE");
            drainWalQueue();
            execute("DROP MATERIALIZED VIEW mv");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, k, last(px) AS px, sum(sz) AS sz FROM base SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            execute("ALTER TABLE base ALTER COLUMN px TYPE BOOLEAN");
            drainWalQueue();
            engine.getMatViewStateStore().enqueueInvalidate(engine.verifyTableName("mv"), "invalidate for copier-fail resume alter race");
            drainWalAndMatViewQueues();
            assertMapping("mv", "", "");

            runResumeWithValidateHook("mv", () -> execute(
                    "ALTER MATERIALIZED VIEW mv AS (SELECT ts, k, sum(sz) AS sz, count() AS extra_q FROM base SAMPLE BY 1h)"
            ), "does not match the view's columns");
            assertMapping("mv", "px", "extra_q");
            drainWalQueue();
            assertMapping("mv", "px", "extra_q");
        });
    }

    private void runResumeWithValidateHook(String viewName, TestUtils.CheckedRunnable duringValidate, String expectedErrorSubstring) throws Exception {
        final AtomicBoolean fired = new AtomicBoolean();
        try (SqlExecutionContextImpl hookedCtx = new SqlExecutionContextImpl(engine, 1) {
            @Override
            public void setViewSqlCompile(boolean isViewSqlCompile) {
                super.setViewSqlCompile(isViewSqlCompile);
                if (isViewSqlCompile && fired.compareAndSet(false, true)) {
                    try {
                        duringValidate.run();
                    } catch (RuntimeException e) {
                        throw e;
                    } catch (Throwable th) {
                        throw new RuntimeException(th);
                    }
                }
            }
        }) {
            hookedCtx.with(engine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext());
            if (expectedErrorSubstring == null) {
                engine.execute("REFRESH MATERIALIZED VIEW " + viewName + " RESUME SKIP BACKLOG", hookedCtx);
            } else {
                try {
                    engine.execute("REFRESH MATERIALIZED VIEW " + viewName + " RESUME SKIP BACKLOG", hookedCtx);
                    Assert.fail("expected RESUME to fail with: " + expectedErrorSubstring);
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), expectedErrorSubstring);
                }
            }
        }
        Assert.assertTrue("expected validate hook to fire during MatViewResume.validateSql()", fired.get());
    }

    private void assertMapping(String viewName, String expectedUnmapped, String expectedIgnored) throws Exception {
        assertMapping(engine, viewName, expectedUnmapped, expectedIgnored);
    }

    private void assertMapping(CairoEngine targetEngine, String viewName, String expectedUnmapped, String expectedIgnored) throws Exception {
        final String expected = "unmapped_view_columns\tignored_query_columns\tunmapped_is_null\tignored_is_null\n"
                + (expectedUnmapped != null ? expectedUnmapped : "") + '\t'
                + (expectedIgnored != null ? expectedIgnored : "") + '\t'
                + (expectedUnmapped == null) + '\t'
                + (expectedIgnored == null) + '\n';
        try (SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(targetEngine, 1)) {
            assertQuery("SELECT unmapped_view_columns, ignored_query_columns, "
                    + "unmapped_view_columns IS NULL unmapped_is_null, "
                    + "ignored_query_columns IS NULL ignored_is_null "
                    + "FROM materialized_views() WHERE view_name = '" + viewName + "'")
                    .withEngine(targetEngine)
                    .withContext(ctx)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(expected);
        }
    }

    private void assertMappingUnknown(String viewName) throws Exception {
        assertMapping(viewName, null, null);
    }

    private void createBaseAndView() throws Exception {
        execute("CREATE TABLE base (k SYMBOL, px DOUBLE, sz LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, k, last(px) AS px, sum(sz) AS sz FROM base SAMPLE BY 1h) PARTITION BY DAY");
    }

    private MatViewState viewState(String viewName) {
        final TableToken token = engine.verifyTableName(viewName);
        final MatViewState state = engine.getMatViewStateStore().getViewState(token);
        Assert.assertNotNull(state);
        return state;
    }
}
