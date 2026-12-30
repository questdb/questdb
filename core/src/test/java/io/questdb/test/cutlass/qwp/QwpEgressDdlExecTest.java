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

package io.questdb.test.cutlass.qwp;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.DefaultDdlListener;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Os;
import io.questdb.std.str.Path;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Round-trip tests for non-SELECT statements over QWP egress. The server
 * compiles the SQL, executes it, and replies with {@code EXEC_DONE(op_type,
 * rows_affected)}. The client surfaces it as {@link QwpColumnBatchHandler#onExecDone}.
 * <p>
 * Covers:
 * <ul>
 *   <li>pure DDL: CREATE TABLE, DROP, RENAME, TRUNCATE, ALTER COLUMN ADD;</li>
 *   <li>data-modifying: INSERT (with row count), UPDATE (with row count);</li>
 *   <li>parse-time-executed: SET, BEGIN / COMMIT / ROLLBACK, CHECKPOINT,
 *       REFRESH MATERIALIZED VIEW, WAL SUSPEND / RESUME, VACUUM;</li>
 *   <li>statements without a row count (pure DDL, parse-time-executed) report
 *       0 rows affected, never a negative sentinel;</li>
 *   <li>error paths: a malformed DDL bubbles up as QUERY_ERROR, a SELECT
 *       handler that only implements onBatch / onEnd still works for
 *       backwards compatibility;</li>
 *   <li>state isolation: DDL during one connection is visible to a second
 *       client on a subsequent connection.</li>
 * </ul>
 */
public class QwpEgressDdlExecTest extends AbstractQwpBootstrapTest {

    @Before
    public void setUp() {
        super.setUp();
        TestUtils.unchecked(() -> createDummyConfiguration());
        dbPath.parent().$();
    }

    @Test
    public void testAlterColumnAdd() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startFragmented()) {
                serverMain.execute("CREATE TABLE alt(x LONG, ts TIMESTAMP) "
                        + "TIMESTAMP(ts) PARTITION BY DAY WAL");
                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                        "ws::addr=127.0.0.1:" + HTTP_PORT + ";")) {
                    client.connect();
                    short opType = executeDdl(client, "ALTER TABLE alt ADD COLUMN y DOUBLE");
                    Assert.assertEquals(CompiledQuery.ALTER, opType);
                    serverMain.awaitTable("alt");
                    // Verify the column is actually there via a SELECT. Schema: x, ts, y.
                    final int[] colCount = {0};
                    client.execute("SELECT * FROM alt", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            colCount[0] = batch.getColumnCount();
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            Assert.fail("unexpected error: " + message);
                        }
                    });
                    Assert.assertEquals(3, colCount[0]);
                }
            }
        });
    }

    @Test
    public void testCreateAndDropTable() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain ignored = startFragmented()) {
                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                        "ws::addr=127.0.0.1:" + HTTP_PORT + ";")) {
                    client.connect();
                    Assert.assertEquals(
                            CompiledQuery.CREATE_TABLE,
                            executeDdl(client, "CREATE TABLE newt(x LONG, s SYMBOL, ts TIMESTAMP) "
                                    + "TIMESTAMP(ts) PARTITION BY DAY WAL")
                    );
                    // Insert so we know the table is usable.
                    ExecResult insert = executeExec(client,
                            "INSERT INTO newt VALUES (1, 'a', 1::TIMESTAMP), (2, 'b', 2::TIMESTAMP)");
                    Assert.assertEquals(CompiledQuery.INSERT, insert.opType);
                    Assert.assertEquals(2L, insert.rowsAffected);
                    // Drop it.
                    Assert.assertEquals(
                            CompiledQuery.DROP,
                            executeDdl(client, "DROP TABLE newt")
                    );
                }
            }
        });
    }

    @Test
    public void testDdlStateVisibleToLaterConnection() throws Exception {
        // Connection-isolated only in terms of dict state; TABLE-level changes
        // are globally visible. Verify a CREATE done on c1 shows up on c2.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startFragmented()) {
                try (QwpQueryClient c1 = QwpQueryClient.fromConfig(
                        "ws::addr=127.0.0.1:" + HTTP_PORT + ";")) {
                    c1.connect();
                    executeDdl(c1, "CREATE TABLE cross_conn(x LONG, ts TIMESTAMP) "
                            + "TIMESTAMP(ts) PARTITION BY DAY WAL");
                    Assert.assertEquals(
                            2L,
                            executeExec(c1, "INSERT INTO cross_conn VALUES (100, 1::TIMESTAMP), (200, 2::TIMESTAMP)").rowsAffected
                    );
                }
                serverMain.awaitTable("cross_conn");

                final long[] sum = {0};
                try (QwpQueryClient c2 = QwpQueryClient.fromConfig(
                        "ws::addr=127.0.0.1:" + HTTP_PORT + ";")) {
                    c2.connect();
                    c2.execute("SELECT x FROM cross_conn", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            for (int r = 0; r < batch.getRowCount(); r++) {
                                sum[0] += batch.getLongValue(0, r);
                            }
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            Assert.fail("unexpected error: " + message);
                        }
                    });
                }
                Assert.assertEquals(300L, sum[0]);
            }
        });
    }

    @Test
    public void testDropLiveViewAndDropAll() throws Exception {
        // DROP LIVE VIEW and DROP ALL over QWP egress execute via the live-view refresh fencing path
        // without holding roleSwitchReadLock, and still report CompiledQuery.DROP and drop the objects.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startFragmented()) {
                final CairoEngine engine = serverMain.getEngine();
                final AtomicInteger dropStartedCount = new AtomicInteger();
                final AtomicInteger readLockCountDuringDrop = new AtomicInteger(-1);
                engine.setDdlListener(new DefaultDdlListener() {
                    @Override
                    public void onTableOrViewOrMatViewDropStarted(CharSequence name) {
                        dropStartedCount.incrementAndGet();
                        readLockCountDuringDrop.set(engine.getRoleSwitchReadLockCount());
                    }
                });

                serverMain.execute("CREATE TABLE lv_base (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.execute("""
                        CREATE LIVE VIEW qwp_lv FLUSH EVERY 1s START FROM NOW AS (
                            SELECT ts, x, count(*) OVER (PARTITION BY x ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rn
                            FROM lv_base
                        )""");
                serverMain.awaitTable("lv_base");

                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                        "ws::addr=127.0.0.1:" + HTTP_PORT + ";")) {
                    client.connect();

                    Assert.assertEquals(CompiledQuery.DROP, executeDdl(client, "DROP LIVE VIEW qwp_lv"));
                    Assert.assertNull(engine.getTableTokenIfExists("qwp_lv"));
                    Assert.assertEquals(1, dropStartedCount.get());
                    Assert.assertEquals(0, readLockCountDuringDrop.get());

                    serverMain.execute("""
                            CREATE LIVE VIEW qwp_lv2 FLUSH EVERY 1s START FROM NOW AS (
                                SELECT ts, x, count(*) OVER (PARTITION BY x ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rn
                                FROM lv_base
                            )""");
                    dropStartedCount.set(0);
                    readLockCountDuringDrop.set(-1);

                    Assert.assertEquals(CompiledQuery.DROP, executeDdl(client, "DROP ALL"));
                    Assert.assertNull(engine.getTableTokenIfExists("qwp_lv2"));
                    Assert.assertNull(engine.getTableTokenIfExists("lv_base"));
                    Assert.assertEquals(2, dropStartedCount.get());
                    Assert.assertEquals(0, readLockCountDuringDrop.get());
                }
            }
        });
    }

    @Test
    public void testInsertAsSelectRetriesAfterSchemaChange() throws Exception {
        assertInsertRetriesAfterSchemaChange(
                "INSERT INTO retry_insert(x) SELECT x FROM long_sequence(3)",
                CompiledQuery.INSERT_AS_SELECT
        );
    }

    @Test
    public void testInsertReportsRowsAffected() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startFragmented()) {
                serverMain.execute("CREATE TABLE ins(x LONG, s VARCHAR, ts TIMESTAMP) "
                        + "TIMESTAMP(ts) PARTITION BY DAY WAL");
                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                        "ws::addr=127.0.0.1:" + HTTP_PORT + ";")) {
                    client.connect();
                    // Single-row insert.
                    ExecResult r1 = executeExec(client, "INSERT INTO ins VALUES (1, 'a', 1::TIMESTAMP)");
                    Assert.assertEquals(CompiledQuery.INSERT, r1.opType);
                    Assert.assertEquals(1L, r1.rowsAffected);
                    // Three-row multi-row VALUES.
                    ExecResult r2 = executeExec(client,
                            "INSERT INTO ins VALUES (2, 'b', 2::TIMESTAMP), (3, 'c', 3::TIMESTAMP), (4, 'd', 4::TIMESTAMP)");
                    Assert.assertEquals(3L, r2.rowsAffected);
                    // INSERT-AS-SELECT: pulls from long_sequence, inserts 5 rows.
                    ExecResult r3 = executeExec(client,
                            "INSERT INTO ins SELECT x, 'v_' || x::STRING, x::TIMESTAMP FROM long_sequence(5)");
                    Assert.assertEquals(CompiledQuery.INSERT_AS_SELECT, r3.opType);
                    Assert.assertEquals(5L, r3.rowsAffected);
                }
            }
        });
    }

    @Test
    public void testInsertValuesRetriesAfterSchemaChange() throws Exception {
        assertInsertRetriesAfterSchemaChange(
                "INSERT INTO retry_insert(x) VALUES (1), (2), (3)",
                CompiledQuery.INSERT
        );
    }

    @Test
    public void testMalformedDdlSurfacesQueryError() throws Exception {
        // A SQL error during compile should come back as QUERY_ERROR, not
        // EXEC_DONE. Verifies the error path still works after the DDL split.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain ignored = startFragmented()) {
                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                        "ws::addr=127.0.0.1:" + HTTP_PORT + ";")) {
                    client.connect();
                    final String[] errorMsg = {null};
                    final byte[] errorStatus = {0};
                    client.execute("CREATE TABLE !!!bad", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            Assert.fail("unexpected batch");
                        }

                        @Override
                        public void onEnd(long totalRows) {
                            Assert.fail("unexpected end");
                        }

                        @Override
                        public void onError(byte status, String message) {
                            errorStatus[0] = status;
                            errorMsg[0] = message;
                        }

                        @Override
                        public void onExecDone(short opType, long rowsAffected) {
                            Assert.fail("unexpected execDone for malformed DDL");
                        }
                    });
                    Assert.assertNotNull(errorMsg[0]);
                    // STATUS_PARSE_ERROR == 0x05.
                    Assert.assertEquals((byte) 0x05, errorStatus[0]);
                }
            }
        });
    }

    @Test
    public void testParseTimeExecutedStatements() throws Exception {
        // Statements that the compiler executes at parse time, and the PG
        // compatibility no-ops, still come back as EXEC_DONE with their op_type.
        // They carry no row count, so they must report 0 rows affected:
        // rows_affected is an unsigned varint, and a negative count reaches
        // clients that decode it as u64 as 2^64 - 1 (the Go client rejects
        // the frame outright).
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startFragmented()) {
                serverMain.execute("CREATE TABLE pt(x LONG, ts TIMESTAMP) "
                        + "TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.execute("INSERT INTO pt VALUES (1, 1::TIMESTAMP), (2, 2::TIMESTAMP), (3, 3::TIMESTAMP)");
                serverMain.execute("CREATE MATERIALIZED VIEW pt_mv AS (SELECT ts, count() cnt FROM pt SAMPLE BY 1d)");
                serverMain.awaitTable("pt");
                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                        "ws::addr=127.0.0.1:" + HTTP_PORT + ";")) {
                    client.connect();
                    // executeDdl asserts 0 rows affected for each statement.
                    Assert.assertEquals(CompiledQuery.SET, executeDdl(client, "SET application_name = 'qwp'"));
                    Assert.assertEquals(CompiledQuery.SET, executeDdl(client, "RESET ALL"));
                    Assert.assertEquals(CompiledQuery.BEGIN, executeDdl(client, "BEGIN"));
                    Assert.assertEquals(CompiledQuery.COMMIT, executeDdl(client, "COMMIT"));
                    Assert.assertEquals(CompiledQuery.ROLLBACK, executeDdl(client, "ROLLBACK"));
                    Assert.assertEquals(CompiledQuery.DEALLOCATE, executeDdl(client, "DEALLOCATE qwp_stmt"));
                    // The server rejects CHECKPOINT CREATE on Windows, which lacks the sync()
                    // system call it relies on. CHECKPOINT RELEASE needs no prior CREATE, so it
                    // runs on every platform.
                    if (!Os.isWindows()) {
                        Assert.assertEquals(CompiledQuery.CHECKPOINT_CREATE, executeDdl(client, "CHECKPOINT CREATE"));
                    }
                    Assert.assertEquals(CompiledQuery.CHECKPOINT_RELEASE, executeDdl(client, "CHECKPOINT RELEASE"));
                    Assert.assertEquals(
                            CompiledQuery.REFRESH_MAT_VIEW,
                            executeDdl(client, "REFRESH MATERIALIZED VIEW pt_mv FULL")
                    );
                    Assert.assertEquals(CompiledQuery.TABLE_SUSPEND, executeDdl(client, "ALTER TABLE pt SUSPEND WAL"));
                    Assert.assertEquals(CompiledQuery.TABLE_RESUME, executeDdl(client, "ALTER TABLE pt RESUME WAL"));
                    Assert.assertEquals(CompiledQuery.VACUUM, executeDdl(client, "VACUUM TABLE pt"));
                    Assert.assertEquals(CompiledQuery.TRUNCATE, executeDdl(client, "TRUNCATE TABLE pt"));
                    serverMain.awaitTable("pt");
                    // Verify the rows are actually gone.
                    final int[] count = {0};
                    client.execute("SELECT x FROM pt", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            count[0] += batch.getRowCount();
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            Assert.fail("unexpected error: " + message);
                        }
                    });
                    Assert.assertEquals(0, count[0]);
                }
            }
        });
    }

    @Test
    public void testReadOnlyServerRefusesCreateAndDrop() throws Exception {
        // CREATE and DROP over QWP egress must be gated by ReadOnlyStatementGate on a read-only server,
        // matching HTTP /exec and pg-wire.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startFragmented()) {
                serverMain.execute("CREATE TABLE ro_tab(x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.awaitTable("ro_tab");
            }
            try (final TestServerMain ignored = startFragmented(
                    PropertyKey.READ_ONLY_INSTANCE.getEnvVarName(), "true"
            )) {
                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                        "ws::addr=127.0.0.1:" + HTTP_PORT + ";")) {
                    client.connect();
                    for (String sql : new String[]{
                            "DROP TABLE ro_tab",
                            "CREATE TABLE ro_new(x LONG)"
                    }) {
                        final AtomicReference<String> errorMsg = new AtomicReference<>();
                        client.execute(sql, new QwpColumnBatchHandler() {
                            @Override
                            public void onBatch(QwpColumnBatch batch) {
                                Assert.fail("unexpected batch for " + sql);
                            }

                            @Override
                            public void onEnd(long totalRows) {
                                Assert.fail("unexpected end for " + sql);
                            }

                            @Override
                            public void onError(byte status, String message) {
                                errorMsg.set(message);
                            }

                            @Override
                            public void onExecDone(short opType, long rowsAffected) {
                                Assert.fail("read-only server must refuse: " + sql);
                            }
                        });
                        Assert.assertNotNull("expected read-only error for " + sql, errorMsg.get());
                        TestUtils.assertContains(errorMsg.get(), "read-only");
                    }
                }
            }
        });
    }

    @Test
    public void testRenameTable() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startFragmented()) {
                serverMain.execute("CREATE TABLE r_old(x LONG, ts TIMESTAMP) "
                        + "TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.execute("INSERT INTO r_old VALUES (42, 1::TIMESTAMP)");
                serverMain.awaitTable("r_old");
                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                        "ws::addr=127.0.0.1:" + HTTP_PORT + ";")) {
                    client.connect();
                    Assert.assertEquals(
                            CompiledQuery.RENAME_TABLE,
                            executeDdl(client, "RENAME TABLE r_old TO r_new")
                    );
                    serverMain.awaitTable("r_new");
                    final long[] observed = {0};
                    client.execute("SELECT x FROM r_new", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            for (int r = 0; r < batch.getRowCount(); r++) {
                                observed[0] += batch.getLongValue(0, r);
                            }
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            Assert.fail("unexpected error: " + message);
                        }
                    });
                    Assert.assertEquals(42L, observed[0]);
                }
            }
        });
    }

    @Test
    public void testUpdateFromViewRedefinedDuringStatementClosesStalePlan() throws Exception {
        // Egress compiles the UPDATE against the old view body. The view changes before the plan
        // opens its cursor, so egress compiles the statement again. It has to close the first
        // plan, and the rows have to come from the new body.
        assertUpdateClosesStalePlanAfterViewRedefined(
                "UPDATE upd SET w = vw.v FROM vw WHERE upd.k = vw.k",
                """
                        k\tw
                        1\t110
                        2\t120
                        3\t130
                        """
        );
    }

    @Test
    public void testUpdateReportsRowsAffected() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startFragmented()) {
                // Non-WAL: UPDATE's rowsAffected is the synchronous matched-row count
                // we assert on below. On a WAL table the number instead reflects the
                // count of WAL segments touched, not logical rows, and the real row
                // count only materialises after the apply job catches up -- different
                // enough to warrant skipping the WAL sweep for this one test.
                serverMain.execute("CREATE TABLE upd(ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
                serverMain.execute(
                        "INSERT INTO upd SELECT CAST((x - 1) * 1_000_000L AS TIMESTAMP), x " +
                                "FROM long_sequence(10)"
                );
                try (QwpQueryClient client = QwpQueryClient.fromConfig(
                        "ws::addr=127.0.0.1:" + HTTP_PORT + ";")) {
                    client.connect();
                    // UPDATE x = 999 WHERE x < 5 -- rows 1..4 (x in {1,2,3,4}).
                    ExecResult r = executeExec(client, "UPDATE upd SET x = 999 WHERE x < 5");
                    Assert.assertEquals(CompiledQuery.UPDATE, r.opType);
                    Assert.assertEquals(4L, r.rowsAffected);
                    // Verify via SELECT: four rows now have x=999.
                    final int[] nineHundredNinetyNineCount = {0};
                    client.execute("SELECT x FROM upd", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            for (int r2 = 0; r2 < batch.getRowCount(); r2++) {
                                if (batch.getLongValue(0, r2) == 999L) nineHundredNinetyNineCount[0]++;
                            }
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            Assert.fail("unexpected error: " + message);
                        }
                    });
                    Assert.assertEquals(4, nineHundredNinetyNineCount[0]);
                }
            }
        });
    }

    @Test
    public void testUpdateWhereSubQueryOnViewRedefinedDuringStatementClosesStalePlan() throws Exception {
        // As testUpdateFromViewRedefinedDuringStatementClosesStalePlan, with the view read by a
        // sub-query of the WHERE clause. The sub-query joins, so its plan holds native memory from
        // the moment the compiler builds it, with or without JIT. The old view body yields no
        // value above 100, which updates no row, and the new body updates all three.
        assertUpdateClosesStalePlanAfterViewRedefined(
                "UPDATE upd SET w = 1 WHERE w < (SELECT count() FROM vw JOIN src ON vw.k = src.k WHERE vw.v > 100)",
                """
                        k\tw
                        1\t1
                        2\t1
                        3\t1
                        """
        );
    }

    /**
     * Helper: runs a statement that carries no row count (DDL, or a statement
     * the compiler executes at parse time) and asserts the server reports 0
     * rows affected for it. Returns the op type so the test can assert against
     * a CompiledQuery constant.
     */
    private static short executeDdl(QwpQueryClient client, String sql) {
        ExecResult r = executeExec(client, sql);
        Assert.assertEquals("rows affected by [" + sql + ']', 0L, r.rowsAffected);
        return r.opType;
    }

    /**
     * Runs a non-SELECT and returns the op type + rows affected reported by
     * the server. Fails the test on any error or unexpected batch.
     */
    private static ExecResult executeExec(QwpQueryClient client, String sql) {
        final ExecResult result = new ExecResult();
        client.execute(sql, new QwpColumnBatchHandler() {
            @Override
            public void onBatch(QwpColumnBatch batch) {
                Assert.fail("unexpected batch for [" + sql + ']');
            }

            @Override
            public void onEnd(long totalRows) {
                Assert.fail("unexpected end for [" + sql + ']');
            }

            @Override
            public void onError(byte status, String message) {
                Assert.fail("unexpected error for [" + sql + "]: " + message);
            }

            @Override
            public void onExecDone(short opType, long rowsAffected) {
                result.completedCount++;
                result.opType = opType;
                result.rowsAffected = rowsAffected;
            }
        });
        return result;
    }

    private void assertInsertRetriesAfterSchemaChange(String insertSql, short expectedOpType) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (
                    TestServerMain serverMain = startFragmented(PropertyKey.HTTP_WORKER_COUNT.getEnvVarName(), "2");
                    QwpQueryClient insertClient = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";");
                    QwpQueryClient alterClient = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";");
                    ExecutorService executor = Executors.newSingleThreadExecutor()
            ) {
                insertClient.connect();
                alterClient.connect();
                executeDdl(alterClient, "CREATE TABLE retry_insert(x LONG)");
                final CountDownLatch compiled = new CountDownLatch(1);
                final CountDownLatch altered = new CountDownLatch(1);
                final AtomicBoolean isFirstMetadataReturn = new AtomicBoolean(true);
                final PoolListener previousListener = serverMain.getEngine().getPoolListener();
                serverMain.getEngine().setPoolListener((source, thread, token, event, segment, position) -> {
                    if (previousListener != null) {
                        previousListener.onEvent(source, thread, token, event, segment, position);
                    }
                    if (source == PoolListener.SRC_TABLE_METADATA
                            && event == PoolListener.EV_RETURN
                            && token != null
                            && "retry_insert".equals(token.getTableName())
                            && isFirstMetadataReturn.compareAndSet(true, false)) {
                        // The insert has captured this metadata version; change the schema before it gets a writer.
                        compiled.countDown();
                        try {
                            Assert.assertTrue("concurrent ALTER did not finish", altered.await(30, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                    }
                });
                try {
                    final Future<ExecResult> insert = executor.submit(() -> executeExec(insertClient, insertSql));
                    try {
                        Assert.assertTrue("insert compilation did not finish", compiled.await(30, TimeUnit.SECONDS));
                        Assert.assertEquals(
                                CompiledQuery.ALTER,
                                executeDdl(alterClient, "ALTER TABLE retry_insert ADD COLUMN added LONG")
                        );
                    } finally {
                        altered.countDown();
                    }
                    final ExecResult result = insert.get(30, TimeUnit.SECONDS);
                    Assert.assertEquals(1, result.completedCount);
                    Assert.assertEquals(expectedOpType, result.opType);
                    Assert.assertEquals(3, result.rowsAffected);
                    serverMain.assertSql(
                            "SELECT x, added FROM retry_insert ORDER BY x",
                            """
                                    x\tadded
                                    1\tnull
                                    2\tnull
                                    3\tnull
                                    """
                    );

                    final ExecResult next = executeExec(insertClient, insertSql);
                    Assert.assertEquals(1, next.completedCount);
                    Assert.assertEquals(expectedOpType, next.opType);
                    Assert.assertEquals(3, next.rowsAffected);
                    serverMain.assertSql(
                            "SELECT x, count() FROM retry_insert GROUP BY x ORDER BY x",
                            """
                                    x\tcount
                                    1\t2
                                    2\t2
                                    3\t2
                                    """
                    );
                } finally {
                    altered.countDown();
                    serverMain.getEngine().setPoolListener(previousListener);
                }
            }
        });
    }

    /**
     * Sends {@code updateSql} over egress while another session redefines the view it reads,
     * between the statement's compile and its execution. Egress takes the writer of the
     * statement's target only to execute a compiled plan, so the hook redefines the view the
     * first time the request takes that writer. Nothing here waits on time: the hook returns once
     * the concurrent {@code ALTER VIEW} has committed.
     */
    private void assertUpdateClosesStalePlanAfterViewRedefined(String updateSql, String expected) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (
                    TestServerMain serverMain = startFragmented();
                    QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";")
            ) {
                // A WAL table refuses to read another table in an UPDATE when the statement compiles.
                serverMain.execute("CREATE TABLE src (ts TIMESTAMP, k INT, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                serverMain.execute("CREATE TABLE upd (ts TIMESTAMP, k INT, w INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                serverMain.execute("""
                        INSERT INTO src VALUES
                        ('2024-01-01T00:00:00', 1, 10),
                        ('2024-01-02T00:00:00', 2, 20),
                        ('2024-01-03T00:00:00', 3, 30)
                        """);
                serverMain.execute("""
                        INSERT INTO upd VALUES
                        ('2024-01-01T00:00:00', 1, 0),
                        ('2024-01-02T00:00:00', 2, 0),
                        ('2024-01-03T00:00:00', 3, 0)
                        """);
                serverMain.execute("CREATE VIEW vw AS (SELECT k, v FROM src)");
                client.connect();

                final CairoEngine engine = serverMain.getEngine();
                final AtomicInteger writerGetCount = new AtomicInteger();
                final AtomicReference<Throwable> alterViewFailure = new AtomicReference<>();
                final PoolListener previousListener = engine.getPoolListener();
                engine.setPoolListener((source, thread, token, event, segment, position) -> {
                    if (previousListener != null) {
                        previousListener.onEvent(source, thread, token, event, segment, position);
                    }
                    if (source == PoolListener.SRC_WRITER
                            && (event == PoolListener.EV_GET || event == PoolListener.EV_CREATE)
                            && token != null
                            && "upd".equals(token.getTableName())
                            && writerGetCount.incrementAndGet() == 1) {
                        final Thread alterViewThread = new Thread(() -> {
                            try (SqlExecutionContext alterViewContext = TestUtils.createSqlExecutionCtx(engine)) {
                                engine.execute("ALTER VIEW vw AS (SELECT k, v + 100 AS v FROM src)", alterViewContext);
                            } catch (Throwable th) {
                                alterViewFailure.set(th);
                            } finally {
                                Path.clearThreadLocals();
                            }
                        });
                        alterViewThread.start();
                        try {
                            alterViewThread.join();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            alterViewFailure.compareAndSet(null, e);
                        }
                    }
                });
                try {
                    final ExecResult result = executeExec(client, updateSql);
                    Assert.assertEquals(1, result.completedCount);
                    Assert.assertEquals(CompiledQuery.UPDATE, result.opType);
                    Assert.assertEquals(3, result.rowsAffected);
                } finally {
                    engine.setPoolListener(previousListener);
                }
                if (alterViewFailure.get() != null) {
                    throw new AssertionError("concurrent ALTER VIEW failed", alterViewFailure.get());
                }
                // The stale plan took the writer once and the recompiled plan took it once more.
                Assert.assertEquals(2, writerGetCount.get());
                serverMain.assertSql("SELECT k, w FROM upd", expected);
            }
        });
    }

    private static final class ExecResult {
        int completedCount;
        short opType = -1;
        long rowsAffected = Long.MIN_VALUE;
    }
}
