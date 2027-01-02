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

package io.questdb.test.cairo.wal;

import io.questdb.PropertyKey;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;

/**
 * A power loss in NOSYNC can leave a sequencer log of zeros beside a table that has applied transactions. The log opens
 * as an empty one, so new transactions would get seqTxns that the table skips. The table refuses writers and keeps
 * everything else.
 */
public class LostSequencerLogTest extends AbstractBootstrapTest {
    private static final String COPY_ADVICE = "copy the rows into a new table, drop this one and rename the copy, "
            + "or use SUSPEND WAL and REBASE WAL, which needs cairo.wal.apply.suspended.write.denied=true";
    private static final String CREATE_ADVICE = "drop the view and create it again";
    private static final String[] DAMAGED_TABLES = {"t_copy", "t_drop", "t_rebase", "t_type"};
    private static final int ROW_COUNT = 5;

    @Before
    public void setUp() {
        super.setUp();
        TestUtils.unchecked(() -> createDummyConfiguration());
    }

    @Test
    public void testAdaptiveV1() throws Exception {
        testLostLog("adaptive", 0);
    }

    @Test
    public void testAdaptiveV2() throws Exception {
        testLostLog("adaptive", 2);
    }

    @Test
    public void testNosyncV1() throws Exception {
        testLostLog("nosync", 0);
    }

    @Test
    public void testNosyncV2() throws Exception {
        testLostLog("nosync", 2);
    }

    private static void assertRefused(TestServerMain server, String name, String sql, String advice) {
        final Throwable e = Assert.assertThrows(
                sql,
                Throwable.class,
                () -> server.getEngine().execute(sql, server.getSqlExecutionContext())
        );
        Assert.assertTrue(sql + ": " + e, e instanceof FlyweightMessageContainer);
        // TRUNCATE puts its own words in front.
        TestUtils.assertContains(
                ((FlyweightMessageContainer) e).getFlyweightMessage(),
                "the transaction log is empty, but the table has applied transactions, so new ones would not appear; "
                        + advice + " [table=" + server.getEngine().verifyTableName(name).getDirName() + ", appliedTxn=" + appliedTxn(name) + ']'
        );
    }

    private static int appliedTxn(String name) {
        return switch (name) {
            // two ALTER VIEW
            case "v" -> 2;
            default -> ROW_COUNT;
        };
    }

    private static void awaitCount(TestServerMain server, String table, int count) throws Exception {
        TestUtils.assertEventually(() -> server.assertSql("SELECT count() FROM " + table, "count\n" + count + '\n'));
    }

    private static void createTable(TestServerMain server, String name) {
        server.execute("CREATE TABLE " + name + " (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    private static void insert(TestServerMain server, String table, int x) {
        server.execute("INSERT INTO " + table + "(ts, x) VALUES (" + x + "_000_000, " + x + ')');
    }

    private static Path txnLog(String dir) {
        return Paths.get(root, "db", dir, "txn_seq", "_txnlog");
    }

    // Sets the count of transactions back, as when a power loss keeps an older header. V2 has its flush hint cleared.
    private static void writeMaxTxn(Path log, long maxTxn) throws IOException {
        try (FileChannel channel = FileChannel.open(log, StandardOpenOption.WRITE)) {
            channel.write(ByteBuffer.allocate(Long.BYTES).order(ByteOrder.LITTLE_ENDIAN).putLong(0, maxTxn), 4);
            channel.write(ByteBuffer.allocate(2 * Long.BYTES), 40);
        }
    }

    private static void zero(Path log) throws IOException {
        Files.write(log, new byte[(int) Files.size(log)]);
    }

    private void testLostLog(String commitMode, int partTxnCount) throws Exception {
        final String[] env = {
                PropertyKey.CAIRO_COMMIT_MODE.getEnvVarName(), commitMode,
                PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT.getEnvVarName(), String.valueOf(partTxnCount),
                PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED.getEnvVarName(), "true",
                // A live view retries for this long before it gives up.
                PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX_DURATION_MICROS.getEnvVarName(), "500000"
        };
        assertMemoryLeak(() -> {
            final Path[] lostLogs = new Path[DAMAGED_TABLES.length + 4];
            final Path shortLog;
            try (TestServerMain server = startWithEnvVariables(env)) {
                for (String name : DAMAGED_TABLES) {
                    createTable(server, name);
                }
                server.execute("CREATE TABLE t_ok (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
                createTable(server, "t_short");
                createTable(server, "t_new");
                server.execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, max(x) m FROM t_ok SAMPLE BY 1s) PARTITION BY DAY");
                server.execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS ("
                        + "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1_000 PRECEDING AND CURRENT ROW) n FROM t_ok)");
                server.execute("CREATE VIEW v AS (SELECT x FROM t_ok)");
                server.execute("ALTER VIEW v AS (SELECT x + 1 AS y FROM t_ok)");
                server.execute("ALTER VIEW v AS (SELECT x + 2 AS y FROM t_ok)");
                for (int i = 1; i <= ROW_COUNT; i++) {
                    for (String name : DAMAGED_TABLES) {
                        insert(server, name, i);
                    }
                    insert(server, "t_ok", i);
                    insert(server, "t_short", i);
                }
                for (String name : DAMAGED_TABLES) {
                    awaitCount(server, name, ROW_COUNT);
                }
                awaitCount(server, "t_ok", ROW_COUNT);
                awaitCount(server, "t_short", ROW_COUNT);
                awaitCount(server, "mv", ROW_COUNT);
                awaitCount(server, "lv", ROW_COUNT);
                TestUtils.assertEventually(() -> server.assertSql(
                        "SELECT count() FROM wal_tables() WHERE writerTxn < sequencerTxn",
                        "count\n0\n"
                ));

                int n = 0;
                for (String name : DAMAGED_TABLES) {
                    lostLogs[n++] = txnLog(server.getEngine().verifyTableName(name).getDirName());
                }
                for (String name : new String[]{"t_new", "mv", "lv", "v"}) {
                    lostLogs[n++] = txnLog(server.getEngine().verifyTableName(name).getDirName());
                }
                shortLog = txnLog(server.getEngine().verifyTableName("t_short").getDirName());
            }
            for (Path log : lostLogs) {
                zero(log);
            }
            writeMaxTxn(shortLog, ROW_COUNT - 1);

            try (TestServerMain server = startWithEnvVariables(env)) {
                for (String name : DAMAGED_TABLES) {
                    awaitCount(server, name, ROW_COUNT);
                    assertRefused(server, name, "INSERT INTO " + name + " VALUES (9_000_000, 9)", COPY_ADVICE);
                    assertRefused(server, name, "ALTER TABLE " + name + " ADD COLUMN y INT", COPY_ADVICE);
                    assertRefused(server, name, "UPDATE " + name + " SET x = 9", COPY_ADVICE);
                    assertRefused(server, name, "TRUNCATE TABLE " + name, COPY_ADVICE);
                    assertRefused(server, name, "RENAME TABLE " + name + " TO other", COPY_ADVICE);
                    awaitCount(server, name, ROW_COUNT);
                }

                // The definition of a view is a transaction, too.
                assertRefused(server, "v", "ALTER VIEW v AS (SELECT x + 3 AS y FROM t_ok)", CREATE_ADVICE);
                server.assertSql("SELECT max(y) FROM v", "max\n" + (ROW_COUNT + 2) + '\n');
                server.execute("DROP VIEW v");
                server.execute("CREATE VIEW v AS (SELECT x + 3 AS y FROM t_ok)");
                server.execute("ALTER VIEW v AS (SELECT x + 4 AS y FROM t_ok)");
                server.assertSql("SELECT max(y) FROM v", "max\n" + (ROW_COUNT + 4) + '\n');

                // A table without transactions has lost none.
                insert(server, "t_new", 1);
                awaitCount(server, "t_new", 1);
                // A log that has kept transactions opens as before.
                insert(server, "t_short", 6);
                insert(server, "t_short", 7);
                awaitCount(server, "t_short", ROW_COUNT + 1);

                // The other tables, and what the whole database does.
                insert(server, "t_ok", 6);
                awaitCount(server, "t_ok", ROW_COUNT + 1);
                server.execute("CHECKPOINT CREATE");
                server.execute("CHECKPOINT RELEASE");

                // The view can't write its state, so materialized_views() still has the last one that it wrote.
                final MatViewState state = server.getEngine().getMatViewStateStore().getViewState(server.getEngine().verifyTableName("mv"));
                TestUtils.assertEventually(() -> Assert.assertTrue(state.isInvalid()));
                TestUtils.assertContains(state.getInvalidationReasonForReport(), "the transaction log is empty");
                TestUtils.assertEventually(() -> server.assertSql("SELECT view_status FROM live_views()", "view_status\ninvalid\n"));
                server.execute("DROP LIVE VIEW lv");
                server.execute("DROP MATERIALIZED VIEW mv");
                server.execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, max(x) m FROM t_ok SAMPLE BY 1s) PARTITION BY DAY");
                awaitCount(server, "mv", ROW_COUNT + 1);

                // The ways out.
                createTable(server, "t_copy2");
                server.execute("INSERT INTO t_copy2 SELECT * FROM t_copy");
                server.execute("DROP TABLE t_copy");
                server.execute("RENAME TABLE t_copy2 TO t_copy");
                server.execute("DROP TABLE t_drop");
                createTable(server, "t_drop");
                server.execute("ALTER TABLE t_rebase SUSPEND WAL");
                server.execute("ALTER TABLE t_rebase REBASE WAL");
                server.execute("ALTER TABLE t_type SET TYPE BYPASS WAL");
                insert(server, "t_copy", 6);
                insert(server, "t_drop", 1);
                insert(server, "t_rebase", 6);
                awaitCount(server, "t_copy", ROW_COUNT + 1);
                awaitCount(server, "t_drop", 1);
                awaitCount(server, "t_rebase", ROW_COUNT + 1);
            }

            try (TestServerMain server = startWithEnvVariables(env)) {
                insert(server, "t_type", 6);
                awaitCount(server, "t_type", ROW_COUNT + 1);
                server.execute("ALTER TABLE t_type SET TYPE WAL");
            }
            try (TestServerMain server = startWithEnvVariables(env)) {
                for (String name : new String[]{"t_copy", "t_rebase", "t_type"}) {
                    insert(server, name, 7);
                    awaitCount(server, name, ROW_COUNT + 2);
                }
                insert(server, "t_drop", 2);
                awaitCount(server, "t_drop", 2);
            }
        });
    }
}
