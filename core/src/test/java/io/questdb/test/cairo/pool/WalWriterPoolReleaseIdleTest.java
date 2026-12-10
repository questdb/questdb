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

package io.questdb.test.cairo.pool;

import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.cairo.wal.ViewWalWriter;
import io.questdb.cairo.wal.WalLocker;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * {@code CairoEngine.releaseIdleWalWriters()} closes the WAL writers that sit idle in the WAL writer pools, which
 * frees the locks of their WALs, and leaves the writers in use with their holders.
 */
public class WalWriterPoolReleaseIdleTest extends AbstractCairoTest {
    // 2024-01-01T00:00:00Z and 2024-01-02T00:00:00Z
    private static final long TS_1 = 1_704_067_200_000_000L;
    private static final long TS_2 = 1_704_153_600_000_000L;

    @Test
    public void testReleaseIdleWalWritersClosesIdleViewWalWriter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (x INT)");
            execute("CREATE VIEW v AS (SELECT x FROM base)");
            final TableToken viewToken = engine.verifyTableName("v");
            final WalLocker walLocker = engine.getWalLocker();

            final int walId;
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                walId = writer.getWalId();
                writer.replaceViewDefinition("SELECT x FROM base WHERE x > 0", dependencies(), ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
            }
            Assert.assertTrue(walLocker.isWalLocked(viewToken, walId));

            engine.releaseIdleWalWriters();

            Assert.assertFalse(walLocker.isWalLocked(viewToken, walId));
            // the pool closed the writer, so it opens a new one, on the next WAL
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                Assert.assertEquals(walId + 1, writer.getWalId());
            }
        });
    }

    @Test
    public void testReleaseIdleWalWritersClosesIdleWalWriter() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final TableToken token = engine.verifyTableName("t");
            final WalLocker walLocker = engine.getWalLocker();

            try (WalWriter writer = engine.getWalWriter(token)) {
                Assert.assertEquals(1, writer.getWalId());
                appendRow(writer, TS_1, 1);
            }
            Assert.assertTrue(walLocker.isWalLocked(token, 1));

            engine.releaseIdleWalWriters();

            Assert.assertFalse(walLocker.isWalLocked(token, 1));
            // the pool closed the writer, so it opens a new one, on the next WAL
            try (WalWriter writer = engine.getWalWriter(token)) {
                Assert.assertEquals(2, writer.getWalId());
                appendRow(writer, TS_2, 2);
            }
            drainWalQueue();
            assertQuery("SELECT * FROM t").timestamp("ts").expectSize().returns("""
                    x\tts
                    1\t2024-01-01T00:00:00.000000Z
                    2\t2024-01-02T00:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testReleaseIdleWalWritersKeepsWriterInUse() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final TableToken token = engine.verifyTableName("t");
            final WalLocker walLocker = engine.getWalLocker();

            try (WalWriter busy = engine.getWalWriter(token)) {
                Assert.assertEquals(1, busy.getWalId());
                // the pool opens a second writer while the first one is in use; it never commits
                try (WalWriter idle = engine.getWalWriter(token)) {
                    Assert.assertEquals(2, idle.getWalId());
                }

                engine.releaseIdleWalWriters();

                Assert.assertTrue(walLocker.isWalLocked(token, 1));
                Assert.assertFalse(walLocker.isWalLocked(token, 2));
                // the writer in use still writes
                appendRow(busy, TS_1, 1);
            }
            Assert.assertTrue(walLocker.isWalLocked(token, 1));
            // the writer in use went back to the pool, which hands it out again
            try (WalWriter writer = engine.getWalWriter(token)) {
                Assert.assertEquals(1, writer.getWalId());
                appendRow(writer, TS_2, 2);
            }
            drainWalQueue();
            assertQuery("SELECT * FROM t").timestamp("ts").expectSize().returns("""
                    x\tts
                    1\t2024-01-01T00:00:00.000000Z
                    2\t2024-01-02T00:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testReleaseIdleWalWritersWithEmptyPools() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final TableToken token = engine.verifyTableName("t");

            engine.releaseIdleWalWriters();

            try (WalWriter writer = engine.getWalWriter(token)) {
                Assert.assertEquals(1, writer.getWalId());
                appendRow(writer, TS_1, 1);
            }
            drainWalQueue();
            assertQuery("SELECT * FROM t").timestamp("ts").expectSize().returns("""
                    x\tts
                    1\t2024-01-01T00:00:00.000000Z
                    """);
        });
    }

    private static void appendRow(WalWriter writer, long timestamp, int x) {
        final TableWriter.Row row = writer.newRow(timestamp);
        row.putInt(0, x);
        row.append();
        writer.commit();
    }

    private static void createTable() throws Exception {
        execute("CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    private static LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies() {
        final LowerCaseCharSequenceHashSet columns = new LowerCaseCharSequenceHashSet();
        columns.add("x");
        final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = new LowerCaseCharSequenceObjHashMap<>();
        dependencies.put("base", columns);
        return dependencies;
    }
}
