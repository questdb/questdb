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

package io.questdb.test.cutlass.pgwire;

import io.questdb.PropertyKey;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.batch.ParquetPartitionSink;
import io.questdb.std.str.Path;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;

/**
 * P1-43: End-to-end PG wire tests for {@code INSERT INTO ... SELECT} into
 * {@code FORMAT PARQUET WAL} tables:
 * <ul>
 *     <li>Autocommit simple &amp; prepared statements commit directly via {@link ParquetPartitionSink}
 *         ({@code seqTxn == 0}, zero WAL segments, no redundant {@code popWriter()/drainToWriter()}).</li>
 *     <li>Explicit {@code BEGIN ... COMMIT} and {@code BEGIN ... ROLLBACK} transactions disable
 *         direct Parquet staging up front and route cleanly through {@code WalWriter}.</li>
 * </ul>
 */
public class PGDirectParquetInsertTest extends BasePGTest {

    @After
    public void resetDirectSinkFlags() {
        ParquetPartitionSink.setEnabledForTesting(true);
        ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "batch");
    }

    @Test
    public void testPgAutocommitDirectParquetCommitAndExplicitTxnSkipStaging() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "batch");
        ParquetPartitionSink.setMinInsertRowsForTesting(1);

        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (Statement st = connection.createStatement()) {
                st.execute("DROP TABLE IF EXISTS pg_src");
                st.execute("DROP TABLE IF EXISTS pg_auto_simple");
                st.execute("DROP TABLE IF EXISTS pg_auto_prep");
                st.execute("DROP TABLE IF EXISTS pg_explicit_commit");
                st.execute("DROP TABLE IF EXISTS pg_explicit_rb");
                st.execute("""
                        CREATE TABLE pg_src AS (
                            SELECT
                                x AS id,
                                ('sym_' || (x % 8))::SYMBOL AS s,
                                ('val_' || x)::VARCHAR AS vc,
                                timestamp_sequence('2024-08-01T00:00:00.000000Z', 1_000_000L) AS ts
                            FROM long_sequence(500)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

                // 1. Autocommit simple query commits directly via ParquetPartitionSink (seqTxn == 0).
                st.execute("CREATE TABLE pg_auto_simple (id LONG, s SYMBOL, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                final int updated = st.executeUpdate("INSERT INTO pg_auto_simple SELECT * FROM pg_src");
                Assert.assertEquals(500, updated);

                final TableToken simpleTok = engine.verifyTableName("pg_auto_simple");
                final SeqTxnTracker simpleTracker = engine.getTableSequencerAPI().getTxnTracker(simpleTok);
                Assert.assertEquals("PG autocommit INSERT AS SELECT must commit directly with seqTxn=0", 0L, simpleTracker.getSeqTxn());
                assertNoStagingDirs(simpleTok);

                try (ResultSet rs = st.executeQuery("SELECT count(), min(id), max(id), count_distinct(s) FROM pg_auto_simple")) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(500L, rs.getLong(1));
                    Assert.assertEquals(1L, rs.getLong(2));
                    Assert.assertEquals(500L, rs.getLong(3));
                    Assert.assertEquals(8L, rs.getLong(4));
                }

                // 2. Autocommit prepared statement executed twice (non-overlapping days) commits directly both times.
                st.execute("CREATE TABLE pg_auto_prep (id LONG, s SYMBOL, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                try (PreparedStatement ps = connection.prepareStatement(
                        "INSERT INTO pg_auto_prep SELECT id, s, vc, dateadd('d', ?, ts) FROM pg_src"
                )) {
                    ps.setInt(1, 0);
                    Assert.assertEquals(500, ps.executeUpdate());
                    ps.setInt(1, 1);
                    Assert.assertEquals(500, ps.executeUpdate());
                }
                final TableToken prepTok = engine.verifyTableName("pg_auto_prep");
                Assert.assertEquals("PG prepared autocommit INSERT AS SELECT must stay seqTxn=0", 0L,
                        engine.getTableSequencerAPI().getTxnTracker(prepTok).getSeqTxn());
                assertNoStagingDirs(prepTok);
                try (ResultSet rs = st.executeQuery("SELECT count() FROM pg_auto_prep")) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(1_000L, rs.getLong(1));
                }

                // 3. Explicit BEGIN ... COMMIT skips direct staging and commits cleanly via WAL.
                st.execute("CREATE TABLE pg_explicit_commit (id LONG, s SYMBOL, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                connection.setAutoCommit(false);
                try {
                    st.executeUpdate("INSERT INTO pg_explicit_commit SELECT * FROM pg_src");
                    connection.commit();
                } finally {
                    connection.setAutoCommit(true);
                }
                final TableToken commitTok = engine.verifyTableName("pg_explicit_commit");
                Assert.assertTrue("explicit transaction must route through WAL (seqTxn > 0)",
                        engine.getTableSequencerAPI().getTxnTracker(commitTok).getSeqTxn() > 0L);
                drainWalQueue();
                assertNoStagingDirs(commitTok);
                try (ResultSet rs = st.executeQuery("SELECT count(), min(id), max(id) FROM pg_explicit_commit")) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(500L, rs.getLong(1));
                    Assert.assertEquals(1L, rs.getLong(2));
                    Assert.assertEquals(500L, rs.getLong(3));
                }

                // 4. Explicit BEGIN ... ROLLBACK skips direct staging and leaves 0 rows committed.
                st.execute("CREATE TABLE pg_explicit_rb (id LONG, s SYMBOL, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                connection.setAutoCommit(false);
                try {
                    st.executeUpdate("INSERT INTO pg_explicit_rb SELECT * FROM pg_src");
                    connection.rollback();
                } finally {
                    connection.setAutoCommit(true);
                }
                final TableToken rbTok = engine.verifyTableName("pg_explicit_rb");
                drainWalQueue();
                assertNoStagingDirs(rbTok);
                try (ResultSet rs = st.executeQuery("SELECT count() FROM pg_explicit_rb")) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(0L, rs.getLong(1));
                }
            }
        }, () -> setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "batch"));
    }

    private void assertNoStagingDirs(TableToken token) {
        try (Path p = new Path()) {
            p.of(configuration.getDbRoot()).concat(token);
            final File dir = new File(p.toString());
            final File[] staging = dir.listFiles((d, name) -> name.startsWith(TableUtils.DIRECT_PARQUET_STAGING_PREFIX));
            Assert.assertTrue("expected zero leftover .pq_direct_ staging dirs", staging == null || staging.length == 0);
        }
    }
}
