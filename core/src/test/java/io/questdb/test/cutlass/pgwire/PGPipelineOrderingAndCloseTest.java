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

import io.questdb.std.ObjList;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.sql.PreparedStatement;
import java.sql.Statement;

public class PGPipelineOrderingAndCloseTest extends BasePGTest {

    @Test
    public void testPipelineCloseQueuedStatementAndContinueWithMultiTableInserts() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            execute("CREATE TABLE t_a (id INT, name VARCHAR)");
            execute("CREATE TABLE t_b (id INT, tag VARCHAR)");

            try (RawPGClient client = new RawPGClient(port)) {
                // Close a statement that is already queued in the pipeline before Sync.
                client.sendParse("s1", "SELECT 10", 0, 0, 0);
                client.sendParse("s2", "SELECT 20", 0, 0, 0);
                client.closeStatement("s1");
                client.sync();
                final ObjList<ObjList<String>> empty = client.readRowsToReadyForQuery();
                Assert.assertEquals(0, empty.size());

                // s2 must remain intact and executable after closing queued s1.
                client.sendBindStrings("", "s2");
                client.execute("");
                client.sync();
                final ObjList<ObjList<String>> s2Rows = client.readRowsToReadyForQuery();
                Assert.assertEquals(1, s2Rows.size());
                Assert.assertEquals("20", s2Rows.getQuick(0).getQuick(0));

                // Subsequent multi-table prepared INSERTs must route strictly to their own tables.
                client.sendParse("ins_a", "INSERT INTO t_a VALUES ($1, $2)", 0, 0, 0);
                client.sendParse("ins_b", "INSERT INTO t_b VALUES ($1, $2)", 0, 0, 0);
                client.sendBindStrings("", "ins_a", "1", "alpha");
                client.execute("");
                client.sendBindStrings("", "ins_b", "2", "beta");
                client.execute("");
                client.sendBindStrings("", "ins_a", "3", "gamma");
                client.execute("");
                client.sync();
                client.readRowsToReadyForQuery();
                client.assertHealthy();
            }

            assertQuery("SELECT id, name FROM t_a ORDER BY id")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("id\tname\n1\talpha\n3\tgamma\n");
            assertQuery("SELECT id, tag FROM t_b ORDER BY id")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("id\ttag\n2\tbeta\n");
        });
    }

    @Test
    public void testPipelineCloseQueuedStatementDisconnectWithoutSyncNoLeak() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            // Disconnect immediately after closing a queued statement without sending Sync.
            try (RawPGClient client = new RawPGClient(port)) {
                client.sendParse("s1", "SELECT 1", 0, 0, 0);
                client.sendParse("s2", "SELECT 2", 0, 0, 0);
                client.closeStatement("s1");
            }
            // A fresh client connection must work cleanly with no leaked resources.
            try (RawPGClient fresh = new RawPGClient(port)) {
                fresh.assertHealthy();
            }
        });
    }

    @Test
    public void testPipelineDeallocateQueuedStatement() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                client.sendParse("s1", "SELECT 11", 0, 0, 0);
                client.sendParse("s2", "DEALLOCATE s1", 0, 0, 0);
                client.sendBindStrings("", "s2");
                client.execute("");
                client.sync();
                client.readRowsToReadyForQuery();
                client.assertHealthy();
            }
        });
    }

    @Test
    public void testPipelineInterleavedParseBindExecutePreservesExactOrder() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                // Parse a, Parse b, then Bind+Execute b followed by Bind+Execute a in a single pipeline.
                client.sendParse("a", "SELECT 1 AS v", 0, 0, 0);
                client.sendParse("b", "SELECT 2 AS v", 0, 0, 0);
                client.sendBindStrings("", "b");
                client.execute("");
                client.sendBindStrings("", "a");
                client.execute("");
                client.sync();

                final ObjList<ObjList<String>> rows = client.readRowsToReadyForQuery();
                Assert.assertEquals(2, rows.size());
                Assert.assertEquals("2", rows.getQuick(0).getQuick(0));
                Assert.assertEquals("1", rows.getQuick(1).getQuick(0));
                client.assertHealthy();
            }
        });
    }

    @Test
    public void testPipelineParamTypeMismatchThenMultiTablePreparedInserts() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            execute("CREATE TABLE pt_1 (id INT, v VARCHAR)");
            execute("CREATE TABLE pt_2 (id INT, v VARCHAR)");

            try (RawPGClient client = new RawPGClient(port)) {
                // First pipeline triggers a bind parameter type mismatch error and closes a queued statement.
                client.sendParse("p1", "SELECT $1::INT", 1, 1, RawPGClient.PG_OID_INT4);
                client.sendBindStrings("", "p1", "not_an_int");
                client.execute("");
                client.closeStatement("p1");
                client.sync();
                final String err = client.readErrorToReadyForQuery();
                Assert.assertFalse(err.isEmpty());

                // Reuse the connection for multi-table prepared INSERTs across JDBC and raw wire.
                client.sendParse("ins1", "INSERT INTO pt_1 VALUES ($1, $2)", 0, 0, 0);
                client.sendParse("ins2", "INSERT INTO pt_2 VALUES ($1, $2)", 0, 0, 0);
                for (int i = 1; i <= 5; i++) {
                    client.sendBindStrings("", "ins1", Integer.toString(i), "t1_" + i);
                    client.execute("");
                    client.sendBindStrings("", "ins2", Integer.toString(i * 10), "t2_" + i);
                    client.execute("");
                }
                client.sync();
                client.readRowsToReadyForQuery();
                client.assertHealthy();
            }

            try (
                    PreparedStatement ps1 = connection.prepareStatement("INSERT INTO pt_1 VALUES (?, ?)");
                    PreparedStatement ps2 = connection.prepareStatement("INSERT INTO pt_2 VALUES (?, ?)")
            ) {
                ps1.setInt(1, 6);
                ps1.setString(2, "t1_6");
                ps1.executeUpdate();
                ps2.setInt(1, 60);
                ps2.setString(2, "t2_6");
                ps2.executeUpdate();
            }

            assertQuery("SELECT id, v FROM pt_1 ORDER BY id")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id\tv
                            1\tt1_1
                            2\tt1_2
                            3\tt1_3
                            4\tt1_4
                            5\tt1_5
                            6\tt1_6
                            """);
            assertQuery("SELECT id, v FROM pt_2 ORDER BY id")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id\tv
                            10\tt2_1
                            20\tt2_2
                            30\tt2_3
                            40\tt2_4
                            50\tt2_5
                            60\tt2_6
                            """);
        });
    }

    @Test
    public void testPipelineUnnamedPortalSurvivesInterveningParse() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                // Parse a, Bind unnamed portal to a with $1=42, Parse b (must not hijack unnamed portal), Execute "".
                client.sendParse("a", "SELECT $1::INT + 100 AS v", 1, 1, RawPGClient.PG_OID_INT4);
                client.sendBindStrings("", "a", "42");
                client.sendParse("b", "SELECT 999 AS v", 0, 0, 0);
                client.execute("");
                client.sync();

                final ObjList<ObjList<String>> rows = client.readRowsToReadyForQuery();
                Assert.assertEquals(1, rows.size());
                Assert.assertEquals("142", rows.getQuick(0).getQuick(0));

                // Statement b must still be usable when explicitly bound.
                client.sendBindStrings("", "b");
                client.execute("");
                client.sync();
                final ObjList<ObjList<String>> bRows = client.readRowsToReadyForQuery();
                Assert.assertEquals(1, bRows.size());
                Assert.assertEquals("999", bRows.getQuick(0).getQuick(0));
                client.assertHealthy();
            }
        });
    }

    @Test
    public void testPipelineQueuedCopyDisconnectWithoutSyncNoLeak() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            execute("CREATE TABLE t_disc (id INT, v VARCHAR)");
            // Disconnect mid-pipeline while a copied prepared statement entry (with bound native arena
            // and shared factory/borrowed tai) is active/queued without sending Sync.
            try (RawPGClient client = new RawPGClient(port)) {
                client.sendParse("s_sel", "SELECT $1::INT AS v", 1, 1, RawPGClient.PG_OID_INT4);
                client.sendParse("s_ins", "INSERT INTO t_disc VALUES ($1, $2)", 0, 0, 0);
                client.sendBindStrings("", "s_sel", "10");
                client.execute("");
                client.sendBindStrings("", "s_sel", "20");
                client.execute("");
                client.sendBindStrings("", "s_ins", "1", "payload_before_disconnect");
                client.execute("");
            }
            try (RawPGClient fresh = new RawPGClient(port)) {
                fresh.assertHealthy();
            }
        });
    }

    @Test
    public void testPipelineNamedPortalCursorResumesAcrossSyncAndInterleavedExecute() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                // Case 1: Bind p1; Parse s2; Execute p1 (maxRows=3); Sync; Execute p1 (maxRows=3); Sync.
                // Named portal p1 must keep its suspended cursor rather than restarting from row 1.
                client.sendParse("s1", "SELECT x FROM long_sequence(7)", 0, 0, 0);
                client.sendBindStrings("p1", "s1");
                client.sendParse("s2", "SELECT x * 10 FROM long_sequence(7)", 0, 0, 0);
                client.execute("p1", 3);
                client.sync();

                final ObjList<ObjList<String>> batch1 = client.readRowsToReadyForQuery();
                Assert.assertEquals(3, batch1.size());
                Assert.assertEquals("1", batch1.getQuick(0).getQuick(0));
                Assert.assertEquals("2", batch1.getQuick(1).getQuick(0));
                Assert.assertEquals("3", batch1.getQuick(2).getQuick(0));

                client.execute("p1", 3);
                client.sync();
                final ObjList<ObjList<String>> batch2 = client.readRowsToReadyForQuery();
                Assert.assertEquals(3, batch2.size());
                Assert.assertEquals("4", batch2.getQuick(0).getQuick(0));
                Assert.assertEquals("5", batch2.getQuick(1).getQuick(0));
                Assert.assertEquals("6", batch2.getQuick(2).getQuick(0));

                client.execute("p1", 3);
                client.sync();
                final ObjList<ObjList<String>> batch3 = client.readRowsToReadyForQuery();
                Assert.assertEquals(1, batch3.size());
                Assert.assertEquals("7", batch3.getQuick(0).getQuick(0));

                // Case 2: Interleaved Execute p_a(2); Execute p_b(2); Execute p_a(2); Sync in one pipeline.
                client.sendBindStrings("p_a", "s1");
                client.sendBindStrings("p_b", "s2");
                client.execute("p_a", 2);
                client.execute("p_b", 2);
                client.execute("p_a", 2);
                client.sync();

                final ObjList<ObjList<String>> interleaved = client.readRowsToReadyForQuery();
                Assert.assertEquals(6, interleaved.size());
                Assert.assertEquals("1", interleaved.getQuick(0).getQuick(0));
                Assert.assertEquals("2", interleaved.getQuick(1).getQuick(0));
                Assert.assertEquals("10", interleaved.getQuick(2).getQuick(0));
                Assert.assertEquals("20", interleaved.getQuick(3).getQuick(0));
                Assert.assertEquals("3", interleaved.getQuick(4).getQuick(0));
                Assert.assertEquals("4", interleaved.getQuick(5).getQuick(0));

                // Follow-up Execute p_a(2) after Sync must continue from row 5.
                client.execute("p_a", 2);
                client.sync();
                final ObjList<ObjList<String>> cont = client.readRowsToReadyForQuery();
                Assert.assertEquals(2, cont.size());
                Assert.assertEquals("5", cont.getQuick(0).getQuick(0));
                Assert.assertEquals("6", cont.getQuick(1).getQuick(0));

                client.closePortal("p_a");
                client.closePortal("p_b");
                client.closePortal("p1");
                client.sync();
                client.readRowsToReadyForQuery();
                client.assertHealthy();
            }
        });
    }

    @Test
    public void testPipelineExecuteUnnamedPortalAfterCloseOrWithoutBindRejectsCleanly() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                // 1. Execute("") after Close('P', "") must return an error, not re-execute closeEntry.
                client.sendParse("s1", "SELECT 1", 0, 0, 0);
                client.sendBindStrings("", "s1");
                client.closePortal("");
                client.execute("");
                client.sync();
                final String err1 = client.readErrorToReadyForQuery();
                TestUtils.assertContains(err1, "spurious execute");

                // 2. Execute("") after Parse("") without Bind must also fail cleanly.
                client.sendParse("", "SELECT 2", 0, 0, 0);
                client.execute("");
                client.sync();
                final String err2 = client.readErrorToReadyForQuery();
                TestUtils.assertContains(err2, "spurious execute");

                client.assertHealthy();
            }
        });
    }

    @Test
    public void testPipelineUnnamedPortalSurvivesInterveningParseAndSyncBeforeExecute() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                // Parse ""; Bind ""; Parse "b"; Sync; Execute ""; Sync:
                // syncPipeline must NOT cache/clear the still-live unnamedPortal before Execute "".
                client.sendParse("", "SELECT x FROM long_sequence(5)", 0, 0, 0);
                client.sendBindStrings("", "");
                client.sendParse("b", "SELECT 999", 0, 0, 0);
                client.sync();
                client.readRowsToReadyForQuery();

                client.execute("", 2);
                client.sendParse("c", "SELECT 888", 0, 0, 0);
                client.sync();
                final ObjList<ObjList<String>> firstTwo = client.readRowsToReadyForQuery();
                Assert.assertEquals(2, firstTwo.size());
                Assert.assertEquals("1", firstTwo.getQuick(0).getQuick(0));
                Assert.assertEquals("2", firstTwo.getQuick(1).getQuick(0));

                // Suspended unnamedPortal must remain alive across intervening Parse "c"; Sync.
                client.execute("", 5);
                client.sync();
                final ObjList<ObjList<String>> remaining = client.readRowsToReadyForQuery();
                Assert.assertEquals(3, remaining.size());
                Assert.assertEquals("3", remaining.getQuick(0).getQuick(0));
                Assert.assertEquals("4", remaining.getQuick(1).getQuick(0));
                Assert.assertEquals("5", remaining.getQuick(2).getQuick(0));
                client.assertHealthy();
            }
        });
    }

    @Test
    public void testPipelineBorrowedInsertOperationSurvivesBlueprintCloseOrSync() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            execute("CREATE TABLE t_borrow (id INT, tag VARCHAR)");
            try (RawPGClient client = new RawPGClient(port)) {
                // 1. Named prepared INSERT copied while queued, then blueprint closed before Sync.
                client.sendParse("ins", "INSERT INTO t_borrow VALUES ($1, $2)", 0, 0, 0);
                client.sendParse("other", "SELECT 1", 0, 0, 0);
                client.sendBindStrings("", "ins", "1", "first");
                client.execute("");
                client.sendBindStrings("", "ins", "2", "second");
                client.execute("");
                client.closeStatement("ins");
                client.sync();
                client.readRowsToReadyForQuery();

                // 2. Unnamed INSERT bound, interleaved with Parse "other", then executed.
                client.sendParse("", "INSERT INTO t_borrow VALUES ($1, $2)", 0, 0, 0);
                client.sendBindStrings("", "", "3", "third");
                client.sendParse("other2", "SELECT 2", 0, 0, 0);
                client.execute("");
                client.sync();
                client.readRowsToReadyForQuery();
                client.assertHealthy();
            }

            assertQuery("SELECT id, tag FROM t_borrow ORDER BY id")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id\ttag
                            1\tfirst
                            2\tsecond
                            3\tthird
                            """);
        });
    }

    @Test
    public void testPipelineBorrowedUpdateOperationSurvivesBlueprintCloseAndRetiresUnnamedPortal() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            execute("CREATE TABLE t_upd_borrow (id INT, val INT)");
            execute("INSERT INTO t_upd_borrow VALUES (1, 10), (2, 20), (3, 30)");
            try (RawPGClient client = new RawPGClient(port)) {
                // Prepared UPDATE copied while queued, then blueprint closed before Sync:
                // UpdateOperation must stay alive until every borrowing copy finishes.
                client.sendParse("upd", "UPDATE t_upd_borrow SET val = $1 WHERE id = $2", 0, 0, 0);
                client.sendParse("other", "SELECT 1", 0, 0, 0);
                client.sendBindStrings("", "upd", "100", "1");
                client.execute("");
                client.sendBindStrings("", "upd", "200", "2");
                client.execute("");
                client.closeStatement("upd");
                client.sync();
                client.readRowsToReadyForQuery();

                // Closing a prepared statement must also retire an unnamed portal that borrowed from it.
                client.sendParse("upd2", "UPDATE t_upd_borrow SET val = $1 WHERE id = $2", 0, 0, 0);
                client.sendParse("other2", "SELECT 2", 0, 0, 0);
                client.sendBindStrings("", "upd2", "300", "3");
                client.closeStatement("upd2");
                client.execute("");
                client.sync();
                final String err = client.readErrorToReadyForQuery();
                TestUtils.assertContains(err, "spurious execute message");
                client.assertHealthy();
            }

            assertQuery("SELECT id, val FROM t_upd_borrow ORDER BY id")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id\tval
                            1\t100
                            2\t200
                            3\t30
                            """);
        });
    }

    @Test
    public void testPipelineExhaustedSelectAndDmlPortalDelegatesDoNotReexecute() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            execute("CREATE TABLE t_dml_once (id INT)");
            try (RawPGClient client = new RawPGClient(port)) {
                // 1. Exhausted SELECT portal with pipelined second Execute must NOT return duplicate rows.
                client.sendParse("s_sel", "SELECT x FROM long_sequence(3)", 0, 0, 0);
                client.sendBindStrings("p_sel", "s_sel");
                client.execute("p_sel", 10);
                client.execute("p_sel", 10);
                client.sync();
                final ObjList<String> selTags = new ObjList<>();
                final ObjList<ObjList<String>> selRows = client.readRowsAndTagsToReadyForQuery(selTags);
                Assert.assertEquals(3, selRows.size());
                Assert.assertEquals("1", selRows.getQuick(0).getQuick(0));
                Assert.assertEquals("2", selRows.getQuick(1).getQuick(0));
                Assert.assertEquals("3", selRows.getQuick(2).getQuick(0));
                Assert.assertEquals(2, selTags.size());
                Assert.assertEquals("SELECT 3", selTags.getQuick(0));
                Assert.assertEquals("SELECT 0", selTags.getQuick(1));

                // 2. Suspend once, then exhaust, then a third pipelined Execute must emit SELECT 0.
                client.sendBindStrings("p_sel2", "s_sel");
                client.execute("p_sel2", 2);
                client.execute("p_sel2", 5);
                client.execute("p_sel2", 5);
                client.sync();
                final ObjList<String> sel2Tags = new ObjList<>();
                final ObjList<ObjList<String>> sel2Rows = client.readRowsAndTagsToReadyForQuery(sel2Tags);
                Assert.assertEquals(3, sel2Rows.size());
                Assert.assertEquals("1", sel2Rows.getQuick(0).getQuick(0));
                Assert.assertEquals("2", sel2Rows.getQuick(1).getQuick(0));
                Assert.assertEquals("3", sel2Rows.getQuick(2).getQuick(0));
                Assert.assertEquals(3, sel2Tags.size());
                Assert.assertEquals("PortalSuspended", sel2Tags.getQuick(0));
                Assert.assertEquals("SELECT 1", sel2Tags.getQuick(1));
                Assert.assertEquals("SELECT 0", sel2Tags.getQuick(2));

                // 3. Pipelined duplicate Execute on DML portal must NOT execute INSERT twice.
                client.sendParse("s_ins", "INSERT INTO t_dml_once VALUES ($1)", 0, 0, 0);
                client.sendBindStrings("p_ins", "s_ins", "42");
                client.execute("p_ins", 0);
                client.execute("p_ins", 0);
                client.sync();
                final ObjList<String> insTags = new ObjList<>();
                client.readRowsAndTagsToReadyForQuery(insTags);
                Assert.assertEquals(2, insTags.size());
                Assert.assertEquals("INSERT 0 1", insTags.getQuick(0));
                Assert.assertEquals("INSERT 0 0", insTags.getQuick(1));

                // 4. Error recorded on a resume delegate itself must emit ErrorResponse rather than drop silently.
                client.sendBindStrings("p_err", "s_sel");
                client.execute("p_err", 2);
                client.executeTruncated("p_err");
                client.sync();
                final String delegateErr = client.readErrorToReadyForQuery();
                TestUtils.assertContains(delegateErr, "could not read max rows value");

                // 5. Portal error during Execute #1 in pipeline must skip subsequent resume delegates
                // (no duplicate ErrorResponse, no bogus CommandComplete, no re-execution).
                client.sendParse("s_div", "SELECT x, (10::DECIMAL(10, 0) / (x - 2)::DECIMAL(10, 0)) AS q FROM long_sequence(5)", 0, 0, 0);
                client.sendBindStrings("p_div", "s_div");
                client.execute("p_div", 10);
                client.execute("p_div", 10);
                client.sync();
                final ObjList<String> divTags = new ObjList<>();
                final String divErr = client.readErrorToReadyForQuery(divTags);
                TestUtils.assertContains(divErr, "zero");
                Assert.assertEquals(0, divTags.size());

                client.assertHealthy();
            }

            assertQuery("SELECT id FROM t_dml_once")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id
                            42
                            """);
        });
    }

    @Test
    public void testPipelineErrorOnBorrowingCopyDoesNotCorruptBorrowCount() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            execute("CREATE TABLE t_err_borrow (id INT)");
            try (RawPGClient client = new RawPGClient(port)) {
                client.sendParse("ins_b", "INSERT INTO t_err_borrow VALUES ($1)", 0, 0, 0);
                client.sendParse("other", "SELECT 1", 0, 0, 0);
                // Valid copy #1 queued, then copy #2 triggers getErrorMessageSink() via invalid INT literal.
                client.sendBindStrings("", "ins_b", "7");
                client.execute("");
                client.sendBindStrings("", "ins_b", "not_an_int");
                client.execute("");
                client.closeStatement("ins_b");
                client.sync();
                final String err = client.readErrorToReadyForQuery();
                TestUtils.assertContains(err, "inconvertible value");
                client.assertHealthy();
            }

            assertQuery("SELECT id FROM t_err_borrow")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id
                            7
                            """);
        });
    }

    @Test
    public void testPipelinePreparedInsertIsolatedAcrossAlterAndInterleavedParse() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            execute("CREATE TABLE t_ins_1 (id INT, val VARCHAR)");
            execute("CREATE TABLE t_ins_2 (id INT, val VARCHAR)");
            try (RawPGClient client = new RawPGClient(port)) {
                // Parse and execute a named INSERT on t_ins_1, then interleave a SELECT so the
                // compiled TypesAndInsert is shared across the prepared blueprint and cached copy.
                client.sendParse("ins1", "INSERT INTO t_ins_1 (id, val) VALUES ($1, $2)", 0, 0, 0);
                client.sendBindStrings("", "ins1", "1", "before_drop");
                client.execute("");
                client.sendParse("sel", "SELECT 1", 0, 0, 0);
                client.sendBindStrings("", "sel");
                client.execute("");
                client.sync();
                final ObjList<ObjList<String>> rows = client.readRowsToReadyForQuery();
                Assert.assertEquals(1, rows.size());

                // Drop column val from t_ins_1, then parse an INSERT targeting t_ins_2.
                execute("ALTER TABLE t_ins_1 DROP COLUMN val");
                client.sendParse("ins2", "INSERT INTO t_ins_2 (id, val) VALUES ($1, $2)", 0, 0, 0);
                client.sync();
                client.readRowsToReadyForQuery();

                // Re-executing ins1 must fail cleanly (column dropped), never route rows to t_ins_2,
                // and a repeated retry must also fail cleanly without NPE.
                client.sendBindStrings("", "ins1", "2", "after_drop");
                client.execute("");
                client.sync();
                final String err1 = client.readErrorToReadyForQuery();
                TestUtils.assertContains(err1, "Invalid column: val");

                client.sendBindStrings("", "ins1", "3", "retry_after_drop");
                client.execute("");
                client.sync();
                final String err2 = client.readErrorToReadyForQuery();
                TestUtils.assertContains(err2, "Invalid column: val");

                // Re-adding column val must allow ins1 to recompile and insert into t_ins_1 cleanly.
                execute("ALTER TABLE t_ins_1 ADD COLUMN val VARCHAR");
                client.sendBindStrings("", "ins1", "4", "after_readd");
                client.execute("");
                client.sync();
                client.readRowsToReadyForQuery();
                client.assertHealthy();
            }

            assertQuery("SELECT count() FROM t_ins_2")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("count\n0\n");
            assertQuery("SELECT id, val FROM t_ins_1 ORDER BY id")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id\tval
                            1\t
                            4\tafter_readd
                            """);
        });
    }

    @Test
    public void testTransactionWalInsertSurvivesConcurrentAlterAddColumn() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            execute("CREATE TABLE t_tx_ddl (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE t_tx_src (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t_tx_src VALUES (10, '2024-01-01T00:00:01.000000Z')");
            drainWalQueue();

            // 1. Literal INSERT inside BEGIN transaction while another session runs ALTER TABLE ADD COLUMN.
            try (Statement st = connection.createStatement()) {
                st.execute("BEGIN");
                st.execute("INSERT INTO t_tx_ddl VALUES (1, '2024-01-01T00:00:00.000000Z')");
                execute("ALTER TABLE t_tx_ddl ADD COLUMN extra INT");
                drainWalQueue();
                try {
                    st.execute("INSERT INTO t_tx_ddl (id, ts) VALUES (2, '2024-01-01T00:00:02.000000Z')");
                } catch (Exception expected) {
                    // Structure version change may abort the second statement; rollback must stay clean.
                }
                st.execute("ROLLBACK");
            }
            drainWalQueue();

            // 2. INSERT INTO ... SELECT inside BEGIN transaction while another session runs ALTER TABLE ADD COLUMN.
            try (Statement st = connection.createStatement()) {
                st.execute("BEGIN");
                st.execute("INSERT INTO t_tx_ddl (id, ts) VALUES (3, '2024-01-01T00:00:03.000000Z')");
                execute("ALTER TABLE t_tx_ddl ADD COLUMN extra2 INT");
                drainWalQueue();
                try {
                    st.execute("INSERT INTO t_tx_ddl (id, ts) SELECT id, ts FROM t_tx_src");
                } catch (Exception expected) {
                    // Structure version change may abort the INSERT AS SELECT; rollback must stay clean.
                }
                st.execute("ROLLBACK");
            }
            drainWalQueue();

            // Subsequent inserts on the same table and connection must remain completely functional.
            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO t_tx_ddl (id, ts) VALUES (?, ?)")) {
                ps.setInt(1, 99);
                ps.setTimestamp(2, java.sql.Timestamp.valueOf("2024-01-01 00:00:09"));
                ps.execute();
            }
            drainWalQueue();
            assertQuery("SELECT id FROM t_tx_ddl ORDER BY id")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("id\n99\n");
        });
    }
}
