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
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.cutlass.http.HttpException;
import io.questdb.cutlass.qwp.codec.QwpEgressFrameWriter;
import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.protocol.QwpParseException;
import io.questdb.cutlass.qwp.protocol.QwpVarint;
import io.questdb.cutlass.qwp.server.egress.QwpEgressMetrics;
import io.questdb.cutlass.qwp.server.egress.QwpEgressUpgradeProcessor;
import io.questdb.cutlass.qwp.server.egress.QwpRowExceedsBufferException;
import io.questdb.cutlass.qwp.websocket.WebSocketOpcode;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlException;
import io.questdb.jit.JitUtil;
import io.questdb.metrics.HealthMetrics;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * End-to-end coverage of the query-details flags of {@code QUERY_REQUEST}:
 * {@code QUERY_FLAG_ERROR_POSITION}, {@code QUERY_FLAG_STATS},
 * {@code QUERY_FLAG_COUNT_ROWS}, {@code QUERY_FLAG_SKIP_ROWS},
 * {@code QUERY_FLAG_MAX_ROWS} and {@code QUERY_FLAG_DESIGNATED_TIMESTAMP},
 * which give a QWP client what /exec reports: the error position, the timings
 * and JIT use, the size of a result it pages through, and the result's
 * designated timestamp; and {@code QUERY_FLAG_OMIT_BINARY_VALUES}, which leaves
 * the bytes of BINARY values out, as /exec does.
 * <p>
 * The tests drive the raw wire and decode the server's frames here, so they pin
 * the bytes of each trailer and also send requests a correct client never
 * sends, such as one cut short; {@link QwpEgressQueryDetailsClientTest} sends
 * the same flags through the pinned {@code java-questdb-client}. What they
 * assert is the server's output, checked against independent oracles: /exec on
 * the same server for positions, row counts, JIT use and designated
 * timestamps, and SQL {@code LIMIT} and {@code count(*)} through the pinned
 * client for row windows. The servers run with the randomised send and receive
 * fragmentation of {@link AbstractQwpBootstrapTest}, so the trailers also cross
 * parked sends.
 */
public class QwpEgressQueryDetailsWireTest extends AbstractQwpQueryDetailsTest {
    private static final String BINARY_SQL = "SELECT id, b, v FROM qd_bin";
    // the BINARY values of qd_bin, in id order: three bytes, NULL, an empty
    // value and one byte
    private static final byte[][] BINARY_VALUES = {{1, 2, 3}, null, {}, {(byte) 0xFF}};
    private static final int BINARY_VALUE_BYTES = 4;
    private static final int DESIGNATED_TIMESTAMP = QwpEgressMsgKind.QUERY_FLAG_DESIGNATED_TIMESTAMP;
    private static final int DETAILS = QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION
            | QwpEgressMsgKind.QUERY_FLAG_STATS | QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS;
    private static final int OMIT_BINARY_VALUES = QwpEgressMsgKind.QUERY_FLAG_OMIT_BINARY_VALUES;
    // the VARCHAR values of qd_bin, in id order
    private static final String[] VARCHAR_VALUES = {"a", "b", null, "d"};
    private static final int WINDOW = QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS | QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS;

    @Test
    public void testCancelledQueryReportsNoPosition() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented();
                 WireConnection conn = new WireConnection(maxBatchRows(7))) {
                // One byte of credit lets one batch out, then the stream waits for
                // CREDIT; the CANCEL lands while it waits and takes effect when the
                // CREDIT resumes it.
                conn.send(QwpWireTestFixtures.buildQueryRequest(5, "SELECT x FROM long_sequence(1000)", 1, QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION, 0, 0));
                byte[] first = conn.readFrame();
                QwpWireTestFixtures.assertQwpMessageKind(first, QwpEgressMsgKind.RESULT_BATCH);
                conn.send(cancelFrame(5));
                conn.send(QwpWireTestFixtures.buildCreditFrame(5, 1 << 20));
                Response r = conn.readResponse(5);
                QueryError error = r.queryError();
                Assert.assertEquals(QwpConstants.STATUS_CANCELLED, error.status);
                Assert.assertEquals("cancelled by client", error.message);
                Assert.assertEquals(QwpEgressMsgKind.NO_ERROR_POSITION, error.readPosition());
                error.assertEnd();
            }
        });
    }

    @Test
    public void testCapabilityAdvertised() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented();
                 WireConnection conn = new WireConnection("")) {
                WireReader rd = new WireReader(conn.serverInfo, QwpConstants.HEADER_SIZE + 1 + 1 + 8);
                int capabilities = rd.i32();
                Assert.assertEquals(QwpEgressMsgKind.CAP_QUERY_DETAILS, capabilities & QwpEgressMsgKind.CAP_QUERY_DETAILS);
                Assert.assertEquals(QwpEgressMsgKind.CAP_QUERY_FLAGS, capabilities & QwpEgressMsgKind.CAP_QUERY_FLAGS);
                Assert.assertEquals(QwpEgressMsgKind.CAP_QUERY_TIMEOUT, capabilities & QwpEgressMsgKind.CAP_QUERY_TIMEOUT);
            }
        });
    }

    @Test
    public void testCountAbortedByQueryTimeout() throws Exception {
        // Counting reads the rows the window leaves out, under the query's
        // circuit breaker. A count that outlasts query.timeout ends the query with
        // QUERY_ERROR, before the rows of the window go out, and leaves the
        // connection usable.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented(
                    PropertyKey.QUERY_TIMEOUT.getEnvVarName(), "500ms",
                    PropertyKey.HTTP_FROZEN_CLOCK.getEnvVarName(), "false"
            );
                 WireConnection conn = new WireConnection("")) {
                // the filter hides the size of the result, so it has to be counted
                Response r = conn.query(1, "SELECT x FROM long_sequence(1_000_000_000_000) WHERE x % 2 = 0",
                        QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION | QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS
                                | QwpEgressMsgKind.QUERY_FLAG_STATS | QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS, 0, 5);
                Assert.assertEquals("the window rows must not go out", 0, r.batches);
                QueryError error = r.queryError();
                Assert.assertEquals(QwpConstants.STATUS_LIMIT_EXCEEDED, error.status);
                TestUtils.assertContains(error.message, "timeout, query aborted");
                Assert.assertEquals(0, error.readPosition());
                error.assertEnd();

                Response next = conn.query(2, "SELECT x FROM long_sequence(3)", QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS
                        | QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS, 0, 2);
                assertSequence(next.longs, 1, 2);
                ResultEnd end = next.resultEnd();
                Assert.assertEquals(3, end.readRowCount());
                end.assertEnd();
            }
        });
    }

    @Test
    public void testCountWithoutWindowEqualsStreamedRows() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented();
                 WireConnection conn = new WireConnection("")) {
                // 40_000 rows span three batches of the default 16_384-row cap
                for (long n : new long[]{0, 1, 1_000, 40_000}) {
                    Response r = conn.query(1, "SELECT x FROM long_sequence(" + n + ")", QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS, 0, 0);
                    assertSequence(r.longs, 1, n);
                    ResultEnd end = r.resultEnd();
                    Assert.assertEquals(n, end.totalRows);
                    Assert.assertEquals(n, end.readRowCount());
                    end.assertEnd();
                }
            }
        });
    }

    @Test
    public void testDesignatedTimestampDoesNotLeakToNextQuery() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 WireConnection conn = new WireConnection("")) {
                createWindowTable(serverMain, 3);
                ResultEnd designated = conn.query(1, "SELECT x, ts FROM qd_window", DESIGNATED_TIMESTAMP, 0, 0).resultEnd();
                Assert.assertEquals(1, designated.readDesignatedTimestamp());
                designated.assertEnd();

                // the next result has no designated timestamp
                ResultEnd none = conn.query(2, "SELECT x FROM long_sequence(3)", DESIGNATED_TIMESTAMP, 0, 0).resultEnd();
                Assert.assertEquals(QwpEgressMsgKind.NO_DESIGNATED_TIMESTAMP, none.readDesignatedTimestamp());
                none.assertEnd();

                // a statement and an error in between report none
                conn.query(3, "CREATE TABLE qd_other (x LONG)", DESIGNATED_TIMESTAMP, 0, 0).execDone().assertEnd();
                conn.query(4, "SELECT x FROM qd_missing", DESIGNATED_TIMESTAMP, 0, 0).queryError().assertEnd();

                // and the next query reports the index of its own result
                ResultEnd moved = conn.query(5, "SELECT ts, x FROM qd_window", DESIGNATED_TIMESTAMP, 0, 0).resultEnd();
                Assert.assertEquals(0, moved.readDesignatedTimestamp());
                moved.assertEnd();

                // the same SQL without the flag: a baseline RESULT_END
                Response plain = conn.query(6, "SELECT ts, x FROM qd_window", 0, 0, 0);
                Assert.assertEquals(1, plain.batches);
                ResultEnd plainEnd = plain.resultEnd();
                Assert.assertEquals(3, plainEnd.totalRows);
                plainEnd.assertEnd();
            }
        });
    }

    @Test
    public void testDesignatedTimestampFollowsAlteredTable() throws Exception {
        // A cached SELECT * goes stale when a column ahead of the designated
        // timestamp is dropped. The recompiled query reports where the
        // designated timestamp sits now.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startWithSelectCache();
                 WireConnection conn = new WireConnection("")) {
                serverMain.execute("CREATE TABLE qd_alter (a LONG, b LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.execute("INSERT INTO qd_alter VALUES (1, 2, 3::TIMESTAMP)");
                serverMain.awaitTable("qd_alter");
                final String sql = "SELECT * FROM qd_alter";
                long requestId = 1;
                Assert.assertEquals(2, designatedTimestamp(conn, requestId++, sql));
                final ResultEnd cached = conn.query(requestId++, sql, DESIGNATED_TIMESTAMP | QwpEgressMsgKind.QUERY_FLAG_STATS, 0, 0).resultEnd();
                assertFromSelectCache(sql, cached.readStats());
                Assert.assertEquals(2, cached.readDesignatedTimestamp());
                cached.assertEnd();

                serverMain.execute("ALTER TABLE qd_alter DROP COLUMN a");
                serverMain.awaitTable("qd_alter");
                Assert.assertEquals(execDesignatedTimestamp(sql), designatedTimestamp(conn, requestId++, sql));
                Assert.assertEquals(1, designatedTimestamp(conn, requestId++, sql));

                // a column added behind it leaves it in place
                serverMain.execute("ALTER TABLE qd_alter ADD COLUMN c LONG");
                serverMain.awaitTable("qd_alter");
                Assert.assertEquals(1, designatedTimestamp(conn, requestId, sql));
            }
        });
    }

    @Test
    public void testDesignatedTimestampIgnoredByStatementsAndErrors() throws Exception {
        // Only RESULT_END carries the designated timestamp: EXEC_DONE and
        // QUERY_ERROR keep the trailers of their own flags.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented(PropertyKey.HTTP_FROZEN_CLOCK.getEnvVarName(), "true");
                 WireConnection conn = new WireConnection(maxBatchRows(7))) {
                ExecDone created = conn.query(1, "CREATE TABLE qd_stmt (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL",
                        DESIGNATED_TIMESTAMP, 0, 0).execDone();
                Assert.assertEquals(CompiledQuery.CREATE_TABLE, created.opType);
                created.assertEnd();

                ExecDone inserted = conn.query(2, "INSERT INTO qd_stmt VALUES (1, 1::TIMESTAMP)",
                        DESIGNATED_TIMESTAMP | QwpEgressMsgKind.QUERY_FLAG_STATS, 0, 0).execDone();
                Assert.assertEquals(1, inserted.rowsAffected);
                inserted.readStats().assertFrozen(false);
                inserted.assertEnd();

                ExecDone empty = conn.query(3, "-- only a comment", DESIGNATED_TIMESTAMP, 0, 0).execDone();
                Assert.assertEquals(CompiledQuery.EMPTY, empty.opType);
                empty.assertEnd();

                // an error before the first batch
                QueryError baseline = conn.query(4, "SELECT x FROM qd_missing", DESIGNATED_TIMESTAMP, 0, 0).queryError();
                Assert.assertEquals("[14] table does not exist [table=qd_missing]", baseline.message);
                baseline.assertEnd();
                QueryError positioned = conn.query(5, "SELECT x FROM qd_missing",
                        DESIGNATED_TIMESTAMP | QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION, 0, 0).queryError();
                Assert.assertEquals(14, positioned.readPosition());
                positioned.assertEnd();

                // an error after the first batch, whose schema had gone out; the
                // filter fails at x = 10, whose 10 * 1_000 does not fit DECIMAL(4,0)
                Response failed = conn.query(6, "SELECT * FROM (SELECT x, x::TIMESTAMP ts FROM long_sequence(100)) TIMESTAMP(ts) "
                        + "WHERE (x * 1_000)::DECIMAL(4,0) > 0::DECIMAL(4,0)", DESIGNATED_TIMESTAMP, 0, 0);
                Assert.assertEquals(1, failed.batches);
                QueryError midStream = failed.queryError();
                Assert.assertEquals("inconvertible value: 10000 [LONG -> DECIMAL(4,0)]", midStream.message);
                midStream.assertEnd();

                // the connection stays usable
                ResultEnd end = conn.query(7, "SELECT * FROM qd_stmt", DESIGNATED_TIMESTAMP, 0, 0).resultEnd();
                Assert.assertEquals(1, end.readDesignatedTimestamp());
                end.assertEnd();
            }
        });
    }

    @Test
    public void testDesignatedTimestampMatchesExec() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startWithSelectCache();
                 WireConnection conn = new WireConnection(maxBatchRows(4))) {
                createWindowTable(serverMain, 10);
                // the designated timestamp between other columns, at nanosecond precision
                serverMain.execute("CREATE TABLE qd_ns (s SYMBOL, ts TIMESTAMP_NS, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.execute("INSERT INTO qd_ns SELECT (x % 3)::SYMBOL, (x * 1_000)::TIMESTAMP_NS, x * 1.5 FROM long_sequence(10)");
                serverMain.awaitTable("qd_ns");
                // a non-partitioned table, which is not a WAL table
                serverMain.execute("CREATE TABLE qd_plain (ts TIMESTAMP, x LONG) TIMESTAMP(ts)");
                serverMain.execute("INSERT INTO qd_plain SELECT x::TIMESTAMP, x FROM long_sequence(10)");
                // documented semantics first, then shapes whose index only /exec knows
                final Object[][] knownQueries = {
                        {"SELECT * FROM qd_window", 1},
                        {"SELECT ts, x FROM qd_window", 0},
                        {"SELECT x FROM qd_window", QwpEgressMsgKind.NO_DESIGNATED_TIMESTAMP},
                        {"SELECT x FROM long_sequence(3)", QwpEgressMsgKind.NO_DESIGNATED_TIMESTAMP},
                        {"SELECT * FROM qd_ns", 1},
                        {"SELECT * FROM qd_plain", 0},
                        // an empty result still describes its columns
                        {"SELECT * FROM qd_window WHERE x < 0", 1},
                        {"SELECT * FROM (SELECT x, x::TIMESTAMP t FROM long_sequence(3)) TIMESTAMP(t)", 1},
                };
                final String[] otherQueries = {
                        "SELECT x, ts t FROM qd_window",
                        "SELECT * FROM qd_window WHERE x > 5",
                        "SELECT * FROM qd_window ORDER BY ts DESC",
                        "SELECT * FROM qd_window ORDER BY x DESC",
                        "SELECT * FROM qd_window LIMIT 3",
                        "SELECT * FROM qd_window LIMIT -3",
                        "SELECT ts, count() FROM qd_window SAMPLE BY 1s",
                        "SELECT x % 3 k, count() FROM qd_window GROUP BY k",
                        "SELECT * FROM qd_ns LATEST ON ts PARTITION BY s",
                        "SELECT * FROM qd_ns WHERE s = '1'",
                        "SELECT * FROM (SELECT ts, x FROM qd_window WHERE x > 2)",
                        "WITH t AS (SELECT x, ts FROM qd_window) SELECT * FROM t",
                        "SELECT * FROM qd_window a ASOF JOIN qd_plain b",
                        "SELECT * FROM qd_window a JOIN qd_plain b ON a.x = b.x",
                        "SELECT * FROM qd_window UNION ALL SELECT * FROM qd_window",
                        "SELECT x, ts, row_number() OVER (ORDER BY ts DESC) FROM qd_window",
                        "EXPLAIN SELECT * FROM qd_window",
                };
                final ObjList<String> queries = new ObjList<>();
                for (Object[] q : knownQueries) {
                    final String sql = (String) q[0];
                    Assert.assertEquals(sql, q[1], execDesignatedTimestamp(sql));
                    queries.add(sql);
                }
                for (String sql : otherQueries) {
                    queries.add(sql);
                }
                // alone, then behind the row count and the statistics, through the
                // page-frame path and through a row window; each SQL twice, the
                // second time from the select cache
                final long[] flagSets = {
                        DESIGNATED_TIMESTAMP,
                        DESIGNATED_TIMESTAMP | DETAILS | WINDOW,
                };
                long requestId = 1;
                for (int i = 0, n = queries.size(); i < n; i++) {
                    final String sql = queries.getQuick(i);
                    final int expected = execDesignatedTimestamp(sql);
                    for (long flags : flagSets) {
                        for (int run = 0; run < 2; run++) {
                            final ResultEnd end = conn.query(requestId++, sql, flags, 1, 5).resultEnd();
                            if ((flags & QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS) != 0) {
                                Assert.assertEquals(sql, execCount(sql), end.readRowCount());
                                final Stats stats = end.readStats();
                                if (run == 1 && !sql.startsWith("EXPLAIN")) {
                                    assertFromSelectCache(sql, stats);
                                }
                            }
                            Assert.assertEquals(sql + " [flags=" + flags + ']', expected, end.readDesignatedTimestamp());
                            end.assertEnd();
                        }
                    }
                }

                // a bind variable
                conn.send(QwpWireTestFixtures.buildQueryRequest(requestId, "SELECT * FROM qd_window WHERE x > $1", 0,
                        DESIGNATED_TIMESTAMP, 0, 0, 5));
                final Response bound = conn.readResponse(requestId);
                Assert.assertEquals("x > 5 leaves 6, 7, 8 and 9", 4, bound.longs.size());
                final ResultEnd boundEnd = bound.resultEnd();
                Assert.assertEquals(1, boundEnd.readDesignatedTimestamp());
                boundEnd.assertEnd();
            }
        });
    }

    @Test
    public void testDesignatedTimestampOfStreamingQuerySurvivesRejectedRequest() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 WireConnection conn = new WireConnection(maxBatchRows(7))) {
                createWindowTable(serverMain, 100);
                // the first query streams one batch, then waits for credit
                conn.send(QwpWireTestFixtures.buildQueryRequest(1, "SELECT x, ts FROM qd_window", 1, DESIGNATED_TIMESTAMP, 0, 0));
                Response r = new Response();
                conn.readBatch(r, 1);
                Assert.assertEquals(7, r.longs.size());

                // a second request while it waits, for a result without a
                // designated timestamp, is rejected before it runs
                conn.send(QwpWireTestFixtures.buildQueryRequest(2, "SELECT x FROM long_sequence(3)", 0, DESIGNATED_TIMESTAMP, 0, 0));
                QueryError rejected = conn.readResponse(2).queryError();
                Assert.assertEquals("Phase 1 egress supports a single in-flight query per connection", rejected.message);
                rejected.assertEnd();

                // the first query ends with its own designated timestamp
                conn.send(QwpWireTestFixtures.buildCreditFrame(1, 1 << 20));
                conn.readResponse(1, r);
                Assert.assertEquals(100, r.longs.size());
                ResultEnd end = r.resultEnd();
                Assert.assertEquals(100, end.totalRows);
                Assert.assertEquals(1, end.readDesignatedTimestamp());
                end.assertEnd();
            }
        });
    }

    @Test
    public void testDetailsDoNotLeakToNextQuery() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 WireConnection conn = new WireConnection("")) {
                createWindowTable(serverMain, 100);
                Response windowed = conn.query(1, "SELECT x FROM qd_window", DETAILS | WINDOW, 10, 5);
                assertSequence(windowed.longs, 10, 5);
                ResultEnd end = windowed.resultEnd();
                Assert.assertEquals(100, end.readRowCount());
                end.readStats();
                end.assertEnd();

                // the same SQL with no flags: every row, and a baseline RESULT_END
                Response plain = conn.query(2, "SELECT x FROM qd_window", 0, 0, 0);
                assertSequence(plain.longs, 0, 100);
                ResultEnd plainEnd = plain.resultEnd();
                Assert.assertEquals(100, plainEnd.totalRows);
                plainEnd.assertEnd();

                Response failed = conn.query(3, "SELECT x FROM qd_missing", DETAILS, 0, 0);
                Assert.assertEquals(14, failed.queryError().readPosition());
                Response baselineError = conn.query(4, "SELECT x FROM qd_missing", 0, 0, 0);
                QueryError error = baselineError.queryError();
                Assert.assertEquals("[14] table does not exist [table=qd_missing]", error.message);
                error.assertEnd();

                Response done = conn.query(5, "INSERT INTO qd_window VALUES (100, 100::TIMESTAMP)", 0, 0, 0);
                ExecDone execDone = done.execDone();
                Assert.assertEquals(1, execDone.rowsAffected);
                execDone.assertEnd();
            }
        });
    }

    @Test
    public void testEmptyQueryIsExecDoneOfTypeEmpty() throws Exception {
        // /exec answers an empty query with an "empty query" notice; egress ends
        // it with EXEC_DONE whose op_type is EMPTY.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented(PropertyKey.HTTP_FROZEN_CLOCK.getEnvVarName(), "true");
                 WireConnection conn = new WireConnection("")) {
                for (String sql : new String[]{"", "   ", "-- only a comment", "/* only a block comment */"}) {
                    ExecDone plain = conn.query(1, sql, 0, 0, 0).execDone();
                    Assert.assertEquals(sql, CompiledQuery.EMPTY, plain.opType);
                    Assert.assertEquals(0, plain.rowsAffected);
                    plain.assertEnd();

                    ExecDone detailed = conn.query(2, sql, DETAILS | WINDOW, 1, 1).execDone();
                    Assert.assertEquals(sql, CompiledQuery.EMPTY, detailed.opType);
                    detailed.readStats().assertFrozen(false);
                    detailed.assertEnd();
                }
            }
        });
    }

    @Test
    public void testErrorMessageByErrorType() {
        // the bare message drops the [n] prefix getMessage() adds
        final SqlException sqlException = SqlException.$(14, "table does not exist [table=t]");
        TestUtils.assertEquals("table does not exist [table=t]", QwpEgressUpgradeProcessor.errorMessage(sqlException, true));
        TestUtils.assertEquals("[14] table does not exist [table=t]", QwpEgressUpgradeProcessor.errorMessage(sqlException, false));
        final CairoException cairoException = CairoException.critical(2).put("could not open");
        TestUtils.assertEquals("could not open", QwpEgressUpgradeProcessor.errorMessage(cairoException, true));
        TestUtils.assertEquals("[2] could not open", QwpEgressUpgradeProcessor.errorMessage(cairoException, false));
        // an error without the flyweight message keeps getMessage(), or its class name
        TestUtils.assertEquals("boom", QwpEgressUpgradeProcessor.errorMessage(new IllegalStateException("boom"), true));
        TestUtils.assertEquals("boom", QwpEgressUpgradeProcessor.errorMessage(new IllegalStateException("boom"), false));
        TestUtils.assertEquals("NullPointerException", QwpEgressUpgradeProcessor.errorMessage(new NullPointerException(), true));
        TestUtils.assertEquals("NullPointerException", QwpEgressUpgradeProcessor.errorMessage(new NullPointerException(), false));
        // a flyweight container whose message is null
        final CairoError noMessage = new CairoError((Throwable) null);
        TestUtils.assertEquals("CairoError", QwpEgressUpgradeProcessor.errorMessage(noMessage, true));
        TestUtils.assertEquals("CairoError", QwpEgressUpgradeProcessor.errorMessage(noMessage, false));
    }

    @Test
    public void testErrorOnResumeThroughCreditReportsPosition() throws Exception {
        // An error after the first batch, while the stream resumes on CREDIT,
        // ends the query through handleCredit's error path. A send chunk that
        // takes the 7-row batch and the error in one piece keeps every send of
        // the test from parking, whatever the seed.
        sendChunk = 4_096;
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented();
                 WireConnection conn = new WireConnection(maxBatchRows(7))) {
                for (int flagged = 0; flagged < 2; flagged++) {
                    final long requestId = 10 + flagged;
                    conn.send(QwpWireTestFixtures.buildQueryRequest(requestId, "SELECT x FROM long_sequence(100)", 1,
                            flagged == 1 ? QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION : 0, 0, 0));
                    final Response r = new Response();
                    final int batchBytes = conn.readBatch(r, requestId);
                    QwpEgressUpgradeProcessor.DEBUG_FORCE_INTERNAL_ERROR_ON_RESUME = 1;
                    try {
                        conn.send(QwpWireTestFixtures.buildCreditFrame(requestId, batchBytes));
                        conn.readResponse(requestId, r);
                    } finally {
                        QwpEgressUpgradeProcessor.DEBUG_FORCE_INTERNAL_ERROR_ON_RESUME = 0;
                    }
                    Assert.assertEquals(1, r.batches);
                    final QueryError error = r.queryError();
                    Assert.assertEquals(QwpConstants.STATUS_INTERNAL_ERROR, error.status);
                    if (flagged == 1) {
                        Assert.assertEquals("synthetic internal error on resume (DEBUG_FORCE_INTERNAL_ERROR_ON_RESUME)", error.message);
                        Assert.assertEquals(0, error.readPosition());
                    } else {
                        Assert.assertEquals("[0] synthetic internal error on resume (DEBUG_FORCE_INTERNAL_ERROR_ON_RESUME)", error.message);
                    }
                    error.assertEnd();
                }
            }
        });
    }

    @Test
    public void testErrorOnResumeThroughParkedSendReportsPosition() throws Exception {
        // A 100-row batch, some 830 bytes, overflows a 256-byte send chunk, so
        // its send parks and the stream resumes through resumeSend, where the
        // next batch fails. The error frame, some 110 bytes, goes out whole.
        sendChunk = 256;
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented();
                 WireConnection conn = new WireConnection(maxBatchRows(100))) {
                for (int flagged = 0; flagged < 2; flagged++) {
                    final long requestId = 20 + flagged;
                    QwpEgressUpgradeProcessor.DEBUG_FORCE_INTERNAL_ERROR_ON_RESUME = 1;
                    try {
                        conn.send(QwpWireTestFixtures.buildQueryRequest(requestId, "SELECT x FROM long_sequence(1000)", 0,
                                flagged == 1 ? QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION : 0, 0, 0));
                        final Response r = conn.readResponse(requestId);
                        Assert.assertEquals(1, r.batches);
                        assertSequence(r.longs, 1, 100);
                        final QueryError error = r.queryError();
                        Assert.assertEquals(QwpConstants.STATUS_INTERNAL_ERROR, error.status);
                        if (flagged == 1) {
                            Assert.assertEquals("synthetic internal error on resume (DEBUG_FORCE_INTERNAL_ERROR_ON_RESUME)", error.message);
                            Assert.assertEquals(0, error.readPosition());
                        } else {
                            Assert.assertEquals("[0] synthetic internal error on resume (DEBUG_FORCE_INTERNAL_ERROR_ON_RESUME)", error.message);
                        }
                        error.assertEnd();
                    } finally {
                        QwpEgressUpgradeProcessor.DEBUG_FORCE_INTERNAL_ERROR_ON_RESUME = 0;
                    }
                }
            }
        });
    }

    @Test
    public void testErrorPositionByErrorType() {
        // the SQL engine's errors carry a position into the SQL text, as on /exec
        Assert.assertEquals(17, QwpEgressUpgradeProcessor.errorPosition(SqlException.$(17, "bad sql")));
        Assert.assertEquals(9, QwpEgressUpgradeProcessor.errorPosition(ImplicitCastException.instance().position(9)));
        Assert.assertEquals(4, QwpEgressUpgradeProcessor.errorPosition(CairoException.nonCritical().position(4).put("x")));
        // a CairoException that names no position reports 0, as /exec does
        Assert.assertEquals(0, QwpEgressUpgradeProcessor.errorPosition(CairoException.queryTimedOut()));
        Assert.assertEquals(0, QwpEgressUpgradeProcessor.errorPosition(new CairoError("broken")));
        // errors that do not come from the SQL text point nowhere
        Assert.assertEquals(QwpEgressMsgKind.NO_ERROR_POSITION, QwpEgressUpgradeProcessor.errorPosition(
                QwpParseException.instance(QwpParseException.ErrorCode.INSUFFICIENT_DATA).put("truncated")));
        Assert.assertEquals(QwpEgressMsgKind.NO_ERROR_POSITION, QwpEgressUpgradeProcessor.errorPosition(
                QwpRowExceedsBufferException.instance(3, 1_024, 1, false)));
        Assert.assertEquals(QwpEgressMsgKind.NO_ERROR_POSITION, QwpEgressUpgradeProcessor.errorPosition(
                HttpException.instance("egress send buffer too small")));
        Assert.assertEquals(QwpEgressMsgKind.NO_ERROR_POSITION, QwpEgressUpgradeProcessor.errorPosition(
                new NullPointerException()));
        Assert.assertEquals(QwpEgressMsgKind.NO_ERROR_POSITION, QwpEgressUpgradeProcessor.errorPosition(
                new OutOfMemoryError()));
    }

    @Test
    public void testErrorPositionIsUtf16Offset() throws Exception {
        // The position counts UTF-16 code units, the unit of a JavaScript string
        // index: 'é' and '€' are one unit each but 2 and 3 UTF-8 bytes, and the
        // emoji is two units and 4 bytes.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented();
                 WireConnection conn = new WireConnection("")) {
                final String sql = "SELECT 'é€\uD83D\uDE00' s FROM qd_missing";
                QueryError error = conn.query(1, sql, QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION, 0, 0).queryError();
                Assert.assertEquals("table does not exist [table=qd_missing]", error.message);
                Assert.assertEquals(sql.indexOf("qd_missing"), error.readPosition());
                // 21 UTF-16 units precede the table name, against 26 UTF-8 bytes
                Assert.assertEquals(21, sql.indexOf("qd_missing"));
                Assert.assertEquals(26, sql.substring(0, 21).getBytes(StandardCharsets.UTF_8).length);
                Assert.assertEquals(execPosition(sql), sql.indexOf("qd_missing"));
                error.assertEnd();
            }
        });
    }

    @Test
    public void testErrorPositionMatchesExec() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 WireConnection conn = new WireConnection("")) {
                createWindowTable(serverMain, 10);
                serverMain.execute("CREATE TABLE qd_arr (a DOUBLE[], b DOUBLE[])");
                serverMain.execute("INSERT INTO qd_arr VALUES (ARRAY[1.0, 2.0], ARRAY[1.0, 2.0, 3.0])");
                // {sql, status, bare message, position}
                final Object[][] cases = {
                        // compile errors
                        {"SELECT x FROM qd_missing", QwpConstants.STATUS_PARSE_ERROR,
                                "table does not exist [table=qd_missing]", 14},
                        {"SELECT nope FROM qd_window", QwpConstants.STATUS_PARSE_ERROR,
                                "Invalid column: nope", 7},
                        {"SELECT x FROM qd_window WHERE", QwpConstants.STATUS_PARSE_ERROR,
                                "empty where clause", 24},
                        // a non-SELECT: the DROP fails at execution
                        {"DROP TABLE qd_missing", QwpConstants.STATUS_PARSE_ERROR,
                                "table does not exist [table=qd_missing]", 11},
                        // a runtime error raised while the rows stream
                        {"SELECT a + b FROM qd_arr", QwpConstants.STATUS_INTERNAL_ERROR,
                                "arrays have incompatible shapes [leftShape=[2], rightShape=[3]]", 7},
                };
                long requestId = 1;
                for (Object[] c : cases) {
                    final String sql = (String) c[0];
                    QueryError error = conn.query(requestId++, sql, QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION, 0, 0).queryError();
                    Assert.assertEquals(sql, (byte) c[1], error.status);
                    Assert.assertEquals(sql, c[2], error.message);
                    final int position = error.readPosition();
                    Assert.assertEquals(sql, (int) c[3], position);
                    Assert.assertEquals(sql, execPosition(sql), position);
                    error.assertEnd();
                }
            }
        });
    }

    @Test
    public void testErrorPositionOfCopyFromStdin() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 WireConnection conn = new WireConnection("")) {
                createWindowTable(serverMain, 1);
                QueryError error = conn.query(1, "COPY qd_window FROM stdin", QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION, 0, 0).queryError();
                Assert.assertEquals(QwpConstants.STATUS_PARSE_ERROR, error.status);
                Assert.assertEquals("COPY ... FROM is not supported on egress", error.message);
                Assert.assertEquals(0, error.readPosition());
                error.assertEnd();

                QueryError baseline = conn.query(2, "COPY qd_window FROM stdin", 0, 0, 0).queryError();
                Assert.assertEquals("COPY ... FROM is not supported on egress", baseline.message);
                baseline.assertEnd();
            }
        });
    }

    @Test
    public void testFailedSkipAndCountAreQueryErrors() throws Exception {
        // A row window reads rows it does not stream: the skip reads the rows it
        // leaves out, and the count reads the rows past the window. A failure
        // there fails the query, as a failure in a batch does, and the server
        // records it the same way, on the query error counter.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented(PropertyKey.METRICS_ENABLED.getEnvVarName(), "true");
                 WireConnection conn = new WireConnection("")) {
                final HealthMetrics health = serverMain.getEngine().getMetrics().healthMetrics();
                // the filter fails at x = 10, whose 10 * 1_000 does not fit DECIMAL(4,0)
                final String sql = "SELECT x FROM long_sequence(100) WHERE (x * 1_000)::DECIMAL(4,0) > 0::DECIMAL(4,0)";
                final long errorsBefore = health.queryErrorCounter();

                // without a window, the stream reaches the failing row
                assertFailsAtRow10(conn.query(1, sql, 0, 0, 0));
                Assert.assertEquals(errorsBefore + 1, health.queryErrorCounter());

                // the skip reads past the failing row
                assertFailsAtRow10(conn.query(2, sql, WINDOW, 20, 5));
                Assert.assertEquals(errorsBefore + 2, health.queryErrorCounter());

                // the window ends ahead of the failing row, and its count reads past it
                assertFailsAtRow10(conn.query(3, sql, QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS | QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS, 0, 5));
                Assert.assertEquals(errorsBefore + 3, health.queryErrorCounter());

                // a window that ends ahead of the failing row succeeds, and counts no error
                Response r = conn.query(4, sql, WINDOW, 2, 5);
                assertSequence(r.longs, 3, 5);
                r.resultEnd().assertEnd();
                Assert.assertEquals(errorsBefore + 3, health.queryErrorCounter());
            }
        });
    }

    @Test
    public void testJitCompiledMatchesExec() throws Exception {
        assertJitCompiled(true);
    }

    @Test
    public void testJitCompiledWhenJitDisabled() throws Exception {
        assertJitCompiled(false);
    }

    @Test
    public void testOmitBinaryValuesDoesNotLeakToNextQuery() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 WireConnection conn = new WireConnection("")) {
                createBinaryTable(serverMain);
                assertBinaryRows(conn.query(1, BINARY_SQL, OMIT_BINARY_VALUES, 0, 0), true);

                // a statement and an error in between ignore the flag
                ExecDone created = conn.query(2, "CREATE TABLE qd_other (x LONG)", OMIT_BINARY_VALUES, 0, 0).execDone();
                Assert.assertEquals(CompiledQuery.CREATE_TABLE, created.opType);
                created.assertEnd();
                QueryError failed = conn.query(3, "SELECT b FROM qd_missing", OMIT_BINARY_VALUES, 0, 0).queryError();
                Assert.assertEquals("[14] table does not exist [table=qd_missing]", failed.message);
                failed.assertEnd();

                // the same SQL without the flag gets the values, and with the flag
                // again goes without them
                assertBinaryRows(conn.query(4, BINARY_SQL, 0, 0, 0), false);
                assertBinaryRows(conn.query(5, BINARY_SQL, OMIT_BINARY_VALUES, 0, 0), true);
            }
        });
    }

    @Test
    public void testOmitBinaryValuesKeepsTheLayout() throws Exception {
        // The flag empties the non-NULL BINARY values and changes nothing else:
        // the batch is shorter by the bytes of the values, the other columns
        // and the NULLs stay, and the trailers the request asks for follow.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 WireConnection conn = new WireConnection("")) {
                createBinaryTable(serverMain);
                final Response full = conn.query(1, BINARY_SQL, 0, 0, 0);
                assertBinaryRows(full, false);
                final Response omitted = conn.query(2, BINARY_SQL, OMIT_BINARY_VALUES, 0, 0);
                assertBinaryRows(omitted, true);
                Assert.assertEquals(1, full.batches);
                Assert.assertEquals(1, omitted.batches);
                Assert.assertEquals("the batch loses the bytes of the values, and nothing else",
                        full.batchBytes - BINARY_VALUE_BYTES, omitted.batchBytes);

                // through a row window, behind the other trailers; rows 1 and 2
                // hold the NULL and the empty value
                final Response windowed = conn.query(3, BINARY_SQL,
                        OMIT_BINARY_VALUES | DETAILS | WINDOW | DESIGNATED_TIMESTAMP, 1, 2);
                assertSequence(windowed.longs, 1, 2);
                Assert.assertEquals(2, windowed.binaries.size());
                Assert.assertNull(windowed.binaries.getQuick(0));
                Assert.assertArrayEquals(new byte[0], windowed.binaries.getQuick(1));
                Assert.assertEquals("b", windowed.strings.getQuick(0));
                Assert.assertNull(windowed.strings.getQuick(1));
                final ResultEnd end = windowed.resultEnd();
                Assert.assertEquals(2, end.totalRows);
                Assert.assertEquals(BINARY_VALUES.length, end.readRowCount());
                end.readStats();
                Assert.assertEquals(QwpEgressMsgKind.NO_DESIGNATED_TIMESTAMP, end.readDesignatedTimestamp());
                end.assertEnd();

                // the bytes of a non-empty value, through the same window, again
                final Response windowedFull = conn.query(4, BINARY_SQL, WINDOW, 3, 1);
                assertSequence(windowedFull.longs, 3, 1);
                Assert.assertArrayEquals(BINARY_VALUES[3], windowedFull.binaries.getQuick(0));
                windowedFull.resultEnd().assertEnd();
            }
        });
    }

    @Test
    public void testOmitBinaryValuesOfStreamingQuerySurvivesRejectedRequest() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 WireConnection conn = new WireConnection(maxBatchRows(7))) {
                // a third of the values NULL
                serverMain.execute("CREATE TABLE qd_blobs (id LONG, b BINARY, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.execute("INSERT INTO qd_blobs SELECT x, rnd_bin(1, 32, 2), x::TIMESTAMP FROM long_sequence(100)");
                serverMain.awaitTable("qd_blobs");
                final LongList lengths = conn.query(1, "SELECT length(b) FROM qd_blobs", 0, 0, 0).longs;

                // the query streams one batch, then waits for credit
                conn.send(QwpWireTestFixtures.buildQueryRequest(2, "SELECT id, b FROM qd_blobs", 1, OMIT_BINARY_VALUES, 0, 0));
                final Response r = new Response();
                conn.readBatch(r, 2);
                Assert.assertEquals(7, r.longs.size());

                // a second request while it waits, which asks for the values, is
                // rejected before it runs
                conn.send(QwpWireTestFixtures.buildQueryRequest(3, "SELECT id, b FROM qd_blobs", 0, 0, 0, 0));
                final QueryError rejected = conn.readResponse(3).queryError();
                Assert.assertEquals("Phase 1 egress supports a single in-flight query per connection", rejected.message);
                rejected.assertEnd();

                // the first query sends the rest of its values empty too
                conn.send(QwpWireTestFixtures.buildCreditFrame(2, 1 << 20));
                conn.readResponse(2, r);
                assertSequence(r.longs, 1, 100);
                assertBinaryValuesOmitted(lengths, r);
                final ResultEnd end = r.resultEnd();
                Assert.assertEquals(100, end.totalRows);
                end.assertEnd();
            }
        });
    }

    @Test
    public void testOmitBinaryValuesSendsNoValueBytes() throws Exception {
        // 100 values of 64 KiB, 6.25 MiB in all: the whole result streams in
        // fewer bytes than one of them takes, through page frames read forwards
        // and backwards, and through a filter's RecordCursor
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 WireConnection conn = new WireConnection("")) {
                serverMain.execute("CREATE TABLE qd_blobs (id LONG, b BINARY, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.execute("INSERT INTO qd_blobs SELECT x, rnd_bin(65_536, 65_536, 0), x::TIMESTAMP FROM long_sequence(100)");
                serverMain.awaitTable("qd_blobs");
                serverMain.assertSql("SELECT count(), sum(length(b)) FROM qd_blobs", "count\tsum\n100\t6553600\n");

                final String[] queries = {
                        "SELECT id, b FROM qd_blobs",
                        "SELECT id, b FROM qd_blobs ORDER BY ts DESC",
                        "SELECT id, b FROM qd_blobs WHERE id % 2 = 0",
                };
                final long[][] ids = {{1, 1, 100}, {100, -1, 100}, {2, 2, 50}};
                for (int q = 0; q < queries.length; q++) {
                    final Response r = conn.query(q + 1, queries[q], OMIT_BINARY_VALUES, 0, 0);
                    final String msg = queries[q];
                    Assert.assertEquals(msg, ids[q][2], r.longs.size());
                    for (int i = 0, n = r.longs.size(); i < n; i++) {
                        Assert.assertEquals(msg, ids[q][0] + i * ids[q][1], r.longs.getQuick(i));
                        Assert.assertArrayEquals(msg, new byte[0], r.binaries.getQuick(i));
                    }
                    Assert.assertEquals(msg, 0, r.binaryValueBytes);
                    Assert.assertTrue(msg + " took " + r.batchBytes + " bytes", r.batchBytes < 65_536);
                    final ResultEnd end = r.resultEnd();
                    Assert.assertEquals(msg, ids[q][2], end.totalRows);
                    end.assertEnd();
                }
            }
        });
    }

    @Test
    public void testQueryErrorPositionFollowsTruncatedMessage() throws Exception {
        // The message is cut at a character boundary to fit its cap; the position
        // still follows it, in the 4 bytes the caller reserves past the cap.
        TestUtils.assertMemoryLeak(() -> {
            final int cap = 64;
            final long buf = Unsafe.malloc(cap, MemoryTag.NATIVE_DEFAULT);
            try {
                final String msg = "x".repeat(40) + "\u20AC".repeat(10); // 40 + 30 bytes
                for (int position : new int[]{QwpEgressMsgKind.NO_ERROR_POSITION, 0, 1, Integer.MAX_VALUE}) {
                    final int msgCap = cap - 12 - Integer.BYTES;
                    final long end = QwpEgressFrameWriter.writeQueryError(buf, 42, QwpConstants.STATUS_PARSE_ERROR, msg, msgCap, position);
                    final byte[] body = new byte[(int) (end - buf)];
                    for (int i = 0; i < body.length; i++) {
                        body[i] = Unsafe.getByte(buf + i);
                    }
                    // msg_kind, request_id, status and msg_len, 46 message bytes, the position
                    Assert.assertEquals(12 + 46 + Integer.BYTES, body.length);
                    Assert.assertEquals(QwpEgressMsgKind.QUERY_ERROR, body[0]);
                    final WireReader rd = new WireReader(body, 1);
                    Assert.assertEquals(42, rd.i64());
                    Assert.assertEquals(QwpConstants.STATUS_PARSE_ERROR, rd.u8());
                    // 48 bytes of cap: the 40 ASCII bytes and two whole 3-byte euro signs
                    Assert.assertEquals("x".repeat(40) + "\u20AC\u20AC", rd.utf8(rd.u16()));
                    Assert.assertEquals(position, rd.i32());
                    Assert.assertEquals(0, rd.remaining());
                }
            } finally {
                Unsafe.free(buf, cap, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testQueryStatsBlockEncoding() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int cap = QwpEgressFrameWriter.QUERY_STATS_MAX_BYTES;
            final long buf = Unsafe.malloc(cap, MemoryTag.NATIVE_DEFAULT);
            try {
                final long[] values = {0, 1, 127, 128, 16_383, 16_384, 1_000_000_000L, Long.MAX_VALUE};
                for (long v : values) {
                    for (boolean isJit : new boolean[]{false, true}) {
                        final long end = QwpEgressFrameWriter.writeQueryStats(buf, v, Long.MAX_VALUE - v, v / 2, v / 3, isJit);
                        Assert.assertTrue("stats block overruns its bound", end - buf <= cap);
                        final byte[] block = new byte[(int) (end - buf)];
                        for (int i = 0; i < block.length; i++) {
                            block[i] = Unsafe.getByte(buf + i);
                        }
                        final WireReader rd = new WireReader(block, 0);
                        Assert.assertEquals(v, rd.varint());
                        Assert.assertEquals(Long.MAX_VALUE - v, rd.varint());
                        Assert.assertEquals(v / 2, rd.varint());
                        Assert.assertEquals(v / 3, rd.varint());
                        Assert.assertEquals(isJit ? QwpEgressMsgKind.STATS_FLAG_JIT_COMPILED : 0, rd.u8());
                        Assert.assertEquals(0, rd.remaining());
                    }
                }
            } finally {
                Unsafe.free(buf, cap, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testRejectedSecondRequestLeavesStreamingQueryDetails() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented(PropertyKey.HTTP_FROZEN_CLOCK.getEnvVarName(), "false");
                 WireConnection conn = new WireConnection(maxBatchRows(7))) {
                createWindowTable(serverMain, 100);
                // the first query streams one batch, then waits for credit
                conn.send(QwpWireTestFixtures.buildQueryRequest(1, "SELECT x FROM qd_window", 1, DETAILS | WINDOW, 5, 50));
                Response r = new Response();
                conn.readBatch(r, 1);
                Assert.assertEquals(7, r.longs.size());

                // a second request while it waits: rejected with a baseline frame,
                // although it asked for the position, as its flags are never read
                conn.send(QwpWireTestFixtures.buildQueryRequest(2, "SELECT x FROM qd_missing", 0, DETAILS, 0, 0));
                QueryError rejected = conn.readResponse(2).queryError();
                Assert.assertEquals(QwpConstants.STATUS_PARSE_ERROR, rejected.status);
                Assert.assertEquals("Phase 1 egress supports a single in-flight query per connection", rejected.message);
                rejected.assertEnd();

                // the first query resumes with its own window, count and statistics
                conn.send(QwpWireTestFixtures.buildCreditFrame(1, 1 << 20));
                conn.readResponse(1, r);
                assertSequence(r.longs, 5, 50);
                ResultEnd end = r.resultEnd();
                Assert.assertEquals(50, end.totalRows);
                Assert.assertEquals(100, end.readRowCount());
                Stats stats = end.readStats();
                Assert.assertTrue(stats.toString(), stats.clientWaitNanos > 0);
                end.assertEnd();
            }
        });
    }

    @Test
    public void testRejectedSecondRequestLeavesStreamingQueryTimeout() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented();
                 WireConnection conn = new WireConnection(maxBatchRows(7))) {
                // the first query, with a 500ms timeout, streams one batch, then
                // waits for credit
                conn.send(withTimeoutMs(QwpWireTestFixtures.buildQueryRequest(1, "SELECT x FROM long_sequence(10_000_000)", 1,
                        QwpEgressMsgKind.QUERY_FLAG_TIMEOUT, 0, 0), 500));
                Response r = new Response();
                conn.readBatch(r, 1);
                assertSequence(r.longs, 1, 7);

                // a second request, without a timeout, while it waits: rejected
                // before its flags are read
                conn.send(QwpWireTestFixtures.buildQueryRequest(2, "SELECT x FROM long_sequence(3)", 0, 0, 0, 0));
                QueryError rejected = conn.readResponse(2).queryError();
                Assert.assertEquals(QwpConstants.STATUS_PARSE_ERROR, rejected.status);
                Assert.assertEquals("Phase 1 egress supports a single in-flight query per connection", rejected.message);
                rejected.assertEnd();

                // once the 500ms have passed, the CREDIT resumes the first query
                // into its timeout, reported as the timeout of a query that
                // carried one
                Os.sleep(1_000);
                conn.send(QwpWireTestFixtures.buildCreditFrame(1, 1 << 20));
                conn.readResponse(1, r);
                Assert.assertEquals("no batch goes out after the timeout", 1, r.batches);
                QueryError timedOut = r.queryError();
                Assert.assertEquals(QwpConstants.STATUS_QUERY_TIMEOUT, timedOut.status);
                TestUtils.assertContains(timedOut.message, "timeout, query aborted");
                TestUtils.assertContains(timedOut.message, "timeout=500ms]");
                timedOut.assertEnd();

                // the connection stays usable
                Response next = conn.query(3, "SELECT x FROM long_sequence(3)", 0, 0, 0);
                assertSequence(next.longs, 1, 3);
                ResultEnd end = next.resultEnd();
                Assert.assertEquals(3, end.totalRows);
                end.assertEnd();
            }
        });
    }

    @Test
    public void testRequestThatFailsToDecodeGetsBaselineError() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented();
                 WireConnection conn = new WireConnection("")) {
                // the flags ask for the position, but skip_rows is cut short, so
                // the request does not decode and its flags are not applied
                byte[] request = QwpWireTestFixtures.buildQueryRequest(7, "SELECT 1", 0, QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION, 0, 0);
                request = Arrays.copyOf(request, request.length + 1);
                request[request.length - 2] = (byte) (QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION | QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS);
                request[request.length - 1] = (byte) 0x80;
                conn.send(request);
                QueryError error = conn.readResponse(7).queryError();
                Assert.assertEquals(QwpConstants.STATUS_PARSE_ERROR, error.status);
                Assert.assertEquals("incomplete varint: buffer underflow", error.message);
                error.assertEnd();

                // the connection stays usable, and the next request's flags apply
                QueryError next = conn.query(8, "SELECT x FROM qd_missing", QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION, 0, 0).queryError();
                Assert.assertEquals(14, next.readPosition());
                next.assertEnd();
            }
        });
    }

    @Test
    public void testResultEndFollowsABatchThatFillsTheSendBuffer() throws Exception {
        // RESULT_END goes out in one send with the last batch when the send
        // buffer holds both, the longest RESULT_END the request's trailers can
        // make included, and in a send of its own when it does not. The length
        // of the one value moves the batch across that line, a byte at a time,
        // with and without the trailers. The send fragmentation parks every
        // send, so the stream also resumes after the batch it sent alone, then
        // finds no more rows and sends RESULT_END; a socket buffer that takes the
        // whole batch lets the send complete instead.
        // the smallest send buffer the handshake takes, rounded up
        final String sendBufferSize = "163840";
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented(
                    PropertyKey.HTTP_SEND_BUFFER_SIZE.getEnvVarName(), sendBufferSize,
                    PropertyKey.HTTP_FROZEN_CLOCK.getEnvVarName(), "true"
            )) {
                assertResultEndFollowsABatchThatFillsTheSendBuffer(Integer.parseInt(sendBufferSize));
            }
            try (TestServerMain ignored = startWithEnvVariables(
                    PropertyKey.HTTP_SEND_BUFFER_SIZE.getEnvVarName(), sendBufferSize,
                    PropertyKey.HTTP_NET_CONNECTION_SNDBUF.getEnvVarName(), "4194304",
                    PropertyKey.HTTP_FROZEN_CLOCK.getEnvVarName(), "true"
            )) {
                assertResultEndFollowsABatchThatFillsTheSendBuffer(Integer.parseInt(sendBufferSize));
            }
        });
    }

    @Test
    public void testSkipAbortedByQueryTimeout() throws Exception {
        // Skipping to the start of a row window reads the skipped rows of a result
        // whose filter hides where they end, under the query's circuit breaker. A
        // skip that outlasts query.timeout ends the query with QUERY_ERROR before
        // a batch goes out, frees the cursor and its factory, and leaves the
        // connection usable.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented(
                    PropertyKey.QUERY_TIMEOUT.getEnvVarName(), "500ms",
                    PropertyKey.HTTP_FROZEN_CLOCK.getEnvVarName(), "false"
            );
                 WireConnection conn = new WireConnection("")) {
                final String sql = "SELECT x FROM long_sequence(1_000_000_000_000) WHERE x % 2 = 0";
                for (int positioned = 0; positioned < 2; positioned++) {
                    final long flags = WINDOW | (positioned == 1 ? QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION : 0);
                    Response r = conn.query(1 + positioned, sql, flags, 4_000_000_000L, 10);
                    Assert.assertEquals("no batch goes out", 0, r.batches);
                    QueryError error = r.queryError();
                    Assert.assertEquals(QwpConstants.STATUS_LIMIT_EXCEEDED, error.status);
                    if (positioned == 1) {
                        // the position /exec reports for a timeout
                        TestUtils.assertContains(error.message, "timeout, query aborted");
                        Assert.assertFalse(error.message, error.message.startsWith("["));
                        Assert.assertEquals(0, error.readPosition());
                    } else {
                        Assert.assertTrue(error.message, error.message.startsWith("[-1] timeout, query aborted"));
                    }
                    error.assertEnd();
                }

                Response next = conn.query(3, "SELECT x FROM long_sequence(5)", WINDOW | QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS, 1, 2);
                assertSequence(next.longs, 2, 2);
                ResultEnd end = next.resultEnd();
                Assert.assertEquals(5, end.readRowCount());
                end.assertEnd();
            }
        });
    }

    @Test
    public void testStatsFrozenClock() throws Exception {
        // A frozen HTTP clock makes every duration exactly 0, so the frame bytes
        // are fully known: the block is present on each terminator that carries
        // one, in its place after the other fields.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented(PropertyKey.HTTP_FROZEN_CLOCK.getEnvVarName(), "true");
                 WireConnection conn = new WireConnection("")) {
                createWindowTable(serverMain, 20);
                ResultEnd end = conn.query(1, "SELECT x FROM qd_window", QwpEgressMsgKind.QUERY_FLAG_STATS, 0, 0).resultEnd();
                Assert.assertEquals(20, end.totalRows);
                end.readStats().assertFrozen(false);
                end.assertEnd();

                ResultEnd counted = conn.query(2, "SELECT x FROM qd_window", QwpEgressMsgKind.QUERY_FLAG_STATS
                        | QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS | QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS, 0, 3).resultEnd();
                Assert.assertEquals(3, counted.totalRows);
                Assert.assertEquals(20, counted.readRowCount());
                counted.readStats().assertFrozen(false);
                counted.assertEnd();

                ExecDone insert = conn.query(3, "INSERT INTO qd_window VALUES (20, 20::TIMESTAMP)", QwpEgressMsgKind.QUERY_FLAG_STATS, 0, 0).execDone();
                Assert.assertEquals(CompiledQuery.INSERT, insert.opType);
                Assert.assertEquals(1, insert.rowsAffected);
                insert.readStats().assertFrozen(false);
                insert.assertEnd();

                ExecDone ddl = conn.query(4, "CREATE TABLE qd_other (x LONG)", QwpEgressMsgKind.QUERY_FLAG_STATS, 0, 0).execDone();
                Assert.assertEquals(CompiledQuery.CREATE_TABLE, ddl.opType);
                ddl.readStats().assertFrozen(false);
                ddl.assertEnd();

                // statistics are not reported on errors
                QueryError error = conn.query(5, "SELECT x FROM qd_missing", QwpEgressMsgKind.QUERY_FLAG_STATS, 0, 0).queryError();
                Assert.assertEquals("[14] table does not exist [table=qd_missing]", error.message);
                error.assertEnd();
            }
        });
    }

    @Test
    public void testStatsMeasureClientWait() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented(
                    PropertyKey.HTTP_FROZEN_CLOCK.getEnvVarName(), "false",
                    PropertyKey.METRICS_ENABLED.getEnvVarName(), "true"
            );
                 WireConnection conn = new WireConnection(maxBatchRows(7))) {
                final QwpEgressMetrics metrics = serverMain.getEngine().getMetrics().qwpEgressMetrics();
                // the clock the server measures client_wait_ns with
                final NanosecondClock clock = serverMain.getConfiguration().getHttpServerConfiguration()
                        .getHttpContextConfiguration().getNanosecondClock();
                final long suspensionsBefore = metrics.creditSuspensionsCount();
                conn.send(QwpWireTestFixtures.buildQueryRequest(1, "SELECT x FROM long_sequence(100)", 1, QwpEgressMsgKind.QUERY_FLAG_STATS, 0, 0));
                Response r = new Response();
                conn.readBatch(r, 1);
                // The first batch spends the one byte of credit. The server starts the
                // client wait when it parks for more credit and counts the suspension only
                // after that, so the wait covers everything from the count to the CREDIT
                // below, however late the scheduler lets the server park.
                TestUtils.assertEventually(() -> Assert.assertTrue("the stream never parked for credit",
                        metrics.creditSuspensionsCount() > suspensionsBefore));
                final long waitStartNanos = clock.getTicks();
                Thread.sleep(300);
                final long waitedNanos = clock.getTicks() - waitStartNanos;
                conn.send(QwpWireTestFixtures.buildCreditFrame(1, 1 << 20));
                conn.readResponse(1, r);
                assertSequence(r.longs, 1, 100);
                Stats stats = r.resultEnd().readStats();
                Assert.assertTrue(stats + ", waitedNanos=" + waitedNanos, stats.clientWaitNanos >= waitedNanos);
                Assert.assertTrue(stats.toString(), stats.executeNanos >= stats.clientWaitNanos + stats.compileNanos);
                Assert.assertEquals(0, stats.countNanos);
            }
        });
    }

    @Test
    public void testStatsMeasureExecution() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented(PropertyKey.HTTP_FROZEN_CLOCK.getEnvVarName(), "false");
                 WireConnection conn = new WireConnection("")) {
                final long sleepMillis = 250;
                ResultEnd end = conn.query(1, "sleep(" + sleepMillis / 1000.0 + ")", QwpEgressMsgKind.QUERY_FLAG_STATS, 0, 0).resultEnd();
                Assert.assertEquals(1, end.totalRows);
                Stats stats = end.readStats();
                Assert.assertTrue(stats.toString(), stats.executeNanos >= sleepMillis * 1_000_000L);
                Assert.assertTrue(stats.toString(), stats.compileNanos > 0);
                Assert.assertTrue(stats.toString(), stats.executeNanos >= stats.compileNanos + stats.clientWaitNanos);
                Assert.assertEquals(0, stats.countNanos);
                Assert.assertFalse(stats.isJitCompiled);
                end.assertEnd();

                ExecDone ddl = conn.query(2, "CREATE TABLE qd_stats AS (SELECT x FROM long_sequence(1000))", QwpEgressMsgKind.QUERY_FLAG_STATS, 0, 0).execDone();
                Assert.assertEquals(CompiledQuery.CREATE_TABLE_AS_SELECT, ddl.opType);
                Stats ddlStats = ddl.readStats();
                Assert.assertTrue(ddlStats.toString(), ddlStats.compileNanos > 0);
                Assert.assertTrue(ddlStats.toString(), ddlStats.executeNanos >= ddlStats.compileNanos);
                Assert.assertEquals(0, ddlStats.countNanos);
                Assert.assertEquals(0, ddlStats.clientWaitNanos);
                ddl.assertEnd();
            }
        });
    }

    @Test
    public void testStatsReportZeroCompileOnCacheHit() throws Exception {
        // The second run finds the factory the first run put back into the
        // select cache, as /exec reports compiler: 0.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startWithSelectCache();
                 WireConnection conn = new WireConnection("")) {
                createWindowTable(serverMain, 10);
                Stats first = conn.query(1, "SELECT x FROM qd_window", QwpEgressMsgKind.QUERY_FLAG_STATS, 0, 0).resultEnd().readStats();
                Assert.assertTrue(first.toString(), first.compileNanos > 0);
                Stats second = conn.query(2, "SELECT x FROM qd_window", QwpEgressMsgKind.QUERY_FLAG_STATS, 0, 0).resultEnd().readStats();
                assertFromSelectCache("SELECT x FROM qd_window", second);
                Assert.assertTrue(second.toString(), second.executeNanos > 0);
            }
        });
    }

    /**
     * A released c-questdb-client or Python client with a per-query timeout sets
     * {@code QUERY_FLAG_TIMEOUT} and appends {@code timeout_ms}, and decodes only
     * the baseline frames. The timeout bit selects none of the query details:
     * the error and the end of a result come back as the baseline frames, with
     * no trailer.
     */
    @Test
    public void testTimeoutFlagGetsBaselineFrames() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 WireConnection conn = new WireConnection("")) {
                createWindowTable(serverMain, 3);
                final long flags = QwpEgressMsgKind.QUERY_FLAG_RESET_DICT | QwpEgressMsgKind.QUERY_FLAG_TIMEOUT;
                conn.send(withTimeoutMs(QwpWireTestFixtures.buildQueryRequest(1, "SELECT x FROM qd_missing", 0, flags, 0, 0), 5_000));
                QueryError error = conn.readResponse(1).queryError();
                Assert.assertEquals(QwpConstants.STATUS_PARSE_ERROR, error.status);
                Assert.assertEquals("[14] table does not exist [table=qd_missing]", error.message);
                error.assertEnd();

                conn.send(withTimeoutMs(QwpWireTestFixtures.buildQueryRequest(2, "SELECT x FROM qd_window", 0, flags, 0, 0), 5_000));
                Response r = conn.readResponse(2);
                assertSequence(r.longs, 0, 3);
                ResultEnd end = r.resultEnd();
                Assert.assertEquals(3, end.totalRows);
                end.assertEnd();
            }
        });
    }

    @Test
    public void testVariablesThatFailToDecodeGetBaselineError() throws Exception {
        // A request whose variables do not decode gets the baseline QUERY_ERROR,
        // which ends with its message: the request's flags are not applied.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented();
                 WireConnection conn = new WireConnection("")) {
                final long flags = QwpEgressMsgKind.QUERY_FLAG_VARIABLES | QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION;
                // the flag without its field
                final byte[] full = QwpWireTestFixtures.buildQueryRequest(1, "SELECT @lo", 0, flags, 0, 0, "", "");
                conn.send(Arrays.copyOf(full, full.length - 1));
                QueryError error = conn.readResponse(1).queryError();
                Assert.assertEquals(QwpConstants.STATUS_PARSE_ERROR, error.status);
                Assert.assertEquals("QUERY_REQUEST: variables missing", error.message);
                error.assertEnd();

                // the connection stays usable, and the next request's variables apply
                conn.send(QwpWireTestFixtures.buildQueryRequest(2, "SELECT @lo FROM long_sequence(1)", 0, flags, 0, 0, "", "@lo := 7L"));
                Response r = conn.readResponse(2);
                assertSequence(r.longs, 7, 1);
                r.resultEnd().assertEnd();
            }
        });
    }

    @Test
    public void testVariablesTrailers() throws Exception {
        // The error_source trailer ends a QUERY_ERROR, behind the trailers of the
        // other flags, when the request declares variables: whether the error
        // lies in them, whose position is then a UTF-16 index into them. It is
        // the only trailer variables add: RESULT_END and EXEC_DONE carry none.
        final String variables = "@s := '\u00e9\u20ac\uD83D\uDE00', @lo := 1 +";
        final long flags = QwpEgressMsgKind.QUERY_FLAG_VARIABLES | QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION;
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented();
                 WireConnection conn = new WireConnection("")) {
                // an error in the variables, at the ':=' of @lo: 18 UTF-16 units,
                // against 23 UTF-8 bytes, precede it
                final int position = variables.lastIndexOf(":=");
                Assert.assertEquals(18, position);
                Assert.assertEquals(23, variables.substring(0, position).getBytes(StandardCharsets.UTF_8).length);
                conn.send(QwpWireTestFixtures.buildQueryRequest(1, "SELECT @lo", 0, flags, 0, 0, "", variables));
                QueryError inVariables = conn.readResponse(1).queryError();
                Assert.assertEquals(QwpConstants.STATUS_PARSE_ERROR, inVariables.status);
                Assert.assertEquals("too few arguments for ':=' [found=1,expected=2]", inVariables.message);
                Assert.assertEquals(position, inVariables.readPosition());
                Assert.assertEquals(QwpEgressMsgKind.ERROR_SOURCE_VARIABLES, inVariables.readErrorSource());
                inVariables.assertEnd();

                // an error in the SQL text
                conn.send(QwpWireTestFixtures.buildQueryRequest(2, "SELECT @lo FROM qd_missing", 0, flags, 0, 0, "", "@lo := 1"));
                QueryError inSql = conn.readResponse(2).queryError();
                Assert.assertEquals("table does not exist [table=qd_missing]", inSql.message);
                Assert.assertEquals(16, inSql.readPosition());
                Assert.assertEquals(QwpEgressMsgKind.ERROR_SOURCE_SQL, inSql.readErrorSource());
                inSql.assertEnd();

                // without the position, the message tells it, and the trailer is
                // the only one
                conn.send(QwpWireTestFixtures.buildQueryRequest(3, "SELECT @lo", 0,
                        QwpEgressMsgKind.QUERY_FLAG_VARIABLES, 0, 0, "", variables));
                QueryError bare = conn.readResponse(3).queryError();
                Assert.assertEquals("[18] too few arguments for ':=' [found=1,expected=2]", bare.message);
                Assert.assertEquals(QwpEgressMsgKind.ERROR_SOURCE_VARIABLES, bare.readErrorSource());
                bare.assertEnd();

                // behind the service account, here the principal's empty name
                conn.send(QwpWireTestFixtures.buildQueryRequest(4, "SELECT @lo", 0,
                        flags | QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT, 0, 0, "", "@lo := 1 +"));
                QueryError behindAccount = conn.readResponse(4).queryError();
                Assert.assertEquals(4, behindAccount.readPosition());
                Assert.assertEquals("", behindAccount.readServiceAccount());
                Assert.assertEquals(QwpEgressMsgKind.ERROR_SOURCE_VARIABLES, behindAccount.readErrorSource());
                behindAccount.assertEnd();

                // a result and a statement, with the variables applied
                conn.send(QwpWireTestFixtures.buildQueryRequest(5, "SELECT @lo + x FROM long_sequence(2)", 0, flags, 0, 0, "", "@lo := 9L"));
                Response result = conn.readResponse(5);
                assertSequence(result.longs, 10, 2);
                result.resultEnd().assertEnd();
                conn.send(QwpWireTestFixtures.buildQueryRequest(6, "CREATE TABLE qd_vars (x INT)", 0, flags, 0, 0, "", "@lo := 1"));
                ExecDone done = conn.readResponse(6).execDone();
                Assert.assertEquals(0, done.rowsAffected);
                done.assertEnd();
            }
        });
    }

    @Test
    public void testWindowAcrossBatchesWithCredit() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 WireConnection conn = new WireConnection(maxBatchRows(7))) {
                createWindowTable(serverMain, 100);
                // 20 rows from row 3 cross three 7-row batches, each released by
                // its own CREDIT
                conn.send(QwpWireTestFixtures.buildQueryRequest(1, "SELECT x FROM qd_window", 1,
                        QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS | WINDOW, 3, 20));
                Response r = new Response();
                for (int batch = 1; batch <= 2; batch++) {
                    // a batch overdraws the credit by its size less the one byte,
                    // so granting exactly its size lets the next batch out
                    final int batchBytes = conn.readBatch(r, 1);
                    Assert.assertEquals(7L * batch, r.longs.size());
                    conn.send(QwpWireTestFixtures.buildCreditFrame(1, batchBytes));
                }
                conn.readResponse(1, r);
                Assert.assertEquals(3, r.batches);
                assertSequence(r.longs, 3, 20);
                ResultEnd end = r.resultEnd();
                Assert.assertEquals(2, end.finalSeq);
                Assert.assertEquals(20, end.totalRows);
                Assert.assertEquals(100, end.readRowCount());
                end.assertEnd();
            }
        });
    }

    @Test
    public void testWindowAcrossPartialEmits() throws Exception {
        // 2 KB rows: a send buffer holds about a hundred, so the buffered window
        // leaves in several frames, each a prefix of what is left. The window
        // ends with the last of them, not when the rows are buffered.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented(PropertyKey.HTTP_SEND_BUFFER_SIZE.getEnvVarName(), "262144");
                 WireConnection conn = new WireConnection("")) {
                serverMain.execute("CREATE TABLE qd_wide AS (SELECT x, lpad(x::VARCHAR, 2_000, '0') v, x::TIMESTAMP ts "
                        + "FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY DAY");
                for (int counted = 0; counted < 2; counted++) {
                    final long flags = WINDOW | (counted == 1 ? QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS | QwpEgressMsgKind.QUERY_FLAG_STATS : 0);
                    final Response r = conn.query(1 + counted, "SELECT x, v FROM qd_wide", flags, 100, 1_000);
                    Assert.assertTrue("batches: " + r.batches, r.batches > 2);
                    assertSequence(r.longs, 101, 1_000);
                    Assert.assertEquals(1_000, r.strings.size());
                    for (int i = 0; i < 1_000; i++) {
                        final String x = Long.toString(101 + i);
                        Assert.assertEquals("0".repeat(2_000 - x.length()) + x, r.strings.getQuick(i));
                    }
                    final ResultEnd end = r.resultEnd();
                    Assert.assertEquals(r.batches - 1, end.finalSeq);
                    Assert.assertEquals(1_000, end.totalRows);
                    if (counted == 1) {
                        Assert.assertEquals(3_000, end.readRowCount());
                        end.readStats().assertFrozen(false);
                    }
                    end.assertEnd();
                }
            }
        });
    }

    @Test
    public void testWindowAppliesToExplain() throws Exception {
        // EXPLAIN streams the plan as rows, so the window and the count apply
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 WireConnection conn = new WireConnection("")) {
                createWindowTable(serverMain, 10);
                final String sql = "EXPLAIN SELECT x FROM qd_window WHERE x > 5 ORDER BY x DESC";
                final Response full = conn.query(1, sql, 0, 0, 0);
                final int planRows = full.strings.size();
                Assert.assertTrue("plan rows: " + planRows, planRows > 2);
                Assert.assertEquals(planRows, full.resultEnd().totalRows);
                Response r = conn.query(2, sql, QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS | WINDOW, 1, 2);
                Assert.assertEquals(2, r.strings.size());
                Assert.assertEquals(full.strings.getQuick(1), r.strings.getQuick(0));
                Assert.assertEquals(full.strings.getQuick(2), r.strings.getQuick(1));
                ResultEnd end = r.resultEnd();
                Assert.assertEquals(2, end.totalRows);
                Assert.assertEquals(planRows, end.readRowCount());
                end.assertEnd();
            }
        });
    }

    @Test
    public void testWindowIgnoredByNonSelect() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 WireConnection conn = new WireConnection("")) {
                createWindowTable(serverMain, 10);
                ExecDone insert = conn.query(1, "INSERT INTO qd_window SELECT x + 10, (x + 10)::TIMESTAMP FROM long_sequence(30)",
                        QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS | WINDOW, 5, 2).execDone();
                Assert.assertEquals(CompiledQuery.INSERT_AS_SELECT, insert.opType);
                Assert.assertEquals(30, insert.rowsAffected);
                insert.assertEnd();
                serverMain.awaitTable("qd_window");
                ResultEnd end = conn.query(2, "SELECT x FROM qd_window", QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS, 0, 0).resultEnd();
                Assert.assertEquals(40, end.readRowCount());
            }
        });
    }

    @Test
    public void testWindowMatchesSqlLimit() throws Exception {
        assertWindowMatchesSqlLimit(true);
    }

    @Test
    public void testWindowMatchesSqlLimitSerialNonWal() throws Exception {
        // serial filters and aggregation, over a table written without WAL, in
        // page frames of 128 rows, so a skip crosses many frame boundaries
        assertWindowMatchesSqlLimit(
                false,
                PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED.getEnvVarName(), "false",
                PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED.getEnvVarName(), "false",
                PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS.getEnvVarName(), "128",
                PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS.getEnvVarName(), "64"
        );
    }

    @Test
    public void testWindowOnParquetPartitions() throws Exception {
        // The row window hands max_rows to skipRows() as the bound on the rows
        // read after the skip, which a parquet frame uses to decode only those.
        // A requested count lifts the bound when the cursor does not know its
        // size, as under the filter below, and counts the rest by reading it.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 WireConnection conn = new WireConnection(maxBatchRows(32));
                 QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";")) {
                client.connect();
                serverMain.execute("CREATE TABLE qd_parquet (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
                // 5 hourly partitions of 360 rows each
                serverMain.execute("INSERT INTO qd_parquet SELECT x - 1, ((x - 1) * 10_000_000)::TIMESTAMP FROM long_sequence(1_800)");
                serverMain.awaitTable("qd_parquet");
                serverMain.execute("ALTER TABLE qd_parquet CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T04'");
                serverMain.awaitTable("qd_parquet");
                final String sql = "SELECT x FROM qd_parquet";
                final long[][] windows = {{0, 5}, {355, 10}, {360, 360}, {719, 2}, {1_000, 1_000}, {1_799, 5}, {0, 0}};
                long requestId = 1;
                for (long[] w : windows) {
                    for (int counted = 0; counted < 2; counted++) {
                        final long flags = WINDOW | (counted == 1 ? QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS : 0);
                        Response r = conn.query(requestId++, sql, flags, w[0], w[1]);
                        final long expectedRows = Math.max(0, Math.min(w[1], 1_800 - w[0]));
                        assertSequence(r.longs, w[0], expectedRows);
                        ResultEnd end = r.resultEnd();
                        if (counted == 1) {
                            Assert.assertEquals(1_800, end.readRowCount());
                        }
                        end.assertEnd();
                    }
                }
                final LongList filtered = new LongList();
                client.execute("SELECT x FROM qd_parquet WHERE x % 7 = 0 LIMIT 40, 60", collectLongs(filtered));
                Response r = conn.query(requestId, "SELECT x FROM qd_parquet WHERE x % 7 = 0",
                        WINDOW | QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS, 40, 20);
                TestUtils.assertEquals(filtered, r.longs);
                Assert.assertEquals(258, r.resultEnd().readRowCount());
            }
        });
    }

    @Test
    public void testWindowWithBindVariables() throws Exception {
        // The bind section precedes the flags. The factory compiled for the bind
        // types is reused from the cache for new values, and the window applies
        // to each execution alike.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented(PropertyKey.HTTP_QUERY_CACHE_ENABLED.getEnvVarName(), "true");
                 WireConnection conn = new WireConnection("")) {
                createWindowTable(serverMain, 1_000);
                final String sql = "SELECT x FROM qd_window WHERE x >= $1 AND x < $2";
                final long flags = QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS | WINDOW;
                final long[][] cases = {
                        // lo, hi, skip, max
                        {100, 200, 10, 5}, {100, 200, 95, 10}, {900, 1_000, 0, 1_000}, {5_000, 6_000, 0, 10},
                };
                long requestId = 1;
                for (long[] c : cases) {
                    conn.send(QwpWireTestFixtures.buildQueryRequest(requestId, sql, 0, flags, c[2], c[3], c[0], c[1]));
                    Response r = conn.readResponse(requestId++);
                    final long matching = Math.max(0, Math.min(c[1], 1_000) - c[0]);
                    final long expectedRows = Math.max(0, Math.min(c[3], matching - c[2]));
                    assertSequence(r.longs, c[0] + c[2], expectedRows);
                    ResultEnd end = r.resultEnd();
                    Assert.assertEquals(expectedRows, end.totalRows);
                    Assert.assertEquals(matching, end.readRowCount());
                    end.assertEnd();
                }
            }
        });
    }

    /**
     * Each capability and each query flag is a bit of its own, and the query
     * details leave alone the per-query timeout bits that released clients
     * already use: capability 0x08 and flag 0x02, followed by {@code timeout_ms}
     * (c-questdb-client 7.2.0 and py-questdb-client 6.0.0).
     */
    @Test
    public void testWireBitsAreDistinctAndLeaveTimeoutBitsFree() {
        Assert.assertEquals(0x08, QwpEgressMsgKind.CAP_QUERY_TIMEOUT);
        Assert.assertEquals(0x02, QwpEgressMsgKind.QUERY_FLAG_TIMEOUT);
        assertDistinctBits(
                QwpEgressMsgKind.CAP_ZONE,
                QwpEgressMsgKind.CAP_QUERY_FLAGS,
                QwpEgressMsgKind.CAP_COMPRESSION,
                QwpEgressMsgKind.CAP_QUERY_TIMEOUT,
                QwpEgressMsgKind.CAP_QUERY_DETAILS
        );
        assertDistinctBits(
                QwpEgressMsgKind.QUERY_FLAG_RESET_DICT,
                QwpEgressMsgKind.QUERY_FLAG_TIMEOUT,
                QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION,
                QwpEgressMsgKind.QUERY_FLAG_STATS,
                QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS,
                QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS,
                QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS,
                QwpEgressMsgKind.QUERY_FLAG_DESIGNATED_TIMESTAMP,
                QwpEgressMsgKind.QUERY_FLAG_OMIT_BINARY_VALUES,
                QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT,
                QwpEgressMsgKind.QUERY_FLAG_VARIABLES
        );
    }

    private void assertJitCompiled(boolean isJitEnabled) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented(
                    PropertyKey.CAIRO_SQL_JIT_MODE.getEnvVarName(), isJitEnabled ? "on" : "off");
                 WireConnection conn = new WireConnection("")) {
                createWindowTable(serverMain, 1_000);
                final String[] queries = {
                        "SELECT x FROM qd_window WHERE x > 500",
                        "SELECT x FROM qd_window",
                        "SELECT x FROM qd_window WHERE x > 500 ORDER BY x DESC",
                };
                boolean isAnyJit = false;
                long requestId = 1;
                for (String sql : queries) {
                    for (int windowed = 0; windowed < 2; windowed++) {
                        final long flags = QwpEgressMsgKind.QUERY_FLAG_STATS | (windowed == 1 ? WINDOW : 0);
                        Stats stats = conn.query(requestId++, sql, flags, 1, 3).resultEnd().readStats();
                        Assert.assertEquals(sql, isJitCompiledOnExec(sql), stats.isJitCompiled);
                        isAnyJit |= stats.isJitCompiled;
                    }
                }
                Assert.assertEquals("the filters must exercise both values of the bit",
                        isJitEnabled && JitUtil.isJitSupported(), isAnyJit);
            }
        });
    }

    private void assertWindowMatchesSqlLimit(boolean isWal, String... env) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented(env);
                 WireConnection conn = new WireConnection(maxBatchRows(64));
                 QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";")) {
                client.connect();
                final int rows = 1_000;
                createWindowTable(serverMain, rows, isWal);
                // y gets a column top at row 500, and NULLs at every 4th row after it
                serverMain.execute("ALTER TABLE qd_window ADD COLUMN y LONG");
                serverMain.execute("INSERT INTO qd_window SELECT x + 999, (x + 999)::TIMESTAMP, "
                        + "CASE WHEN x % 4 = 0 THEN NULL ELSE x END FROM long_sequence(500)");
                serverMain.awaitTable("qd_window");
                serverMain.execute("CREATE TABLE qd_empty (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
                serverMain.awaitTable("qd_empty");
                final String[] queries = {
                        // a table scan: the page-frame factory, whose cursor knows its size
                        "SELECT x FROM qd_window",
                        // a column added after data: a column top, then NULLs
                        "SELECT y FROM qd_window",
                        "SELECT x FROM qd_empty",
                        // a filter: the size is unknown until the rows are counted
                        "SELECT x FROM qd_window WHERE x % 3 = 0",
                        // an interval scan: unknown size, counted from the partitions
                        "SELECT x FROM qd_window WHERE ts BETWEEN '1970-01-01T00:00:00.000100' AND '1970-01-01T00:00:00.000399'",
                        // a backward scan
                        "SELECT x FROM qd_window ORDER BY ts DESC",
                        // a sort that is not the table order
                        "SELECT x FROM qd_window ORDER BY x % 10, x",
                        // aggregation
                        "SELECT x % 37 k FROM qd_window GROUP BY k ORDER BY k",
                        // the table's own LIMIT under the window
                        "SELECT x FROM qd_window LIMIT 250, 700",
                        // a CTE, a union, a join and a window function
                        "WITH t AS (SELECT x FROM qd_window WHERE x > 100) SELECT x FROM t",
                        "SELECT x FROM qd_window UNION ALL SELECT x + 10_000 FROM qd_window WHERE x < 50",
                        "SELECT a.x FROM qd_window a JOIN qd_window b ON a.x = b.x * 2",
                        "SELECT row_number() OVER (ORDER BY ts DESC) FROM qd_window",
                };
                final long[][] windows = {
                        {0, 10}, {10, 10}, {0, 0}, {995, 10}, {329, 1}, {333, 5}, {1_000, 10}, {1_495, 10},
                        {5_000, 1}, {0, Long.MAX_VALUE}, {17, Long.MAX_VALUE}, {0, 1_000_000},
                        {0, Long.MAX_VALUE - 1}, {Long.MAX_VALUE, 1}, {3_000_000_000L, 3_000_000_000L},
                };
                long requestId = 1;
                for (String sql : queries) {
                    final LongList all = new LongList();
                    client.execute(sql, collectLongs(all));
                    final long expectedCount = all.size();
                    Assert.assertEquals(sql, expectedCount, execCount(sql));
                    for (long[] w : windows) {
                        final long skip = w[0];
                        final long max = w[1];
                        // the pinned client runs the SQL LIMIT of the same window
                        final LongList limited = new LongList();
                        if (max > 0 && skip < expectedCount) {
                            client.execute("SELECT * FROM (" + sql + ") LIMIT " + skip + ", "
                                    + (skip + Math.min(max, expectedCount - skip)), collectLongs(limited));
                        }
                        final String msg = sql + " [skip=" + skip + ", max=" + max + ']';
                        for (int counted = 0; counted < 2; counted++) {
                            final long flags = WINDOW | (counted == 1 ? QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS : 0);
                            Response r = conn.query(requestId++, sql, flags, skip, max);
                            assertLongs(msg, limited, r.longs);
                            ResultEnd end = r.resultEnd();
                            Assert.assertEquals(msg, limited.size(), end.totalRows);
                            if (counted == 1) {
                                Assert.assertEquals(msg, expectedCount, end.readRowCount());
                            }
                            end.assertEnd();
                        }
                    }
                }
            }
        });
    }

    // One HTTP worker and its select cache, which the bootstrap configuration turns off: a query that runs
    // again finds the factory its first run put back. The clock runs, so only a query that compiled reports
    // compile time, see assertFromSelectCache().
    private TestServerMain startWithSelectCache() {
        return startFragmented(
                PropertyKey.HTTP_WORKER_COUNT.getEnvVarName(), "1",
                PropertyKey.HTTP_QUERY_CACHE_ENABLED.getEnvVarName(), "true",
                PropertyKey.HTTP_FROZEN_CLOCK.getEnvVarName(), "false"
        );
    }

    /**
     * Asserts the rows of {@link #BINARY_SQL} over {@code qd_bin}, a query
     * without trailers: the ids and VARCHAR values as inserted, and the BINARY
     * values too, or every one of them empty but the NULL when
     * {@code isOmitted}.
     */
    private static void assertBinaryRows(Response r, boolean isOmitted) {
        assertSequence(r.longs, 0, BINARY_VALUES.length);
        Assert.assertEquals(BINARY_VALUES.length, r.strings.size());
        Assert.assertEquals(BINARY_VALUES.length, r.binaries.size());
        for (int i = 0; i < BINARY_VALUES.length; i++) {
            Assert.assertEquals("row " + i, VARCHAR_VALUES[i], r.strings.getQuick(i));
            final byte[] expected = isOmitted && BINARY_VALUES[i] != null ? new byte[0] : BINARY_VALUES[i];
            Assert.assertArrayEquals("row " + i, expected, r.binaries.getQuick(i));
        }
        Assert.assertEquals(isOmitted ? 0 : BINARY_VALUE_BYTES, r.binaryValueBytes);
        final ResultEnd end = r.resultEnd();
        Assert.assertEquals(BINARY_VALUES.length, end.totalRows);
        end.assertEnd();
    }

    /**
     * Asserts that each BINARY value of {@code r} is NULL where
     * {@code lengths}, what length() reads of it, is -1, and empty everywhere
     * else, and that there are both.
     */
    private static void assertBinaryValuesOmitted(LongList lengths, Response r) {
        Assert.assertEquals(lengths.size(), r.binaries.size());
        int nulls = 0;
        for (int i = 0, n = lengths.size(); i < n; i++) {
            final byte[] value = r.binaries.getQuick(i);
            if (lengths.getQuick(i) == -1) {
                Assert.assertNull("row " + i, value);
                nulls++;
            } else {
                Assert.assertArrayEquals("row " + i, new byte[0], value);
            }
        }
        Assert.assertEquals(0, r.binaryValueBytes);
        Assert.assertTrue("NULLs: " + nulls, nulls > 0 && nulls < lengths.size());
    }

    private static void assertDistinctBits(int... bits) {
        int union = 0;
        for (int bit : bits) {
            Assert.assertEquals("0x" + Integer.toHexString(bit) + " must be a single bit", 1, Integer.bitCount(bit));
            Assert.assertEquals("0x" + Integer.toHexString(bit) + " is taken twice", 0, union & bit);
            union |= bit;
        }
    }

    // A query that fails at its 10th row, where 10 * 1_000 does not fit DECIMAL(4,0),
    // before a batch goes out, answered with a baseline QUERY_ERROR.
    private static void assertFailsAtRow10(Response r) {
        Assert.assertEquals("no batch goes out", 0, r.batches);
        final QueryError error = r.queryError();
        Assert.assertEquals(QwpConstants.STATUS_INTERNAL_ERROR, error.status);
        Assert.assertEquals("inconvertible value: 10000 [LONG -> DECIMAL(4,0)]", error.message);
        error.assertEnd();
    }

    /**
     * Sends queries whose last and only batch takes, with its WebSocket header,
     * from 4 bytes less to 4 bytes more than the send buffer leaves beside the
     * longest RESULT_END the request can get, without the trailers, with those
     * of the query details, and with the service account too, and asserts that
     * every one ends with that RESULT_END.
     */
    // The factory of the query came from the select cache, see startWithSelectCache(): nothing was compiled.
    private static void assertFromSelectCache(String sql, Stats stats) {
        Assert.assertEquals(sql + ' ' + stats, 0, stats.compileNanos);
    }

    private static void assertResultEndFollowsABatchThatFillsTheSendBuffer(int sendBufferSize) throws Exception {
        try (WireConnection conn = new WireConnection("")) {
            // the bytes of the batch besides the value: headers, prelude, schema,
            // lengths, the same for every value longer than 64 KiB
            final int calibrationLength = 100_000;
            conn.send(QwpWireTestFixtures.buildQueryRequest(1, valueOfLength(calibrationLength), 0, 0, 0, 0));
            final Response calibration = new Response();
            final int overhead = conn.readBatch(calibration, 1) - calibrationLength;
            conn.readResponse(1, calibration);
            calibration.resultEnd().assertEnd();

            long requestId = 2;
            // 0: no trailers; 1: the query details; 2: the details and the
            // service account, empty without service accounts
            for (int withTrailers = 0; withTrailers < 3; withTrailers++) {
                final boolean hasDetails = withTrailers > 0;
                final boolean hasServiceAccount = withTrailers == 2;
                final long flags = (hasDetails
                        ? QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS | QwpEgressMsgKind.QUERY_FLAG_STATS | DESIGNATED_TIMESTAMP
                        : 0)
                        | (hasServiceAccount ? QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT : 0);
                final int resultEndMaxBytes = QwpEgressUpgradeProcessor.resultEndWorstCase(
                        hasDetails, hasDetails, hasDetails, hasServiceAccount ? 1 : 0
                );
                // the batch frame takes a 10-byte WebSocket header and its QWP bytes
                for (int frameSize = sendBufferSize - resultEndMaxBytes - 4; frameSize <= sendBufferSize - resultEndMaxBytes + 4; frameSize++) {
                    final int length = frameSize - 10 - overhead;
                    final Response r = conn.query(requestId++, valueOfLength(length), flags, 0, 0);
                    final String msg = "frame=" + frameSize + ", trailers=" + withTrailers;
                    Assert.assertEquals(msg, 1, r.batches);
                    Assert.assertEquals(msg, length, r.strings.getQuick(0).length());
                    final ResultEnd end = r.resultEnd();
                    Assert.assertEquals(msg, 1, end.totalRows);
                    if (hasDetails) {
                        Assert.assertEquals(msg, 1, end.readRowCount());
                        end.readStats().assertFrozen(false);
                        Assert.assertEquals(msg, QwpEgressMsgKind.NO_DESIGNATED_TIMESTAMP, end.readDesignatedTimestamp());
                    }
                    if (hasServiceAccount) {
                        Assert.assertEquals(msg, "", end.readServiceAccount());
                    }
                    end.assertEnd();
                }
            }
        }
    }

    private static void assertSequence(LongList actual, long first, long count) {
        Assert.assertEquals(count, actual.size());
        for (int i = 0; i < count; i++) {
            Assert.assertEquals(first + i, actual.getQuick(i));
        }
    }

    private static byte[] cancelFrame(long requestId) {
        byte[] p = new byte[9];
        p[0] = QwpEgressMsgKind.CANCEL;
        for (int s = 0; s < 8; s++) {
            p[1 + s] = (byte) (requestId >>> (8 * s));
        }
        return p;
    }

    private static QwpColumnBatchHandler collectLongs(LongList sink) {
        return new QwpColumnBatchHandler() {
            @Override
            public void onBatch(QwpColumnBatch batch) {
                for (int row = 0; row < batch.getRowCount(); row++) {
                    sink.add(batch.isNull(0, row) ? Numbers.LONG_NULL : batch.getLongValue(0, row));
                }
            }

            @Override
            public void onEnd(long totalRows) {
            }

            @Override
            public void onError(byte status, String message) {
                Assert.fail("oracle query failed: " + message);
            }
        };
    }

    /**
     * A WAL table {@code qd_bin} of {@link #BINARY_VALUES} and
     * {@link #VARCHAR_VALUES}, with ids 0 to 3 in timestamp order.
     */
    private static void createBinaryTable(TestServerMain serverMain) {
        serverMain.execute("CREATE TABLE qd_bin (id LONG, b BINARY, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        serverMain.execute("""
                INSERT INTO qd_bin VALUES
                    (0, from_base64('AQID'), 'a', 0::TIMESTAMP),
                    (1, NULL, 'b', 1::TIMESTAMP),
                    (2, from_base64(''), NULL, 2::TIMESTAMP),
                    (3, from_base64('/w=='), 'd', 3::TIMESTAMP)""");
        serverMain.awaitTable("qd_bin");
    }

    /**
     * Runs {@code sql} with {@code QUERY_FLAG_DESIGNATED_TIMESTAMP} alone and
     * returns the designated timestamp its RESULT_END reports.
     */
    private static int designatedTimestamp(WireConnection conn, long requestId, String sql) throws Exception {
        final ResultEnd end = conn.query(requestId, sql, DESIGNATED_TIMESTAMP, 0, 0).resultEnd();
        final int index = end.readDesignatedTimestamp();
        end.assertEnd();
        return index;
    }

    private static String maxBatchRows(int rows) {
        return "X-QWP-Max-Batch-Rows: " + rows + "\r\n";
    }

    /**
     * A query of one row and one VARCHAR column, whose value is {@code length}
     * ASCII chars.
     */
    private static String valueOfLength(int length) {
        return "SELECT lpad('x', " + length + ", 'x')::VARCHAR v FROM long_sequence(1)";
    }

    /**
     * Appends {@code timeout_ms:varint} to a request that ends with its
     * {@code query_flags}, as a client that sets {@code QUERY_FLAG_TIMEOUT} does.
     */
    private static byte[] withTimeoutMs(byte[] request, long timeoutMs) {
        final byte[] p = Arrays.copyOf(request, request.length + 10);
        return Arrays.copyOf(p, QwpVarint.encode(p, request.length, timeoutMs));
    }


    private static final class ExecDone extends Terminator {
        final short opType;
        final long rowsAffected;

        ExecDone(WireReader rd) {
            super(rd);
            opType = (short) rd.u8();
            rowsAffected = rd.varint();
        }
    }

    private static final class QueryError extends Terminator {
        final String message;
        final byte status;

        QueryError(WireReader rd) {
            super(rd);
            status = (byte) rd.u8();
            message = rd.utf8(rd.u16());
        }

        byte readErrorSource() {
            return (byte) rd.u8();
        }

        int readPosition() {
            return rd.i32();
        }
    }

    /**
     * Frames of one query: the LONG values of column 0, the values of the first
     * VARCHAR and the first BINARY column, and the terminator.
     */
    private static final class Response {
        final ObjList<byte[]> binaries = new ObjList<>();
        final LongList longs = new LongList();
        final ObjList<String> strings = new ObjList<>();
        // the bytes of the RESULT_BATCH frames
        long batchBytes;
        int batches;
        // the value bytes of the BINARY columns
        long binaryValueBytes;
        byte[] columnTypes;
        byte[] terminator;

        ExecDone execDone() {
            return new ExecDone(terminatorReader(QwpEgressMsgKind.EXEC_DONE));
        }

        QueryError queryError() {
            return new QueryError(terminatorReader(QwpEgressMsgKind.QUERY_ERROR));
        }

        ResultEnd resultEnd() {
            return new ResultEnd(terminatorReader(QwpEgressMsgKind.RESULT_END));
        }

        private WireReader terminatorReader(byte kind) {
            Assert.assertNotNull(terminator);
            Assert.assertEquals("terminator kind", kind, terminator[QwpConstants.HEADER_SIZE]);
            return new WireReader(terminator, QwpConstants.HEADER_SIZE + 1 + 8);
        }
    }

    private static final class ResultEnd extends Terminator {
        final long finalSeq;
        final long totalRows;

        ResultEnd(WireReader rd) {
            super(rd);
            finalSeq = rd.varint();
            totalRows = rd.varint();
        }

        int readDesignatedTimestamp() {
            // the last field before the service account; assertEnd() checks what follows
            Assert.assertTrue("designated_timestamp is an i32", rd.remaining() >= Integer.BYTES);
            return rd.i32();
        }

        long readRowCount() {
            return rd.varint();
        }
    }

    private record Stats(long compileNanos, long executeNanos, long countNanos, long clientWaitNanos,
                         boolean isJitCompiled) {
        void assertFrozen(boolean isJitCompiled) {
            Assert.assertEquals(toString(), new Stats(0, 0, 0, 0, isJitCompiled), this);
        }
    }

    private abstract static class Terminator {
        final WireReader rd;

        Terminator(WireReader rd) {
            this.rd = rd;
        }

        void assertEnd() {
            Assert.assertEquals("bytes left after the last field", 0, rd.remaining());
        }

        String readServiceAccount() {
            return rd.utf8((int) rd.varint());
        }

        Stats readStats() {
            final long compile = rd.varint();
            final long execute = rd.varint();
            final long count = rd.varint();
            final long wait = rd.varint();
            final int flags = rd.u8();
            Assert.assertEquals("unknown stats_flags bits", 0, flags & ~QwpEgressMsgKind.STATS_FLAG_JIT_COMPILED);
            return new Stats(compile, execute, count, wait, (flags & QwpEgressMsgKind.STATS_FLAG_JIT_COMPILED) != 0);
        }
    }

    private static final class WireConnection implements AutoCloseable {
        final byte[] serverInfo;
        private final InputStream in;
        private final OutputStream out;
        private final Socket socket;

        WireConnection(String extraHeaders) throws Exception {
            socket = new Socket("127.0.0.1", HTTP_PORT);
            try {
                socket.setSoTimeout(60_000);
                QwpWireTestFixtures.performReadHandshake(socket, "", extraHeaders);
                in = socket.getInputStream();
                out = socket.getOutputStream();
                serverInfo = QwpWireTestFixtures.readServerFrame(in);
                QwpWireTestFixtures.assertQwpMessageKind(serverInfo, QwpEgressMsgKind.SERVER_INFO);
            } catch (Throwable th) {
                socket.close();
                throw th;
            }
        }

        @Override
        public void close() throws Exception {
            socket.close();
        }

        Response query(long requestId, String sql, long flags, long skipRows, long maxRows) throws Exception {
            send(QwpWireTestFixtures.buildQueryRequest(requestId, sql, 0, flags, skipRows, maxRows));
            return readResponse(requestId);
        }

        /**
         * Reads the next frame, which must be a RESULT_BATCH of the query, and
         * returns its size, which is what it costs in credit.
         */
        int readBatch(Response r, long requestId) throws Exception {
            final byte[] frame = readFrame();
            QwpWireTestFixtures.assertQwpMessageKind(frame, QwpEgressMsgKind.RESULT_BATCH);
            decodeBatch(frame, r, requestId);
            return frame.length;
        }

        byte[] readFrame() throws Exception {
            return QwpWireTestFixtures.readServerFrame(in);
        }

        Response readResponse(long requestId) throws Exception {
            final Response r = new Response();
            readResponse(requestId, r);
            return r;
        }

        void readResponse(long requestId, Response r) throws Exception {
            while (true) {
                final byte[] frame = readFrame();
                Assert.assertTrue(frame.length > QwpConstants.HEADER_SIZE);
                final byte kind = frame[QwpConstants.HEADER_SIZE];
                QwpWireTestFixtures.assertQwpMessageKind(frame, kind);
                switch (kind) {
                    case QwpEgressMsgKind.RESULT_BATCH -> decodeBatch(frame, r, requestId);
                    case QwpEgressMsgKind.RESULT_END, QwpEgressMsgKind.EXEC_DONE, QwpEgressMsgKind.QUERY_ERROR -> {
                        Assert.assertEquals("terminator request id", requestId,
                                new WireReader(frame, QwpConstants.HEADER_SIZE + 1).i64());
                        r.terminator = frame;
                        return;
                    }
                    case QwpEgressMsgKind.CACHE_RESET -> {
                    }
                    default -> Assert.fail("unexpected msg_kind 0x" + Integer.toHexString(kind & 0xFF));
                }
            }
        }

        void send(byte[] payload) throws Exception {
            out.write(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY, payload));
            out.flush();
        }

        /**
         * Decodes a raw RESULT_BATCH: prelude, delta symbol dictionary, then the
         * table block, whose rows are collected when its columns are LONG,
         * VARCHAR and BINARY.
         */
        private static void decodeBatch(byte[] frame, Response r, long requestId) {
            Assert.assertEquals("compression is not negotiated", 0, frame[QwpConstants.HEADER_OFFSET_FLAGS] & QwpConstants.FLAG_ZSTD);
            final WireReader rd = new WireReader(frame, QwpConstants.HEADER_SIZE + 1);
            Assert.assertEquals(requestId, rd.i64());
            Assert.assertEquals("batch_seq", r.batches, rd.varint());
            rd.varint(); // delta start
            for (long entries = rd.varint(); entries > 0; entries--) {
                rd.skip((int) rd.varint());
            }
            Assert.assertEquals("result sets have no table name", 0, rd.varint());
            final int rows = (int) rd.varint();
            if (r.batches == 0) {
                r.columnTypes = new byte[(int) rd.varint()];
                for (int c = 0; c < r.columnTypes.length; c++) {
                    rd.skip((int) rd.varint());
                    r.columnTypes[c] = (byte) rd.u8();
                }
            }
            r.batches++;
            r.batchBytes += frame.length;
            for (byte type : r.columnTypes) {
                if (type != QwpConstants.TYPE_LONG && type != QwpConstants.TYPE_VARCHAR && type != QwpConstants.TYPE_BINARY) {
                    // the rows of other shapes are not decoded; only their count is checked
                    for (int row = 0; row < rows; row++) {
                        r.longs.add(Numbers.LONG_NULL);
                    }
                    return;
                }
            }
            // each column: null flag, optional bitmap, then the non-NULL values;
            // column 0, when LONG, lands in longs, the first VARCHAR column in
            // strings and the first BINARY column in binaries, NULLs included
            int firstVarcharColumn = -1;
            int firstBinaryColumn = -1;
            for (int c = r.columnTypes.length - 1; c > -1; c--) {
                if (r.columnTypes[c] == QwpConstants.TYPE_VARCHAR) {
                    firstVarcharColumn = c;
                } else if (r.columnTypes[c] == QwpConstants.TYPE_BINARY) {
                    firstBinaryColumn = c;
                }
            }
            for (int c = 0; c < r.columnTypes.length; c++) {
                final boolean hasNulls = rd.u8() != 0;
                final int bitmapStart = rd.pos;
                if (hasNulls) {
                    rd.skip((rows + 7) >>> 3);
                }
                int nonNullCount = rows;
                for (int row = 0; hasNulls && row < rows; row++) {
                    if ((frame[bitmapStart + (row >>> 3)] & (1 << (row & 7))) != 0) {
                        nonNullCount--;
                    }
                }
                final int valuesStart = rd.pos;
                final int heapStart = valuesStart + 4 * (nonNullCount + 1);
                int dense = 0;
                for (int row = 0; row < rows; row++) {
                    final boolean isNull = hasNulls && (frame[bitmapStart + (row >>> 3)] & (1 << (row & 7))) != 0;
                    if (r.columnTypes[c] == QwpConstants.TYPE_LONG) {
                        final long value = isNull ? Numbers.LONG_NULL : rd.i64();
                        if (c == 0) {
                            r.longs.add(value);
                        }
                    } else if (c == firstVarcharColumn || c == firstBinaryColumn) {
                        byte[] value = null;
                        if (!isNull) {
                            final int lo = new WireReader(frame, valuesStart + 4 * dense).i32();
                            final int hi = new WireReader(frame, valuesStart + 4 * (dense + 1)).i32();
                            value = Arrays.copyOfRange(frame, heapStart + lo, heapStart + hi);
                            dense++;
                        }
                        if (c == firstVarcharColumn) {
                            r.strings.add(value != null ? new String(value, StandardCharsets.UTF_8) : null);
                        } else {
                            r.binaries.add(value);
                        }
                    }
                }
                if (r.columnTypes[c] == QwpConstants.TYPE_VARCHAR || r.columnTypes[c] == QwpConstants.TYPE_BINARY) {
                    // the last of the (N + 1) offsets is the size of the values
                    final int valueBytes = new WireReader(frame, valuesStart + 4 * nonNullCount).i32();
                    if (r.columnTypes[c] == QwpConstants.TYPE_BINARY) {
                        r.binaryValueBytes += valueBytes;
                    }
                    rd.pos = valuesStart;
                    rd.skip(4 * (nonNullCount + 1) + valueBytes);
                }
            }
            Assert.assertEquals("bytes left after the last column", 0, rd.remaining());
        }
    }

    /**
     * Little-endian reader over a server frame.
     */
    private static final class WireReader {
        private final byte[] buf;
        private int pos;

        WireReader(byte[] buf, int pos) {
            this.buf = buf;
            this.pos = pos;
        }

        int i32() {
            int v = 0;
            for (int i = 0; i < 4; i++) {
                v |= (buf[pos++] & 0xFF) << (8 * i);
            }
            return v;
        }

        long i64() {
            long v = 0;
            for (int i = 0; i < 8; i++) {
                v |= (long) (buf[pos++] & 0xFF) << (8 * i);
            }
            return v;
        }

        int remaining() {
            return buf.length - pos;
        }

        void skip(int bytes) {
            Assert.assertTrue("frame ends before " + bytes + " bytes", bytes <= remaining());
            pos += bytes;
        }

        int u16() {
            return (buf[pos++] & 0xFF) | (buf[pos++] & 0xFF) << 8;
        }

        int u8() {
            Assert.assertTrue("frame ends before the next field", remaining() > 0);
            return buf[pos++] & 0xFF;
        }

        String utf8(int len) {
            skip(len);
            return new String(buf, pos - len, len, StandardCharsets.UTF_8);
        }

        long varint() {
            long v = 0;
            for (int shift = 0; ; shift += 7) {
                final int b = u8();
                v |= (long) (b & 0x7F) << shift;
                if ((b & 0x80) == 0) {
                    return v;
                }
                Assert.assertTrue("varint longer than 10 bytes", shift < 63);
            }
        }
    }
}
