/*******************************************************************************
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
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.client.QwpQueryDetails;
import io.questdb.client.cutlass.qwp.client.QwpQueryOptions;
import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.log.LogFactory;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The variables a query declares outside its SQL text,
 * {@link QwpEgressMsgKind#QUERY_FLAG_VARIABLES}, through the pinned
 * {@code java-questdb-client}: its {@link QwpQueryOptions#variables} puts them on
 * the wire, and its handler receives the {@code error_source} trailer that says
 * whether an error lies in them. The oracle is the {@code variables} parameter
 * of /exec on the same server: a query and its variables return the same rows,
 * and fail with the same message, position and source, over both.
 */
public class QwpEgressVariablesTest extends AbstractQwpQueryDetailsTest {
    private static final Pattern EXEC_DATASET = Pattern.compile("\"dataset\":(\\[.*])\\s*,\\s*\"count\"", Pattern.DOTALL);
    private static final Pattern EXEC_ERROR = Pattern.compile("\"error\":\"((?:[^\"\\\\]|\\\\.)*)\"");
    private static final Pattern EXEC_POSITION = Pattern.compile("\"position\":(-?\\d+)");

    @Test
    public void testBaselineMessageOfAnErrorInTheVariables() throws Exception {
        // without the position trailer, the message names the position in
        // brackets: the offset into the variables, not the server's own
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignore = startFragmented();
                 QwpQueryClient client = newClient()) {
                client.connect();
                final String variables = "@lo := 1, @hi := 2 +";
                final Outcome bare = run(client, "SELECT @lo", variables, true);
                Assert.assertTrue(bare.toString(), bare.isError);
                Assert.assertEquals(QwpEgressMsgKind.ERROR_SOURCE_VARIABLES, bare.errorSource);
                Assert.assertTrue(bare.toString(), bare.errorPosition > 0 && bare.errorPosition <= variables.length());

                final Outcome baseline = run(client, "SELECT @lo", variables, false);
                Assert.assertTrue(baseline.toString(), baseline.isError);
                Assert.assertEquals(QwpEgressMsgKind.ERROR_SOURCE_VARIABLES, baseline.errorSource);
                Assert.assertEquals(QwpEgressMsgKind.NO_ERROR_POSITION, baseline.errorPosition);
                Assert.assertEquals("[" + bare.errorPosition + "] " + bare.errorMessage, baseline.errorMessage);

                // an error in the SQL text keeps the server's message; the variables, which
                // the query reads first, are fine this time
                final Outcome inSql = run(client, "SELECT nope FROM long_sequence(1)", "@lo := 1", false);
                Assert.assertEquals(QwpEgressMsgKind.ERROR_SOURCE_SQL, inSql.errorSource);
                Assert.assertEquals("[7] Invalid column: nope", inSql.errorMessage);
            }
        });
    }

    @Test
    public void testErrorsMatchExec() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 QwpQueryClient client = newClient()) {
                client.connect();
                createWindowTable(serverMain, 10);
                final String[][] cases = {
                        // a syntax error in the variables
                        {"SELECT @lo", "@lo := 1 +"},
                        {"SELECT @lo", "@lo := 1, @hi :="},
                        {"SELECT @lo", "@lo 1"},
                        // a value that names what does not exist
                        {"SELECT @lo", "@lo := nope"},
                        {"SELECT @lo", "@lo := nope()"},
                        // a value that fails when it is cast
                        {"SELECT @i", "@i := 'abc'::INT"},
                        // non-ASCII text ahead of the error: the position is a UTF-16 index
                        {"SELECT @t", "@s := '\u00e9\u20ac\uD83D\uDE00', @t := 1 +"},
                        // an error in the SQL text, with variables
                        {"SELECT x FROM qd_window WHERE x > @lo AND nope = 1", "@lo := 1"},
                        {"SELECT @missing", "@lo := 1"},
                        {"SELECT x FROM qd_window WHERE x > @lo AND", "@lo := 1"},
                };
                for (String[] c : cases) {
                    assertSameAsExec(client, c[0], c[1]);
                }
            }
        });
    }

    @Test
    public void testLogsShowVariablesAfterCreditWait() throws Exception {
        // The line that ends a query, fin or err, shows its variables as the exe line that starts it
        // does, also when the stream waited for the client's credit. Every batch of one row takes more
        // than one 16-byte send, so it parks, and once it is out, the stream has no credit for the next.
        sendChunk = 16;
        LogFactory.enableGuaranteedLogging(QueryProgress.class);
        final LogCapture capture = new LogCapture();
        try {
            TestUtils.assertMemoryLeak(() -> {
                capture.start();
                final Outcome failed;
                try (TestServerMain ignore = startFragmented();
                     QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT
                             + ";failover=off;max_batch_rows=1;initial_credit=1;")) {
                    client.connect();
                    Assert.assertEquals("[[2],[3],[4]]", run(client, "SELECT x + @v FROM long_sequence(3)", "@v := 1", true).rows.toString());
                    // 10 * 1_000 does not fit DECIMAL(4,0): nine rows stream before the error, which lies in the variables
                    failed = run(client, "SELECT x FROM long_sequence(20) WHERE @d IS NOT NULL", "@d := (x * 1_000)::DECIMAL(4,0)", true);
                    Assert.assertEquals("[[1],[2],[3],[4],[5],[6],[7],[8],[9]]", failed.rows.toString());
                    Assert.assertEquals("inconvertible value: 10000 [LONG -> DECIMAL(4,0)]", failed.errorMessage);
                    Assert.assertEquals(QwpEgressMsgKind.ERROR_SOURCE_VARIABLES, failed.errorSource);
                    // the connection's next query declares none, and its lines show none
                    Assert.assertEquals("[[5],[6]]", run(client, "SELECT x + 4 FROM long_sequence(2)", "", true).rows.toString());
                }
                // the server has stopped, so it has logged every line
                capture.drain();
                capture.assertOnlyOnce("exe \\[id=\\d+, sql=`SELECT x \\+ @v FROM long_sequence\\(3\\)`, vars=`@v := 1`, principal=");
                capture.assertOnlyOnce("fin \\[id=\\d+, sql=`SELECT x \\+ @v FROM long_sequence\\(3\\)`, vars=`@v := 1`, principal=");
                capture.assertOnlyOnce("err \\[id=\\d+, sql=`SELECT x FROM long_sequence\\(20\\) WHERE @d IS NOT NULL`, vars=`"
                        + Pattern.quote("@d := (x * 1_000)::DECIMAL(4,0)") + "`, principal=.*, msg="
                        + Pattern.quote(failed.errorMessage) + ", errno=0, pos=" + failed.errorPosition + ", errorSource=variables]");
                capture.assertOnlyOnce("exe \\[id=\\d+, sql=`SELECT x \\+ 4 FROM long_sequence\\(2\\)`, principal=");
                capture.assertOnlyOnce("fin \\[id=\\d+, sql=`SELECT x \\+ 4 FROM long_sequence\\(2\\)`, principal=");
            });
        } finally {
            capture.stop();
            LogFactory.disableGuaranteedLogging(QueryProgress.class);
        }
    }

    @Test
    public void testSelectCacheKeepsVariablesApart() throws Exception {
        // the compiled factory holds the values of the variables: the same SQL
        // text with other values, or without them, must not reuse it. The test
        // configuration turns the select cache off, so this test turns it on.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented(PropertyKey.HTTP_QUERY_CACHE_ENABLED.getEnvVarName(), "true");
                 QwpQueryClient client = newClient()) {
                client.connect();
                createWindowTable(serverMain, 10);
                final String sql = "SELECT x FROM qd_window WHERE x = @v";
                for (String variables : new String[]{"@v := 1", "@v := 2", "@v := 1", "@v := 2", "@v := 1 + 1", ""}) {
                    for (int i = 0; i < 2; i++) {
                        assertSameAsExec(client, sql, variables);
                    }
                }
                Assert.assertEquals("[[1]]", run(client, sql, "@v := 1", true).rows.toString());
                Assert.assertTrue(run(client, sql, "", true).isError);
            }
        });
    }

    @Test
    public void testStatementsMatchExec() throws Exception {
        // INSERT of a query's rows reads the variables, other statements do not;
        // each transport writes its own table, and both tables end up the same.
        // The table names have the same length, so errors have the same positions.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 QwpQueryClient client = newClient()) {
                client.connect();
                createWindowTable(serverMain, 10);
                for (String table : new String[]{"qd_qwp", "qd_exe"}) {
                    serverMain.execute("CREATE TABLE " + table + " (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                }
                final String[][] cases = {
                        {"INSERT INTO %s SELECT x, ts FROM qd_window WHERE x < @n", "@n := 3"},
                        {"INSERT INTO %s SELECT x, ts FROM qd_window WHERE x >= @n", "@n := 7, @unused := 'x'"},
                        {"INSERT INTO %s VALUES (@n, 0::TIMESTAMP)", "@n := 100"},
                        {"CREATE TABLE %s_ddl (x LONG)", "@n := 1"},
                        {"CREATE TABLE %s_bad (x LONG)", "@n := 1 +"},
                };
                for (String[] c : cases) {
                    final Outcome qwp = run(client, String.format(c[0], "qd_qwp"), c[1], true);
                    final Outcome exec = runExec(String.format(c[0], "qd_exe"), c[1]);
                    Assert.assertEquals(c[0] + " / " + c[1], exec.toString(), qwp.toString());
                }
                serverMain.awaitTable("qd_qwp");
                serverMain.awaitTable("qd_exe");
                final Outcome qwpRows = run(client, "SELECT x FROM qd_qwp ORDER BY x", "", true);
                final Outcome execRows = run(client, "SELECT x FROM qd_exe ORDER BY x", "", true);
                Assert.assertEquals("[[0],[1],[2],[7],[8],[9]]", execRows.rows.toString());
                Assert.assertEquals(execRows.toString(), qwpRows.toString());
            }
        });
    }

    @Test
    public void testValuesMatchExec() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 QwpQueryClient client = newClient()) {
                client.connect();
                createWindowTable(serverMain, 10);
                final String[][] cases = {
                        {"SELECT x FROM qd_window WHERE x >= @lo AND x < @hi", "@lo := 3, @hi := @lo + 4"},
                        // the query's own DECLARE after the variables, reading them and declaring over them
                        {"DECLARE @hi := @lo + 2 SELECT x FROM qd_window WHERE x >= @lo AND x <= @hi", "@lo := 5"},
                        {"DECLARE @lo := 8 SELECT x FROM qd_window WHERE x >= @lo", "@lo := 1"},
                        // variables the query does not read, and text that declares none
                        {"SELECT x FROM qd_window WHERE x < 2", "@unused := 42"},
                        {"SELECT x FROM qd_window WHERE x < 2", "  -- only a comment\n"},
                        {"SELECT x FROM qd_window WHERE x < 2", " "},
                        // the variables reach sub-queries, CTEs and both sides of a UNION
                        {"SELECT x FROM qd_window WHERE x IN (SELECT x FROM qd_window WHERE x < @n)", "@n := 2"},
                        {"SELECT count() FROM (SELECT x FROM qd_window WHERE x < @n)", "@n := 4"},
                        {"WITH w AS (SELECT x FROM qd_window WHERE x < @n) SELECT x FROM w", "@n := 3"},
                        {"SELECT x FROM qd_window WHERE x = @a UNION ALL SELECT x FROM qd_window WHERE x = @b", "@a := 1, @b := 2"},
                        // text beyond ASCII
                        {"SELECT length(@s)::LONG l FROM long_sequence(1)", "@s := '\u00e9\u20ac\uD83D\uDE00'"},
                        // a value that is a query
                        {"SELECT x FROM qd_window WHERE x = @mx", "@mx := (SELECT max(x) FROM qd_window)"},
                        // NULL
                        {"SELECT count() FROM qd_window WHERE @n IS NULL", "@n := NULL::LONG"},
                };
                for (String[] c : cases) {
                    assertSameAsExec(client, c[0], c[1]);
                }
            }
        });
    }

    /**
     * Runs {@code sql} with {@code variables} over QWP and over /exec, and
     * asserts the same outcome: the same rows of a single LONG column, or the
     * same error message, position and source.
     */
    private static void assertSameAsExec(QwpQueryClient client, String sql, String variables) throws Exception {
        final Outcome exec = runExec(sql, variables);
        final Outcome qwp = run(client, sql, variables, true);
        Assert.assertEquals(sql + " / " + variables, exec.toString(), qwp.toString());
    }

    private static QwpQueryClient newClient() {
        return QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";failover=off;");
    }

    private static Outcome run(QwpQueryClient client, String sql, String variables, boolean isPositionRequested) {
        final Outcome outcome = new Outcome();
        client.execute(sql, null, outcome, new QwpQueryOptions().errorPosition(isPositionRequested).variables(variables));
        return outcome;
    }

    private static Outcome runExec(String sql, String variables) throws Exception {
        final String json = exec(sql, variables.isEmpty() ? "" : "&variables=" + URLEncoder.encode(variables, StandardCharsets.UTF_8));
        final Outcome outcome = new Outcome();
        final Matcher error = EXEC_ERROR.matcher(json);
        if (error.find()) {
            outcome.isError = true;
            outcome.errorMessage = unescape(error.group(1));
            final Matcher position = EXEC_POSITION.matcher(json);
            outcome.errorPosition = position.find() ? Integer.parseInt(position.group(1)) : QwpEgressMsgKind.NO_ERROR_POSITION;
            outcome.errorSource = json.contains("\"errorSource\":\"variables\"")
                    ? QwpEgressMsgKind.ERROR_SOURCE_VARIABLES
                    : QwpEgressMsgKind.ERROR_SOURCE_SQL;
            return outcome;
        }
        final Matcher dataset = EXEC_DATASET.matcher(json);
        if (dataset.find()) {
            outcome.rows.setLength(0);
            outcome.rows.append(dataset.group(1));
        } else {
            Assert.assertTrue("unexpected /exec answer: " + json, json.contains("\"ddl\":\"OK\"") || json.contains("\"dml\":\"OK\""));
            outcome.isStatement = true;
        }
        return outcome;
    }

    private static String unescape(String json) {
        final StringBuilder sb = new StringBuilder(json.length());
        for (int i = 0, n = json.length(); i < n; i++) {
            char c = json.charAt(i);
            if (c != '\\' || i + 1 == n) {
                sb.append(c);
                continue;
            }
            c = json.charAt(++i);
            switch (c) {
                case 'n' -> sb.append('\n');
                case 'r' -> sb.append('\r');
                case 't' -> sb.append('\t');
                case 'b' -> sb.append('\b');
                case 'f' -> sb.append('\f');
                case 'u' -> {
                    sb.append((char) Integer.parseInt(json.substring(i + 1, i + 5), 16));
                    i += 4;
                }
                default -> sb.append(c);
            }
        }
        return sb.toString();
    }

    /**
     * What a query returned: the rows of a single LONG column, as /exec
     * renders its dataset, a statement's confirmation, or an error.
     */
    private static final class Outcome implements QwpColumnBatchHandler {
        final StringBuilder rows = new StringBuilder("[]");
        String errorMessage;
        int errorPosition = QwpEgressMsgKind.NO_ERROR_POSITION;
        byte errorSource = QwpEgressMsgKind.ERROR_SOURCE_SQL;
        boolean isError;
        boolean isStatement;

        @Override
        public void onBatch(QwpColumnBatch batch) {
            for (int row = 0, n = batch.getRowCount(); row < n; row++) {
                rows.setLength(rows.length() - 1);
                if (rows.length() > 1) {
                    rows.append(',');
                }
                rows.append('[').append(batch.isNull(0, row) ? "null" : Long.toString(batch.getLongValue(0, row))).append("]]");
            }
        }

        @Override
        public void onEnd(long totalRows) {
            Assert.fail("the client must call the detailed overload");
        }

        @Override
        public void onEnd(long requestId, long totalRows, QwpQueryDetails details) {
        }

        @Override
        public void onError(byte status, String message) {
            Assert.fail("the client must call the detailed overload");
        }

        @Override
        public void onError(long requestId, byte status, String message, int position, byte errorSource) {
            isError = true;
            errorMessage = message;
            errorPosition = position;
            this.errorSource = errorSource;
        }

        @Override
        public void onExecDone(long requestId, short opType, long rowsAffected, QwpQueryDetails details) {
            isStatement = true;
        }

        @Override
        public String toString() {
            if (isError) {
                return "error{message=" + errorMessage + ", position=" + errorPosition + ", source=" + errorSource + '}';
            }
            return isStatement ? "statement" : "rows" + rows;
        }
    }
}
