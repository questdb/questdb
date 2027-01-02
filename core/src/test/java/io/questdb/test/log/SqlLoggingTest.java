package io.questdb.test.log;

import io.questdb.PropertyKey;
import io.questdb.ServerMain;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cutlass.http.client.HttpClientFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.log.LogFactory;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cutlass.http.TestHttpClient;
import io.questdb.test.tools.LogCapture;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.Map;

public class SqlLoggingTest extends AbstractCairoTest {
    private static final LogCapture capture = new LogCapture();

    @Before
    @Override
    public void setUp() {
        LogFactory.enableGuaranteedLogging(QueryProgress.class);
        super.setUp();
        capture.start();
    }

    @After
    @Override
    public void tearDown() throws Exception {
        capture.stop();
        super.tearDown();
        LogFactory.disableGuaranteedLogging(QueryProgress.class);
    }

    @Test
    public void testCreateLiveView() throws Exception {
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();

                try (TestHttpClient httpClient = new TestHttpClient(HttpClientFactory.newPlainTextInstance())) {
                    final int port = serverMain.getHttpServerPort();
                    exec(httpClient, "{\"ddl\":\"OK\"}", "create table trades(symbol symbol, price double, ts timestamp) timestamp(ts) partition by hour wal", port);
                    waitForRegex("fin.*?create table trades");
                    exec(
                            httpClient,
                            "{\"ddl\":\"OK\"}",
                            "create live view lv flush every 1s start from now as select symbol, price, ts, row_number() over w as rn"
                                    + " from trades window w as (partition by symbol order by ts anchor daily '00:00')",
                            port
                    );
                    waitForRegex("fin.*?create live view lv");
                }
            }
            assertOnlyOnce("fin.*?create live view lv");
        });
    }

    @Test
    public void testPreparedSelectLogsItsEngine() throws Exception {
        assertMemoryLeak(() -> {
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            final String sql = "select x prepared_value from long_sequence(1) where (x * $1)::decimal(6,0) > 0::decimal(6,0)";
            bindVariableService.setLong(0, 19);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getLong(0));
                    Assert.assertFalse(cursor.hasNext());
                }
                bindVariableService.setLong(0, 1_000_000);
                Assert.assertThrows(ImplicitCastException.class, () -> {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        cursor.hasNext();
                    }
                });
                capture.drain();
                for (String event : new String[]{"exe", "fin", "err"}) {
                    capture.assertLoggedRE(event + " \\[id=.*prepared_value.*engine=batch");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(original);
            }
        });
    }

    @Test
    public void testSimple() throws Exception {
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(
                    root,
                    Map.of(
                            PropertyKey.HTTP_BIND_TO.getEnvVarName(), "127.0.0.1:0",
                            PropertyKey.QUERY_TRACING_ENABLED.getEnvVarName(), "true"
                    )
            )) {
                serverMain.start();

                // HTTP JSON test
                try (TestHttpClient httpClient = new TestHttpClient(HttpClientFactory.newPlainTextInstance())) {
                    final int port = serverMain.getHttpServerPort();
                    exec(httpClient, "{\"ddl\":\"OK\"}", "create table x(a int, ts timestamp) timestamp(ts) partition by day", port);
                    waitForRegex("fin.*?create table x");
                    exec(httpClient, "{\"dml\":\"OK\"}", "insert into x values (1,0)", port);
                    waitForRegex("fin.*?insert into x values");
                    serverMain.awaitTable("x");
                    exec(httpClient, "{\"query\":\"select count() from x\",\"columns\":[{\"name\":\"count()\",\"type\":\"LONG\"}],\"timestamp\":-1,\"dataset\":[[1]],\"count\":1}", "select count() from x", port);
                    waitForRegex("fin.*?select count\\(\\) from x");
                    exec(httpClient, "{\"ddl\":\"OK\"}", "alter table x add column c double", port);
                    waitForRegex("fin.*?alter table x add");
                    exec(httpClient, "{\"dml\":\"OK\",\"updated\":3}", "update x set c = 0.4", port);
                    waitForRegex("fin.*?update x set c");
                    serverMain.awaitTable("x");
                    exec(httpClient, "{\"ddl\":\"OK\"}", "rename table x to y", port);
                    waitForRegex("fin.*?rename table x to y");
                    exec(httpClient, "{\"ddl\":\"OK\"}", "drop table y", port);
                    waitForRegex("fin.*?drop table y");
                }
            }
            assertOnlyOnce("fin.*?create table x");
            // CREATE TABLE used to log "fin" twice: once from the keyword-executor's premature
            // completion log at compile time (id=-1, before the table exists), and once from
            // executeCreateTable() with the real query-registry id once the table is actually
            // created. The assertion above is the double-log guard; this one only pins WHICH
            // line survived. It cannot catch a double-log regression on its own -- \d+ never
            // matches the id=-1 sentinel, so it stays green whenever both lines are present.
            // It fails only if a fix dropped the real line and kept the sentinel.
            assertOnlyOnce("fin \\[id=\\d+, sql=`create table x");
            assertOnlyOnce("fin.*?insert into x values");
            assertOnlyOnce("fin.*?select count\\(\\) from x");
            assertOnlyOnce("fin.*?sql=`select count\\(\\) from x`,.*?, client_wait=-?\\d+, ttfr=-?\\d+");
            assertOnlyOnce("fin.*?alter table x add");
            assertOnlyOnce("fin.*?update x set c");
            assertOnlyOnce("fin.*?rename table x to y");
            assertOnlyOnce("fin.*?drop table y");
        });
    }

    private static void exec(TestHttpClient httpClient, String expectedResponse, String sql, int port) {
        httpClient.assertGet(
                "/exec",
                expectedResponse,
                sql,
                "localhost",
                port,
                null,
                null,
                null
        );
    }

    private void assertOnlyOnce(String regex) {
        capture.assertOnlyOnce(regex);
    }

    protected void waitForRegex(String regex) {
        capture.waitForRegex(regex);
    }
}
