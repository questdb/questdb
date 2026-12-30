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

import io.questdb.Bootstrap;
import io.questdb.FactoryProviderImpl;
import io.questdb.PropBootstrapConfiguration;
import io.questdb.PropServerConfiguration;
import io.questdb.PropertyKey;
import io.questdb.ServerConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.security.PrincipalContext;
import io.questdb.cairo.security.SecurityContextFactory;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.client.QwpQueryOptions;
import io.questdb.client.cutlass.qwp.client.QwpServerInfo;
import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.protocol.QwpVarint;
import io.questdb.cutlass.qwp.server.egress.QwpEgressUpgradeProcessor;
import io.questdb.cutlass.qwp.websocket.WebSocketOpcode;
import io.questdb.std.Chars;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.Misc;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * {@code QUERY_FLAG_SERVICE_ACCOUNT} through the pinned java-questdb-client:
 * every query the client sends on a version 3 connection names the service
 * account it runs as, the server runs the query as that account, and the
 * account the query ran as reaches the client with the query's last frame.
 * The open-source edition has no service accounts, so a security context that
 * assumes them the way Enterprise does stands in, and the open-source default
 * refuses every account. questdb-enterprise checks the same against its access
 * control, with {@code ASSUME SERVICE ACCOUNT} and {@code EXIT SERVICE ACCOUNT},
 * with the {@code qdbServiceAccount} cookie that makes a browser's connection
 * open as a service account, and across a role switch. The wire tests at the
 * end pin the frames.
 */
public class QwpEgressServiceAccountTest extends AbstractBootstrapTest {
    // the service accounts the principal may assume; tests revoke them while the server runs
    private static final Set<String> ASSUMABLE = ConcurrentHashMap.newKeySet();
    private static final String PRINCIPAL = "admin";
    // counts the role switches of the node, each of which makes every security context forget the account it
    // assumed, as Enterprise's does
    private static final AtomicInteger ROLE_SWITCHES = new AtomicInteger();
    // how many of the next switches between accounts fail before they work again
    private static final AtomicInteger SWITCH_FAILURES = new AtomicInteger();
    // the principals that created a table, in order
    private static final List<String> TABLE_CREATORS = new CopyOnWriteArrayList<>();
    // the service accounts that do not exist or are disabled
    private static final Set<String> UNAVAILABLE = ConcurrentHashMap.newKeySet();
    private static final String WHO = "SELECT current_user() u, session_user() s FROM long_sequence(1)";
    // whether the security contexts ignore the account they are to assume, and keep running as the principal
    private static volatile boolean isAssumeIgnored;
    // whether TRUNCATE TABLE, which authorizes and runs while it compiles, switches the role of the node
    private static volatile boolean isRoleSwitchedByTruncate;
    // whether the security contexts fail to assume and to leave an account, as Enterprise's do on a replica that
    // cannot refresh its access lists
    private static volatile boolean isSwitchFailing;
    // the service account each HTTP connection opens as, as the qdbServiceAccount cookie of a browser's
    // upgrade makes it in Enterprise; null opens it as the principal
    private static volatile String openingServiceAccount;

    @Before
    @Override
    public void setUp() {
        super.setUp();
        TestUtils.unchecked(() -> createDummyConfiguration());
        dbPath.parent().$();
        ASSUMABLE.clear();
        ASSUMABLE.add("sa");
        ASSUMABLE.add("s\u00e9rvice \u20ac\uD834\uDD1E");
        SWITCH_FAILURES.set(0);
        TABLE_CREATORS.clear();
        UNAVAILABLE.clear();
        isAssumeIgnored = false;
        isRoleSwitchedByTruncate = false;
        isSwitchFailing = false;
        openingServiceAccount = null;
    }

    @After
    public void tearDownServiceAccounts() {
        ASSUMABLE.clear();
        SWITCH_FAILURES.set(0);
        TABLE_CREATORS.clear();
        UNAVAILABLE.clear();
        isAssumeIgnored = false;
        isRoleSwitchedByTruncate = false;
        isSwitchFailing = false;
        openingServiceAccount = null;
        QwpEgressUpgradeProcessor.DEBUG_FORCE_TRANSPORT_FAILURE_AFTER_BATCHES = 0;
    }

    @Test
    public void testAccountHoldsAcrossFailover() throws Exception {
        // The connection that ran as the account dies mid-stream. The client
        // replays the query on a new connection, which never ran as the
        // account: the replay names it, so every row reports it.
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startWithServiceAccounts();
                 QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT
                         + ";max_batch_rows=1;failover_backoff_initial_ms=0;")) {
                client.connect();
                client.setServiceAccount("sa");
                Assert.assertEquals(Arrays.asList("sa", PRINCIPAL), who(client));

                QwpEgressUpgradeProcessor.DEBUG_FORCE_TRANSPORT_FAILURE_AFTER_BATCHES = 1;
                final Rows rows = new Rows(client);
                client.execute("SELECT current_user() u FROM long_sequence(3)", rows);
                Assert.assertNull(rows.error, rows.error);
                Assert.assertEquals(1, rows.failoverResets);
                Assert.assertEquals(Arrays.asList("sa", "sa", "sa"), rows.values);
                Assert.assertEquals("sa", client.getServiceAccount());
                Assert.assertEquals("sa", rows.accountAtEnd);
            }
        });
    }

    @Test
    public void testAccountHoldsWhenTheContextDropsItWhileTheQueryRuns() throws Exception {
        // Enterprise's security context forgets the account it assumed when the
        // node switches role. The query that runs meanwhile reports the account
        // it ran as, so the client keeps naming it, and the next query assumes
        // it again.
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startWithServiceAccounts();
                 // the server waits for the client's credit after each one-row batch, so
                 // the switch at the first batch lands while the query streams
                 QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT
                         + ";max_batch_rows=1;initial_credit=1;failover=off;")) {
                client.connect();
                client.setServiceAccount("sa");
                final int roleSwitches = ROLE_SWITCHES.get();
                final Rows rows = new Rows(client);
                rows.atFirstBatch = ROLE_SWITCHES::incrementAndGet;
                client.execute("SELECT current_user() u FROM long_sequence(3)", rows);
                Assert.assertNull(rows.error, rows.error);
                Assert.assertEquals(roleSwitches + 1, ROLE_SWITCHES.get());
                Assert.assertEquals(Arrays.asList("sa", "sa", "sa"), rows.values);
                Assert.assertEquals("sa", rows.accountAtEnd);
                Assert.assertEquals("sa", client.getServiceAccount());
                Assert.assertEquals(Arrays.asList("sa", PRINCIPAL), who(client));
            }
        });
    }

    @Test
    public void testAccountHoldsWhenTheContextDropsItWhileAStatementCompiles() throws Exception {
        // As above, but the node switches role while a statement other than ASSUME
        // or EXIT compiles, as a long REINDEX does. The statement keeps the account
        // it started with, whether it succeeds or fails.
        assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startWithServiceAccounts();
                 QwpQueryClient client = newClient()) {
                serverMain.execute("CREATE TABLE sa_truncated (x INT)");
                client.connect();
                client.setServiceAccount("sa");
                final int roleSwitches = ROLE_SWITCHES.get();
                isRoleSwitchedByTruncate = true;
                final Rows truncated = new Rows(client);
                client.execute("TRUNCATE TABLE sa_truncated", truncated);
                Assert.assertNull(truncated.error, truncated.error);
                Assert.assertEquals(1, truncated.execDoneCount);
                Assert.assertEquals(roleSwitches + 1, ROLE_SWITCHES.get());
                Assert.assertEquals("sa", truncated.accountAtEnd);
                Assert.assertEquals(Arrays.asList("sa", PRINCIPAL), who(client));

                final Rows failed = new Rows(client);
                client.execute("TRUNCATE TABLE sa_truncated, sa_missing", failed);
                Assert.assertNotNull(failed.error);
                Assert.assertEquals("sa", failed.accountAtEnd);
                Assert.assertEquals(Arrays.asList("sa", PRINCIPAL), who(client));
            }
        });
    }

    @Test
    public void testAccountTheContextIgnoresFailsTheQuery() throws Exception {
        // A context that ignores the account goes on with the principal's rights.
        // The query fails instead of running with more rights than it asked for,
        // and the client runs as the principal afterwards.
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startWithServiceAccounts();
                 QwpQueryClient client = newClient()) {
                client.connect();
                isAssumeIgnored = true;
                client.setServiceAccount("sa");
                final Rows refused = new Rows(client);
                client.execute(WHO, refused, new QwpQueryOptions().errorPosition(true));
                Assert.assertEquals(refused.error, QwpConstants.STATUS_SECURITY_ERROR, refused.errorStatus);
                Assert.assertEquals("Cannot run as service account [user=admin, service account=sa]", refused.error);
                Assert.assertEquals(QwpEgressMsgKind.NO_ERROR_POSITION, refused.errorPosition);
                Assert.assertTrue(refused.values.isEmpty());
                Assert.assertNull(refused.accountAtEnd);
                Assert.assertNull(client.getServiceAccount());
                Assert.assertEquals(Arrays.asList(PRINCIPAL, PRINCIPAL), who(client));

                isAssumeIgnored = false;
                client.setServiceAccount("sa");
                Assert.assertEquals(Arrays.asList("sa", PRINCIPAL), who(client));
            }
        });
    }

    @Test
    public void testExportRunsAsTheAccountThatSubmittedIt() throws Exception {
        // COPY answers once its export is queued. The export runs as the account that
        // submitted it, whatever the connection's next queries run as.
        createDummyConfiguration(
                PropertyKey.CAIRO_SQL_COPY_ROOT + "=export",
                PropertyKey.EXPORT_WORKER_COUNT + "=1"
        );
        assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startWithServiceAccounts();
                 QwpQueryClient client = newClient()) {
                client.connect();
                // the only export worker waits for the first row of a table, so the exports behind it stay queued
                serverMain.execute("CREATE TABLE awaited (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                copy(client, "COPY (SELECT x FROM long_sequence(1) WHERE x > 0 AND wait_wal_table('awaited', 1))"
                        + " TO 'waiting' WITH FORMAT PARQUET");

                final String asPrincipal = copy(client, "COPY (SELECT current_user() u FROM long_sequence(1)) TO 'principal' WITH FORMAT PARQUET");
                client.setServiceAccount("sa");
                final String asAccount = copy(client, "COPY (SELECT current_user() u FROM long_sequence(2)) TO 'account' WITH FORMAT PARQUET");
                client.setServiceAccount("s\u00e9rvice \u20ac\uD834\uDD1E");
                Assert.assertEquals(Arrays.asList("s\u00e9rvice \u20ac\uD834\uDD1E", PRINCIPAL), who(client));
                client.setServiceAccount(null);
                Assert.assertEquals(Arrays.asList(PRINCIPAL, PRINCIPAL), who(client));

                serverMain.assertSql(
                        "SELECT username FROM export_activity() WHERE export_id = '" + asAccount + "'",
                        "username\nsa\n"
                );
                serverMain.execute("INSERT INTO awaited VALUES (1::TIMESTAMP)");
                for (String id : new String[]{asPrincipal, asAccount}) {
                    TestUtils.assertEventually(() -> serverMain.assertSql(
                            "SELECT phase, status, message FROM 'sys.copy_export_log' WHERE id = '" + id + "' LIMIT -1",
                            "phase\tstatus\tmessage\nsuccess\tfinished\t\n"
                    ));
                }
                serverMain.assertSql("SELECT u FROM read_parquet('principal.parquet')", "u\nadmin\n");
                serverMain.assertSql("SELECT u FROM read_parquet('account.parquet')", "u\nsa\nsa\n");
            }
        });
    }

    @Test
    public void testFailedSwitchLeavesTheClientTheAccountItNamed() throws Exception {
        // The context can neither assume an account nor leave the one it assumed for
        // the query before, so the connection keeps running as that one. The query
        // fails, but the client keeps the account it named, or none, and its next
        // query runs as it once the context works again.
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startWithServiceAccounts();
                 QwpQueryClient client = newClient()) {
                client.connect();
                for (String account : new String[]{null, "s\u00e9rvice \u20ac\uD834\uDD1E", "sa"}) {
                    client.setServiceAccount("sa");
                    Assert.assertEquals(Arrays.asList("sa", PRINCIPAL), who(client));

                    client.setServiceAccount(account);
                    isSwitchFailing = true;
                    for (int i = 0; i < 2; i++) {
                        final Rows failed = new Rows(client);
                        client.execute(WHO, failed);
                        Assert.assertEquals(QwpConstants.STATUS_INTERNAL_ERROR, failed.errorStatus);
                        Assert.assertEquals("[-1] cannot refresh the access lists", failed.error);
                        Assert.assertTrue(failed.values.isEmpty());
                        Assert.assertEquals(account, failed.accountAtEnd);
                        Assert.assertEquals(account, client.getServiceAccount());
                    }
                    isSwitchFailing = false;
                    Assert.assertEquals(Arrays.asList(account != null ? account : PRINCIPAL, PRINCIPAL), who(client));
                    Assert.assertEquals(account, client.getServiceAccount());
                }
            }
        });
    }

    @Test
    public void testFailureThatPassesLeavesTheClientTheAccountItNamed() throws Exception {
        // The context cannot tell, for a moment, whether the principal may assume the
        // account: a reload of the access lists fails, and the next one works. The
        // query fails, and the connection leaves the account of the query before, if
        // it ran as one. That refuses no account, so the client keeps the one it
        // named, or none, and its next query runs as it.
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startWithServiceAccounts()) {
                final String other = "s\u00e9rvice \u20ac\uD834\uDD1E";
                // what the query before ran as, and what the failing one names
                for (String[] accounts : new String[][]{{null, "sa"}, {"sa", "sa"}, {"sa", other}, {"sa", null}}) {
                    try (QwpQueryClient client = newClient()) {
                        client.connect();
                        if (accounts[0] != null) {
                            client.setServiceAccount(accounts[0]);
                            Assert.assertEquals(Arrays.asList(accounts[0], PRINCIPAL), who(client));
                        }
                        client.setServiceAccount(accounts[1]);
                        SWITCH_FAILURES.set(1);
                        final Rows failed = new Rows(client);
                        client.execute(WHO, failed);
                        Assert.assertEquals(0, SWITCH_FAILURES.get());
                        Assert.assertEquals(QwpConstants.STATUS_INTERNAL_ERROR, failed.errorStatus);
                        Assert.assertEquals("[-1] cannot refresh the access lists", failed.error);
                        Assert.assertTrue(failed.values.isEmpty());
                        Assert.assertEquals(accounts[1], failed.accountAtEnd);
                        Assert.assertEquals(accounts[1], client.getServiceAccount());
                        Assert.assertEquals(Arrays.asList(accounts[1] != null ? accounts[1] : PRINCIPAL, PRINCIPAL), who(client));
                    }
                }
            }
        });
    }

    @Test
    public void testImportRunsAsTheAccountThatSubmittedIt() throws Exception {
        // As an export, see testExportRunsAsTheAccountThatSubmittedIt(). The import
        // creates its table once it has opened the file, which waits until the
        // connection runs as the principal again.
        createDummyConfiguration(PropertyKey.CAIRO_SQL_COPY_ROOT + "=import");
        Files.writeString(Files.createDirectories(Path.of(root, "import")).resolve("in.csv"), "x\n1\n2\n");
        final CountDownLatch mayOpen = new CountDownLatch(1);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.endsWithAscii(name, "in.csv")) {
                    try {
                        Assert.assertTrue(mayOpen.await(1, TimeUnit.MINUTES));
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startWithServiceAccounts(ff);
                 QwpQueryClient client = newClient()) {
                client.connect();
                client.setServiceAccount("sa");
                TABLE_CREATORS.clear();
                final String id = copy(client, "COPY imported FROM 'in.csv' WITH HEADER true");
                client.setServiceAccount(null);
                Assert.assertEquals(Arrays.asList(PRINCIPAL, PRINCIPAL), who(client));
                mayOpen.countDown();

                TestUtils.assertEventually(() -> serverMain.assertSql(
                        "SELECT status, rows_imported FROM 'sys.text_import_log' WHERE id = '" + id + "' LIMIT -1",
                        "status\trows_imported\nfinished\t2\n"
                ));
                Assert.assertEquals(List.of("sa"), TABLE_CREATORS);
            } finally {
                mayOpen.countDown();
            }
        });
    }

    @Test
    public void testOpenSourceRefusesServiceAccounts() throws Exception {
        // the open-source security contexts run every query as the principal, and
        // refuse an account: the query fails, and the client runs as the principal
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startWithEnvVariables();
                 QwpQueryClient client = newClient()) {
                client.connect();
                Assert.assertEquals(Arrays.asList(PRINCIPAL, PRINCIPAL), who(client));
                Assert.assertNull(client.getServiceAccount());

                client.setServiceAccount("sa");
                final Rows refused = new Rows(client);
                client.execute(WHO, refused, new QwpQueryOptions().errorPosition(true));
                Assert.assertEquals(QwpConstants.STATUS_SECURITY_ERROR, refused.errorStatus);
                Assert.assertEquals("service accounts are only available in QuestDB Enterprise", refused.error);
                Assert.assertEquals(QwpEgressMsgKind.NO_ERROR_POSITION, refused.errorPosition);
                Assert.assertTrue(refused.values.isEmpty());
                Assert.assertNull(refused.accountAtEnd);
                Assert.assertNull(client.getServiceAccount());

                Assert.assertEquals(Arrays.asList(PRINCIPAL, PRINCIPAL), who(client));
            }
            // nor do they leave one, as they never assume one
            try {
                AllowAllSecurityContext.INSTANCE.exitServiceAccount("sa");
                Assert.fail("an open-source security context must not run as a service account");
            } catch (CairoException e) {
                Assert.assertTrue(e.isAuthorizationError());
                TestUtils.assertEquals("service accounts are only available in QuestDB Enterprise", e.getFlyweightMessage());
            }
        });
    }

    @Test
    public void testQueriesRunAsTheAccountTheyName() throws Exception {
        // As ASSUME and EXIT would: each query runs as the account the client
        // names, whatever the connection ran the previous one as. The last frame
        // of a result, a statement and an error each reports the account.
        assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startWithServiceAccounts();
                 QwpQueryClient client = newClient()) {
                client.connect();
                Assert.assertEquals(Arrays.asList(PRINCIPAL, PRINCIPAL), who(client));
                Assert.assertNull(client.getServiceAccount());

                client.setServiceAccount("sa");
                Assert.assertEquals(Arrays.asList("sa", PRINCIPAL), who(client));
                // a name of 2-, 3- and 4-byte UTF-8 characters
                client.setServiceAccount("s\u00e9rvice \u20ac\uD834\uDD1E");
                Assert.assertEquals(Arrays.asList("s\u00e9rvice \u20ac\uD834\uDD1E", PRINCIPAL), who(client));
                Assert.assertEquals("s\u00e9rvice \u20ac\uD834\uDD1E", client.getServiceAccount());

                client.setServiceAccount("sa");
                final Rows ddl = new Rows(client);
                client.execute("CREATE TABLE sa_t (x INT)", ddl);
                Assert.assertNull(ddl.error, ddl.error);
                Assert.assertEquals(1, ddl.execDoneCount);
                Assert.assertEquals("sa", ddl.accountAtEnd);

                // the server reads the account again after SET, which ASSUME and EXIT compile to
                final Rows set = new Rows(client);
                client.execute("SET TIMEZONE TO 'UTC'", set);
                Assert.assertNull(set.error, set.error);
                Assert.assertEquals(1, set.execDoneCount);
                Assert.assertEquals("sa", set.accountAtEnd);

                final Rows failed = new Rows(client);
                client.execute("SELECT x FROM sa_missing", failed, new QwpQueryOptions().errorPosition(true));
                Assert.assertEquals(QwpConstants.STATUS_PARSE_ERROR, failed.errorStatus);
                Assert.assertEquals("table does not exist [table=sa_missing]", failed.error);
                Assert.assertEquals(14, failed.errorPosition);
                Assert.assertEquals("sa", failed.accountAtEnd);
                Assert.assertEquals("sa", client.getServiceAccount());

                client.setServiceAccount(null);
                Assert.assertEquals(Arrays.asList(PRINCIPAL, PRINCIPAL), who(client));
                serverMain.assertSql("SELECT count() c FROM tables() WHERE table_name = 'sa_t'", "c\n1\n");
            }
        });
    }

    @Test
    public void testQueryNamingNoAccountRunsAsTheOpeningAccount() throws Exception {
        // A browser's connection opens as the service account that the
        // qdbServiceAccount cookie of its upgrade names. A query that names no
        // account runs as that one, checked again, rather than as the principal,
        // and reports it, so the client names it from then on.
        assertMemoryLeak(() -> {
            openingServiceAccount = "sa";
            try (TestServerMain ignored = startWithServiceAccounts();
                 QwpQueryClient client = newClient()) {
                client.connect();
                Assert.assertNull(client.getServiceAccount());
                Assert.assertEquals(Arrays.asList("sa", PRINCIPAL), who(client));
                Assert.assertEquals("sa", client.getServiceAccount());

                // another account, and back
                client.setServiceAccount("s\u00e9rvice \u20ac\uD834\uDD1E");
                Assert.assertEquals(Arrays.asList("s\u00e9rvice \u20ac\uD834\uDD1E", PRINCIPAL), who(client));
                client.setServiceAccount(null);
                Assert.assertEquals(Arrays.asList("sa", PRINCIPAL), who(client));
                Assert.assertEquals("sa", client.getServiceAccount());

                // Revoked: every query that names no account fails, as /exec fails
                // every request whose cookie names an account the user may not
                // assume. The connection runs as the principal meanwhile.
                ASSUMABLE.remove("sa");
                client.setServiceAccount(null);
                for (int i = 0; i < 2; i++) {
                    final Rows refused = new Rows(client);
                    client.execute(WHO, refused);
                    Assert.assertEquals(QwpConstants.STATUS_SECURITY_ERROR, refused.errorStatus);
                    Assert.assertEquals("[-1] User cannot assume service account [user=admin, service account=sa]", refused.error);
                    Assert.assertNull(refused.accountAtEnd);
                    Assert.assertNull(client.getServiceAccount());
                }
                ASSUMABLE.add("sa");
                Assert.assertEquals(Arrays.asList("sa", PRINCIPAL), who(client));
            }
        });
    }

    @Test
    public void testRefusedAccountRunsTheConnectionAsThePrincipal() throws Exception {
        // An account that is disabled, or that the principal may not assume, or no
        // longer may, fails the query that names it, as /exec fails a request whose
        // qdbServiceAccount cookie it refuses. The error points nowhere in the SQL text, and the
        // connection, and so the client, runs as the principal afterwards.
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startWithServiceAccounts();
                 QwpQueryClient client = newClient()) {
                client.connect();
                client.setServiceAccount("nope");
                final Rows refused = new Rows(client);
                client.execute(WHO, refused, new QwpQueryOptions().errorPosition(true));
                Assert.assertEquals(QwpConstants.STATUS_SECURITY_ERROR, refused.errorStatus);
                Assert.assertEquals("User cannot assume service account [user=admin, service account=nope]", refused.error);
                Assert.assertEquals(QwpEgressMsgKind.NO_ERROR_POSITION, refused.errorPosition);
                Assert.assertNull(refused.accountAtEnd);
                Assert.assertNull(client.getServiceAccount());
                Assert.assertEquals(Arrays.asList(PRINCIPAL, PRINCIPAL), who(client));

                // disabled while the connection runs as the account
                client.setServiceAccount("sa");
                Assert.assertEquals(Arrays.asList("sa", PRINCIPAL), who(client));
                UNAVAILABLE.add("sa");
                final Rows disabled = new Rows(client);
                client.execute(WHO, disabled);
                Assert.assertEquals(QwpConstants.STATUS_INTERNAL_ERROR, disabled.errorStatus);
                Assert.assertEquals("[-1] Service account is disabled [name=sa]", disabled.error);
                Assert.assertNull(disabled.accountAtEnd);
                Assert.assertNull(client.getServiceAccount());
                Assert.assertEquals(Arrays.asList(PRINCIPAL, PRINCIPAL), who(client));
                UNAVAILABLE.clear();

                // revoked while the connection runs as the account
                client.setServiceAccount("sa");
                Assert.assertEquals(Arrays.asList("sa", PRINCIPAL), who(client));
                ASSUMABLE.remove("sa");
                final Rows revoked = new Rows(client);
                client.execute(WHO, revoked);
                Assert.assertEquals(QwpConstants.STATUS_SECURITY_ERROR, revoked.errorStatus);
                Assert.assertEquals("[-1] User cannot assume service account [user=admin, service account=sa]", revoked.error);
                Assert.assertNull(revoked.accountAtEnd);
                Assert.assertNull(client.getServiceAccount());
                Assert.assertEquals(Arrays.asList(PRINCIPAL, PRINCIPAL), who(client));
            }
        });
    }

    @Test
    public void testWireBaselineErrorCarriesNoAccount() throws Exception {
        // A request whose service_account does not decode gets the baseline
        // QUERY_ERROR, which ends with its message: the request changed nothing.
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startWithServiceAccounts();
                 Socket socket = new Socket("127.0.0.1", HTTP_PORT)) {
                final WireConnection conn = new WireConnection(socket);
                // the flag without its field
                final byte[] request = QwpWireTestFixtures.buildQueryRequest(1, "SELECT 1", 0, 0, 0, 0);
                conn.send(withQueryFlags(request, QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT | QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION));
                final Terminator error = conn.readTerminator(1);
                Assert.assertEquals(QwpEgressMsgKind.QUERY_ERROR, error.kind);
                Assert.assertEquals(QwpConstants.STATUS_PARSE_ERROR, error.status);
                Assert.assertEquals("QUERY_REQUEST: service_account missing", error.message);
                error.assertEnd();
            }
        });
    }

    @Test
    public void testWireTrailers() throws Exception {
        // The service_account trailer ends RESULT_END, EXEC_DONE and QUERY_ERROR,
        // behind the trailers of the other flags: the UTF-8 length of the
        // account the query ran as, as a varint, and its UTF-8 bytes, none for
        // the principal.
        final String account = "s\u00e9rvice \u20ac\uD834\uDD1E";
        final long flags = QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT | QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION
                | QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS;
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startWithServiceAccounts();
                 Socket socket = new Socket("127.0.0.1", HTTP_PORT)) {
                final WireConnection conn = new WireConnection(socket);
                conn.send(QwpWireTestFixtures.buildQueryRequest(1, "SELECT x FROM long_sequence(2)", 0, flags, 0, 0, account));
                final Terminator end = conn.readTerminator(1);
                Assert.assertEquals(QwpEgressMsgKind.RESULT_END, end.kind);
                Assert.assertEquals(2, end.varint()); // total_rows, then row_count
                Assert.assertEquals(2, end.varint());
                Assert.assertEquals(account, end.serviceAccount());
                end.assertEnd();

                conn.send(QwpWireTestFixtures.buildQueryRequest(2, "CREATE TABLE wire_t (x INT)", 0, flags, 0, 0, account));
                final Terminator done = conn.readTerminator(2);
                Assert.assertEquals(QwpEgressMsgKind.EXEC_DONE, done.kind);
                Assert.assertEquals(0, done.varint()); // rows_affected
                Assert.assertEquals(account, done.serviceAccount());
                done.assertEnd();

                conn.send(QwpWireTestFixtures.buildQueryRequest(3, "SELECT x FROM wire_missing", 0, flags, 0, 0, account));
                final Terminator error = conn.readTerminator(3);
                Assert.assertEquals(QwpEgressMsgKind.QUERY_ERROR, error.kind);
                Assert.assertEquals("table does not exist [table=wire_missing]", error.message);
                Assert.assertEquals(14, error.i32());
                Assert.assertEquals(account, error.serviceAccount());
                error.assertEnd();

                // refused: the error points nowhere, and reports the principal
                conn.send(QwpWireTestFixtures.buildQueryRequest(4, "SELECT 1", 0, flags, 0, 0, "nope"));
                final Terminator refused = conn.readTerminator(4);
                Assert.assertEquals(QwpEgressMsgKind.QUERY_ERROR, refused.kind);
                Assert.assertEquals(QwpConstants.STATUS_SECURITY_ERROR, refused.status);
                Assert.assertEquals("User cannot assume service account [user=admin, service account=nope]", refused.message);
                Assert.assertEquals(QwpEgressMsgKind.NO_ERROR_POSITION, refused.i32());
                Assert.assertEquals("", refused.serviceAccount());
                refused.assertEnd();

                // the empty name runs the query as the principal
                conn.send(QwpWireTestFixtures.buildQueryRequest(5, "CREATE TABLE wire_t2 (x INT)", 0,
                        QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT, 0, 0, ""));
                final Terminator plain = conn.readTerminator(5);
                Assert.assertEquals(QwpEgressMsgKind.EXEC_DONE, plain.kind);
                Assert.assertEquals(0, plain.varint());
                Assert.assertEquals("", plain.serviceAccount());
                plain.assertEnd();
            }
        });
    }

    /**
     * Runs a COPY statement and returns the id of the export or import it queued.
     */
    private static String copy(QwpQueryClient client, String sql) {
        final Rows rows = new Rows(client);
        client.execute(sql, rows);
        Assert.assertNull(rows.error, rows.error);
        Assert.assertEquals(1, rows.values.size());
        return rows.values.get(0);
    }

    private static QwpQueryClient newClient() {
        return QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";failover=off;");
    }

    /**
     * Starts a server whose HTTP security contexts assume the service accounts
     * of {@link #ASSUMABLE}, see {@link ServiceAccountSecurityContext}, and open
     * as {@link #openingServiceAccount}.
     */
    private static TestServerMain startWithServiceAccounts() {
        return startWithServiceAccounts(FilesFacadeImpl.INSTANCE);
    }

    private static TestServerMain startWithServiceAccounts(FilesFacade ff) {
        final SecurityContextFactory factory = new SecurityContextFactory() {
            @Override
            public SecurityContext getInstance(@NotNull PrincipalContext principalContext, byte interfaceId) {
                final CharSequence principal = principalContext.getPrincipal();
                return interfaceId == SecurityContextFactory.HTTP
                        ? new ServiceAccountSecurityContext(
                        principal != null ? Chars.toString(principal) : PRINCIPAL,
                        openingServiceAccount
                )
                        : AllowAllSecurityContext.INSTANCE;
            }
        };
        final Bootstrap bootstrap = new Bootstrap(
                new PropBootstrapConfiguration() {
                    @Override
                    public ServerConfiguration getServerConfiguration(Bootstrap bootstrap) throws Exception {
                        return new PropServerConfiguration(
                                bootstrap.getRootDirectory(),
                                bootstrap.loadProperties(),
                                getEnv(),
                                bootstrap.getLog(),
                                bootstrap.getBuildInformation(),
                                ff,
                                bootstrap.getMicrosecondClock(),
                                (configuration, engine, freeOnExit) -> new FactoryProviderImpl(configuration) {
                                    @Override
                                    public @NotNull SecurityContextFactory getSecurityContextFactory() {
                                        return factory;
                                    }
                                }
                        );
                    }
                },
                getServerMainArgs()
        );
        final TestServerMain serverMain = new TestServerMain(bootstrap);
        try {
            serverMain.start();
            return serverMain;
        } catch (Throwable th) {
            Misc.free(serverMain);
            throw th;
        }
    }

    /**
     * Returns the current and the session user that {@link #WHO} reports.
     */
    private static List<String> who(QwpQueryClient client) {
        final Rows rows = new Rows(client);
        client.execute(WHO, rows);
        Assert.assertNull(rows.error, rows.error);
        Assert.assertEquals(1, rows.values.size() / 2);
        return rows.values;
    }

    private static byte[] withQueryFlags(byte[] request, long queryFlags) {
        final byte[] p = Arrays.copyOf(request, request.length + QwpVarint.MAX_VARINT_BYTES);
        return Arrays.copyOf(p, QwpVarint.encode(p, request.length, queryFlags));
    }

    /**
     * Collects the VARCHAR or STRING values of a result, and what its last frame
     * reports, with the account the client runs as when the handler hears it.
     */
    private static final class Rows implements QwpColumnBatchHandler {
        final List<String> values = new ArrayList<>();
        private final QwpQueryClient client;
        String accountAtEnd = "<none>";
        // runs once, when the first batch arrives
        Runnable atFirstBatch;
        String error;
        int errorPosition = QwpEgressMsgKind.NO_ERROR_POSITION;
        byte errorStatus;
        int execDoneCount;
        int failoverResets;

        Rows(QwpQueryClient client) {
            this.client = client;
        }

        @Override
        public void onBatch(QwpColumnBatch batch) {
            for (int row = 0; row < batch.getRowCount(); row++) {
                for (int col = 0; col < batch.getColumnCount(); col++) {
                    values.add(batch.getString(col, row));
                }
            }
            final Runnable action = atFirstBatch;
            if (action != null) {
                atFirstBatch = null;
                action.run();
            }
        }

        @Override
        public void onEnd(long totalRows) {
            accountAtEnd = client.getServiceAccount();
        }

        @Override
        public void onError(byte status, String message) {
            onError(-1, status, message, QwpEgressMsgKind.NO_ERROR_POSITION);
        }

        @Override
        public void onError(long requestId, byte status, String message, int position) {
            accountAtEnd = client.getServiceAccount();
            errorStatus = status;
            error = message;
            errorPosition = position;
        }

        @Override
        public void onExecDone(short opType, long rowsAffected) {
            accountAtEnd = client.getServiceAccount();
            execDoneCount++;
        }

        @Override
        public void onFailoverReset(QwpServerInfo newNode) {
            failoverResets++;
            values.clear();
        }
    }

    /**
     * Runs as the principal, or as the service account it assumed, as
     * Enterprise's security context does; allows every operation. It may assume
     * the accounts of {@link #ASSUMABLE} that are not {@link #UNAVAILABLE}, which
     * the tests change while it runs, so it refuses an account it may no longer
     * assume. It fails to switch while {@link #isSwitchFailing} is set or
     * {@link #SWITCH_FAILURES} are left. It starts as {@code assumed}, as
     * Enterprise's does once the qdbServiceAccount cookie of the request has run,
     * and forgets the account when the node switches role, see
     * {@link #ROLE_SWITCHES}, as Enterprise's connection gets a new context then.
     */
    private static final class ServiceAccountSecurityContext extends AllowAllSecurityContext {
        private final String principal;
        private String assumed;
        // the role switches the context has seen
        private int roleSwitches = ROLE_SWITCHES.get();

        ServiceAccountSecurityContext(String principal, String assumed) {
            super(false, principal);
            this.principal = principal;
            this.assumed = assumed;
        }

        @Override
        public SecurityContext asBackgroundContext() {
            final CharSequence current = getPrincipal();
            return new ServiceAccountSecurityContext(principal, Chars.equals(current, principal) ? null : current.toString());
        }

        @Override
        public void assumeServiceAccount(CharSequence serviceAccountName) {
            checkSwitch();
            if (UNAVAILABLE.contains(Chars.toString(serviceAccountName))) {
                throw CairoException.serviceAccountRefusal().put("Service account is disabled [name=").put(serviceAccountName).put(']');
            }
            if (!ASSUMABLE.contains(Chars.toString(serviceAccountName))) {
                throw CairoException.authorization().put("User cannot assume service account [user=").put(principal)
                        .put(", service account=").put(serviceAccountName).put(']');
            }
            if (isAssumeIgnored) {
                return;
            }
            roleSwitches = ROLE_SWITCHES.get();
            assumed = Chars.toString(serviceAccountName);
        }

        @Override
        public void authorizeTableCreate() {
            TABLE_CREATORS.add(getPrincipal().toString());
        }

        @Override
        public void authorizeTableTruncate(TableToken tableToken) {
            if (isRoleSwitchedByTruncate) {
                ROLE_SWITCHES.incrementAndGet();
            }
        }

        @Override
        public void exitServiceAccount(CharSequence serviceAccountName) {
            checkSwitch();
            if (!Chars.equals(serviceAccountName, getPrincipal())) {
                throw CairoException.nonCritical().put("service account ").put(serviceAccountName)
                        .put(" was not previously assumed, currently logged in as ").put(getPrincipal());
            }
            assumed = null;
        }

        @Override
        public CharSequence getPrincipal() {
            final int switches = ROLE_SWITCHES.get();
            if (roleSwitches != switches) {
                roleSwitches = switches;
                assumed = null;
            }
            return assumed != null ? assumed : principal;
        }

        @Override
        public CharSequence getSessionPrincipal() {
            return principal;
        }

        @Override
        protected SecurityContext newPrincipalContext(CharSequence principal) {
            return new ServiceAccountSecurityContext(Chars.toString(principal), null);
        }

        private static void checkSwitch() {
            if (isSwitchFailing || SWITCH_FAILURES.getAndUpdate(n -> Math.max(n - 1, 0)) > 0) {
                throw CairoException.nonCritical().put("cannot refresh the access lists");
            }
        }
    }

    /**
     * The terminator of a query, read field by field after its prelude.
     */
    private static final class Terminator {
        final byte kind;
        String message;
        private final byte[] frame;
        private int pos;
        byte status;

        Terminator(byte[] frame) {
            this.frame = frame;
            this.kind = frame[QwpConstants.HEADER_SIZE];
            // msg_kind, request_id
            this.pos = QwpConstants.HEADER_SIZE + 1 + 8;
            if (kind == QwpEgressMsgKind.QUERY_ERROR) {
                status = frame[pos++];
                final int len = (frame[pos] & 0xFF) | (frame[pos + 1] & 0xFF) << 8;
                pos += 2;
                message = new String(frame, pos, len, StandardCharsets.UTF_8);
                pos += len;
            } else if (kind == QwpEgressMsgKind.RESULT_END) {
                varint(); // final_seq
            } else if (kind == QwpEgressMsgKind.EXEC_DONE) {
                pos++; // op_type
            }
        }

        void assertEnd() {
            Assert.assertEquals("bytes left after the last field", frame.length, pos);
        }

        int i32() {
            int v = 0;
            for (int i = 0; i < 4; i++) {
                v |= (frame[pos++] & 0xFF) << (8 * i);
            }
            return v;
        }

        String serviceAccount() {
            final int len = (int) varint();
            final String account = new String(frame, pos, len, StandardCharsets.UTF_8);
            pos += len;
            return account;
        }

        long varint() {
            long v = 0;
            for (int shift = 0; ; shift += 7) {
                final int b = frame[pos++] & 0xFF;
                v |= (long) (b & 0x7F) << shift;
                if ((b & 0x80) == 0) {
                    return v;
                }
            }
        }
    }

    private static final class WireConnection {
        private final InputStream in;
        private final OutputStream out;

        WireConnection(Socket socket) throws Exception {
            socket.setSoTimeout(60_000);
            QwpWireTestFixtures.performReadHandshake(socket);
            in = socket.getInputStream();
            out = socket.getOutputStream();
            QwpWireTestFixtures.assertQwpMessageKind(QwpWireTestFixtures.readServerFrame(in), QwpEgressMsgKind.SERVER_INFO);
        }

        /**
         * Reads the frames of query {@code requestId} up to its terminator.
         */
        Terminator readTerminator(long requestId) throws Exception {
            while (true) {
                final byte[] frame = QwpWireTestFixtures.readServerFrame(in);
                final byte kind = frame[QwpConstants.HEADER_SIZE];
                if (kind == QwpEgressMsgKind.RESULT_END || kind == QwpEgressMsgKind.EXEC_DONE || kind == QwpEgressMsgKind.QUERY_ERROR) {
                    long id = 0;
                    for (int i = 0; i < 8; i++) {
                        id |= (long) (frame[QwpConstants.HEADER_SIZE + 1 + i] & 0xFF) << (8 * i);
                    }
                    Assert.assertEquals("terminator request id", requestId, id);
                    return new Terminator(frame);
                }
                Assert.assertTrue("unexpected msg_kind 0x" + Integer.toHexString(kind & 0xFF),
                        kind == QwpEgressMsgKind.RESULT_BATCH || kind == QwpEgressMsgKind.CACHE_RESET);
            }
        }

        void send(byte[] payload) throws Exception {
            out.write(QwpWireTestFixtures.maskedFrame(WebSocketOpcode.BINARY, payload));
            out.flush();
        }
    }
}
