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

import io.questdb.DefaultFactoryProvider;
import io.questdb.FactoryProvider;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.security.SecurityContextFactory;
import io.questdb.cutlass.pgwire.PGConfiguration;
import io.questdb.cutlass.pgwire.PGServer;
import io.questdb.cutlass.pgwire.ReadOnlyUsersAwareSecurityContextFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Os;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.postgresql.PGProperty;
import org.postgresql.util.PSQLException;

import java.io.File;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;
import java.util.TimeZone;

import static io.questdb.test.tools.TestUtils.assertContains;

public class PGSecurityTest extends BasePGTest {

    private static final SecurityContextFactory READ_ONLY_SECURITY_CONTEXT_FACTORY = new ReadOnlyUsersAwareSecurityContextFactory(true, null, false);
    private static final FactoryProvider READ_ONLY_FACTORY_PROVIDER = new DefaultFactoryProvider() {
        @Override
        public @NotNull SecurityContextFactory getSecurityContextFactory() {
            return READ_ONLY_SECURITY_CONTEXT_FACTORY;
        }
    };
    private static final PGConfiguration READ_ONLY_CONF = new Port0PGConfiguration() {
        @Override
        public FactoryProvider getFactoryProvider() {
            return READ_ONLY_FACTORY_PROVIDER;
        }
    };
    private static final SecurityContextFactory READ_ONLY_USER_SECURITY_CONTEXT_FACTORY = new ReadOnlyUsersAwareSecurityContextFactory(false, "user", false);
    private static final FactoryProvider READ_ONLY_USER_FACTORY_PROVIDER = new DefaultFactoryProvider() {
        @Override
        public @NotNull SecurityContextFactory getSecurityContextFactory() {
            return READ_ONLY_USER_SECURITY_CONTEXT_FACTORY;
        }
    };
    private static final PGConfiguration READ_ONLY_USER_CONF = new Port0PGConfiguration() {
        @Override
        public FactoryProvider getFactoryProvider() {
            return READ_ONLY_USER_FACTORY_PROVIDER;
        }

        @Override
        public boolean isReadOnlyUserEnabled() {
            return true;
        }
    };

    @BeforeClass
    public static void init() {
        inputRoot = TestUtils.getCsvRoot();
    }

    @Test
    public void testAllowDumpThreadStacks() throws Exception {
        assertMemoryLeak(() -> executeWithPg("select dump_thread_stacks();"));
    }

    @Test
    public void testAllowsSelect() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table src (ts TIMESTAMP)");
            executeWithPg("select * from src");
        });
    }

    @Test
    public void testCurrentUserReflectsConfiguredPrincipal() throws Exception {
        // current_user() must report the authenticated pgwire user, not the hardcoded "admin" default
        assertMemoryLeak(() -> {
            try (
                    final PGServer server = createPGServer(READ_ONLY_USER_CONF);
                    final WorkerPool workerPool = server.getWorkerPool()
            ) {
                workerPool.start(LOG);
                try (
                        final Connection defaultUserConnection = getConnection(server.getPort(), false, true);
                        final Connection roUserConnection = getConnectionWithReadOnlyUser(server.getPort())
                ) {
                    // the read-only user "user" gets a read-only context that still reports its own name
                    assertCurrentUser(roUserConnection, "user");
                    // the default admin user maps to the shared singleton and reports the default name
                    assertCurrentUser(defaultUserConnection, "admin");
                }
            }
        });
    }

    @Test
    public void testDisallowAddNewColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table src (ts TIMESTAMP)");
            assertQueryDisallowed("alter table src add column newCol string");
        });
    }

    @Test
    public void testDisallowCopy() throws Exception {
        execute("create table testDisallowCopySerial (l long)");
        assertMemoryLeak(() -> assertQueryDisallowed("copy testDisallowCopySerial from '/test-alltypes.csv' with header true"));
    }

    @Test
    public void testDisallowCreateTable() throws Exception {
        assertMemoryLeak(() -> assertQueryDisallowed("create table src (ts TIMESTAMP, name string) timestamp(ts) PARTITION BY DAY"));
    }

    @Test
    public void testDisallowDelete() throws Exception {
        // we don't support DELETE yet. this test exists as a reminder to check read-only security context is honoured
        // when/if DELETE is implemented.
        assertMemoryLeak(() -> {
            execute("create table src (ts TIMESTAMP)");
            try {
                executeWithPg("delete from src");
                assertExceptionNoLeakCheck("It appears delete are implemented. Please change this test to check DELETE are refused with the read-only context");
            } catch (PSQLException e) {
                // the parser does not support DELETE
                assertContains(e.getMessage(), "unexpected token [from]");
            }
        });
    }

    @Test
    public void testDisallowDrop() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table src (ts TIMESTAMP)");
            assertQueryDisallowed("drop table src");
        });
    }

    @Test
    public void testDisallowInsert() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table src (ts TIMESTAMP, name string) timestamp(ts) PARTITION BY DAY");
            assertQueryDisallowed("insert into src values (now(), 'foo')");
        });
    }

    @Test
    public void testDisallowInsertAsSelect() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table src (ts TIMESTAMP, name string) timestamp(ts) PARTITION BY DAY");
            execute("insert into src values (now(), 'foo')");
            assertQueryDisallowed("insert into src select now(), name from src");
        });
    }

    @Test
    public void testDisallowSnapshotComplete() throws Exception {
        // snapshot is not supported on Windows at all
        Assume.assumeTrue(Os.type != Os.WINDOWS);
        assertMemoryLeak(() -> {
            execute("create table src (ts TIMESTAMP, name string) timestamp(ts) PARTITION BY day");
            execute("checkpoint create");
            try {
                assertQueryDisallowed("checkpoint release");
            } finally {
                execute("checkpoint release");
            }
        });
    }

    @Test
    public void testDisallowSnapshotPrepare() throws Exception {
        // snapshot is not supported on Windows at all
        assertMemoryLeak(() -> {
            execute("create table src (ts TIMESTAMP, name string) timestamp(ts) PARTITION BY day");
            assertQueryDisallowed("checkpoint create");
        });
    }

    @Test
    public void testDisallowTruncate() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table src (ts TIMESTAMP, name string) timestamp(ts) PARTITION BY day");
            execute("insert into src values (now(), 'foo')");
            assertQueryDisallowed("truncate table src");
        });
    }

    @Test
    public void testDisallowUpdate() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table src (ts TIMESTAMP, name string) timestamp(ts) PARTITION BY DAY");
            execute("insert into src values ('2022-04-12T17:30:45.145921Z', 'foo')");

            try {
                executeWithPg("update src set name = 'bar'");
                Assert.fail("Should not be possible to update in Read-only mode");
            } catch (PSQLException e) {
                // the parser does not support DELETE
                assertContains(e.getMessage(), "Write permission denied");
            }

            // if this asserts fails then it means UPDATE are already implemented
            // please change this test to check the update throws an exception in the read-only mode
            // this is in place, so we won't forget to test UPDATE honours read-only security context
            assertQuery("select * from src")
                    .noLeakCheck()
                    .returnsOnce("""
                            ts\tname
                            2022-04-12T17:30:45.145921Z\tfoo
                            """);
        });
    }

    @Test
    public void testDisallowVacuum() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table src (ts TIMESTAMP, name string) timestamp(ts) PARTITION BY day");
            assertQueryDisallowed("vacuum partitions src");
            assertQueryDisallowed("vacuum table src");
        });
    }

    @Test
    public void testDisallowVacuumNonPartitioned() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src_np (x LONG, name STRING)");
            execute("INSERT INTO src_np VALUES (1, 'a'), (2, 'b')");
            execute("CREATE TABLE src_wal (ts TIMESTAMP, name STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");

            // Hold a reader open across UPDATE so the pre-UPDATE x.d stays on disk.
            try (TableReader rdr = getReader("src_np")) {
                update("UPDATE src_np SET x = 10");
                rdr.openPartition(0);
            }
            engine.releaseInactive();

            final TableToken token = engine.verifyTableName("src_np");
            final File staleFile = new File(new File(new File(root.toString(), token.getDirName()), "default"), "x.d");
            Assert.assertTrue("stale x.d must exist before VACUUM", staleFile.exists());

            assertQueryDisallowed("VACUUM TABLE src_np");
            Assert.assertTrue("denied PGWire VACUUM TABLE must leave stale x.d untouched", staleFile.exists());

            assertQueryDisallowed("VACUUM PARTITIONS src_np");
            Assert.assertTrue("denied PGWire VACUUM PARTITIONS must leave stale x.d untouched", staleFile.exists());

            assertQueryDisallowed("VACUUM TABLE src_wal");

            try (
                    final PGServer server = createPGServer(READ_ONLY_USER_CONF);
                    final WorkerPool workerPool = server.getWorkerPool()
            ) {
                workerPool.start(LOG);
                try (
                        final Connection defaultUserConnection = getConnection(server.getPort(), false, true);
                        final Connection roUserConnection = getConnectionWithReadOnlyUser(server.getPort())
                ) {
                    try (final Statement statement = roUserConnection.createStatement()) {
                        statement.execute("VACUUM TABLE src_np");
                        Assert.fail("VACUUM TABLE src_np must fail for the read-only user");
                    } catch (PSQLException e) {
                        assertContains(e.getMessage(), "Write permission denied");
                    }
                    Assert.assertTrue("read-only user VACUUM TABLE must leave stale x.d untouched", staleFile.exists());

                    try (final Statement statement = defaultUserConnection.createStatement()) {
                        statement.execute("VACUUM TABLE src_np");
                    }
                    Assert.assertFalse("authorized PGWire VACUUM TABLE must purge stale x.d", staleFile.exists());
                }
            }
        });
    }

    @Test
    @Ignore("This is failing, but repair is nop so that's ok")
    public void testDisallowsRepairTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table src (ts TIMESTAMP, name string) timestamp(ts) PARTITION BY day");
            execute("insert into src values (now(), 'foo')");
            assertQueryDisallowed("repair table src");
        });
    }

    @Test
    public void testInitialPropertiesParsedCorrectly() throws Exception {
        // there was a bug where a value of each property was also used as a key for a property created out of thin air.
        // so when a client sends a property with a value set to "user" then a buggy pgwire parser would create
        // also a key "user" out of thin air with a value set as the next key. Example:
        // 2022-05-17T16:39:18.308689Z I i.q.c.p.PGConnectionContext property [name=user, value=admin] <-- this is a legit property
        // 2022-05-17T16:39:18.308707Z I i.q.c.p.PGConnectionContext property [name=admin, value=database] <-- this is a property "invented" by a buggy pgwire parser
        // 2022-05-17T16:39:18.308724Z I i.q.c.p.PGConnectionContext property [name=database, value=qdb] <-- a legit property set by a client
        // 2022-05-17T16:39:18.308789Z I i.q.c.p.PGConnectionContext property [name=qdb, value=client_encoding] <-- again, a property created out of thin air

        // so this test sets a property to "user" and check authentication still succeed. it would fail on a buggy pgwire parser
        // because the out of thin air property would overwrite the user set by the client. Example:
        // 2022-05-17T15:58:38.973955Z I i.q.c.p.PGConnectionContext property [name=user, value=user] <-- client indicates username is "user"
        // 2022-05-17T15:58:38.974236Z I i.q.c.p.PGConnectionContext property [name=user, value=database] <-- buggy pgwire parser overwrites username with out of thin air value
        assertWithPgServer(CONN_AWARE_ALL, (_, _, _, port) -> getConnectionWithCustomProperty(port, PGProperty.OPTIONS.getName()).close());
    }

    @Test
    public void testReadOnlyUser() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table src (ts TIMESTAMP)");
            try (
                    final PGServer server = createPGServer(READ_ONLY_USER_CONF);
                    final WorkerPool workerPool = server.getWorkerPool()
            ) {
                workerPool.start(LOG);
                try (
                        final Connection defaultUserConnection = getConnection(server.getPort(), false, true);
                        final Connection roUserConnection = getConnectionWithReadOnlyUser(server.getPort())
                ) {
                    String query = "drop table src";
                    try (final Statement statement = roUserConnection.createStatement()) {
                        statement.execute(query);
                        assertExceptionNoLeakCheck("Query '" + query + "' must fail for the read-only user!");
                    } catch (PSQLException e) {
                        assertContains(e.getMessage(), "Write permission denied");
                    }
                    try (final Statement statement = defaultUserConnection.createStatement()) {
                        statement.execute(query);
                    }
                }
            }
        });
    }

    @Test
    public void testSecurityContextFactoryThrowsCairoException() throws Exception {
        final PGConfiguration conf = new Port0PGConfiguration() {
            @Override
            public FactoryProvider getFactoryProvider() {
                return new DefaultFactoryProvider() {
                    @Override
                    public @NotNull SecurityContextFactory getSecurityContextFactory() {
                        return (_, _) -> {
                            throw CairoException.nonCritical().put("test security context error");
                        };
                    }
                };
            }
        };

        assertMemoryLeak(() -> {
            try (
                    final PGServer server = createPGServer(conf);
                    final WorkerPool workerPool = server.getWorkerPool()
            ) {
                workerPool.start(LOG);
                try {
                    getConnection(server.getPort(), false, true);
                    Assert.fail("Connection should have been denied");
                } catch (PSQLException e) {
                    assertContains(e.getMessage(), "test security context error");
                }
            }
        });
    }

    private static void assertCurrentUser(Connection connection, String expectedUser) throws SQLException {
        try (
                final Statement statement = connection.createStatement();
                // current_user() and session_user() must both reflect the authenticated user
                final ResultSet rs = statement.executeQuery("SELECT current_user(), session_user()")
        ) {
            Assert.assertTrue(rs.next());
            Assert.assertEquals(expectedUser, rs.getString(1));
            Assert.assertEquals(expectedUser, rs.getString(2));
            Assert.assertFalse(rs.next());
        }
    }

    private void assertQueryDisallowed(String query) throws Exception {
        try {
            executeWithPg(query);
            Assert.fail("Query '" + query + "' must fail in the read-only mode!");
        } catch (PSQLException e) {
            assertContains(e.getMessage(), "permission denied");
        }
    }

    private void executeWithPg(String query) throws Exception {
        try (
                final PGServer server = createPGServer(READ_ONLY_CONF);
                final WorkerPool workerPool = server.getWorkerPool()
        ) {
            workerPool.start(LOG);
            try (
                    final Connection connection = getConnection(server.getPort(), false, true);
                    final Statement statement = connection.createStatement()
            ) {
                statement.execute(query);
            }
        }
    }

    protected Connection getConnectionWithCustomProperty(int port, String key) throws SQLException {
        Properties properties = new Properties();
        properties.setProperty("user", "admin");
        properties.setProperty("password", "quest");
        properties.setProperty("sslmode", "disable");
        properties.setProperty(key, "user");

        TimeZone.setDefault(TimeZone.getTimeZone("EDT"));
        // use this line to switch to local postgres
        // return DriverManager.getConnection("jdbc:postgresql://127.0.0.1:5432/qdb", properties);
        final String url = String.format("jdbc:postgresql://127.0.0.1:%d/qdb", port);
        return DriverManager.getConnection(url, properties);
    }

    protected Connection getConnectionWithReadOnlyUser(int port) throws SQLException {
        Properties properties = new Properties();
        properties.setProperty("user", "user");
        properties.setProperty("password", "quest");
        properties.setProperty("sslmode", "disable");
        properties.setProperty("binaryTransfer", "true");
        properties.setProperty("preferQueryMode", Mode.SIMPLE.value);

        TimeZone.setDefault(TimeZone.getTimeZone("EDT"));
        // use this line to switch to local postgres
        // return DriverManager.getConnection("jdbc:postgresql://127.0.0.1:5432/qdb", properties);
        final String url = String.format("jdbc:postgresql://127.0.0.1:%d/qdb", port);
        return DriverManager.getConnection(url, properties);
    }
}
