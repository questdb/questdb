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

package io.questdb.test;

import io.questdb.Bootstrap;
import io.questdb.PropBootstrapConfiguration;
import io.questdb.ServerConfiguration;
import io.questdb.ServerMain;
import io.questdb.cairo.CairoEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPool;
import io.questdb.std.FilesFacade;
import io.questdb.std.str.Path;
import io.questdb.test.cairo.TestSqlExecutionContext;

public class TestServerMain extends ServerMain {
    private SqlExecutionContext sqlExecutionContext;

    public TestServerMain(String... args) {
        super(newTestBootstrap(args));
    }

    public TestServerMain(final Bootstrap bootstrap) {
        super(bootstrap);
    }

    public static TestServerMain createWithManualWalRun(String... args) {
        return new TestServerMain(args) {
            @Override
            protected void setupWalApplyJob(
                    WorkerPool workerPool,
                    CairoEngine engine,
                    int sharedQueryWorkerCount
            ) {
            }
        };
    }

    public void assertSql(String sql, String expected) {
        try {
            new QueryAssertion(getEngine(), getSqlExecutionContext(), () -> {
            }, sql)
                    .noLeakCheck()
                    .returnsOnce(expected);
        } catch (SqlException e) {
            // A transient compile failure (e.g. the table is not yet visible) becomes an
            // AssertionError so callers polling via TestUtils.assertEventually(...) -- which retries
            // only on AssertionError -- keep retrying until ingestion lands.
            throw new AssertionError(e);
        } catch (RuntimeException e) {
            // Let runtime exceptions such as CairoException propagate unchanged, so callers that
            // assert on a specific failure type (e.g. a corrupted-index CairoException) still catch it.
            throw e;
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    public void compile(String sql) {
        try {
            if (sqlExecutionContext == null) {
                getEngine().execute(sql);
            } else {
                getEngine().execute(sql, sqlExecutionContext);
            }
        } catch (SqlException e) {
            throw new AssertionError(e);
        }
    }

    public void execute(String sql) {
        try {
            ensureContext();
            getEngine().execute(sql, sqlExecutionContext);
        } catch (SqlException e) {
            throw new AssertionError(e);
        }
    }

    public SqlExecutionContext getSqlExecutionContext() {
        ensureContext();
        return sqlExecutionContext;
    }

    public void reset() {
        // Drop all tables
        CairoEngine engine = this.getEngine();
        engine.releaseInactive();
        engine.clear();
        engine.closeNameRegistry();
        FilesFacade ff = engine.getConfiguration().getFilesFacade();
        try (Path p = new Path()) {
            p.of(engine.getConfiguration().getDbRoot());
            ff.mkdir(p.$(), engine.getConfiguration().getMkDirMode());
        }
        engine.getTableIdGenerator().open();
        engine.resetNameRegistryMemory();
        resetQueryCache();
        engine.setUp();
    }

    private static Bootstrap newTestBootstrap(String... args) {
        return new Bootstrap(new PropBootstrapConfiguration() {
            @Override
            public ServerConfiguration getServerConfiguration(Bootstrap bootstrap) throws Exception {
                return AbstractBootstrapTest.newTestServerConfiguration(bootstrap, getEnv(), null, null);
            }
        }, args);
    }

    private void ensureContext() {
        if (sqlExecutionContext == null) {
            sqlExecutionContext = new TestSqlExecutionContext(getEngine(), 1).with(
                    getEngine().getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext(),
                    null,
                    null,
                    -1,
                    null
            );
        }
    }
}
