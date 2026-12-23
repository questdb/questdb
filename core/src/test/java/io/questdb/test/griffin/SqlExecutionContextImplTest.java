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

package io.questdb.test.griffin;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.lv.LiveViewRefreshSqlExecutionContext;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.security.DenyAllSecurityContext;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.LiveViewCompileMode;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cutlass.text.SqlExecutionContextStub;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class SqlExecutionContextImplTest extends AbstractCairoTest {

    @Test
    public void testLiveViewCompileModeFollowsTheContextKind() throws Exception {
        // Only the refresh context runs a REFRESH compile, and it runs no other kind, so the kind of the compile and
        // the kind of the context never disagree. A rejected kind leaves the context's kind of compile as it was.
        assertMemoryLeak(() -> {
            final SqlExecutionContextImpl context = (SqlExecutionContextImpl) sqlExecutionContext;
            Assert.assertFalse(context.isLiveViewRefresh());
            assertCompileModeRejected(context, LiveViewCompileMode.REFRESH, LiveViewCompileMode.NONE, false);
            context.setLiveViewCompileMode(LiveViewCompileMode.CREATE);
            assertCompileModeRejected(context, LiveViewCompileMode.REFRESH, LiveViewCompileMode.CREATE, false);
            context.setLiveViewCompileMode(LiveViewCompileMode.NONE);
            try (LiveViewRefreshSqlExecutionContext refreshContext = new LiveViewRefreshSqlExecutionContext(engine, 0)) {
                Assert.assertTrue(refreshContext.isLiveViewRefresh());
                assertCompileModeRejected(refreshContext, LiveViewCompileMode.CREATE, LiveViewCompileMode.NONE, true);
                refreshContext.setLiveViewCompileMode(LiveViewCompileMode.REFRESH);
                assertCompileModeRejected(refreshContext, LiveViewCompileMode.CREATE, LiveViewCompileMode.REFRESH, true);
                assertCompileModeRejected(refreshContext, LiveViewCompileMode.EXPLAIN, LiveViewCompileMode.REFRESH, true);
                refreshContext.setLiveViewCompileMode(LiveViewCompileMode.NONE);
                Assert.assertEquals(LiveViewCompileMode.NONE, refreshContext.getLiveViewCompileMode());
            }
        });
    }

    @Test
    public void testLiveViewCompileModeIgnoresTheDeterminismGuard() throws Exception {
        // Binding lifts the determinism guard and restores it, around a live view's ANCHOR expression for one, while
        // the compile of the SELECT stays the kind of live view compile its starter set: a refresh on the refresh
        // context, any other kind on another context.
        assertMemoryLeak(() -> {
            final SqlExecutionContextImpl context = (SqlExecutionContextImpl) sqlExecutionContext;
            try (LiveViewRefreshSqlExecutionContext refreshContext = new LiveViewRefreshSqlExecutionContext(engine, 0)) {
                Assert.assertEquals(LiveViewCompileMode.NONE, context.getLiveViewCompileMode());
                Assert.assertEquals(LiveViewCompileMode.NONE, refreshContext.getLiveViewCompileMode());
                for (LiveViewCompileMode mode : LiveViewCompileMode.values()) {
                    final SqlExecutionContextImpl compileContext = mode == LiveViewCompileMode.REFRESH ? refreshContext : context;
                    compileContext.setLiveViewCompileMode(mode);
                    for (boolean isAllowed : new boolean[]{false, true}) {
                        compileContext.setAllowNonDeterministicFunction(isAllowed);
                        Assert.assertEquals(mode, compileContext.getLiveViewCompileMode());
                        Assert.assertEquals(mode != LiveViewCompileMode.NONE, compileContext.isLiveViewCompile());
                        Assert.assertEquals(mode != LiveViewCompileMode.NONE, compileContext.getWindowContext().isLiveView());
                        Assert.assertEquals(
                                mode == LiveViewCompileMode.CREATE || mode == LiveViewCompileMode.EXPLAIN,
                                compileContext.isLiveViewDefinitionCompile()
                        );
                        Assert.assertEquals(mode == LiveViewCompileMode.CREATE, compileContext.isLiveViewCreateCompile());
                    }
                }
                refreshContext.reset();
                Assert.assertEquals(LiveViewCompileMode.NONE, refreshContext.getLiveViewCompileMode());
                Assert.assertFalse(refreshContext.getWindowContext().isLiveView());
            }
            context.reset();
            Assert.assertEquals(LiveViewCompileMode.NONE, context.getLiveViewCompileMode());
            Assert.assertFalse(context.getWindowContext().isLiveView());
            Assert.assertTrue(context.allowNonDeterministicFunctions());
        });
    }

    @Test
    public void testLiveViewCompileModeOfAContextWithoutTheImpl() {
        // A context that implements the interface without SqlExecutionContextImpl runs no live view compile.
        final SqlExecutionContext context = new SqlExecutionContextStub(engine);
        Assert.assertEquals(LiveViewCompileMode.NONE, context.getLiveViewCompileMode());
        Assert.assertFalse(context.isLiveViewCompile());
        Assert.assertFalse(context.isLiveViewCreateCompile());
        Assert.assertFalse(context.isLiveViewDefinitionCompile());
        Assert.assertFalse(context.isLiveViewRefresh());
    }

    @Test
    public void testRejectedWithDoesNotPartiallyMutateMountedContext() throws Exception {
        assertMemoryLeak(() -> {
            final SqlExecutionContextImpl context = (SqlExecutionContextImpl) sqlExecutionContext;
            context.with(
                    AllowAllSecurityContext.INSTANCE,
                    null,
                    null,
                    17,
                    SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER
            );
            context.setQueryRegistryOwnerId(42);
            try {
                Assert.assertThrows(
                        IllegalStateException.class,
                        () -> context.with(
                                DenyAllSecurityContext.INSTANCE,
                                null,
                                null,
                                23,
                                SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER
                        )
                );
                Assert.assertSame(AllowAllSecurityContext.INSTANCE, context.getSecurityContext());
                Assert.assertEquals(17, context.getRequestFd());

                Assert.assertThrows(IllegalStateException.class, () -> context.with(DenyAllSecurityContext.INSTANCE, null, null));
                Assert.assertSame(AllowAllSecurityContext.INSTANCE, context.getSecurityContext());

                Assert.assertThrows(IllegalStateException.class, () -> context.with(29));
                Assert.assertEquals(17, context.getRequestFd());

                Assert.assertThrows(IllegalStateException.class, () -> context.with((BindVariableService) null));
                Assert.assertThrows(
                        IllegalStateException.class,
                        () -> context.with(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER)
                );
            } finally {
                context.setQueryRegistryOwnerId(-1);
            }
            context.reset();
        });
    }

    @Test
    public void testResetClearsFixedClock() throws Exception {
        assertMemoryLeak(() -> {
            final SqlExecutionContextImpl context = (SqlExecutionContextImpl) sqlExecutionContext;
            context.setNowAndFixClock(1_000, ColumnType.TIMESTAMP_NANO);
            Assert.assertEquals(1, context.getMicrosecondTimestamp());
            Assert.assertEquals(1_000, context.getNanosecondTimestamp());
            Assert.assertEquals(ColumnType.TIMESTAMP_NANO, context.getNowTimestampType());

            context.reset();
            Assert.assertTrue(context.getMicrosecondTimestamp() > 1_000_000);
            Assert.assertTrue(context.getNanosecondTimestamp() > 1_000_000);
            Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, context.getNowTimestampType());

            context.setNowAndFixClock(2_000, ColumnType.TIMESTAMP_MICRO);
            context.with(AllowAllSecurityContext.INSTANCE, null, null, 17, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
            Assert.assertTrue(context.getMicrosecondTimestamp() > 1_000_000);
            context.reset();
        });
    }

    @Test
    public void testResetRejectsMountedQueryOwner() throws Exception {
        assertMemoryLeak(() -> {
            final SqlExecutionContextImpl context = (SqlExecutionContextImpl) sqlExecutionContext;
            context.setQueryRegistryOwnerId(42);
            try {
                final IllegalStateException exception = Assert.assertThrows(
                        IllegalStateException.class,
                        context::reset
                );
                Assert.assertTrue(exception.getMessage().contains("ownerId=42"));
                Assert.assertEquals(42, context.getQueryRegistryOwnerId());
            } finally {
                context.setQueryRegistryOwnerId(-1);
            }
            context.reset();
        });
    }

    @Test
    public void testSecurityContextSwapPreservesMountedQueryOwner() throws Exception {
        assertMemoryLeak(() -> {
            final SqlExecutionContextImpl context = (SqlExecutionContextImpl) sqlExecutionContext;
            context.with(AllowAllSecurityContext.INSTANCE);
            context.setQueryRegistryOwnerId(42);
            try {
                Assert.assertSame(
                        AllowAllSecurityContext.INSTANCE,
                        context.swapSecurityContext(DenyAllSecurityContext.INSTANCE)
                );
                Assert.assertSame(DenyAllSecurityContext.INSTANCE, context.getSecurityContext());
                Assert.assertEquals(42, context.getQueryRegistryOwnerId());
                Assert.assertSame(
                        DenyAllSecurityContext.INSTANCE,
                        context.swapSecurityContext(AllowAllSecurityContext.INSTANCE)
                );
                Assert.assertEquals(42, context.getQueryRegistryOwnerId());
            } finally {
                context.setQueryRegistryOwnerId(-1);
            }
            context.reset();
        });
    }

    @Test
    public void testSessionResourceGroupLastsUntilSecurityContextIsBound() throws Exception {
        assertMemoryLeak(() -> {
            final SqlExecutionContextImpl context = (SqlExecutionContextImpl) sqlExecutionContext;
            Assert.assertFalse(context.isSessionScoped());
            context.with(AllowAllSecurityContext.INSTANCE, null, null, 17, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
            Assert.assertNull(context.getSessionResourceGroup());

            final StringSink name = new StringSink();
            name.put("alerts");
            context.setSessionResourceGroup(name);
            name.clear();
            name.put("batch");
            context.reset();
            context.with(23);
            Assert.assertSame(AllowAllSecurityContext.INSTANCE, context.swapSecurityContext(DenyAllSecurityContext.INSTANCE));
            Assert.assertSame(DenyAllSecurityContext.INSTANCE, context.swapSecurityContext(AllowAllSecurityContext.INSTANCE));
            TestUtils.assertEquals("per-query resets and temporary swaps keep the session's group", "alerts", context.getSessionResourceGroup());

            context.with(AllowAllSecurityContext.INSTANCE, null, null, 17, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
            Assert.assertNull(context.getSessionResourceGroup());

            context.setSessionResourceGroup("alerts");
            context.with(AllowAllSecurityContext.INSTANCE, null, null);
            Assert.assertNull(context.getSessionResourceGroup());

            context.setSessionResourceGroup("alerts");
            context.setSessionResourceGroup("etl");
            TestUtils.assertEquals("etl", context.getSessionResourceGroup());
            context.setSessionResourceGroup("");
            TestUtils.assertEquals("an empty name does not select the login user's group", "", context.getSessionResourceGroup());
            context.setSessionResourceGroup(null);
            Assert.assertNull(context.getSessionResourceGroup());

            context.setSessionScoped(true);
            context.with(AllowAllSecurityContext.INSTANCE);
            Assert.assertTrue("binding a security context keeps the context session-scoped", context.isSessionScoped());
            context.setSessionScoped(false);
            context.reset();
        });
    }

    private static void assertCompileModeRejected(
            SqlExecutionContextImpl context,
            LiveViewCompileMode mode,
            LiveViewCompileMode currentMode,
            boolean isLiveViewRefresh
    ) {
        final IllegalArgumentException exception = Assert.assertThrows(IllegalArgumentException.class, () -> context.setLiveViewCompileMode(mode));
        Assert.assertEquals(
                "live view compile mode " + mode + " contradicts the context [isLiveViewRefresh=" + isLiveViewRefresh + ']',
                exception.getMessage()
        );
        Assert.assertEquals(currentMode, context.getLiveViewCompileMode());
        Assert.assertEquals(currentMode != LiveViewCompileMode.NONE, context.getWindowContext().isLiveView());
    }
}
