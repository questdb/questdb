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
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.security.DenyAllSecurityContext;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cutlass.text.SqlExecutionContextStub;
import org.junit.Assert;
import org.junit.Test;

public class SqlExecutionContextImplTest extends AbstractCairoTest {

    @Test
    public void testCompileProbeDefaultIsNoOp() {
        // a context that implements the interface on its own never raises the flag, so a tick
        // expression in a cursor that a compile opens through it keeps every check
        final SqlExecutionContextStub context = new SqlExecutionContextStub(engine);
        Assert.assertFalse(context.isCompileProbe());
        context.setCompileProbe(true);
        Assert.assertFalse(context.isCompileProbe());
    }

    @Test
    public void testCompilingWorkerCloneDefaultIsNoOp() {
        final SqlExecutionContextStub context = new SqlExecutionContextStub(engine);
        Assert.assertFalse(context.isCompilingWorkerClone());
        context.setCompilingWorkerClone(true);
        Assert.assertFalse(context.isCompilingWorkerClone());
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
    public void testResetClearsCompileProbe() throws Exception {
        // a reused per-connection context never inherits the flag from a compile that left it up
        assertMemoryLeak(() -> {
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1)) {
                context.with(securityContext, bindVariableService, null);
                Assert.assertFalse(context.isCompileProbe());
                context.setCompileProbe(true);
                Assert.assertTrue(context.isCompileProbe());
                context.reset();
                Assert.assertFalse(context.isCompileProbe());

                context.setCompileProbe(true);
                Assert.assertTrue(context.isCompileProbe());
                context.with(securityContext, bindVariableService, null);
                Assert.assertFalse(context.isCompileProbe());
            }
        });
    }

    @Test
    public void testResetClearsCompilingWorkerClone() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1)) {
                context.with(securityContext, bindVariableService, null);
                Assert.assertFalse(context.isCompilingWorkerClone());
                context.setCompilingWorkerClone(true);
                Assert.assertTrue(context.isCompilingWorkerClone());
                context.reset();
                Assert.assertFalse(context.isCompilingWorkerClone());

                context.setCompilingWorkerClone(true);
                Assert.assertTrue(context.isCompilingWorkerClone());
                context.with(securityContext, bindVariableService, null);
                Assert.assertFalse(context.isCompilingWorkerClone());
            }
        });
    }

    @Test
    public void testResetClearsTickEvaluationMode() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1)) {
                context.with(securityContext, bindVariableService, null);
                Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFAULT, context.getTickEvaluationMode());
                context.setTickEvaluationMode(IntervalUtils.TICK_EVAL_STRICT);
                Assert.assertEquals(IntervalUtils.TICK_EVAL_STRICT, context.getTickEvaluationMode());
                context.reset();
                Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFAULT, context.getTickEvaluationMode());

                context.setTickEvaluationMode(IntervalUtils.TICK_EVAL_DEFER_RANGE_ORDER);
                Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFER_RANGE_ORDER, context.getTickEvaluationMode());
                context.with(securityContext, bindVariableService, null);
                Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFAULT, context.getTickEvaluationMode());
            }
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
    public void testTickEvaluationModeDefaultIsNoOp() {
        final SqlExecutionContextStub context = new SqlExecutionContextStub(engine);
        Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFAULT, context.getTickEvaluationMode());
        context.setTickEvaluationMode(IntervalUtils.TICK_EVAL_STRICT);
        Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFAULT, context.getTickEvaluationMode());
    }
}
