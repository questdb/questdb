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

package io.questdb.test.griffin.engine.ops;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalEventReader;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.AlterOperationBuilder;
import io.questdb.griffin.engine.ops.OperationDispatcher;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * {@link AlterOperation#EXTENSION}: a non-structural command that only a subclass built by an extension of
 * the engine knows how to commit, as an event of the extension's own in the table's WAL.
 */
public class AlterOperationExtensionTest extends AbstractCairoTest {
    private static final byte EXTENSION_EVENT_TYPE = 100;

    @Test
    public void testExtensionAppendsItsEvent() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken tableToken = engine.verifyTableName("x");
            final AlterOperation operation = new ExtensionBuilder().ofExtension(0, tableToken, tableToken.getTableId()).build();
            operation.withSecurityContext(AllowAllSecurityContext.INSTANCE);
            final long seqTxn;
            try (WalWriter writer = engine.getWalWriter(tableToken)) {
                seqTxn = writer.apply(operation, true);
            } finally {
                Misc.free(operation);
            }
            Assert.assertEquals(1, seqTxn);
            Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(tableToken));
            try (
                    TransactionLogCursor transactions = engine.getTableSequencerAPI().getCursor(tableToken, seqTxn - 1);
                    Path path = new Path();
                    WalEventReader events = new WalEventReader(configuration)
            ) {
                Assert.assertTrue(transactions.hasNext());
                // an event in a WAL segment, not a structure change
                Assert.assertTrue(transactions.getWalId() > 0);
                path.of(configuration.getDbRoot()).concat(tableToken).concat(WalUtils.WAL_NAME_BASE).put(transactions.getWalId())
                        .slash().put(transactions.getSegmentId());
                final WalEventCursor cursor = events.of(path, transactions.getSegmentTxn());
                Assert.assertEquals(EXTENSION_EVENT_TYPE, cursor.getType());
                final WalEventCursor.UnknownInfo info = cursor.getUnknownInfo();
                Assert.assertEquals(Long.BYTES, info.getPayloadSize());
                Assert.assertEquals(42, Unsafe.getUnsafe().getLong(info.getPayloadAddr()));
            }
        });
    }

    @Test
    public void testExtensionIsNonStructural() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken tableToken = engine.verifyTableName("x");
            final AlterOperation operation = new AlterOperationBuilder().ofExtension(12, tableToken, tableToken.getTableId()).build();
            try {
                // a non-structural change leaves the views over the table valid
                Assert.assertEquals(AlterOperation.EXTENSION, operation.getCommand());
                Assert.assertEquals(31, operation.getCommand());
                Assert.assertFalse(operation.isStructural());
                Assert.assertNull(operation.matViewInvalidationReason());
                Assert.assertEquals(12, operation.getTableNamePosition());
                Assert.assertEquals(tableToken, operation.getTableToken());
            } finally {
                Misc.free(operation);
            }
        });
    }

    @Test
    public void testExtensionOfReplacedTableFailsCommit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken tableToken = engine.verifyTableName("x");
            final AlterOperation operation = new ExtensionBuilder().ofExtension(0, tableToken, tableToken.getTableId() + 1).build();
            operation.withSecurityContext(AllowAllSecurityContext.INSTANCE);
            try (WalWriter writer = engine.getWalWriter(tableToken)) {
                writer.apply(operation, true);
                Assert.fail();
            } catch (TableReferenceOutOfDateException e) {
                // the caller compiles the statement again
                TestUtils.assertContains(e.getFlyweightMessage(), "table=x");
            } finally {
                Misc.free(operation);
            }
            Assert.assertEquals(0, engine.getTableSequencerAPI().lastTxn(tableToken));
        });
    }

    @Test
    public void testExtensionWithoutSubclassFailsApply() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final TableToken tableToken = engine.verifyTableName("x");
            final AlterOperation operation = new ExtensionBuilder().ofExtension(0, tableToken, tableToken.getTableId()).build();
            operation.withSecurityContext(AllowAllSecurityContext.INSTANCE);
            // the extension's event exists only in a WAL
            try (TableWriter writer = getWriter(tableToken)) {
                writer.apply(operation, true);
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertEquals("invalid alter table command [code=31]", e.getFlyweightMessage());
            } finally {
                Misc.free(operation);
            }
            // the table goes on working
            execute("INSERT INTO x VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            assertQuery("SELECT * FROM x").noLeakCheck().timestamp("ts").expectSize().returns("""
                    ts\tv
                    2024-01-01T00:00:00.000000Z\t1
                    """);
        });
    }

    @Test
    public void testExtensionWithoutSubclassFailsCommit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken tableToken = engine.verifyTableName("x");
            final AlterOperation operation = new AlterOperationBuilder().ofExtension(0, tableToken, tableToken.getTableId()).build();
            operation.withSecurityContext(AllowAllSecurityContext.INSTANCE);
            try (WalWriter writer = engine.getWalWriter(tableToken)) {
                writer.apply(operation, true);
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertEquals("invalid alter table command [code=31, table=x]", e.getFlyweightMessage());
            } finally {
                Misc.free(operation);
            }
            Assert.assertEquals(0, engine.getTableSequencerAPI().lastTxn(tableToken));
        });
    }

    @Test
    public void testDispatcherAuthorizesBeforeBeforeApplyAndAbortsOnFailure() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken tableToken = engine.verifyTableName("x");
            final AtomicInteger beforeApplyCount = new AtomicInteger();
            final AtomicInteger abortApplyCount = new AtomicInteger();

            final OperationDispatcher<AlterOperation> dispatcher = new OperationDispatcher<>(engine, "test") {
                @Override
                protected long apply(AlterOperation operation, TableWriterAPI writer) {
                    return writer.apply(operation, true);
                }
            };

            // 1. Authorization failure prevents beforeApply() from running at all.
            final AlterOperation denied = new AlterOperation(new LongList(), new ObjList<>()) {
                @Override
                public void abortApply() {
                    abortApplyCount.incrementAndGet();
                }

                @Override
                public void beforeApply() {
                    beforeApplyCount.incrementAndGet();
                }

                @Override
                protected void authorizeExtension(SecurityContext securityContext) {
                    throw CairoException.authorization().put("denied");
                }
            }.of(io.questdb.tasks.TableWriterTask.CMD_ALTER_TABLE, AlterOperation.EXTENSION, tableToken, tableToken.getTableId(), 0);
            try {
                dispatcher.execute(denied, sqlExecutionContext, null, true);
                Assert.fail();
            } catch (CairoException e) {
                Assert.assertTrue(e.isAuthorizationError());
            }
            Assert.assertEquals(0, beforeApplyCount.get());
            Assert.assertEquals(0, abortApplyCount.get());

            // 2. Failure after beforeApply() invokes abortApply() cleanly.
            final AlterOperation failingApply = new AlterOperation(new LongList(), new ObjList<>()) {
                @Override
                public void abortApply() {
                    abortApplyCount.incrementAndGet();
                }

                @Override
                public long appendExtensionEvent(WalWriter writer) {
                    throw CairoException.nonCritical().put("apply failed");
                }

                @Override
                public void beforeApply() {
                    beforeApplyCount.incrementAndGet();
                }

                @Override
                protected void authorizeExtension(SecurityContext securityContext) {
                }
            }.of(io.questdb.tasks.TableWriterTask.CMD_ALTER_TABLE, AlterOperation.EXTENSION, tableToken, tableToken.getTableId(), 0);
            try {
                dispatcher.execute(failingApply, sqlExecutionContext, null, true);
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "apply failed");
            }
            Assert.assertEquals(1, beforeApplyCount.get());
            Assert.assertEquals(1, abortApplyCount.get());

            // 3. Un-overridden EXTENSION fails closed in authorize().
            final AlterOperation baseExtension = new AlterOperationBuilder()
                    .ofExtension(0, tableToken, tableToken.getTableId())
                    .build();
            baseExtension.withSecurityContext(AllowAllSecurityContext.INSTANCE);
            try {
                baseExtension.authorize();
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertEquals("invalid alter table command [code=31, table=x]", e.getFlyweightMessage());
            } finally {
                Misc.free(baseExtension);
            }

            // 4. Successful execution does not invoke abortApply().
            final AlterOperation succeeding = new AlterOperation(new LongList(), new ObjList<>()) {
                @Override
                public void abortApply() {
                    abortApplyCount.incrementAndGet();
                }

                @Override
                public long appendExtensionEvent(WalWriter writer) {
                    return writer.appendCustomEvent(EXTENSION_EVENT_TYPE, mem -> mem.putLong(42));
                }

                @Override
                public void beforeApply() {
                    beforeApplyCount.incrementAndGet();
                }

                @Override
                protected void authorizeExtension(SecurityContext securityContext) {
                }
            }.of(io.questdb.tasks.TableWriterTask.CMD_ALTER_TABLE, AlterOperation.EXTENSION, tableToken, tableToken.getTableId(), 0);
            try (OperationFuture future = dispatcher.execute(succeeding, sqlExecutionContext, null, true)) {
                Assert.assertEquals(1, future.getAffectedRowsCount());
            }
            Assert.assertEquals(2, beforeApplyCount.get());
            Assert.assertEquals(1, abortApplyCount.get());
        });
    }

    private static class ExtensionBuilder extends AlterOperationBuilder {
        @Override
        protected AlterOperation createAlterOperation(LongList extraInfo, ObjList<CharSequence> extraStrInfo) {
            return new AlterOperation(extraInfo, extraStrInfo) {
                @Override
                public long appendExtensionEvent(WalWriter writer) {
                    return writer.appendCustomEvent(EXTENSION_EVENT_TYPE, mem -> mem.putLong(42));
                }

                @Override
                protected void authorizeExtension(SecurityContext securityContext) {
                }
            };
        }
    }
}
