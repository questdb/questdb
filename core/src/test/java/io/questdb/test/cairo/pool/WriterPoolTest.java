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

package io.questdb.test.cairo.pool;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.DefaultLifecycleManager;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.pool.WriterPool;
import io.questdb.cairo.pool.ex.EntryLockedException;
import io.questdb.cairo.pool.ex.PoolClosedException;
import io.questdb.cairo.sql.AsyncWriterCommand;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.wal.MetadataService;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.mp.SCSequence;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.std.Chars;
import io.questdb.std.ConcurrentHashMap;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.tasks.TableWriterTask;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.cairo.TableModel;
import io.questdb.test.cairo.TestFilesFacade;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;


public class WriterPoolTest extends AbstractCairoTest {
    private TableToken zTableToken;

    @Before
    public void setUpInstance() {
        TableModel model = new TableModel(configuration, "z", PartitionBy.NONE).col("ts", ColumnType.DATE);
        AbstractCairoTest.create(model);
        zTableToken = engine.verifyTableName("z");
    }

    @Test
    public void testAllocateAndClear() throws Exception {
        assertWithPool(pool -> {
            int n = 2;
            final CyclicBarrier barrier = new CyclicBarrier(n);
            final CountDownLatch halt = new CountDownLatch(n);
            final AtomicInteger errors1 = new AtomicInteger();
            final AtomicInteger errors2 = new AtomicInteger();
            final AtomicInteger writerCount = new AtomicInteger();
            new Thread(() -> {
                try {
                    for (int i = 0; i < 1000; i++) {
                        try (TableWriter ignored = pool.get(zTableToken, "testing")) {
                            writerCount.incrementAndGet();
                        } catch (EntryUnavailableException ignored) {
                        }

                        if (i == 1) {
                            barrier.await();
                        } else {
                            Os.pause();
                        }
                    }
                } catch (Exception e) {
                    e.printStackTrace(System.out);
                    errors1.incrementAndGet();
                } finally {
                    Path.clearThreadLocals();
                    halt.countDown();
                }
            }).start();

            new Thread(() -> {
                try {
                    barrier.await();

                    for (int i = 0; i < 1000; i++) {
                        pool.releaseInactive();
                        Os.pause();
                    }

                } catch (Exception e) {
                    e.printStackTrace(System.out);
                    errors2.incrementAndGet();
                } finally {
                    Path.clearThreadLocals();
                    halt.countDown();
                }
            }).start();

            halt.await();

            Assert.assertTrue(writerCount.get() > 0);
            Assert.assertEquals(0, errors1.get());
            Assert.assertEquals(0, errors2.get());
        });
    }

    @Test
    public void testAsyncCommandDistressingWriterInPublisherTickClosesIt() throws Exception {
        // The owner returns the writer while the command is still being serialized, so the return's own tick finds
        // nothing to run, and the publisher ticks the pooled writer itself. A command that distresses the writer
        // there must not leave it in the pool for the next borrower.
        assertWithPool(pool -> {
            final SOCountDownLatch publisherInSerialize = new SOCountDownLatch(1);
            final SOCountDownLatch releaseSerialize = new SOCountDownLatch(1);
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final TableWriter ownerWriter = pool.get(zTableToken, "owner");
            final DistressingCommand command = new DistressingCommand(zTableToken, publisherInSerialize, releaseSerialize, null);
            final Thread publisher = new Thread(() -> {
                try {
                    Assert.assertNull(pool.getWriterOrPublishCommand(zTableToken, "publisher", command));
                } catch (Throwable t) {
                    error.compareAndSet(null, t);
                } finally {
                    Path.clearThreadLocals();
                }
            });
            publisher.start();
            try {
                if (!publisherInSerialize.await(TimeUnit.SECONDS.toNanos(30))) {
                    throw new AssertionError("publisher never reached serialize()", error.get());
                }
                ownerWriter.close();
            } finally {
                releaseSerialize.countDown();
                publisher.join();
            }
            if (error.get() != null) {
                throw new AssertionError("publisher failed", error.get());
            }
            Assert.assertTrue("the publisher's tick must run the command", command.isApplied);
            Assert.assertEquals("the distressed writer must leave the pool", 0, pool.size());
            try (TableWriter writer = pool.get(zTableToken, "next")) {
                Assert.assertNotSame("the pool must not hand out the distressed writer", ownerWriter, writer);
                Assert.assertFalse(writer.isDistressed());
            }
        });
    }

    @Test
    public void testAsyncCommandDistressingWriterInReturnTickClosesIt() throws Exception {
        // A command published to a busy writer runs in the tick that returns the writer to the pool. When it
        // distresses the writer there, the pool must close the writer rather than hand it to the next borrower.
        assertWithPool(pool -> {
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final TableWriter ownerWriter = pool.get(zTableToken, "owner");
            final DistressingCommand command = new DistressingCommand(zTableToken, null, null, null);
            final Thread publisher = new Thread(() -> {
                try {
                    Assert.assertNull(pool.getWriterOrPublishCommand(zTableToken, "publisher", command));
                } catch (Throwable t) {
                    error.compareAndSet(null, t);
                } finally {
                    Path.clearThreadLocals();
                }
            });
            publisher.start();
            publisher.join();
            if (error.get() != null) {
                throw new AssertionError("publisher failed", error.get());
            }
            Assert.assertFalse("the busy writer must queue the command", command.isApplied);

            ownerWriter.close();
            Assert.assertTrue("the return's tick must run the command", command.isApplied);
            Assert.assertEquals("the distressed writer must leave the pool", 0, pool.size());
            try (TableWriter writer = pool.get(zTableToken, "next")) {
                Assert.assertNotSame("the pool must not hand out the distressed writer", ownerWriter, writer);
                Assert.assertFalse(writer.isDistressed());
            }
        });
    }

    @Test
    public void testAsyncCommandDistressingWriterInReturnTickReleasesWaitingPublisher() throws Exception {
        // A publisher that queued its command while the owner held the writer waits for the entry to leave the
        // queue-processing owner that the return sets for its tick. When the tick distresses the writer, the pool
        // closes the writer and evicts the entry rather than hand it back, so the returning thread has to take the
        // entry back, or the publisher waits forever. The first command the tick runs lets the publisher finish its
        // serialize(), so the publisher always reaches that wait after the return has set the owner.
        assertWithPool(pool -> {
            final SOCountDownLatch publisherInSerialize = new SOCountDownLatch(1);
            final SOCountDownLatch releaseSerialize = new SOCountDownLatch(1);
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final TableWriter ownerWriter = pool.get(zTableToken, "owner");
            final DistressingCommand first = new DistressingCommand(zTableToken, null, null, releaseSerialize);
            Assert.assertNull("the busy writer must queue the command", pool.getWriterOrPublishCommand(zTableToken, "first", first));
            final DistressingCommand second = new DistressingCommand(zTableToken, publisherInSerialize, releaseSerialize, null);
            final Thread publisher = new Thread(() -> {
                try {
                    Assert.assertNull(pool.getWriterOrPublishCommand(zTableToken, "publisher", second));
                } catch (Throwable t) {
                    error.compareAndSet(null, t);
                } finally {
                    Path.clearThreadLocals();
                }
            });
            // A publisher left waiting must not keep the JVM alive.
            publisher.setDaemon(true);
            publisher.start();
            if (!publisherInSerialize.await(TimeUnit.SECONDS.toNanos(30))) {
                throw new AssertionError("publisher never reached serialize()", error.get());
            }

            ownerWriter.close();
            Assert.assertTrue("the return's tick must run the first command", first.isApplied);
            publisher.join(TimeUnit.SECONDS.toMillis(30));
            Assert.assertFalse("the publisher must not wait on the entry of the closed writer", publisher.isAlive());
            if (error.get() != null) {
                throw new AssertionError("publisher failed", error.get());
            }
            Assert.assertEquals("the distressed writer must leave the pool", 0, pool.size());
            try (TableWriter writer = pool.get(zTableToken, "next")) {
                Assert.assertNotSame("the pool must not hand out the distressed writer", ownerWriter, writer);
                Assert.assertFalse(writer.isDistressed());
            }
        });
    }

    @Test
    public void testAsyncCommandQueuedBehindDistressingCommandIsRefused() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_distress_q (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t_distress_q VALUES (1, '2024-01-01T00:00:00'), (2, '2024-01-02T00:00:00')");
            drainWalQueue();

            final TableToken tableToken = engine.verifyTableName("t_distress_q");
            final DistressingCommand first = new DistressingCommand(tableToken, null, null, null);
            final SCSequence eventSubSeq = new SCSequence();

            final TableWriter ownerWriter = engine.getWriter(tableToken, "owner");
            final OperationFuture forceDropFuture;
            try {
                Assert.assertNull(
                        "the busy writer must queue the distressing command",
                        engine.getWriterOrPublishCommand(tableToken, first)
                );
                // Queue a WAL-bypassing FORCE DROP PARTITION strictly behind the distressing command
                // while the writer is still held, so both commands sit in commandQueue for one tick().
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    final CompiledQuery cq = compiler.compile("ALTER TABLE t_distress_q FORCE DROP PARTITION LIST '2024-01-01'", sqlExecutionContext);
                    forceDropFuture = cq.execute(eventSubSeq);
                }
                Assert.assertEquals(OperationFuture.QUERY_NO_RESPONSE, forceDropFuture.getStatus());
            } finally {
                ownerWriter.close();
            }

            Assert.assertTrue("the return tick must run the first command", first.isApplied);
            try {
                forceDropFuture.await(TimeUnit.SECONDS.toMillis(30));
                Assert.fail("queued command behind a distressing command must be refused");
            } catch (SqlException expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "writer is distressed");
            } finally {
                forceDropFuture.close();
            }

            // Partition 2024-01-01 must remain intact because FORCE DROP PARTITION never executed.
            assertQuery("SELECT x, ts FROM t_distress_q")
                    .timestamp("ts")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tts
                            1\t2024-01-01T00:00:00.000000Z
                            2\t2024-01-02T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testAsyncCommandPublishConcurrentWithLockAndIdleClose() throws Exception {
        // Stress the publish path against the other closeWriter triggers that share the
        // drainCommandPublishers primitive: lock-close (lock()) and idle-expiry
        // (releaseInactive()) - what real DDL and pool maintenance traffic hits, as opposed to
        // the distressed close covered above. Same failure shape if the drain were missing: a
        // publisher serializing into a TableWriterTask buffer the close freed underneath it.
        final int publisherCount = 3;
        final int iterations = 2_000;
        final AtomicReference<Throwable> error = new AtomicReference<>();
        final AtomicBoolean running = new AtomicBoolean(true);

        assertWithPool(pool -> {
            final int tableId = zTableToken.getTableId();
            final CyclicBarrier barrier = new CyclicBarrier(publisherCount + 1);
            final ObjList<Thread> publishers = new ObjList<>();

            for (int p = 0; p < publisherCount; p++) {
                Thread publisher = new Thread(() -> {
                    try {
                        barrier.await();
                        while (running.get() && error.get() == null) {
                            try {
                                TableWriter w = pool.getWriterOrPublishCommand(
                                        zTableToken, "publisher", new TestPublishCommand(zTableToken, tableId));
                                if (w != null) {
                                    // Writer was free, not busy - nothing was published.
                                    w.close();
                                }
                            } catch (EntryUnavailableException | PoolClosedException ignore) {
                                // expected: writer busy / locked / pool closing
                            } catch (CairoException e) {
                                // "queue is full" is fine under stress; a buffer overflow is the bug -
                                // but that catchable overflow is the least-likely pre-fix symptom. The
                                // realistic outcome is a SIGSEGV that kills the forked JVM (no assertion
                                // runs) or silent heap corruption. The crashing fork, not this catch, is
                                // what these stress tests really guard.
                                if (!Chars.contains(e.getFlyweightMessage(), "queue is full")) {
                                    error.compareAndSet(null, e);
                                }
                            }
                        }
                    } catch (Throwable t) {
                        error.compareAndSet(null, t);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                publishers.add(publisher);
                publisher.start();
            }

            try {
                barrier.await();
                // Owner/closer: briefly hold the writer (forcing publishers onto the publish
                // path), release it, then close it through a sibling path - alternating
                // lock-close and idle-expiry - while publishers may still be mid-serialize.
                for (int i = 0; i < iterations && error.get() == null; i++) {
                    try (TableWriter w = pool.get(zTableToken, "owner")) {
                        Assert.assertNotNull(w);
                    } catch (EntryUnavailableException ignore) {
                        i--;
                        continue;
                    }
                    if ((i & 1) == 0) {
                        //noinspection StringEquality
                        if (pool.lock(zTableToken, "lock") == WriterPool.OWNERSHIP_REASON_NONE) {
                            pool.unlock(zTableToken);
                        }
                    } else {
                        pool.releaseInactive();
                    }
                }
            } finally {
                running.set(false);
                for (int i = 0, n = publishers.size(); i < n; i++) {
                    publishers.get(i).join();
                }
            }
        });

        if (error.get() != null) {
            throw new AssertionError("async publish raced a lock/idle close unsafely", error.get());
        }
    }

    @Test
    public void testAsyncCommandPublishConcurrentWithWriterClose() throws Exception {
        // Stress the publish path against writers that constantly go distressed and close.
        // Pre-fix a publisher could serialize into a TableWriterTask buffer the close freed
        // underneath it: a SIGSEGV, or a buffer-overflow CairoException on a zeroed task.
        final int publisherCount = 3;
        final int iterations = 3_000;
        final AtomicReference<Throwable> error = new AtomicReference<>();
        final AtomicBoolean running = new AtomicBoolean(true);

        assertWithPool(pool -> {
            final int tableId = zTableToken.getTableId();
            final CyclicBarrier barrier = new CyclicBarrier(publisherCount + 1);
            final ObjList<Thread> publishers = new ObjList<>();

            for (int p = 0; p < publisherCount; p++) {
                Thread publisher = new Thread(() -> {
                    try {
                        barrier.await();
                        while (running.get() && error.get() == null) {
                            try {
                                TableWriter w = pool.getWriterOrPublishCommand(
                                        zTableToken, "publisher", new TestPublishCommand(zTableToken, tableId));
                                if (w != null) {
                                    // Writer was free, not busy - nothing was published.
                                    w.close();
                                }
                            } catch (EntryUnavailableException | PoolClosedException ignore) {
                                // expected: writer busy / pool closing
                            } catch (CairoException e) {
                                // "queue is full" is fine under stress; a buffer overflow is the bug -
                                // but that catchable overflow is the least-likely pre-fix symptom. The
                                // realistic outcome is a SIGSEGV that kills the forked JVM (no assertion
                                // runs) or silent heap corruption. The crashing fork, not this catch, is
                                // what these stress tests really guard.
                                if (!Chars.contains(e.getFlyweightMessage(), "queue is full")) {
                                    error.compareAndSet(null, e);
                                }
                            }
                        }
                    } catch (Throwable t) {
                        error.compareAndSet(null, t);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                publishers.add(publisher);
                publisher.start();
            }

            try {
                barrier.await();
                // Owner/closer: grab the writer (forcing publishers onto the publish path),
                // mark it distressed, and release it through the distressed close.
                for (int i = 0; i < iterations && error.get() == null; i++) {
                    try (TableWriter w = pool.get(zTableToken, "owner")) {
                        w.markDistressed();
                    } catch (EntryUnavailableException ignore) {
                        i--;
                    }
                }
            } finally {
                running.set(false);
                for (int i = 0, n = publishers.size(); i < n; i++) {
                    publishers.get(i).join();
                }
            }
        });

        if (error.get() != null) {
            throw new AssertionError("async publish raced a writer close unsafely", error.get());
        }
    }

    @Test
    public void testAsyncCommandPublishConcurrentWithWriterDestroy() throws Exception {
        // Stress the publish path against writers destroyed out of band, the way the WAL
        // drop-table purge does (ApplyWal2TableJob -> TableWriter.destroy() -> doClose frees
        // the command queue). Pre-fix a publisher could serialize into a TableWriterTask buffer
        // that destroy() freed underneath it: a SIGSEGV, or a buffer-overflow CairoException.
        final int publisherCount = 3;
        final int iterations = 3_000;
        final AtomicReference<Throwable> error = new AtomicReference<>();
        final AtomicBoolean running = new AtomicBoolean(true);

        assertWithPool(pool -> {
            final int tableId = zTableToken.getTableId();
            final CyclicBarrier barrier = new CyclicBarrier(publisherCount + 1);
            final ObjList<Thread> publishers = new ObjList<>();

            for (int p = 0; p < publisherCount; p++) {
                Thread publisher = new Thread(() -> {
                    try {
                        barrier.await();
                        while (running.get() && error.get() == null) {
                            try {
                                TableWriter w = pool.getWriterOrPublishCommand(
                                        zTableToken, "publisher", new TestPublishCommand(zTableToken, tableId));
                                if (w != null) {
                                    // Writer was free, not busy - nothing was published.
                                    w.close();
                                }
                            } catch (EntryUnavailableException | PoolClosedException ignore) {
                                // expected: writer busy / pool closing
                            } catch (CairoException e) {
                                // "queue is full" is fine under stress; a buffer overflow is the bug -
                                // but that catchable overflow is the least-likely pre-fix symptom. The
                                // realistic outcome is a SIGSEGV that kills the forked JVM (no assertion
                                // runs) or silent heap corruption. The crashing fork, not this catch, is
                                // what these stress tests really guard.
                                if (!Chars.contains(e.getFlyweightMessage(), "queue is full")) {
                                    error.compareAndSet(null, e);
                                }
                            }
                        }
                    } catch (Throwable t) {
                        error.compareAndSet(null, t);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                publishers.add(publisher);
                publisher.start();
            }

            try {
                barrier.await();
                // Owner/destroyer: grab the writer (forcing publishers onto the publish path),
                // then destroy it out of band like the WAL drop-table purge does, and close it
                // like the trailing Misc.free(writer). The table files survive destroy(), so the
                // next get() reopens a fresh writer.
                for (int i = 0; i < iterations && error.get() == null; i++) {
                    try (TableWriter w = pool.get(zTableToken, "owner")) {
                        // try-with-resources closes the writer (the trailing Misc.free(writer))
                        // even if destroy() throws, so the writer cannot leak.
                        w.destroy();
                    } catch (EntryUnavailableException ignore) {
                        i--;
                    }
                }
            } finally {
                running.set(false);
                for (int i = 0, n = publishers.size(); i < n; i++) {
                    publishers.get(i).join();
                }
            }
        });

        if (error.get() != null) {
            throw new AssertionError("async publish raced a writer destroy unsafely", error.get());
        }
    }

    @Test
    public void testAsyncCommandPublishDrainsBeforeDestroy() throws Exception {
        // Deterministic proof for the WAL drop-table purge path: a publisher parked mid-serialize
        // holds the in-flight count, so a concurrent TableWriter.destroy() must block in
        // drainCommandPublishers() (via the doClose() pre-free hook) until it finishes instead of
        // freeing the command queue underneath it. The 250 ms negative wait below is biased-safe:
        // with the fix destroy() cannot return until the publisher releases, so it cannot
        // false-fail; on an oversubscribed box it could at worst miss a regression (false-pass),
        // which the companion stress test guards against.
        assertWithPool(pool -> {
            final SOCountDownLatch publisherInSerialize = new SOCountDownLatch(1);
            final SOCountDownLatch releaseSerialize = new SOCountDownLatch(1);
            final AtomicBoolean destroyReturned = new AtomicBoolean();
            final AtomicReference<Throwable> error = new AtomicReference<>();

            // Hold the writer busy so the publisher takes the publish/serialize path.
            final TableWriter ownerWriter = pool.get(zTableToken, "owner");
            final int tableId = zTableToken.getTableId();
            final TestPublishCommand command =
                    new TestPublishCommand(zTableToken, tableId, publisherInSerialize, releaseSerialize);

            Thread publisher = new Thread(() -> {
                try {
                    TableWriter w = pool.getWriterOrPublishCommand(zTableToken, "publisher", command);
                    Assert.assertNull(w); // command was published, no writer handed back
                } catch (Throwable t) {
                    error.compareAndSet(null, t);
                } finally {
                    Path.clearThreadLocals();
                }
            });

            Thread destroyer = new Thread(() -> {
                try {
                    ownerWriter.destroy(); // WAL drop-table purge path -> doClose frees the command queue
                } catch (Throwable t) {
                    error.compareAndSet(null, t);
                } finally {
                    destroyReturned.set(true);
                    Path.clearThreadLocals();
                }
            });

            boolean destroyerStarted = false;
            try {
                publisher.start();
                // Wait until the publisher is inside serialize, holding the in-flight count.
                // Bail out cleanly instead of hanging to the surefire timeout if it never gets
                // there (e.g. it threw on the way in).
                if (!publisherInSerialize.await(TimeUnit.SECONDS.toNanos(30))) {
                    throw new AssertionError("publisher never reached serialize()", error.get());
                }

                destroyer.start();
                destroyerStarted = true;

                // With the fix destroy() stays blocked here; without it destroyReturned flips fast.
                for (int i = 0; i < 250 && !destroyReturned.get(); i++) {
                    Os.sleep(1);
                }
                Assert.assertFalse(
                        "destroy() freed the command queue while a publisher was mid-serialize",
                        destroyReturned.get());
            } finally {
                releaseSerialize.countDown();
                publisher.join();
                if (destroyerStarted) {
                    destroyer.join();
                }
                // Mirrors Misc.free(writer) after the purge: close() reaches returnToPool, which
                // evicts the orphaned entry (or does a normal close if destroy() never ran).
                ownerWriter.close();
            }

            Assert.assertTrue("destroy did not complete after publisher finished", destroyReturned.get());
            Assert.assertTrue("publisher did not finish serializing into a live buffer", command.serializeComplete);
            if (error.get() != null) {
                throw new AssertionError("publisher or destroyer failed", error.get());
            }
        });
    }

    @Test
    public void testAsyncCommandPublishDrainsBeforeDistressedClose() throws Exception {
        // Deterministic proof: a publisher parked mid-serialize holds the in-flight count, so
        // a concurrent distressed close must block in drainCommandPublishers() until it
        // finishes instead of freeing the command queue underneath it. The 250 ms negative wait
        // below is biased-safe: with the fix the close cannot return until the publisher
        // releases, so it cannot false-fail; on an oversubscribed box it could at worst miss a
        // regression (false-pass), which the companion stress test guards against.
        assertWithPool(pool -> {
            final SOCountDownLatch publisherInSerialize = new SOCountDownLatch(1);
            final SOCountDownLatch releaseSerialize = new SOCountDownLatch(1);
            final AtomicBoolean closeReturned = new AtomicBoolean();
            final AtomicReference<Throwable> error = new AtomicReference<>();

            // Hold the writer busy so the publisher takes the publish/serialize path.
            final TableWriter ownerWriter = pool.get(zTableToken, "owner");
            final int tableId = zTableToken.getTableId();
            final TestPublishCommand command =
                    new TestPublishCommand(zTableToken, tableId, publisherInSerialize, releaseSerialize);

            Thread publisher = new Thread(() -> {
                try {
                    TableWriter w = pool.getWriterOrPublishCommand(zTableToken, "publisher", command);
                    Assert.assertNull(w); // command was published, no writer handed back
                } catch (Throwable t) {
                    error.compareAndSet(null, t);
                } finally {
                    Path.clearThreadLocals();
                }
            });

            Thread closer = new Thread(() -> {
                try {
                    ownerWriter.markDistressed();
                    ownerWriter.close(); // distressed close -> closeWriter -> drainCommandPublishers
                } catch (Throwable t) {
                    error.compareAndSet(null, t);
                } finally {
                    closeReturned.set(true);
                    Path.clearThreadLocals();
                }
            });

            boolean closerStarted = false;
            try {
                publisher.start();
                // Wait until the publisher is inside serialize, holding the in-flight count.
                // Bail out cleanly instead of hanging to the surefire timeout if it never gets
                // there (e.g. it threw on the way in).
                if (!publisherInSerialize.await(TimeUnit.SECONDS.toNanos(30))) {
                    throw new AssertionError("publisher never reached serialize()", error.get());
                }

                closer.start();
                closerStarted = true;

                // With the fix the close stays blocked here; without it closeReturned flips fast.
                for (int i = 0; i < 250 && !closeReturned.get(); i++) {
                    Os.sleep(1);
                }
                Assert.assertFalse(
                        "closeWriter() freed the command queue while a publisher was mid-serialize",
                        closeReturned.get());
            } finally {
                releaseSerialize.countDown();
                publisher.join();
                if (closerStarted) {
                    closer.join();
                }
                if (ownerWriter.isOpen()) {
                    ownerWriter.close();
                }
            }

            Assert.assertTrue("close did not complete after publisher finished", closeReturned.get());
            Assert.assertTrue("publisher did not finish serializing into a live buffer", command.serializeComplete);
            if (error.get() != null) {
                throw new AssertionError("publisher or closer failed", error.get());
            }
        });
    }

    @Test
    public void testAsyncCommandPublishDrainsBeforeGoodbye() throws Exception {
        // Deterministic proof for the born-free drain site (Entry.goodbye(), reached from
        // checkClosedAndGetWriter when a thread CAS-grabs a still-pooled writer and then finds
        // the pool closed). That grab-then-observe-closed window has no synchronization hook, so
        // reproducing it through get() would need a test seam in production; we exercise
        // goodbye() directly instead. A publisher parked mid-serialize holds the in-flight count,
        // so goodbye() must block in drainCommandPublishers() until it finishes - otherwise it
        // would hand the caller a writer whose command queue is about to be freed underneath the
        // publisher. The 250 ms negative wait is biased-safe (see the distressed-close test).
        assertWithPool(pool -> {
            final SOCountDownLatch publisherInSerialize = new SOCountDownLatch(1);
            final SOCountDownLatch releaseSerialize = new SOCountDownLatch(1);
            final AtomicBoolean goodbyeReturned = new AtomicBoolean();
            final AtomicReference<TableWriter> bornFree = new AtomicReference<>();
            final AtomicReference<Throwable> error = new AtomicReference<>();

            // Hold the writer busy so the publisher takes the publish/serialize path.
            final TableWriter ownerWriter = pool.get(zTableToken, "owner");
            final int tableId = zTableToken.getTableId();
            final TestPublishCommand command =
                    new TestPublishCommand(zTableToken, tableId, publisherInSerialize, releaseSerialize);
            final WriterPool.Entry entry = pool.entries().get(zTableToken.getDirName());

            Thread publisher = new Thread(() -> {
                try {
                    TableWriter w = pool.getWriterOrPublishCommand(zTableToken, "publisher", command);
                    Assert.assertNull(w); // command was published, no writer handed back
                } catch (Throwable t) {
                    error.compareAndSet(null, t);
                } finally {
                    Path.clearThreadLocals();
                }
            });

            Thread grabber = new Thread(() -> {
                try {
                    // checkClosedAndGetWriter hands the just-grabbed writer to goodbye() when the
                    // pool is closed; goodbye() must drain before the caller can free its queue.
                    bornFree.set(entry.goodbye());
                } catch (Throwable t) {
                    error.compareAndSet(null, t);
                } finally {
                    goodbyeReturned.set(true);
                    Path.clearThreadLocals();
                }
            });

            boolean grabberStarted = false;
            try {
                publisher.start();
                // Bail out cleanly instead of hanging to the surefire timeout if the publisher
                // never reaches serialize() (e.g. it threw on the way in).
                if (!publisherInSerialize.await(TimeUnit.SECONDS.toNanos(30))) {
                    throw new AssertionError("publisher never reached serialize()", error.get());
                }

                grabber.start();
                grabberStarted = true;

                // With the fix goodbye() stays blocked here; without it goodbyeReturned flips fast.
                for (int i = 0; i < 250 && !goodbyeReturned.get(); i++) {
                    Os.sleep(1);
                }
                Assert.assertFalse(
                        "goodbye() handed out the writer while a publisher was mid-serialize",
                        goodbyeReturned.get());
            } finally {
                releaseSerialize.countDown();
                publisher.join();
                if (grabberStarted) {
                    grabber.join();
                }
                // goodbye() detached the writer from the pool (DefaultLifecycleManager); close the
                // born-free writer once to free it. ownerWriter is the same instance.
                if (ownerWriter.isOpen()) {
                    ownerWriter.close();
                }
            }

            Assert.assertTrue("goodbye() did not return after the publisher finished", goodbyeReturned.get());
            Assert.assertSame("goodbye() did not hand back the pooled writer", ownerWriter, bornFree.get());
            Assert.assertTrue("publisher did not finish serializing into a live buffer", command.serializeComplete);
            if (error.get() != null) {
                throw new AssertionError("publisher or grabber failed", error.get());
            }
        });
    }

    @Test
    public void testAsyncCommandPublishDrainsBeforePoolClosedReturn() throws Exception {
        // Deterministic proof for the pool-closed return path (returnToPool's re-grab, the
        // EV_OUT_OF_POOL_CLOSE branch): when the pool closes while a writer is checked out,
        // returning that writer runs doClose, which frees the command queue. A publisher parked
        // mid-serialize holds the in-flight count, so the return must block in
        // drainCommandPublishers() until the publisher finishes. This is the only one of the four
        // drain sites reached by a normal close into a closed pool, and the deterministic tests
        // above never exercise it with a real in-flight publisher. The 250 ms negative wait is
        // biased-safe (see the distressed-close test).
        assertWithPool(pool -> {
            final SOCountDownLatch publisherInSerialize = new SOCountDownLatch(1);
            final SOCountDownLatch releaseSerialize = new SOCountDownLatch(1);
            final AtomicBoolean closeReturned = new AtomicBoolean();
            final AtomicBoolean sawOutOfPoolClose = new AtomicBoolean();
            final AtomicReference<Throwable> error = new AtomicReference<>();

            pool.setPoolListener((factoryType, thread, name, event, segment, position) -> {
                if (event == PoolListener.EV_OUT_OF_POOL_CLOSE) {
                    sawOutOfPoolClose.set(true);
                }
            });

            // Hold the writer busy so the publisher takes the publish/serialize path.
            final TableWriter ownerWriter = pool.get(zTableToken, "owner");
            final int tableId = zTableToken.getTableId();
            final TestPublishCommand command =
                    new TestPublishCommand(zTableToken, tableId, publisherInSerialize, releaseSerialize);

            Thread publisher = new Thread(() -> {
                try {
                    TableWriter w = pool.getWriterOrPublishCommand(zTableToken, "publisher", command);
                    Assert.assertNull(w); // command was published, no writer handed back
                } catch (Throwable t) {
                    error.compareAndSet(null, t);
                } finally {
                    Path.clearThreadLocals();
                }
            });

            Thread closer = new Thread(() -> {
                try {
                    // Pool already closed: returnToPool re-grabs the entry and runs doClose, which
                    // frees the command queue -> drainCommandPublishers must wait for the publisher.
                    ownerWriter.close();
                } catch (Throwable t) {
                    error.compareAndSet(null, t);
                } finally {
                    closeReturned.set(true);
                    Path.clearThreadLocals();
                }
            });

            boolean closerStarted = false;
            try {
                publisher.start();
                // Wait until the publisher is inside serialize, holding the in-flight count.
                if (!publisherInSerialize.await(TimeUnit.SECONDS.toNanos(30))) {
                    throw new AssertionError("publisher never reached serialize()", error.get());
                }

                // Close the pool while the owner still holds the writer. The busy writer is not
                // released here; the pool-closed return path runs when the owner closes below.
                pool.close();

                closer.start();
                closerStarted = true;

                // With the fix the return stays blocked here; without it closeReturned flips fast.
                for (int i = 0; i < 250 && !closeReturned.get(); i++) {
                    Os.sleep(1);
                }
                Assert.assertFalse(
                        "pool-closed return freed the command queue while a publisher was mid-serialize",
                        closeReturned.get());
            } finally {
                releaseSerialize.countDown();
                publisher.join();
                if (closerStarted) {
                    closer.join();
                }
                if (ownerWriter.isOpen()) {
                    ownerWriter.close();
                }
            }

            Assert.assertTrue("pool-closed return did not complete after publisher finished", closeReturned.get());
            Assert.assertTrue("publisher did not finish serializing into a live buffer", command.serializeComplete);
            Assert.assertTrue("returnToPool did not take the pool-closed re-grab path", sawOutOfPoolClose.get());
            if (error.get() != null) {
                throw new AssertionError("publisher or closer failed", error.get());
            }
        });
    }

    @Test
    public void testAsyncCommandTickClearsOwnershipReason() throws Exception {
        // When a publisher finds the writer back in the pool after serializing its command, it
        // acquires the entry under OWNERSHIP_REASON_ASYNC_COMMAND, ticks the queue, and releases
        // the entry. Releasing the entry must clear ownershipReason to OWNERSHIP_REASON_NONE.
        assertWithPool(pool -> {
            final SOCountDownLatch publisherInSerialize = new SOCountDownLatch(1);
            final SOCountDownLatch releaseSerialize = new SOCountDownLatch(1);
            final SOCountDownLatch publisherDone = new SOCountDownLatch(1);
            final AtomicReference<Throwable> error = new AtomicReference<>();

            final TableWriter ownerWriter = pool.get(zTableToken, "owner");
            final WriterPool.Entry entry = pool.entries().get(zTableToken.getDirName());
            Assert.assertNotNull(entry);
            final TestPublishCommand command =
                    new TestPublishCommand(zTableToken, zTableToken.getTableId(), publisherInSerialize, releaseSerialize);

            final Thread publisher = new Thread(() -> {
                try (TableWriter w = pool.getWriterOrPublishCommand(zTableToken, "publisher", command)) {
                    Assert.assertNull(w);
                } catch (Throwable th) {
                    error.compareAndSet(null, th);
                } finally {
                    publisherInSerialize.countDown();
                    Path.clearThreadLocals();
                    publisherDone.countDown();
                }
            });
            publisher.setDaemon(true);

            boolean isOwnerReturned = false;
            boolean isPublisherFinished = false;
            publisher.start();
            try {
                Assert.assertTrue(
                        "publisher did not reach serialize()",
                        publisherInSerialize.await(TimeUnit.SECONDS.toNanos(30))
                );
                TestUtils.rethrowFirst(error);
                // Return the writer to the pool while the publisher is parked in serialize() so
                // the publisher hits the post-publish CAS(UNALLOCATED, thread) tick path.
                isOwnerReturned = true;
                ownerWriter.close();
                Assert.assertEquals(-1, entry.getOwnerThread());
            } finally {
                releaseSerialize.countDown();
                if (!isOwnerReturned) {
                    ownerWriter.close();
                }
                isPublisherFinished = publisherDone.await(TimeUnit.SECONDS.toNanos(30));
                if (isPublisherFinished) {
                    publisher.join();
                }
            }

            Assert.assertTrue("publisher did not finish", isPublisherFinished);
            TestUtils.rethrowFirst(error);
            Assert.assertTrue("publisher did not finish serializing", command.serializeComplete);
            Assert.assertEquals(-1, entry.getOwnerThread());
            Assert.assertNull(entry.getOwnershipReason());
        });
    }

    @Test
    public void testBasicCharSequence() throws Exception {
        TableModel model = new TableModel(configuration, "x", PartitionBy.NONE).col("ts", ColumnType.DATE);
        AbstractCairoTest.create(model);

        assertWithPool(pool -> {
            sink.clear();
            sink.put("x");
            TableToken xTableToken = engine.verifyTableName(sink);

            TableWriter writer1 = pool.get(xTableToken, "testing");
            Assert.assertNotNull(writer1);
            writer1.close();

            // mutate sink
            sink.clear();
            sink.put("y");

            try (TableWriter writer2 = pool.get(xTableToken, "testing")) {
                Assert.assertSame(writer1, writer2);
            }
        });
    }

    @Test
    public void testCannotLockWriter() throws Exception {
        final TestFilesFacade ff = new TestFilesFacade() {
            int count = 1;

            @Override
            public long openRWNoCache(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, zTableToken.getDirName() + ".lock") && count-- > 0) {
                    return -1;
                }
                return super.openRWNoCache(name, opts);
            }

            @Override
            public boolean wasCalled() {
                return count <= 0;
            }
        };

        DefaultCairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }
        };

        assertWithPool(pool -> {
            // fail first time
            Assert.assertEquals(WriterPool.OWNERSHIP_REASON_MISSING, pool.lock(zTableToken, "testing"));

            Assert.assertTrue(ff.wasCalled());

            TableWriter writer = pool.get(zTableToken, "testing");
            Assert.assertNotNull(writer);
            writer.close();

            Assert.assertEquals(WriterPool.OWNERSHIP_REASON_NONE, pool.lock(zTableToken, "testing"));

            // check that we can't get writer from pool
            try {
                pool.get(zTableToken, "testing");
                Assert.fail();
            } catch (CairoException ignore) {
            }

            // check that we can't create standalone writer either
            try {
                newOffPoolWriter(configuration, "z").close();
                Assert.fail();
            } catch (CairoException ignored) {
            }

            pool.unlock(zTableToken);

            // check if we can create standalone writer after pool unlocked it
            writer = newOffPoolWriter(configuration, "z");
            Assert.assertNotNull(writer);
            writer.close();

            // check if we can create writer via pool
            writer = pool.get(zTableToken, "testing");
            Assert.assertNotNull(writer);
            writer.close();
        }, configuration);

        Assert.assertTrue(ff.wasCalled());
    }

    @Test
    public void testClosedPoolLock() throws Exception {
        assertWithPool(pool -> {
            class X implements PoolListener {
                short ev = -1;

                @Override
                public void onEvent(byte factoryType, long thread, TableToken tableToken, short event, short segment, short position) {
                    this.ev = event;
                }
            }
            X x = new X();
            pool.setPoolListener(x);
            pool.close();
            try {
                pool.lock(zTableToken, "testing");
                Assert.fail();
            } catch (PoolClosedException ignored) {
            }
            Assert.assertEquals(PoolListener.EV_POOL_CLOSED, x.ev);
        });
    }

    @Test
    public void testDistressedWriterRaceCondition() throws Exception {
        ObjList<Thread> threads = new ObjList<>();
        int iterations = 100;
        int threadCount = 5;
        AtomicReference<Throwable> error = new AtomicReference<>();

        assertWithPool(pool -> {

            // Run iterations with concurrent access to trigger failures and distressed writers
            final CyclicBarrier barrier = new CyclicBarrier(threadCount);
            final CountDownLatch latch = new CountDownLatch(threadCount);

            for (int i = 0; i < threadCount; i++) {
                // Thread 1: Perform operations that may trigger distressed writers due to simulated failures
                Thread worker1 = new Thread(() -> {
                    try {
                        barrier.await();

                        for (int j = 0; j < iterations; j++) {
                            try (TableWriter w = pool.get(zTableToken, "worker")) {
                                // Perform operations that trigger file I/O and can fail
                                w.markDistressed();
                            } catch (EntryUnavailableException e) {
                                // Expected when writer becomes distressed or I/O fails
                                LOG.debug().$("Worker1 caught exception: ").$(e.getMessage()).$();
                                j--;
                            }
                        }
                    } catch (Throwable e) {
                        // Handle exceptions
                        error.set(e);
                        LOG.error().$(e).$();
                    } finally {
                        latch.countDown();
                        Path.clearThreadLocals();
                    }
                });
                threads.add(worker1);
                worker1.start();
            }

            for (int i = 0; i < threads.size(); i++) {
                threads.get(i).join();
            }
        });

        if (error.get() != null) {
            Assert.fail("Test failed with exception: " + error.get().getMessage());
        }
    }

    @Test
    public void testFactoryCloseBeforeRelease() throws Exception {
        assertWithPool(pool -> {
            TableWriter x;

            x = pool.get(zTableToken, "testing");
            try {
                Assert.assertEquals(0, pool.countFreeWriters());
                Assert.assertNotNull(x);
                Assert.assertTrue(x.isOpen());
                pool.close();
            } finally {
                x.close();
            }

            Assert.assertFalse(x.isOpen());
            try {
                pool.get(zTableToken, "testing");
                Assert.fail();
            } catch (PoolClosedException ignored) {
            }
        });
    }

    @Test
    public void testFailedLockOfIdleWriterLeavesEntryFree() throws Exception {
        // lock() closes the idle writer of z and cannot lock the table, as when another process holds it. The entry
        // stays in the pool, free and without a writer, and the next get() opens a writer in it.
        final WriterOpenFailingFacade ff = new WriterOpenFailingFacade(zTableToken);
        final CairoConfiguration configuration = productionTtlConfiguration(ff);
        assertWithPool(pool -> {
            try (TableWriter writer = pool.get(zTableToken, "testing")) {
                appendRow(writer, 1);
            }
            final WriterPool.Entry entry = pool.entries().get(zTableToken.getDirName());
            Assert.assertNotNull(entry);
            ff.isLockOpenFailureArmed = true;
            Assert.assertEquals(WriterPool.OWNERSHIP_REASON_MISSING, pool.lock(zTableToken, "locking"));
            Assert.assertEquals(1, ff.getFailedOpenCount());
            Assert.assertSame(entry, pool.entries().get(zTableToken.getDirName()));
            Assert.assertEquals(-1, entry.getOwnerThread());
            Assert.assertNull(entry.getOwnershipReason());
            Assert.assertEquals(-1, pool.getWriterId(zTableToken));
            try (TableWriter writer = pool.get(zTableToken, "testing")) {
                Assert.assertSame(entry, pool.entries().get(zTableToken.getDirName()));
                Assert.assertEquals(writer.getWriterId(), pool.getWriterId(zTableToken));
                appendRow(writer, 2);
            }
            Assert.assertEquals(0, pool.getBusyCount());
            pool.releaseAll();
            Assert.assertEquals(0, pool.size());
            // no writer left outside the pool holds the table lock
            newOffPoolWriter(configuration, "z").close();
            try (TableReader reader = newOffPoolReader(configuration, "z")) {
                Assert.assertEquals(2, reader.size());
            }
        }, configuration);
    }

    @Test
    public void testFailedLocksUnderConcurrentGetsAndCommands() throws Exception {
        // One thread locks and unlocks z, and its table lock fails at random, as when another process or a REINDEX holds
        // it. Two threads take the writer and now and then append a row, one publishes async commands, as ALTER and
        // UPDATE do, and one runs the reaper. Their writer opens never fail on their own, so one that fails proves that a
        // failed lock() left a writer or a table lock outside the pool.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final WriterOpenFailingFacade ff = new WriterOpenFailingFacade(zTableToken);
        final CairoConfiguration configuration = productionTtlConfiguration(ff);
        assertWithPool(pool -> {
            final int lockAttempts = 500;
            final AtomicInteger heldLocks = new AtomicInteger();
            final int tableId = zTableToken.getTableId();
            final AtomicInteger appends = new AtomicInteger();
            final AtomicBoolean isLocking = new AtomicBoolean(true);
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final CyclicBarrier start = new CyclicBarrier(5);
            final ObjList<Thread> threads = new ObjList<>();
            final Thread locker = new Thread(() -> {
                try {
                    start.await();
                    for (int i = 0; i < lockAttempts; ) {
                        // call lock() when no thread holds the writer, so that it takes or fails the table lock
                        final WriterPool.Entry entry = pool.entries().get(zTableToken.getDirName());
                        if (entry != null && entry.getOwnerThread() != -1) {
                            Os.pause();
                            continue;
                        }
                        final String reason = pool.lock(zTableToken, "locking");
                        //noinspection StringEquality
                        if (reason == WriterPool.OWNERSHIP_REASON_NONE) {
                            heldLocks.incrementAndGet();
                            pool.unlock(zTableToken);
                            i++;
                        } else if (WriterPool.OWNERSHIP_REASON_MISSING.equals(reason)) {
                            i++;
                        }
                    }
                } catch (Throwable th) {
                    error.compareAndSet(null, th);
                } finally {
                    isLocking.set(false);
                    Path.clearThreadLocals();
                }
            });
            threads.add(locker);
            for (int t = 0; t < 2; t++) {
                threads.add(new Thread(() -> {
                    try {
                        start.await();
                        for (int i = 0; isLocking.get(); i++) {
                            try (TableWriter writer = pool.get(zTableToken, "inserting")) {
                                if ((i & 15) == 0) {
                                    appendRow(writer, i);
                                    appends.incrementAndGet();
                                }
                            } catch (EntryUnavailableException ignore) {
                                // the locker or a sibling holds the table
                            }
                        }
                    } catch (Throwable th) {
                        error.compareAndSet(null, th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }));
            }
            threads.add(new Thread(() -> {
                try {
                    start.await();
                    while (isLocking.get()) {
                        try {
                            final TableWriter writer = pool.getWriterOrPublishCommand(
                                    zTableToken, "altering", new TestPublishCommand(zTableToken, tableId));
                            if (writer != null) {
                                writer.close();
                            }
                        } catch (CairoException e) {
                            if (!Chars.contains(e.getFlyweightMessage(), "queue is full")) {
                                throw e;
                            }
                        }
                    }
                } catch (Throwable th) {
                    error.compareAndSet(null, th);
                } finally {
                    Path.clearThreadLocals();
                }
            }));
            threads.add(new Thread(() -> {
                try {
                    start.await();
                    while (isLocking.get()) {
                        pool.releaseInactive();
                    }
                } catch (Throwable th) {
                    error.compareAndSet(null, th);
                } finally {
                    Path.clearThreadLocals();
                }
            }));
            // only the locker's table lock fails: its first attempt, and a quarter of the others
            ff.failingThread = locker;
            ff.isLockOpenFailureArmed = true;
            ff.rnd = rnd;
            for (int i = 0, n = threads.size(); i < n; i++) {
                threads.getQuick(i).start();
            }
            for (int i = 0, n = threads.size(); i < n; i++) {
                threads.getQuick(i).join();
            }
            ff.rnd = null;
            if (error.get() != null) {
                throw new AssertionError("a pool thread failed", error.get());
            }
            Assert.assertEquals(0, pool.getBusyCount());
            Assert.assertTrue("no lock failed", ff.getFailedOpenCount() > 0);
            Assert.assertTrue("no lock succeeded", heldLocks.get() > 0);
            pool.releaseAll();
            Assert.assertEquals(0, pool.size());
            // no writer left outside the pool holds the table lock
            newOffPoolWriter(configuration, "z").close();
            try (TableReader reader = newOffPoolReader(configuration, "z")) {
                Assert.assertEquals(appends.get(), reader.size());
            }
        }, configuration);
    }

    @Test
    public void testFailedOpenThenHeldWriterSurvivesReleaseAll() throws Exception {
        // A writer open fails, and the next open in the same pool entry succeeds. Releasing every writer while that one
        // is held, as a role switch drain does, keeps its entry: the writer goes back to the pool when it closes.
        final WriterOpenFailingFacade ff = new WriterOpenFailingFacade(zTableToken);
        final CairoConfiguration configuration = productionTtlConfiguration(ff);
        assertWithPool(pool -> {
            failWriterOpen(pool, ff);
            final TableWriter writer = pool.get(zTableToken, "testing");
            pool.releaseAll();
            Assert.assertEquals(1, pool.size());
            appendRow(writer, 1);
            writer.close();
            Assert.assertEquals(0, pool.getBusyCount());
            pool.releaseAll();
            Assert.assertEquals(0, pool.size());
            // no writer left outside the pool holds the table lock
            newOffPoolWriter(configuration, "z").close();
        }, configuration);
    }

    @Test
    public void testFailedOpenThenIdleWriterSurvivesReaper() throws Exception {
        // A writer open fails, and the next open in the same pool entry succeeds. That writer goes back to the pool
        // idle, and the reaper keeps it until it expires, as any other idle writer: with the production TTL, past this
        // pass.
        final WriterOpenFailingFacade ff = new WriterOpenFailingFacade(zTableToken);
        final CairoConfiguration configuration = productionTtlConfiguration(ff);
        assertWithPool(pool -> {
            failWriterOpen(pool, ff);
            final TableWriter writer = pool.get(zTableToken, "testing");
            appendRow(writer, 1);
            writer.close();
            pool.releaseInactive();
            Assert.assertEquals(1, pool.size());
            try (TableWriter pooled = pool.get(zTableToken, "testing")) {
                Assert.assertSame(writer, pooled);
            }
            pool.releaseAll();
            Assert.assertEquals(0, pool.size());
            // no writer left outside the pool holds the table lock
            newOffPoolWriter(configuration, "z").close();
        }, configuration);
    }

    @Test
    public void testFailedOpensUnderConcurrentReaper() throws Exception {
        // The first writer open fails, and later ones fail at random, while three threads take the writer, append a row
        // and return it, and a fourth thread runs the reaper. The writer threads and every 16th reaper pass release all
        // idle writers, so that writers keep opening. Every open that fails must be one the facade failed, and no writer
        // may be left outside the pool.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final WriterOpenFailingFacade ff = new WriterOpenFailingFacade(zTableToken);
        ff.rnd = rnd;
        final CairoConfiguration configuration = productionTtlConfiguration(ff);
        assertWithPool(pool -> {
            final int writerThreadCount = 3;
            final int iterations = 500;
            final AtomicInteger appends = new AtomicInteger();
            final AtomicInteger failedOpens = new AtomicInteger();
            final AtomicInteger runningWriterThreads = new AtomicInteger(writerThreadCount);
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final CyclicBarrier start = new CyclicBarrier(writerThreadCount + 1);
            final ObjList<Thread> threads = new ObjList<>();
            for (int t = 0; t < writerThreadCount; t++) {
                threads.add(new Thread(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < iterations; i++) {
                            try (TableWriter writer = pool.get(zTableToken, "testing")) {
                                appendRow(writer, i);
                                appends.incrementAndGet();
                            } catch (EntryUnavailableException ignore) {
                                // a sibling holds the writer
                            } catch (CairoException e) {
                                if (!Chars.contains(e.getFlyweightMessage(), "cannot lock table: ")) {
                                    throw e;
                                }
                                failedOpens.incrementAndGet();
                            }
                            if (i % 16 == 15) {
                                // releaseAll() closes the writer unless a sibling holds it, so the next get() opens
                                // one: opens, and the random failures among them, happen however rarely the reaper
                                // finds the writer idle
                                pool.releaseAll();
                            }
                        }
                    } catch (Throwable th) {
                        error.compareAndSet(null, th);
                    } finally {
                        runningWriterThreads.decrementAndGet();
                        Path.clearThreadLocals();
                    }
                }));
            }
            threads.add(new Thread(() -> {
                try {
                    start.await();
                    for (int pass = 1; runningWriterThreads.get() > 0; pass++) {
                        if (pass % 16 == 0) {
                            pool.releaseAll();
                        } else {
                            pool.releaseInactive();
                        }
                    }
                } catch (Throwable th) {
                    error.compareAndSet(null, th);
                } finally {
                    Path.clearThreadLocals();
                }
            }));
            // the pool starts empty, so the first get() opens a writer: that open fails in every run, however few
            // opens the timing allows
            ff.isLockOpenFailureArmed = true;
            for (int i = 0, n = threads.size(); i < n; i++) {
                threads.getQuick(i).start();
            }
            for (int i = 0, n = threads.size(); i < n; i++) {
                threads.getQuick(i).join();
            }
            // the opens below must not fail
            ff.rnd = null;
            if (error.get() != null) {
                throw new AssertionError("a pool thread failed", error.get());
            }
            Assert.assertEquals(0, pool.getBusyCount());
            Assert.assertTrue("no writer open failed", ff.getFailedOpenCount() > 0);
            Assert.assertEquals("failed writer opens", ff.getFailedOpenCount(), failedOpens.get());
            pool.releaseAll();
            Assert.assertEquals(0, pool.size());
            // no writer left outside the pool holds the table lock
            newOffPoolWriter(configuration, "z").close();
            try (TableReader reader = newOffPoolReader(configuration, "z")) {
                Assert.assertEquals(appends.get(), reader.size());
            }
        }, configuration);
    }

    @Test
    public void testFailedWriterOpenReportsOpeningThread() throws Exception {
        // A failed open of the writer reaches the pool listener as EV_CREATE_EX with the thread that
        // opened it, as a successful open reaches it as EV_CREATE. Each failure takes a different
        // catch in WriterPool.createWriter().
        final WriterOpenFailingFacade ff = new WriterOpenFailingFacade(zTableToken);
        assertWithPool(pool -> {
            final long testThread = Thread.currentThread().threadId();
            final LongList createExThreads = new LongList();
            pool.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                if (event == PoolListener.EV_CREATE_EX) {
                    createExThreads.add(thread);
                }
            });
            // the lock file does not open, and the writer throws a CairoException
            failWriterOpen(pool, ff);
            Assert.assertEquals(1, createExThreads.size());
            Assert.assertEquals("thread of EV_CREATE_EX after a CairoException", testThread, createExThreads.getQuick(0));
            final WriterPool.Entry entry = pool.entries().get(zTableToken.getDirName());
            Assert.assertNotNull(entry);
            Assert.assertEquals(-1, entry.getOwnerThread());
            Assert.assertNull(entry.getOwnershipReason());

            final ObjList<Error> errors = new ObjList<>();
            errors.add(new CairoError("injected CairoError"));
            errors.add(new Error("injected Error"));
            for (int i = 0, n = errors.size(); i < n; i++) {
                final Error error = errors.getQuick(i);
                ff.lockOpenFailureListener = () -> {
                    throw error;
                };
                ff.isLockOpenFailureArmed = true;
                Throwable thrown = null;
                try {
                    pool.get(zTableToken, "testing").close();
                } catch (Throwable th) {
                    thrown = th;
                }
                Assert.assertSame(error, thrown);
                Assert.assertEquals(i + 2, createExThreads.size());
                Assert.assertEquals("thread of EV_CREATE_EX after " + error, testThread, createExThreads.getQuick(i + 1));
                Assert.assertEquals(-1, entry.getOwnerThread());
                Assert.assertNull(entry.getOwnershipReason());
            }
        }, productionTtlConfiguration(ff));
    }

    @Test
    public void testGetAfterPoolClosedReturnDoesNotSpin() throws Exception {
        // returnToPool's pool-closed re-grab (the EV_OUT_OF_POOL_CLOSE branch) CASes the entry back to a
        // positive owner id and returns false. Nothing releases or re-stamps that entry afterwards:
        // releaseAll() skips it because its owner is not UNALLOCATED, and TableWriter.doClose() only nulls
        // the writer. A get() that passed checkClosed() before the pool closed therefore reaches a busy
        // entry whose ownership reason never arrives. awaitOwnershipReason() must report the entry as busy
        // instead of spinning on it.
        assertWithPool(pool -> {
            final AtomicBoolean sawOutOfPoolClose = new AtomicBoolean();
            pool.setPoolListener((factoryType, thread, name, event, segment, position) -> {
                if (event == PoolListener.EV_OUT_OF_POOL_CLOSE) {
                    sawOutOfPoolClose.set(true);
                }
            });

            final TableWriter owner = pool.get(zTableToken, "owner");
            // Close the pool while the writer is checked out, then return it: that return takes the
            // re-grab branch and abandons the entry.
            pool.close();
            owner.close();
            Assert.assertTrue("returnToPool did not take the pool-closed re-grab path", sawOutOfPoolClose.get());

            // getWriterEntry() runs checkClosed() once on entry and none of its loop's continue paths
            // re-run it, so a get() that started before the close never observes the closed flag - it just
            // keeps retrying the acquire. reopen() puts the getter thread in exactly that position
            // deterministically; everything from the owner CAS onwards is the production path.
            Assert.assertTrue(pool.reopen());

            final AtomicReference<Throwable> error = new AtomicReference<>();
            final SOCountDownLatch done = new SOCountDownLatch(1);
            final Thread getter = new Thread(() -> {
                try {
                    pool.get(zTableToken, "racer").close();
                } catch (Throwable t) {
                    error.set(t);
                } finally {
                    Path.clearThreadLocals();
                    done.countDown();
                }
            });
            // Daemon: when the spin is present nothing can stop this thread, so let the JVM outlive it
            // rather than hanging the suite on a join.
            getter.setDaemon(true);
            getter.start();

            // Bounded wait, so the defect surfaces as a failed assertion instead of a hung suite.
            Assert.assertTrue(
                    "get() spun forever on the entry abandoned by the pool-closed return",
                    done.await(TimeUnit.SECONDS.toNanos(30))
            );
            getter.join();

            Assert.assertTrue(
                    "expected the abandoned entry to be reported busy, got: " + error.get(),
                    error.get() instanceof EntryUnavailableException
            );
        });
    }

    @Test
    public void testGetAndCloseRace() throws Exception {
        TableModel model = new TableModel(configuration, "xyz", PartitionBy.NONE).col("ts", ColumnType.DATE);
        AbstractCairoTest.create(model);

        TableToken xyzTableToken = engine.verifyTableName("xyz");
        for (int i = 0; i < 100; i++) {
            assertWithPool(pool -> {
                AtomicInteger exceptionCount = new AtomicInteger();
                CyclicBarrier barrier = new CyclicBarrier(2);
                CountDownLatch stopLatch = new CountDownLatch(2);

                // make sure writer exists in pool
                try (TableWriter writer = pool.get(xyzTableToken, "testing")) {
                    Assert.assertNotNull(writer);
                }

                new Thread(() -> {
                    try {
                        barrier.await();
                        pool.close();
                    } catch (Exception e) {
                        exceptionCount.incrementAndGet();
                        e.printStackTrace(System.out);
                    } finally {
                        stopLatch.countDown();
                    }
                }).start();

                new Thread(() -> {
                    try {
                        barrier.await();
                        try (TableWriter writer = pool.get(xyzTableToken, "testing")) {
                            Assert.assertNotNull(writer);
                        } catch (PoolClosedException | EntryUnavailableException ignore) {
                            // this can also happen when this thread is delayed enough for pool close to complete
                        }
                    } catch (Exception e) {
                        exceptionCount.incrementAndGet();
                        e.printStackTrace(System.out);
                    } finally {
                        stopLatch.countDown();
                    }
                }).start();

                Assert.assertTrue(stopLatch.await(2, TimeUnit.SECONDS));
                Assert.assertEquals(0, exceptionCount.get());
            });
        }
    }

    @Test
    public void testGetAndLockRetryWhenReleaseAllEvictsInAwaitOwnershipReason() throws Exception {
        // Deterministic proof of the #8913 interleaving: park a get() or lock() waiter inside
        // awaitOwnershipReason() after it saw a positive owner, return the writer, and let
        // releaseAll() claim the entry with a negative owner (-thread - 3) and evict it. The
        // waiter must observe e.owner < 0, retry, and acquire the table rather than spinning
        // forever or reporting OWNERSHIP_REASON_RELEASED.
        assertMemoryLeak(() -> {
            final AtomicBoolean isHookArmed = new AtomicBoolean();
            final AtomicReference<SOCountDownLatch> inAwaitRef = new AtomicReference<>();
            final AtomicReference<SOCountDownLatch> releaseAwaitRef = new AtomicReference<>();
            try (WriterPool pool = new WriterPool(configuration, engine, engine.getRecentWriteTracker()) {
                @Override
                protected void onAwaitOwnershipReason() {
                    if (isHookArmed.compareAndSet(true, false)) {
                        inAwaitRef.get().countDown();
                        releaseAwaitRef.get().await();
                    }
                }
            }) {
                // Case 1: get() parked in awaitOwnershipReason() while releaseAll() evicts the entry.
                {
                    final SOCountDownLatch inAwait = new SOCountDownLatch(1);
                    final SOCountDownLatch releaseAwait = new SOCountDownLatch(1);
                    final SOCountDownLatch getterDone = new SOCountDownLatch(1);
                    final AtomicBoolean isGetterAcquired = new AtomicBoolean();
                    final AtomicReference<Throwable> error = new AtomicReference<>();
                    inAwaitRef.set(inAwait);
                    releaseAwaitRef.set(releaseAwait);

                    final TableWriter ownerWriter = pool.get(zTableToken, "owner");
                    isHookArmed.set(true);

                    final Thread getter = new Thread(() -> {
                        try (TableWriter writer = pool.get(zTableToken, "getter")) {
                            Assert.assertNotNull(writer);
                            isGetterAcquired.set(true);
                        } catch (Throwable th) {
                            error.compareAndSet(null, th);
                        } finally {
                            inAwait.countDown();
                            Path.clearThreadLocals();
                            getterDone.countDown();
                        }
                    });
                    getter.setDaemon(true);
                    getter.start();

                    boolean isOwnerReturned = false;
                    boolean isGetterFinished = false;
                    try {
                        Assert.assertTrue(
                                "getter did not reach awaitOwnershipReason()",
                                inAwait.await(TimeUnit.SECONDS.toNanos(30))
                        );
                        if (error.get() != null) {
                            throw new AssertionError("getter failed before reaching awaitOwnershipReason()", error.get());
                        }
                        Assert.assertFalse("getter returned without entering awaitOwnershipReason()", isHookArmed.get());
                        isOwnerReturned = true;
                        ownerWriter.close();
                        pool.releaseAll();
                        Assert.assertEquals(0, pool.size());
                    } finally {
                        releaseAwait.countDown();
                        if (!isOwnerReturned) {
                            ownerWriter.close();
                        }
                        isGetterFinished = getterDone.await(TimeUnit.SECONDS.toNanos(10));
                        if (isGetterFinished) {
                            getter.join();
                        }
                    }

                    Assert.assertTrue(
                            "get() spun forever in awaitOwnershipReason() after releaseAll() evicted the entry",
                            isGetterFinished
                    );
                    if (error.get() != null) {
                        throw new AssertionError("get() failed after releaseAll() eviction", error.get());
                    }
                    Assert.assertTrue("getter did not acquire a fresh writer", isGetterAcquired.get());
                    pool.releaseAll();
                    Assert.assertEquals(0, pool.size());
                }

                // Case 2: lock() parked in awaitOwnershipReason() while releaseAll() evicts the entry.
                {
                    final SOCountDownLatch inAwait = new SOCountDownLatch(1);
                    final SOCountDownLatch releaseAwait = new SOCountDownLatch(1);
                    final SOCountDownLatch lockerDone = new SOCountDownLatch(1);
                    final AtomicReference<String> lockResult = new AtomicReference<>("not-called");
                    final AtomicReference<Throwable> error = new AtomicReference<>();
                    inAwaitRef.set(inAwait);
                    releaseAwaitRef.set(releaseAwait);

                    final TableWriter ownerWriter = pool.get(zTableToken, "owner");
                    isHookArmed.set(true);

                    final Thread locker = new Thread(() -> {
                        try {
                            final String reason = pool.lock(zTableToken, "locker");
                            lockResult.set(reason);
                            //noinspection StringEquality
                            if (reason == WriterPool.OWNERSHIP_REASON_NONE) {
                                final long lockerThreadId = Thread.currentThread().threadId();
                                final WriterPool.Entry lockedEntry = pool.entries().get(zTableToken.getDirName());
                                try {
                                    Assert.assertNotNull("expected locker to own a pool entry after retry", lockedEntry);
                                    Assert.assertEquals(lockerThreadId, lockedEntry.getOwnerThread());
                                    Assert.assertEquals("locker", lockedEntry.getOwnershipReason());
                                } finally {
                                    if (lockedEntry != null && lockedEntry.getOwnerThread() == lockerThreadId) {
                                        pool.unlock(zTableToken);
                                    }
                                }
                            }
                        } catch (Throwable th) {
                            error.compareAndSet(null, th);
                        } finally {
                            inAwait.countDown();
                            Path.clearThreadLocals();
                            lockerDone.countDown();
                        }
                    });
                    locker.setDaemon(true);
                    locker.start();

                    boolean isOwnerReturned = false;
                    boolean isLockerFinished = false;
                    try {
                        Assert.assertTrue(
                                "locker did not reach awaitOwnershipReason()",
                                inAwait.await(TimeUnit.SECONDS.toNanos(30))
                        );
                        if (error.get() != null) {
                            throw new AssertionError("locker failed before reaching awaitOwnershipReason()", error.get());
                        }
                        Assert.assertFalse("locker returned without entering awaitOwnershipReason()", isHookArmed.get());
                        isOwnerReturned = true;
                        ownerWriter.close();
                        pool.releaseAll();
                        Assert.assertEquals(0, pool.size());
                    } finally {
                        releaseAwait.countDown();
                        if (!isOwnerReturned) {
                            ownerWriter.close();
                        }
                        isLockerFinished = lockerDone.await(TimeUnit.SECONDS.toNanos(10));
                        if (isLockerFinished) {
                            locker.join();
                        }
                    }

                    Assert.assertTrue(
                            "lock() spun forever in awaitOwnershipReason() after releaseAll() evicted the entry",
                            isLockerFinished
                    );
                    if (error.get() != null) {
                        throw new AssertionError("lock() failed after releaseAll() eviction", error.get());
                    }
                    Assert.assertNull("expected lock() to retry and succeed", lockResult.get());
                    Assert.assertEquals(0, pool.size());
                }
            }
        });
    }

    @Test
    public void testGetAndReleaseAllRaceNeverReportsReleased() throws Exception {
        // Exercises concurrent get(), lock(), returnToPool(), and releaseAll() on the same table.
        // Neither get() nor lock() may report OWNERSHIP_REASON_RELEASED or OWNERSHIP_REASON_UNKNOWN
        // when releaseAll() claims and evicts an idle entry while another caller inspects it.
        final int getterCount = 2;
        final int iterations = 2_000;
        assertWithPool(pool -> {
            final AtomicBoolean isRunning = new AtomicBoolean(true);
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final CyclicBarrier start = new CyclicBarrier(getterCount + 3);
            final Thread[] threads = new Thread[getterCount + 3];
            int threadIdx = 0;

            threads[threadIdx++] = new Thread(() -> {
                try {
                    start.await();
                    for (int i = 0; i < iterations && error.get() == null && !Thread.currentThread().isInterrupted(); i++) {
                        try (TableWriter writer = pool.get(zTableToken, "owner")) {
                            Assert.assertNotNull(writer);
                        } catch (EntryUnavailableException e) {
                            assertNotSpuriousReleasedReason(e);
                        }
                    }
                } catch (Throwable th) {
                    error.compareAndSet(null, th);
                } finally {
                    isRunning.set(false);
                    Path.clearThreadLocals();
                }
            });

            threads[threadIdx++] = new Thread(() -> {
                try {
                    start.await();
                    while (isRunning.get() && error.get() == null && !Thread.currentThread().isInterrupted()) {
                        pool.releaseAll();
                    }
                } catch (Throwable th) {
                    error.compareAndSet(null, th);
                } finally {
                    Path.clearThreadLocals();
                }
            });

            threads[threadIdx++] = new Thread(() -> {
                try {
                    start.await();
                    while (isRunning.get() && error.get() == null && !Thread.currentThread().isInterrupted()) {
                        final String reason = pool.lock(zTableToken, "locker");
                        //noinspection StringEquality
                        if (reason == WriterPool.OWNERSHIP_REASON_NONE) {
                            pool.unlock(zTableToken);
                        } else if (WriterPool.OWNERSHIP_REASON_RELEASED.equals(reason)
                                || WriterPool.OWNERSHIP_REASON_UNKNOWN.equals(reason)) {
                            Assert.fail("lock() reported spurious reason: " + reason);
                        }
                    }
                } catch (Throwable th) {
                    error.compareAndSet(null, th);
                } finally {
                    Path.clearThreadLocals();
                }
            });

            for (int t = 0; t < getterCount; t++) {
                threads[threadIdx++] = new Thread(() -> {
                    try {
                        start.await();
                        while (isRunning.get() && error.get() == null && !Thread.currentThread().isInterrupted()) {
                            try (TableWriter writer = pool.get(zTableToken, "getter")) {
                                Assert.assertNotNull(writer);
                            } catch (EntryUnavailableException e) {
                                assertNotSpuriousReleasedReason(e);
                            }
                        }
                    } catch (Throwable th) {
                        error.compareAndSet(null, th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
            }

            for (Thread thread : threads) {
                thread.setDaemon(true);
                thread.start();
            }
            try {
                TestUtils.joinThreads(threads);
            } finally {
                isRunning.set(false);
            }
            TestUtils.rethrowFirst(error);
            pool.releaseAll();
            Assert.assertEquals(0, pool.size());
        });
    }

    @Test
    public void testGetAndReleaseRace() throws Exception {
        TableModel model = new TableModel(configuration, "xyz", PartitionBy.NONE).col("ts", ColumnType.DATE);
        AbstractCairoTest.create(model);

        TableToken xyzTableName = engine.verifyTableName("xyz");
        for (int i = 0; i < 100; i++) {
            assertWithPool(pool -> {
                AtomicInteger exceptionCount = new AtomicInteger();
                CyclicBarrier barrier = new CyclicBarrier(2);
                CountDownLatch stopLatch = new CountDownLatch(2);

                // make sure writer exists in pool
                try (TableWriter writer = pool.get(xyzTableName, "testing")) {
                    Assert.assertNotNull(writer);
                }

                new Thread(() -> {
                    try {
                        barrier.await();
                        pool.releaseInactive();
                    } catch (Exception e) {
                        exceptionCount.incrementAndGet();
                        e.printStackTrace(System.out);
                    } finally {
                        Path.clearThreadLocals();
                        stopLatch.countDown();
                    }
                }).start();

                new Thread(() -> {
                    try {
                        barrier.await();
                        try (TableWriter writer = pool.get(xyzTableName, "testing")) {
                            Assert.assertNotNull(writer);
                        } catch (PoolClosedException ex) {
                            // this can also happen when this thread is delayed enough for pool close to complete
                        }
                    } catch (Exception e) {
                        exceptionCount.incrementAndGet();
                        e.printStackTrace(System.out);
                    } finally {
                        Path.clearThreadLocals();
                        stopLatch.countDown();
                    }
                }).start();

                Assert.assertTrue(stopLatch.await(2, TimeUnit.SECONDS));
                Assert.assertEquals(0, exceptionCount.get());
            });
        }
    }

    @Test
    public void testGetDuringDistressedCloseRetriesInsteadOfReturningReleased() throws Exception {
        // When a distressed writer closes, returnToPool() marks the entry with a negative owner
        // and evicts it. A concurrent get() parked in awaitOwnershipReason() on that entry must
        // observe the negative owner, retry until eviction finishes, and open a fresh writer
        // rather than throwing EntryUnavailableException("released") or spinning forever.
        assertMemoryLeak(() -> {
            final SOCountDownLatch inAwait = new SOCountDownLatch(1);
            final SOCountDownLatch releaseAwait = new SOCountDownLatch(1);
            final SOCountDownLatch inDistressedClose = new SOCountDownLatch(1);
            final SOCountDownLatch releaseDistressedClose = new SOCountDownLatch(1);
            final SOCountDownLatch closerDone = new SOCountDownLatch(1);
            final SOCountDownLatch getterDone = new SOCountDownLatch(1);
            final AtomicBoolean isAwaitGateArmed = new AtomicBoolean();
            final AtomicBoolean isCloseGateArmed = new AtomicBoolean();
            final AtomicBoolean isGetterAcquired = new AtomicBoolean();
            final AtomicReference<Throwable> error = new AtomicReference<>();

            try (WriterPool pool = new WriterPool(configuration, engine, engine.getRecentWriteTracker()) {
                @Override
                protected void onAwaitOwnershipReason() {
                    if (isAwaitGateArmed.compareAndSet(true, false)) {
                        inAwait.countDown();
                        releaseAwait.await();
                    }
                }
            }) {
                pool.setPoolListener((factoryType, thread, name, event, segment, position) -> {
                    if (event == PoolListener.EV_LOCK_CLOSE && isCloseGateArmed.compareAndSet(true, false)) {
                        inDistressedClose.countDown();
                        releaseDistressedClose.await();
                    }
                });

                final TableWriter ownerWriter = pool.get(zTableToken, "owner");
                final WriterPool.Entry entry = pool.entries().get(zTableToken.getDirName());
                Assert.assertNotNull(entry);
                isAwaitGateArmed.set(true);

                final Thread getter = new Thread(() -> {
                    try (TableWriter writer = pool.get(zTableToken, "getter")) {
                        Assert.assertNotNull(writer);
                        isGetterAcquired.set(true);
                    } catch (Throwable th) {
                        error.compareAndSet(null, th);
                    } finally {
                        inAwait.countDown();
                        Path.clearThreadLocals();
                        getterDone.countDown();
                    }
                });
                getter.setDaemon(true);

                final Thread closer = new Thread(() -> {
                    try {
                        ownerWriter.markDistressed();
                        ownerWriter.close();
                    } catch (Throwable th) {
                        error.compareAndSet(null, th);
                    } finally {
                        inDistressedClose.countDown();
                        Path.clearThreadLocals();
                        closerDone.countDown();
                    }
                });
                closer.setDaemon(true);

                boolean isCloserStarted = false;
                boolean isCloserFinished = true;
                boolean isGetterFinished = false;
                getter.start();
                try {
                    Assert.assertTrue(
                            "getter did not reach awaitOwnershipReason()",
                            inAwait.await(TimeUnit.SECONDS.toNanos(30))
                    );
                    if (error.get() != null) {
                        throw new AssertionError("getter failed before reaching awaitOwnershipReason()", error.get());
                    }
                    Assert.assertFalse("getter returned without entering awaitOwnershipReason()", isAwaitGateArmed.get());
                    isCloseGateArmed.set(true);
                    closer.start();
                    isCloserStarted = true;
                    isCloserFinished = false;
                    Assert.assertTrue(
                            "closer did not reach EV_LOCK_CLOSE",
                            inDistressedClose.await(TimeUnit.SECONDS.toNanos(30))
                    );
                    if (error.get() != null) {
                        throw new AssertionError("closer failed before reaching EV_LOCK_CLOSE", error.get());
                    }
                    Assert.assertFalse("closer returned without taking the distressed EV_LOCK_CLOSE path", isCloseGateArmed.get());
                    // Distressed eviction must claim the entry with a non-UNALLOCATED negative owner
                    // so concurrent get() callers cannot open a writer in the entry before eviction.
                    final long closingOwner = entry.getOwnerThread();
                    Assert.assertTrue("expected non-UNALLOCATED negative owner during distressed close, got: " + closingOwner, closingOwner < -1);
                } finally {
                    releaseAwait.countDown();
                    releaseDistressedClose.countDown();
                    if (isCloserStarted) {
                        isCloserFinished = closerDone.await(TimeUnit.SECONDS.toNanos(30));
                        if (isCloserFinished) {
                            closer.join();
                        }
                    } else {
                        ownerWriter.close();
                    }
                    isGetterFinished = getterDone.await(TimeUnit.SECONDS.toNanos(10));
                    if (isGetterFinished) {
                        getter.join();
                    }
                }

                Assert.assertTrue("closer did not finish distressed eviction", isCloserFinished);
                Assert.assertTrue("getter did not finish after distressed eviction", isGetterFinished);
                if (error.get() != null) {
                    throw new AssertionError("get() racing distressed close failed", error.get());
                }
                Assert.assertTrue("getter did not acquire a fresh writer after distressed eviction", isGetterAcquired.get());
                pool.releaseAll();
                Assert.assertEquals(0, pool.size());
            }
        });
    }

    @Test
    public void testGetDuringFailedLockIsBusy() throws Exception {
        // lock() creates the pool entry of z and cannot lock the table, as when another process or a REINDEX holds it.
        // A get() that finds the entry before lock() evicts it must report the table busy: a writer it opened there
        // would end up outside the pool, holding the table lock until restart. The eviction blocks on the map bin of
        // z, held through computeIfPresent(), which holds the window open.
        final WriterOpenFailingFacade ff = new WriterOpenFailingFacade(zTableToken);
        final CairoConfiguration configuration = productionTtlConfiguration(ff);
        assertWithPool(pool -> {
            final String dirName = zTableToken.getDirName();
            @SuppressWarnings("unchecked") final ConcurrentHashMap<WriterPool.Entry> entries = (ConcurrentHashMap<WriterPool.Entry>) pool.entries();
            final SOCountDownLatch binHeld = new SOCountDownLatch(1);
            final SOCountDownLatch releaseBin = new SOCountDownLatch(1);
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final BiFunction<CharSequence, WriterPool.Entry, WriterPool.Entry> holdBin = (key, entry) -> {
                binHeld.countDown();
                releaseBin.await();
                return entry;
            };
            final Thread binHolder = new Thread(() -> {
                try {
                    entries.computeIfPresent(dirName, holdBin);
                } catch (Throwable th) {
                    error.compareAndSet(null, th);
                } finally {
                    binHeld.countDown();
                }
            });
            // runs inside lock(), on the locker thread, while it owns the entry it created
            ff.lockOpenFailureListener = () -> {
                binHolder.start();
                binHeld.await();
            };
            ff.isLockOpenFailureArmed = true;
            final AtomicReference<String> lockResult = new AtomicReference<>();
            final Thread locker = new Thread(() -> {
                try {
                    lockResult.set(pool.lock(zTableToken, "locking"));
                } catch (Throwable th) {
                    error.compareAndSet(null, th);
                } finally {
                    Path.clearThreadLocals();
                }
            });
            locker.start();
            try {
                // the locker failed the table lock and blocks in the eviction of its entry
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                WriterPool.Entry entry;
                while ((entry = entries.get(dirName)) == null
                        || !WriterPool.OWNERSHIP_REASON_MISSING.equals(entry.getOwnershipReason())
                        || locker.getState() != Thread.State.BLOCKED) {
                    Assert.assertNull(error.get());
                    Assert.assertTrue("the locker did not reach the eviction", System.nanoTime() < deadline);
                    Os.pause();
                }
                try {
                    final TableWriter writer = pool.get(zTableToken, "inserting");
                    // close it for real: lock() is about to evict the entry that holds it
                    writer.setLifecycleManager(DefaultLifecycleManager.INSTANCE);
                    writer.close();
                    Assert.fail("get() opened a writer in the entry that lock() evicts");
                } catch (EntryUnavailableException e) {
                    TestUtils.assertEquals("table busy [reason=missing or owned by other process]", e.getFlyweightMessage());
                }
            } finally {
                releaseBin.countDown();
                locker.join();
                binHolder.join();
            }
            Assert.assertNull(error.get());
            Assert.assertEquals(WriterPool.OWNERSHIP_REASON_MISSING, lockResult.get());
            Assert.assertEquals(1, ff.getFailedOpenCount());
            Assert.assertEquals(0, pool.size());
            // the next get() opens a writer that the pool tracks
            try (TableWriter writer = pool.get(zTableToken, "inserting")) {
                Assert.assertEquals(writer.getWriterId(), pool.getWriterId(zTableToken));
                appendRow(writer, 1);
            }
            Assert.assertEquals(0, pool.getBusyCount());
            pool.releaseAll();
            Assert.assertEquals(0, pool.size());
            // no writer left outside the pool holds the table lock
            newOffPoolWriter(configuration, "z").close();
        }, configuration);
    }

    @Test
    public void testGetDuringLockCloseReportsLockReasonNotReleased() throws Exception {
        // When lock() takes an idle entry, it closes the cached writer before acquiring the
        // .lock file in lockAndNotify(). Closing that writer must keep the locker's lockReason
        // intact instead of overwriting it with OWNERSHIP_REASON_RELEASED.
        final String lockFileSuffix = Files.SEPARATOR + zTableToken.getDirName() + ".lock";
        final SOCountDownLatch inLockFileOpen = new SOCountDownLatch(1);
        final SOCountDownLatch releaseLockFileOpen = new SOCountDownLatch(1);
        final AtomicBoolean isGateArmed = new AtomicBoolean();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRWNoCache(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, lockFileSuffix) && isGateArmed.compareAndSet(true, false)) {
                    inLockFileOpen.countDown();
                    releaseLockFileOpen.await();
                }
                return super.openRWNoCache(name, opts);
            }
        };
        final CairoConfiguration configuration = productionTtlConfiguration(ff);
        assertWithPool(pool -> {
            // Seed an idle writer in the pool so lock() takes the closeWriter() -> lockAndNotify() path.
            try (TableWriter writer = pool.get(zTableToken, "seed")) {
                Assert.assertNotNull(writer);
            }

            final AtomicReference<String> lockResult = new AtomicReference<>("not-called");
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final SOCountDownLatch lockerDone = new SOCountDownLatch(1);
            final SOCountDownLatch probeDone = new SOCountDownLatch(1);
            isGateArmed.set(true);
            final Thread locker = new Thread(() -> {
                try {
                    final String result = pool.lock(zTableToken, "myLockReason");
                    lockResult.set(result);
                    //noinspection StringEquality
                    if (result == WriterPool.OWNERSHIP_REASON_NONE) {
                        pool.unlock(zTableToken);
                    }
                } catch (Throwable th) {
                    error.compareAndSet(null, th);
                } finally {
                    inLockFileOpen.countDown();
                    Path.clearThreadLocals();
                    lockerDone.countDown();
                }
            });
            locker.setDaemon(true);

            final Thread probe = new Thread(() -> {
                try {
                    try {
                        pool.get(zTableToken, "inserting").close();
                        Assert.fail("get() must see the table busy while lock() holds the entry");
                    } catch (EntryUnavailableException e) {
                        TestUtils.assertEquals("table busy [reason=myLockReason]", e.getFlyweightMessage());
                    }
                    final String lockReason = pool.lock(zTableToken, "otherLock");
                    //noinspection StringEquality
                    if (lockReason == WriterPool.OWNERSHIP_REASON_NONE) {
                        pool.unlock(zTableToken);
                    }
                    Assert.assertEquals("myLockReason", lockReason);
                } catch (Throwable th) {
                    error.compareAndSet(null, th);
                } finally {
                    Path.clearThreadLocals();
                    probeDone.countDown();
                }
            });
            probe.setDaemon(true);

            boolean isProbeStarted = false;
            boolean isProbeFinishedWhileLocked = false;
            boolean isLockerFinished = false;
            locker.start();
            try {
                Assert.assertTrue(
                        "locker did not reach .lock open in lockAndNotify()",
                        inLockFileOpen.await(TimeUnit.SECONDS.toNanos(30))
                );
                TestUtils.rethrowFirst(error);
                Assert.assertFalse("locker returned without reaching .lock open", isGateArmed.get());
                probe.start();
                isProbeStarted = true;
                isProbeFinishedWhileLocked = probeDone.await(TimeUnit.SECONDS.toNanos(10));
                if (isProbeFinishedWhileLocked) {
                    probe.join();
                }
            } finally {
                releaseLockFileOpen.countDown();
                isLockerFinished = lockerDone.await(TimeUnit.SECONDS.toNanos(30));
                if (isLockerFinished) {
                    locker.join();
                }
                if (isProbeStarted && !isProbeFinishedWhileLocked && probeDone.await(TimeUnit.SECONDS.toNanos(5))) {
                    probe.join();
                }
            }

            Assert.assertTrue("locker did not finish", isLockerFinished);
            Assert.assertTrue("concurrent get()/lock() probe hung while locker held entry", isProbeFinishedWhileLocked);
            TestUtils.rethrowFirst(error);
            Assert.assertNull(lockResult.get());
            Assert.assertEquals(0, pool.size());
        }, configuration);
    }

    @Test
    public void testLiveEngineReleaseAllKeepsHeldLockIntact() throws Exception {
        // A live (non-closed) pool that force-releases via releaseAll(Long.MAX_VALUE) -- the path
        // a role-switch drain takes -- MUST NOT close the .lock fd of an in-flight lock() holder.
        // If it did, the entry would be removed and the next get() could build a second TableWriter
        // on the same table, breaking the single-writer-per-table invariant. The lock-fd release in
        // releaseAll is fenced to pool shutdown (isClosed()); on a live pool the lock must survive.
        assertWithPool(pool -> {
            // Hold a lock on z (creates an entry with lockFd != -1, owner != UNALLOCATED).
            Assert.assertEquals(WriterPool.OWNERSHIP_REASON_NONE, pool.lock(zTableToken, "testing"));

            // Force-release on the LIVE pool (deadline == Long.MAX_VALUE). Pre-fix this closed the
            // held lock fd and removed the entry; post-fix the lockFd branch is isClosed()-fenced
            // and skips the still-locked entry.
            pool.releaseAll();

            // The lock must still hold: neither a pooled get() nor an off-pool writer can build a
            // second TableWriter on z while the lock is live.
            try {
                pool.get(zTableToken, "testing");
                Assert.fail("releaseAll on a live pool must not break a held lock");
            } catch (EntryLockedException ignored) {
            }
            try {
                newOffPoolWriter(configuration, "z").close();
                Assert.fail("releaseAll on a live pool must not let a second writer open on a locked table");
            } catch (CairoException ignored) {
            }

            // After an explicit unlock the table is writable again -- the lock fd was intact, not leaked.
            pool.unlock(zTableToken);
            try (TableWriter wx = pool.get(zTableToken, "testing")) {
                Assert.assertNotNull(wx);
            }
        });
    }

    @Test
    public void testLockCloseFailureClearsOwnershipReason() throws Exception {
        // When closeWriter() throws inside lock(), the entry returns to UNALLOCATED with
        // OWNERSHIP_REASON_NONE rather than leaving a stale OWNERSHIP_REASON_RELEASED on a free entry.
        assertWithPool(pool -> {
            try (TableWriter writer = pool.get(zTableToken, "seed")) {
                Assert.assertNotNull(writer);
            }
            final WriterPool.Entry entry = pool.entries().get(zTableToken.getDirName());
            Assert.assertNotNull(entry);

            final RuntimeException injected = new RuntimeException("injected close listener failure");
            final AtomicBoolean isThrowArmed = new AtomicBoolean(true);
            pool.setPoolListener((factoryType, thread, name, event, segment, position) -> {
                if (event == PoolListener.EV_LOCK_CLOSE && isThrowArmed.compareAndSet(true, false)) {
                    throw injected;
                }
            });

            final RuntimeException thrown = Assert.assertThrows(
                    RuntimeException.class,
                    () -> pool.lock(zTableToken, "locking")
            );
            Assert.assertSame(injected, thrown);
            Assert.assertEquals(-1, entry.getOwnerThread());
            Assert.assertNull(entry.getOwnershipReason());

            try (TableWriter writer = pool.get(zTableToken, "afterFailure")) {
                Assert.assertNotNull(writer);
                appendRow(writer, 1);
            }
            pool.releaseAll();
            Assert.assertEquals(0, pool.size());
        });
    }

    @Test
    public void testLockListenerFailureReleasesEntryAndLockFd() throws Exception {
        // When lockAndNotify() throws (e.g. a PoolListener throws on EV_LOCK_SUCCESS), lock()
        // must close the acquired .lock fd and evict a new entry or free an existing entry,
        // rather than stranding an owned entry with a leaked lock fd or null reason.
        assertWithPool(pool -> {
            final RuntimeException injected = new RuntimeException("injected lock listener failure");
            final AtomicBoolean isThrowArmed = new AtomicBoolean();
            pool.setPoolListener((factoryType, thread, name, event, segment, position) -> {
                if (event == PoolListener.EV_LOCK_SUCCESS && isThrowArmed.compareAndSet(true, false)) {
                    throw injected;
                }
            });

            // New-entry lock() path: must evict entry and close .lock fd.
            isThrowArmed.set(true);
            Assert.assertSame(injected, Assert.assertThrows(RuntimeException.class, () -> pool.lock(zTableToken, "locking")));
            Assert.assertEquals(0, pool.size());

            // Seed an idle writer so lock() takes the existing-entry path.
            try (TableWriter writer = pool.get(zTableToken, "seed")) {
                Assert.assertNotNull(writer);
            }
            final WriterPool.Entry entry = pool.entries().get(zTableToken.getDirName());
            Assert.assertNotNull(entry);

            // Existing-entry lock() path: must close .lock fd, clear reason, and free entry.
            isThrowArmed.set(true);
            Assert.assertSame(injected, Assert.assertThrows(RuntimeException.class, () -> pool.lock(zTableToken, "locking")));
            Assert.assertEquals(-1, entry.getOwnerThread());
            Assert.assertNull(entry.getOwnershipReason());

            // lock() must release the table lock so a subsequent get() and lock()/unlock() succeed.
            try (TableWriter writer = pool.get(zTableToken, "afterFailure")) {
                Assert.assertNotNull(writer);
                appendRow(writer, 1);
            }
            Assert.assertEquals(WriterPool.OWNERSHIP_REASON_NONE, pool.lock(zTableToken, "afterFailureLock"));
            pool.unlock(zTableToken);
            Assert.assertEquals(0, pool.size());
        });
    }

    @Test
    public void testLockNonExisting() throws Exception {
        assertWithPool(pool -> {
            Assert.assertEquals(WriterPool.OWNERSHIP_REASON_NONE, pool.lock(zTableToken, "testing"));

            try {
                pool.get(zTableToken, "testing");
                Assert.fail();
            } catch (EntryLockedException ignored) {
            }

            pool.unlock(zTableToken);

            try (TableWriter wx = pool.get(zTableToken, "testing")) {
                Assert.assertNotNull(wx);
            }
        });
    }

    @Test
    public void testLockUnlock() throws Exception {
        TableModel model = new TableModel(configuration, "x", PartitionBy.NONE).col("ts", ColumnType.DATE);
        AbstractCairoTest.create(model);

        model = new TableModel(configuration, "y", PartitionBy.NONE).col("ts", ColumnType.DATE);
        AbstractCairoTest.create(model);

        TableToken xTableToken = engine.verifyTableName("x");
        TableToken yTableToken = engine.verifyTableName("y");

        assertWithPool(pool -> {
            try (TableWriter wy = pool.get(yTableToken, "testing")) {
                Assert.assertNotNull(wy);
                Assert.assertTrue(wy.isOpen());

                // check that lock is successful
                Assert.assertEquals(WriterPool.OWNERSHIP_REASON_NONE, pool.lock(xTableToken, "testing"));

                // check that writer x is closed and writer y is open (lock must not spill out to other writers)
                Assert.assertTrue(wy.isOpen());

                // check that when name is locked writers are not created
                try {
                    pool.get(xTableToken, "testing");
                    Assert.fail();
                } catch (EntryLockedException ignored) {
                }

                final CountDownLatch done = new CountDownLatch(1);
                final AtomicBoolean result = new AtomicBoolean();

                // have new thread try to allocate this writer
                new Thread(() -> {
                    try (TableWriter ignored = pool.get(xTableToken, "testing")) {
                        result.set(false);
                    } catch (EntryUnavailableException ignored) {
                        result.set(true);
                    } catch (CairoException e) {
                        e.printStackTrace(System.out);
                        result.set(false);
                    }
                    done.countDown();
                }).start();

                Assert.assertTrue(done.await(1, TimeUnit.SECONDS));
                Assert.assertTrue(result.get());

                pool.unlock(xTableToken);

                try (TableWriter wx = pool.get(xTableToken, "testing")) {
                    Assert.assertNotNull(wx);
                    Assert.assertTrue(wx.isOpen());

                    try {
                        // unlocking writer that has not been locked must produce exception
                        // and not affect open writer
                        pool.unlock(xTableToken);
                        Assert.fail();
                    } catch (CairoException ignored) {
                    }

                    Assert.assertTrue(wx.isOpen());
                }

            }
        });
    }

    @Test
    public void testLockUnlockAndReleaseRace() throws Exception {
        TableModel model = new TableModel(configuration, "xyz", PartitionBy.NONE).col("ts", ColumnType.DATE);
        AbstractCairoTest.create(model);

        TableToken xyzTableToken = engine.verifyTableName("xyz");
        for (int i = 0; i < 100; i++) {
            assertWithPool(pool -> {
                AtomicInteger exceptionCount = new AtomicInteger();
                CyclicBarrier barrier = new CyclicBarrier(2);
                CountDownLatch stopLatch = new CountDownLatch(2);

                // make sure writer exists in pool
                try (TableWriter writer = pool.get(xyzTableToken, "testing")) {
                    Assert.assertNotNull(writer);
                }

                new Thread(() -> {
                    try {
                        barrier.await();
                        pool.releaseInactive();
                    } catch (Exception e) {
                        exceptionCount.incrementAndGet();
                        e.printStackTrace(System.out);
                    } finally {
                        stopLatch.countDown();
                    }
                }).start();

                new Thread(() -> {
                    try {
                        barrier.await();
                        //noinspection StringEquality
                        if (pool.lock(xyzTableToken, "testing") == WriterPool.OWNERSHIP_REASON_NONE) {
                            pool.unlock(xyzTableToken);
                        }
                    } catch (Exception e) {
                        exceptionCount.incrementAndGet();
                        e.printStackTrace(System.out);
                    } finally {
                        Path.clearThreadLocals();
                        stopLatch.countDown();
                    }
                }).start();

                Assert.assertTrue(stopLatch.await(2, TimeUnit.SECONDS));
                Assert.assertEquals(0, exceptionCount.get());
            });
        }
    }

    @Test
    public void testLockWorkflow() throws Exception {
        TableModel model = new TableModel(configuration, "x", PartitionBy.NONE).col("ts", ColumnType.DATE);
        AbstractCairoTest.create(model);

        assertWithPool(pool -> {
            TableToken xTableToken = engine.verifyTableName("x");
            Assert.assertEquals(WriterPool.OWNERSHIP_REASON_NONE, pool.lock(xTableToken, "testing"));
            pool.unlock(xTableToken);
            pool.get(xTableToken, "testing").close();
            Assert.assertEquals(WriterPool.OWNERSHIP_REASON_NONE, pool.lock(xTableToken, "testing"));
            pool.unlock(xTableToken);
        });
    }

    @Test
    public void testNThreadsRaceToLock() throws Exception {
        assertWithPool(pool -> {
            int N = 8;
            for (int k = 0; k < 1000; k++) {
                final CyclicBarrier barrier = new CyclicBarrier(N);
                final CountDownLatch halt = new CountDownLatch(N);
                final AtomicInteger errors = new AtomicInteger();
                final AtomicInteger writerCount = new AtomicInteger();

                for (int i = 0; i < N; i++) {
                    TableToken tableName = new TableToken("table_" + i, "table_" + i, null, i, false, false, false);
                    new Thread(() -> {
                        try {
                            barrier.await();
                            //noinspection StringEquality
                            if (pool.lock(tableName, "testing") == WriterPool.OWNERSHIP_REASON_NONE) {
                                Os.pause();
                                pool.unlock(tableName);
                            } else {
                                Os.pause();
                            }
                        } catch (Exception e) {
                            e.printStackTrace(System.out);
                            errors.incrementAndGet();
                        } finally {
                            Path.clearThreadLocals();
                            halt.countDown();
                        }
                    }).start();
                }

                halt.await();

                // this check is unreliable on slow build servers
                // it is very often the case that there are limited number of cores
                // available and threads execute sequentially rather than
                // simultaneously. We should check that none of the threads
                // receive error.
                Assert.assertEquals(0, writerCount.get());
                Assert.assertEquals(0, errors.get());
                Assert.assertEquals(0, pool.countFreeWriters());
            }
        });
    }

    @Test
    public void testNThreadsRaceToLockSameTable() throws Exception {
        assertWithPool(pool -> {
            int N = 8;
            final AtomicInteger errors = new AtomicInteger();
            Thread[] threads = new Thread[N];
            for (int i = 0; i < N; i++) {
                threads[i] = new Thread(() -> {
                    //noinspection EmptyTryBlock
                    try (TableWriter ignored1 = pool.get(zTableToken, "testing")) {
                    } catch (Throwable ignored) {
                        errors.incrementAndGet();
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                threads[i].start();
            }
            //noinspection ForLoopReplaceableByForEach
            for (int i = 0; i < threads.length; i++) {
                threads[i].join();
            }
        });
    }

    @Test
    public void testNewLock() throws Exception {
        assertWithPool(pool -> {
            Assert.assertEquals(WriterPool.OWNERSHIP_REASON_NONE, pool.lock(zTableToken, "testing"));
            try {
                pool.get(zTableToken, "testing");
                Assert.fail();
            } catch (EntryLockedException ignored) {
            }
            pool.unlock(zTableToken);
        });
    }

    @Test
    public void testNullLockReasonRejectedBeforeTakingOwnership() throws Exception {
        // Passing null as lockReason to get() or lock() must fail immediately before creating
        // or claiming a pool entry, so neither path can strand an entry with owner > 0 and null reason.
        assertWithPool(pool -> {
            //noinspection DataFlowIssue
            Assert.assertThrows(NullPointerException.class, () -> pool.get(zTableToken, null));
            Assert.assertEquals(0, pool.size());

            Assert.assertThrows(NullPointerException.class, () -> pool.lock(zTableToken, null));
            Assert.assertEquals(0, pool.size());

            // Seed an idle writer and verify null lockReason neither claims nor closes it.
            final long writerId;
            try (TableWriter writer = pool.get(zTableToken, "seed")) {
                writerId = writer.getWriterId();
            }
            final WriterPool.Entry entry = pool.entries().get(zTableToken.getDirName());
            Assert.assertNotNull(entry);

            //noinspection DataFlowIssue
            Assert.assertThrows(NullPointerException.class, () -> pool.get(zTableToken, null));
            Assert.assertEquals(-1, entry.getOwnerThread());
            Assert.assertNull(entry.getOwnershipReason());
            Assert.assertEquals(writerId, pool.getWriterId(zTableToken));

            Assert.assertThrows(NullPointerException.class, () -> pool.lock(zTableToken, null));
            Assert.assertEquals(-1, entry.getOwnerThread());
            Assert.assertNull(entry.getOwnershipReason());
            Assert.assertEquals(writerId, pool.getWriterId(zTableToken));

            try (TableWriter writer = pool.get(zTableToken, "afterNull")) {
                Assert.assertEquals(writerId, writer.getWriterId());
            }
        });
    }

    @Test
    public void testOneThreadGetRelease() throws Exception {
        assertWithPool(pool -> {
            TableWriter x;
            TableWriter y;

            x = pool.get(zTableToken, "testing");
            try {
                Assert.assertEquals(0, pool.countFreeWriters());
                Assert.assertNotNull(x);
                Assert.assertTrue(x.isOpen());
            } finally {
                x.close();
            }

            Assert.assertEquals(1, pool.countFreeWriters());

            y = pool.get(zTableToken, "testing");
            try {
                Assert.assertNotNull(y);
                Assert.assertTrue(y.isOpen());
                Assert.assertSame(y, x);
            } finally {
                y.close();
            }

            Assert.assertEquals(1, pool.countFreeWriters());
        });
    }

    @Test
    public void testReaperDuringOpenAfterFailedOpenKeepsEntry() throws Exception {
        // A writer open fails, and the reaper runs while the next open builds a writer in the same pool entry: the
        // reaper leaves the entry to the open, and the writer goes back to the pool when it closes.
        final WriterOpenFailingFacade ff = new WriterOpenFailingFacade(zTableToken);
        final CairoConfiguration configuration = productionTtlConfiguration(ff);
        assertWithPool(pool -> {
            failWriterOpen(pool, ff);
            final AtomicInteger reaperRuns = new AtomicInteger();
            ff.todoOpenListener = () -> {
                pool.releaseInactive();
                reaperRuns.incrementAndGet();
            };
            try (TableWriter writer = pool.get(zTableToken, "testing")) {
                Assert.assertEquals("reaper runs during the open", 1, reaperRuns.get());
                Assert.assertEquals(1, pool.size());
                appendRow(writer, 1);
            }
            Assert.assertEquals(0, pool.getBusyCount());
            pool.releaseAll();
            Assert.assertEquals(0, pool.size());
            // no writer left outside the pool holds the table lock
            newOffPoolWriter(configuration, "z").close();
        }, configuration);
    }

    @Test
    public void testReaperRemovesFailedOpenEntryBeforeTtl() throws Exception {
        // A failed writer open leaves its pool entry without a writer. The reaper removes that entry at its next pass,
        // long before the production TTL would expire it, and the next get() opens a writer in a new entry.
        final WriterOpenFailingFacade ff = new WriterOpenFailingFacade(zTableToken);
        final CairoConfiguration configuration = productionTtlConfiguration(ff);
        assertWithPool(pool -> {
            failWriterOpen(pool, ff);
            Assert.assertTrue("the reaper must remove the entry of the failed open", pool.releaseInactive());
            Assert.assertEquals(0, pool.size());
            try (TableWriter writer = pool.get(zTableToken, "testing")) {
                Assert.assertEquals(1, pool.size());
                Assert.assertEquals(1, pool.getBusyCount());
                appendRow(writer, 1);
            }
            Assert.assertEquals(0, pool.getBusyCount());
            Assert.assertEquals(1, ff.getFailedOpenCount());
            pool.releaseAll();
            Assert.assertEquals(0, pool.size());
            try (TableReader reader = newOffPoolReader(configuration, "z")) {
                Assert.assertEquals(1, reader.size());
            }
        }, configuration);
    }

    @Test
    public void testReplaceWriterAfterUnlock() throws Exception {
        assertWithPool(pool -> {
            String x = "x";
            TableModel model = new TableModel(configuration, x, PartitionBy.NONE).col("ts", ColumnType.DATE);
            AbstractCairoTest.create(model);

            TableToken tableToken = engine.verifyTableName(x);
            Assert.assertEquals(WriterPool.OWNERSHIP_REASON_NONE, pool.lock(tableToken, "testing"));

            TableWriter writer = new TableWriter(
                    engine.getConfiguration(),
                    tableToken,
                    engine.getMessageBus(),
                    null,
                    false,
                    DefaultLifecycleManager.INSTANCE,
                    engine.getConfiguration().getDbRoot(),
                    engine.getDdlListener(tableToken),
                    engine
            );
            for (int i = 0; i < 100; i++) {
                TableWriter.Row row = writer.newRow();
                row.putDate(0, i);
                row.append();
            }
            writer.commit();

            pool.unlock(tableToken, writer, false);

            // make sure our writer stays in pool and close() doesn't destroy it
            Assert.assertSame(writer, pool.get(tableToken, "testing"));
            writer.close();

            // this isn't a mistake, need to check that writer is still alive after close
            Assert.assertSame(writer, pool.get(tableToken, "testing"));
            writer.close();
        });
    }

    @Test
    public void testSecondGetOfHeldWriterAfterFailedOpenIsBusy() throws Exception {
        // A writer open fails, and the next open in the same pool entry succeeds. Asked for the writer again, the pool
        // tells its holder that the writer is busy, as for any held writer.
        final WriterOpenFailingFacade ff = new WriterOpenFailingFacade(zTableToken);
        final CairoConfiguration configuration = productionTtlConfiguration(ff);
        assertWithPool(pool -> {
            failWriterOpen(pool, ff);
            try (TableWriter writer = pool.get(zTableToken, "testing")) {
                try {
                    pool.get(zTableToken, "testing again");
                    Assert.fail("the writer is held");
                } catch (EntryUnavailableException e) {
                    TestUtils.assertEquals("table busy [reason=testing]", e.getFlyweightMessage());
                }
                Assert.assertEquals(1, pool.size());
                appendRow(writer, 1);
            }
            Assert.assertEquals(0, pool.getBusyCount());
            pool.releaseAll();
            Assert.assertEquals(0, pool.size());
            // no writer left outside the pool holds the table lock
            newOffPoolWriter(configuration, "z").close();
        }, configuration);
    }

    @Test
    public void testToStringOnWriter() throws Exception {
        assertWithPool(pool -> {
            try (TableWriter w = pool.get(zTableToken, "testing")) {
                Assert.assertEquals("TableWriter{name=z}", w.toString());
            }
        });
    }

    @Test
    public void testTwoThreadsRaceToAllocate() throws Exception {
        assertWithPool(pool -> {
            for (int k = 0; k < 1000; k++) {
                int n = 2;
                final CyclicBarrier barrier = new CyclicBarrier(n);
                final CountDownLatch halt = new CountDownLatch(n);
                final AtomicInteger errors = new AtomicInteger();
                final AtomicInteger writerCount = new AtomicInteger();

                for (int i = 0; i < n; i++) {
                    new Thread(() -> {
                        try {
                            barrier.await();
                            try (TableWriter w = pool.get(zTableToken, "testing")) {
                                writerCount.incrementAndGet();
                                populate(w);
                            } catch (EntryUnavailableException ignored) {
                            }
                        } catch (Exception e) {
                            e.printStackTrace(System.out);
                            errors.incrementAndGet();
                        } finally {
                            Path.clearThreadLocals();
                            halt.countDown();
                        }
                    }).start();
                }

                halt.await();

                // this check is unreliable on slow build servers
                // it is very often the case that there are limited number of cores
                // available and threads execute sequentially rather than
                // simultaneously. We should check that none of the threads
                // receive error.
                Assert.assertTrue(writerCount.get() > 0);
                Assert.assertEquals(0, errors.get());
                Assert.assertEquals(1, pool.countFreeWriters());
            }
        });
    }

    @Test
    public void testTwoThreadsRaceToAllocateAndLock() throws Exception {
        assertWithPool(pool -> {
            for (int k = 0; k < 1000; k++) {
                int n = 2;
                final CyclicBarrier barrier = new CyclicBarrier(n);
                final CountDownLatch halt = new CountDownLatch(n);
                final AtomicInteger errors = new AtomicInteger();
                final AtomicInteger writerCount = new AtomicInteger();

                for (int i = 0; i < n; i++) {
                    new Thread(() -> {
                        try {
                            barrier.await();
                            //------------- thread 1
                            try (TableWriter w = pool.get(zTableToken, "testing")) {
                                writerCount.incrementAndGet();
                                populate(w);

                                Assert.assertSame(w, pool.get(zTableToken, "testing"));

                            } catch (EntryUnavailableException ignored) {
                            }

                            // lock frees up writer, make sure on next iteration threads have something to compete for
                            //noinspection StringEquality
                            if (pool.lock(zTableToken, "testing") == WriterPool.OWNERSHIP_REASON_NONE) {
                                pool.unlock(zTableToken);
                            }
                        } catch (Exception e) {
                            e.printStackTrace(System.out);
                            errors.incrementAndGet();
                        } finally {
                            Path.clearThreadLocals();
                            halt.countDown();
                        }
                    }).start();
                }

                halt.await();

                // this check is unreliable on slow build servers
                // it is very often the case that there are limited number of cores
                // available and threads execute sequentially rather than
                // simultaneously. We should check that none of the threads
                // receive error.
                Assert.assertTrue(writerCount.get() > 0);
                Assert.assertEquals(0, errors.get());
                Assert.assertEquals(0, pool.countFreeWriters());
            }
        });
    }

    @Test
    public void testUnlockInAnotherThread() throws Exception {
        assertWithPool(pool -> {

            Assert.assertEquals(WriterPool.OWNERSHIP_REASON_NONE, pool.lock(zTableToken, "testing"));
            AtomicInteger errors = new AtomicInteger();

            CountDownLatch latch = new CountDownLatch(1);
            new Thread(() -> {
                try {
                    try {
                        pool.unlock(zTableToken);
                        Assert.fail();
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "Not lock owner");
                    }
                } catch (Throwable e) {
                    e.printStackTrace(System.out);
                    errors.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            }).start();

            Assert.assertTrue(latch.await(2, TimeUnit.SECONDS));
            Assert.assertEquals(0, errors.get());

            try {
                pool.get(zTableToken, "testing");
                Assert.fail();
            } catch (EntryLockedException ignore) {
            }
            pool.unlock(zTableToken);
        });
    }

    @Test
    public void testUnlockNonExisting() throws Exception {
        assertWithPool(pool -> {
            class X implements PoolListener {
                short ev = -1;

                @Override
                public void onEvent(byte factoryType, long thread, TableToken tableToken, short event, short segment, short position) {
                    this.ev = event;
                }
            }
            X x = new X();
            pool.setPoolListener(x);
            pool.unlock(zTableToken);
            Assert.assertEquals(PoolListener.EV_NOT_LOCKED, x.ev);
        });
    }

    @Test
    public void testUnlockWriterWhenPoolIsClosed() throws Exception {
        assertWithPool(pool -> {
            Assert.assertEquals(WriterPool.OWNERSHIP_REASON_NONE, pool.lock(zTableToken, "testing"));

            pool.close();

            TableWriter writer = newOffPoolWriter(configuration, "z");
            Assert.assertNotNull(writer);
            writer.close();
        });
    }

    @Test
    public void testWriterDoubleClose() throws Exception {
        assertWithPool(pool -> {
            class X implements PoolListener {
                short ev = -1;

                @Override
                public void onEvent(byte factoryType, long thread, TableToken tableToken, short event, short segment, short position) {
                    this.ev = event;
                }
            }
            X x = new X();
            pool.setPoolListener(x);
            TableWriter w = pool.get(zTableToken, "testing");
            Assert.assertNotNull(w);
            Assert.assertEquals(1, pool.getBusyCount());
            w.close();
            Assert.assertEquals(PoolListener.EV_RETURN, x.ev);
            Assert.assertEquals(0, pool.getBusyCount());

            w.close();
            Assert.assertEquals(PoolListener.EV_UNEXPECTED_CLOSE, x.ev);
            Assert.assertEquals(0, pool.getBusyCount());
        });
    }

    @Test
    public void testWriterOpenErrorReleasesEntry() throws Exception {
        final TestFilesFacade ff = new TestFilesFacade() {
            boolean isFailed;

            @Override
            public long openRWNoCache(LPSZ name, int opts) {
                if (!isFailed && Utf8s.endsWithAscii(name, zTableToken.getDirName() + ".lock")) {
                    isFailed = true;
                    throw new Error("writer construction failure");
                }
                return super.openRWNoCache(name, opts);
            }

            @Override
            public boolean wasCalled() {
                return isFailed;
            }
        };
        DefaultCairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }
        };
        assertWithPool(pool -> {
            try (TableWriter ignored = pool.get(zTableToken, "testing")) {
                Assert.fail("writer construction must fail");
            } catch (Error e) {
                Assert.assertEquals("writer construction failure", e.getMessage());
            }
            Assert.assertEquals(0, pool.getBusyCount());
            try (TableWriter ignored = pool.get(zTableToken, "testing")) {
                Assert.assertEquals(1, pool.getBusyCount());
            }
            Assert.assertEquals(0, pool.getBusyCount());
        }, configuration);
        Assert.assertTrue(ff.wasCalled());
    }

    @Test
    public void testWriterOpenFailOnce() throws Exception {

        final TestFilesFacade ff = new TestFilesFacade() {
            int count = 1;

            @Override
            public long openRWNoCache(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, zTableToken.getDirName() + ".lock") && count-- > 0) {
                    return -1;
                }
                return super.openRWNoCache(name, opts);
            }

            @Override
            public boolean wasCalled() {
                return count <= 0;
            }
        };

        DefaultCairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }
        };

        assertWithPool(pool -> {
            try {
                pool.get(zTableToken, "testing");
                Assert.fail();
            } catch (CairoException ignore) {
            }

            Assert.assertEquals(1, pool.size());
            Assert.assertEquals(0, pool.getBusyCount());

            pool.releaseInactive();
            Assert.assertEquals(0, pool.size());

            // try again
            TableWriter w = pool.get(zTableToken, "testing");
            Assert.assertEquals(1, pool.getBusyCount());
            w.close();
        }, configuration);

        Assert.assertTrue(ff.wasCalled());
    }

    @Test
    public void testWriterPingPong() throws Exception {
        assertWithPool(pool -> {
            for (int i = 0; i < 10_000; i++) {
                final SOCountDownLatch next = new SOCountDownLatch(1);

                // listener will release the latch
                pool.setPoolListener((factoryType, thread, name, event, segment, position) -> {
                    if (event == PoolListener.EV_RETURN) {
                        next.countDown();
                    }
                });

                new Thread(() -> {
                    // trigger the release
                    pool.get(zTableToken, "test").close();
                    Path.clearThreadLocals();
                }).start();

                next.await();
                pool.get(zTableToken, "test2").close();
            }
        });
    }

    @Test
    public void testWriterPoolFunctionToleratesNullTableTokenWhileClosing() throws Exception {
        // Regression test: drainCommandPublishers() nulls e.writer before w.close() while the
        // entry stays map-visible, so Entry.getTableToken() transiently returns null. A
        // concurrent writer_pool() read must not NPE on that null. A publisher parked
        // mid-serialize holds the in-flight count, pinning the close inside the drain spin with
        // the writer already nulled - a deterministic, held-open instance of that window. We run
        // the query through the engine's own pool, the one writer_pool() reads from.
        assertMemoryLeak(() -> {
            final SOCountDownLatch publisherInSerialize = new SOCountDownLatch(1);
            final SOCountDownLatch releaseSerialize = new SOCountDownLatch(1);
            final AtomicReference<Throwable> error = new AtomicReference<>();

            // Hold the writer busy so the publisher takes the publish/serialize path.
            final TableWriter ownerWriter = engine.getWriter(zTableToken, "owner");
            final int tableId = zTableToken.getTableId();
            final TestPublishCommand command =
                    new TestPublishCommand(zTableToken, tableId, publisherInSerialize, releaseSerialize);

            Thread publisher = new Thread(() -> {
                try {
                    TableWriter w = engine.getWriterOrPublishCommand(zTableToken, command);
                    Assert.assertNull(w); // command was published, no writer handed back
                } catch (Throwable t) {
                    error.compareAndSet(null, t);
                } finally {
                    Path.clearThreadLocals();
                }
            });

            Thread closer = new Thread(() -> {
                try {
                    ownerWriter.markDistressed();
                    ownerWriter.close(); // distressed close -> closeWriter -> drainCommandPublishers
                } catch (Throwable t) {
                    error.compareAndSet(null, t);
                } finally {
                    Path.clearThreadLocals();
                }
            });

            boolean closerStarted = false;
            try {
                publisher.start();
                // Bail out cleanly instead of hanging to the surefire timeout if the publisher
                // never reaches serialize() (e.g. it threw on the way in).
                if (!publisherInSerialize.await(TimeUnit.SECONDS.toNanos(30))) {
                    throw new AssertionError("publisher never reached serialize()", error.get());
                }

                closer.start();
                closerStarted = true;

                // Wait until the close has nulled the writer and parked in drainCommandPublishers.
                // The parked publisher keeps it there, so once observed the entry stays
                // null-token and map-visible until releaseSerialize fires in the finally below.
                boolean nulled = false;
                for (int i = 0; i < 30_000 && !nulled; i++) {
                    WriterPool.Entry e = engine.getWriterPoolEntries().get(zTableToken.getDirName());
                    nulled = e != null && e.getTableToken() == null;
                    if (!nulled) {
                        Os.sleep(1);
                    }
                }
                Assert.assertTrue("close never nulled the writer in drainCommandPublishers()", nulled);

                // Full scan of writer_pool() over the closing entry. Before the fix, reading
                // table_name (col 0) dereferenced the null TableToken and NPE'd here.
                boolean sawClosingEntry = false;
                try (RecordCursorFactory factory = select("select * from writer_pool()");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record record = cursor.getRecord();
                    while (cursor.hasNext()) {
                        final CharSequence tableName = record.getStrA(0);
                        record.getStrB(0);
                        final int tableNameLen = record.getStrLen(0);
                        record.getLong(1);
                        record.getTimestamp(2);
                        record.getStrA(3);
                        if (tableName == null) {
                            Assert.assertEquals(TableUtils.NULL_LEN, tableNameLen);
                            sawClosingEntry = true;
                        }
                    }
                }
                Assert.assertTrue("writer_pool() did not observe the closing entry with a null table_name", sawClosingEntry);
            } finally {
                releaseSerialize.countDown();
                publisher.join();
                if (closerStarted) {
                    closer.join();
                }
                if (ownerWriter.isOpen()) {
                    ownerWriter.close();
                }
            }

            Assert.assertTrue("publisher did not finish serializing into a live buffer", command.serializeComplete);
            if (error.get() != null) {
                throw new AssertionError("publisher or closer failed", error.get());
            }
        });
    }

    private static void appendRow(TableWriter writer, long value) {
        final TableWriter.Row row = writer.newRow();
        row.putDate(0, value);
        row.append();
        writer.commit();
    }

    private static void assertNotSpuriousReleasedReason(EntryUnavailableException e) {
        final CharSequence msg = e.getFlyweightMessage();
        if (Chars.contains(msg, "reason=" + WriterPool.OWNERSHIP_REASON_RELEASED)
                || Chars.contains(msg, "reason=" + WriterPool.OWNERSHIP_REASON_UNKNOWN)) {
            Assert.fail("get() reported spurious busy reason: " + msg);
        }
    }

    // the configuration of the tests, with the facade and the writer TTL of production, 10 minutes
    private static CairoConfiguration productionTtlConfiguration(FilesFacade ff) {
        return new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }

            @Override
            public long getInactiveWriterTTL() {
                return 600_000;
            }
        };
    }

    private void assertWithPool(PoolAwareCode code, CairoConfiguration configuration) throws Exception {
        assertMemoryLeak(() -> {
            try (WriterPool pool = new WriterPool(configuration, engine, engine.getRecentWriteTracker())) {
                code.run(pool);
            }
        });
    }

    private void assertWithPool(PoolAwareCode code) throws Exception {
        assertWithPool(code, configuration);
    }

    // a writer open of z that fails as when another process holds the table lock, and leaves its pool entry free
    private void failWriterOpen(WriterPool pool, WriterOpenFailingFacade ff) {
        ff.isLockOpenFailureArmed = true;
        try {
            pool.get(zTableToken, "testing").close();
            Assert.fail("the writer open must fail");
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "cannot lock table: ");
        }
        Assert.assertEquals(1, ff.getFailedOpenCount());
        Assert.assertEquals(1, pool.size());
        Assert.assertEquals(0, pool.getBusyCount());
    }

    private void populate(TableWriter w) {
        long start = w.getMaxTimestamp();
        for (int i = 0; i < 1000; i++) {
            w.newRow(start + i).append();
            w.commit();
        }
    }

    private interface PoolAwareCode {
        void run(WriterPool pool) throws Exception;
    }

    // An async command whose apply distresses the writer, as a storage-policy cold switch of the active partition does
    // when it fails after closing the partition's append columns. With latches it parks inside serialize(), and counts
    // down a latch once it has applied.
    private static class DistressingCommand implements AsyncWriterCommand {
        private final SOCountDownLatch applied;
        private final SOCountDownLatch inSerialize;
        private final SOCountDownLatch release;
        private final TableToken tableToken;
        volatile boolean isApplied;

        DistressingCommand(TableToken tableToken, SOCountDownLatch inSerialize, SOCountDownLatch release, SOCountDownLatch applied) {
            this.tableToken = tableToken;
            this.inSerialize = inSerialize;
            this.release = release;
            this.applied = applied;
        }

        @Override
        public long apply(MetadataService svc, boolean contextAllowsAnyStructureChanges) {
            ((TableWriter) svc).markDistressed();
            isApplied = true;
            if (applied != null) {
                applied.countDown();
            }
            return 0;
        }

        @Override
        public void close() {
        }

        @Override
        public AsyncWriterCommand deserialize(TableWriterTask task) {
            return this;
        }

        @Override
        public int getCmdType() {
            return TableWriterTask.CMD_STORAGE_POLICY;
        }

        @Override
        public String getCommandName() {
            return "TEST_DISTRESS";
        }

        @Override
        public long getCorrelationId() {
            return 0;
        }

        @Override
        public int getTableId() {
            return tableToken.getTableId();
        }

        @Override
        public int getTableNamePosition() {
            return 0;
        }

        @Override
        public TableToken getTableToken() {
            return tableToken;
        }

        @Override
        public long getTableVersion() {
            return 0;
        }

        @Override
        public boolean isStructural() {
            return false;
        }

        @Override
        public void serialize(TableWriterTask task) {
            task.of(getCmdType(), tableToken.getTableId(), tableToken);
            task.setAsyncWriterCommand(this);
            if (inSerialize != null) {
                inSerialize.countDown();
                release.await();
            }
        }

        @Override
        public void setCommandCorrelationId(long correlationId) {
        }

        @Override
        public void startAsync() {
        }
    }

    /**
     * Fails the open of a table's .lock file, as when another process holds the table: once while armed, and at random
     * with a seeded generator when it has one, on any thread or only on the failing thread when one is set. Runs a
     * listener once on the thread of the next open it fails, before the open returns, and another once when the _todo_
     * file of the table opens, which a writer open does.
     */
    private static class WriterOpenFailingFacade extends TestFilesFacadeImpl {
        private final String lockFileSuffix;
        private final String todoFileSuffix;
        volatile Thread failingThread;
        volatile boolean isLockOpenFailureArmed;
        volatile Runnable lockOpenFailureListener;
        volatile Rnd rnd;
        volatile Runnable todoOpenListener;
        private int failedOpenCount;

        WriterOpenFailingFacade(TableToken tableToken) {
            this.lockFileSuffix = Files.SEPARATOR + tableToken.getDirName() + ".lock";
            this.todoFileSuffix = Files.SEPARATOR + tableToken.getDirName()
                    + Files.SEPARATOR + TableUtils.TODO_FILE_NAME;
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            final Runnable listener = todoOpenListener;
            if (listener != null && Utf8s.endsWithAscii(name, todoFileSuffix)) {
                todoOpenListener = null;
                listener.run();
            }
            return super.openRW(name, opts);
        }

        @Override
        public long openRWNoCache(LPSZ name, int opts) {
            if (Utf8s.endsWithAscii(name, lockFileSuffix) && isLockOpenFailing()) {
                final Runnable listener = lockOpenFailureListener;
                if (listener != null) {
                    lockOpenFailureListener = null;
                    listener.run();
                }
                return -1;
            }
            return super.openRWNoCache(name, opts);
        }

        synchronized int getFailedOpenCount() {
            return failedOpenCount;
        }

        private synchronized boolean isLockOpenFailing() {
            final Thread failingThread = this.failingThread;
            if (failingThread != null && failingThread != Thread.currentThread()) {
                return false;
            }
            final Rnd rnd = this.rnd;
            if (isLockOpenFailureArmed || (rnd != null && rnd.nextInt(4) == 0)) {
                isLockOpenFailureArmed = false;
                failedOpenCount++;
                return true;
            }
            return false;
        }
    }

    // Minimal non-structural async command for the publish-vs-close tests. With latches it
    // parks inside serialize() to deterministically race a close; otherwise it just widens
    // the serialize window. Only the methods the publish path touches do real work.
    private static class TestPublishCommand implements AsyncWriterCommand {
        static final long CORRELATION_ID = 7L;
        private final SOCountDownLatch inSerialize;
        private final SOCountDownLatch release;
        private final int tableId;
        private final TableToken tableToken;
        volatile boolean serializeComplete;

        TestPublishCommand(TableToken tableToken, int tableId) {
            this(tableToken, tableId, null, null);
        }

        TestPublishCommand(TableToken tableToken, int tableId, SOCountDownLatch inSerialize, SOCountDownLatch release) {
            this.tableToken = tableToken;
            this.tableId = tableId;
            this.inSerialize = inSerialize;
            this.release = release;
        }

        @Override
        public long apply(MetadataService svc, boolean contextAllowsAnyStructureChanges) {
            return 0;
        }

        @Override
        public void close() {
        }

        @Override
        public AsyncWriterCommand deserialize(TableWriterTask task) {
            return this;
        }

        @Override
        public int getCmdType() {
            return TableWriterTask.CMD_ALTER_TABLE;
        }

        @Override
        public String getCommandName() {
            return "TEST_PUBLISH";
        }

        @Override
        public long getCorrelationId() {
            return CORRELATION_ID;
        }

        @Override
        public int getTableId() {
            return tableId;
        }

        @Override
        public int getTableNamePosition() {
            return 0;
        }

        @Override
        public TableToken getTableToken() {
            return tableToken;
        }

        @Override
        public long getTableVersion() {
            return 0;
        }

        @Override
        public boolean isStructural() {
            return false;
        }

        @Override
        public void serialize(TableWriterTask task) {
            task.of(getCmdType(), tableId, tableToken);
            task.setInstance(CORRELATION_ID);
            if (inSerialize != null) {
                // Blocking mode: signal that we hold the in-flight count, then park so the
                // test can race a close against this serialize.
                inSerialize.countDown();
                release.await();
            } else {
                // Widen the serialize window so a concurrent close is likely to overlap.
                for (int i = 0; i < 64; i++) {
                    Os.pause();
                }
            }
            // Post-fix these land in a live buffer; pre-fix a racing close has freed/zeroed
            // the task, so this overflows the buffer or writes to address 0.
            for (int i = 0; i < 32; i++) {
                task.putLong(i);
            }
            serializeComplete = true;
        }

        @Override
        public void setCommandCorrelationId(long correlationId) {
        }

        @Override
        public void startAsync() {
        }
    }
}
