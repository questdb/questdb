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

package io.questdb.test.cutlass.line.tcp;

import io.questdb.Metrics;
import io.questdb.cairo.CairoException;
import io.questdb.cutlass.line.tcp.DefaultLineTcpReceiverConfiguration;
import io.questdb.cutlass.line.tcp.LineTcpConnectionContext;
import io.questdb.cutlass.line.tcp.LineTcpMeasurementScheduler;
import io.questdb.cutlass.line.tcp.NetworkIOJob;
import io.questdb.cutlass.line.tcp.SymbolCache;
import io.questdb.cutlass.line.tcp.TableUpdateDetails;
import io.questdb.mp.Job;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.network.IODispatcher;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Pool;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import org.junit.Assert;
import org.junit.Test;

public class LineTcpMeasurementSchedulerTest extends AbstractCairoTest {

    @Test
    public void testConstructorFailureClosesCreatedJobsAndPreservesPrimaryFailure() throws Exception {
        assertMemoryLeak(() -> {
            final RuntimeException cleanupFailure = new RuntimeException("cleanup");
            final RuntimeException primaryFailure = new RuntimeException("register");
            final TrackingNetworkIOJob networkIOJob = new TrackingNetworkIOJob(cleanupFailure);
            final WorkerPool networkPool = new TestWorkerPool(1) {
                @Override
                public void freeOnExit(Job job) {
                    throw primaryFailure;
                }
            };
            final WorkerPool writePool = new TestWorkerPool(1);
            try (LineTcpMeasurementScheduler ignored = new LineTcpMeasurementScheduler(
                    new DefaultLineTcpReceiverConfiguration(configuration),
                    engine,
                    networkPool,
                    null,
                    writePool
            ) {
                @Override
                protected NetworkIOJob createNetworkIOJob(
                        IODispatcher<LineTcpConnectionContext> dispatcher,
                        int workerId
                ) {
                    Assert.assertEquals(0, workerId);
                    return networkIOJob;
                }
            }) {
                Assert.fail();
            } catch (RuntimeException e) {
                Assert.assertSame(primaryFailure, e);
                Assert.assertEquals(1, e.getSuppressed().length);
                Assert.assertSame(cleanupFailure, e.getSuppressed()[0]);
                Assert.assertEquals(1, networkIOJob.getCloseCount());
            } finally {
                networkPool.halt();
                writePool.halt();
            }
        });
    }

    @Test
    public void testDeferredContextsRetriedInFifoOrder() throws Exception {
        assertMemoryLeak(() -> {
            final io.questdb.std.IntList retryOrder = new io.questdb.std.IntList();
            final java.util.concurrent.atomic.AtomicBoolean busyFlag = new java.util.concurrent.atomic.AtomicBoolean(true);
            final java.util.concurrent.atomic.AtomicLong nowMillis = new java.util.concurrent.atomic.AtomicLong(1_000L);
            final io.questdb.std.ObjList<Job> capturedJobs = new io.questdb.std.ObjList<>();
            final WorkerPool networkPool = new TestWorkerPool(1) {
                @Override
                public void assign(int worker, Job job) {
                    capturedJobs.add(job);
                    super.assign(worker, job);
                }
            };
            final WorkerPool writePool = new TestWorkerPool(1);
            final DefaultLineTcpReceiverConfiguration cfg = new DefaultLineTcpReceiverConfiguration(configuration) {
                @Override
                public io.questdb.std.datetime.millitime.MillisecondClock getMillisecondClock() {
                    return nowMillis::get;
                }
            };
            final io.questdb.std.ObjList<LineTcpConnectionContext> pendingIo = new io.questdb.std.ObjList<>();
            final IODispatcher<LineTcpConnectionContext> fakeDispatcher = new IODispatcher<>() {
                @Override
                public void close() {
                }

                @Override
                public void disconnect(LineTcpConnectionContext context, int reason) {
                }

                @Override
                public int getConnectionCount() {
                    return 0;
                }

                @Override
                public int getPort() {
                    return 0;
                }

                @Override
                public boolean isListening() {
                    return true;
                }

                @Override
                public boolean processIOQueue(io.questdb.network.IORequestProcessor<LineTcpConnectionContext> processor) {
                    if (pendingIo.size() == 0) {
                        return false;
                    }
                    for (int i = 0, n = pendingIo.size(); i < n; i++) {
                        processor.onRequest(io.questdb.network.IOOperation.READ, pendingIo.getQuick(i), this);
                    }
                    pendingIo.clear();
                    return true;
                }

                @Override
                public void registerChannel(LineTcpConnectionContext context, int operation) {
                }

                @Override
                public boolean run(@org.jetbrains.annotations.NotNull Job.WorkerContext workerContext) {
                    return false;
                }
            };
            final io.questdb.std.ObjList<IODispatcher<LineTcpConnectionContext>> dispatchers = new io.questdb.std.ObjList<>();
            dispatchers.add(fakeDispatcher);
            try (LineTcpMeasurementScheduler scheduler = new LineTcpMeasurementScheduler(cfg, engine, networkPool, dispatchers, writePool);
                 LineTcpConnectionContext ctx1 = new OrderRecordingContext(cfg, scheduler, 1, busyFlag, retryOrder);
                 LineTcpConnectionContext ctx2 = new OrderRecordingContext(cfg, scheduler, 2, busyFlag, retryOrder)) {
                pendingIo.add(ctx1);
                pendingIo.add(ctx2);
                final Job netIoJob = capturedJobs.getQuick(0);
                // Pass 1: both contexts return TABLE_BUSY and enter deferredContexts in FIFO order [1, 2].
                netIoJob.run(Job.RUNNING_STATUS);
                Assert.assertEquals(0, retryOrder.size());

                // Pass 2: advance clock past TABLE_BUSY_RETRY_DELAY_MS and release busyFlag -> must retry [1, 2] FIFO.
                busyFlag.set(false);
                nowMillis.addAndGet(10L);
                netIoJob.run(Job.RUNNING_STATUS);
                Assert.assertEquals(2, retryOrder.size());
                Assert.assertEquals(1, retryOrder.getQuick(0));
                Assert.assertEquals(2, retryOrder.getQuick(1));
            } finally {
                networkPool.halt();
                writePool.halt();
            }
        });
    }

    @Test
    public void testDeferredContextsQueueFullPreservesAllRemainingContexts() throws Exception {
        // M3: ArrayDeque-backed deferredContexts must handle IO_QUEUE_FULL mid-pass without losing
        // or duplicating entries, and drain all remaining deferred contexts in O(C).
        assertMemoryLeak(() -> {
            final io.questdb.std.IntList completed = new io.questdb.std.IntList();
            final java.util.concurrent.atomic.AtomicInteger mode = new java.util.concurrent.atomic.AtomicInteger(0); // 0=busy, 1=queue_full_on_2, 2=done
            final java.util.concurrent.atomic.AtomicLong nowMillis = new java.util.concurrent.atomic.AtomicLong(1_000L);
            final io.questdb.std.ObjList<Job> capturedJobs = new io.questdb.std.ObjList<>();
            final WorkerPool networkPool = new TestWorkerPool(1) {
                @Override
                public void assign(int worker, Job job) {
                    capturedJobs.add(job);
                    super.assign(worker, job);
                }
            };
            final WorkerPool writePool = new TestWorkerPool(1);
            final DefaultLineTcpReceiverConfiguration cfg = new DefaultLineTcpReceiverConfiguration(configuration) {
                @Override
                public io.questdb.std.datetime.millitime.MillisecondClock getMillisecondClock() {
                    return nowMillis::get;
                }
            };
            final io.questdb.std.ObjList<LineTcpConnectionContext> pendingIo = new io.questdb.std.ObjList<>();
            final IODispatcher<LineTcpConnectionContext> fakeDispatcher = new IODispatcher<>() {
                @Override
                public void close() {
                }

                @Override
                public void disconnect(LineTcpConnectionContext context, int reason) {
                }

                @Override
                public int getConnectionCount() {
                    return 0;
                }

                @Override
                public int getPort() {
                    return 0;
                }

                @Override
                public boolean isListening() {
                    return true;
                }

                @Override
                public boolean processIOQueue(io.questdb.network.IORequestProcessor<LineTcpConnectionContext> processor) {
                    if (pendingIo.size() == 0) {
                        return false;
                    }
                    for (int i = 0, n = pendingIo.size(); i < n; i++) {
                        processor.onRequest(io.questdb.network.IOOperation.READ, pendingIo.getQuick(i), this);
                    }
                    pendingIo.clear();
                    return true;
                }

                @Override
                public void registerChannel(LineTcpConnectionContext context, int operation) {
                }

                @Override
                public boolean run(@org.jetbrains.annotations.NotNull Job.WorkerContext workerContext) {
                    return false;
                }
            };
            final io.questdb.std.ObjList<IODispatcher<LineTcpConnectionContext>> dispatchers = new io.questdb.std.ObjList<>();
            dispatchers.add(fakeDispatcher);
            try (LineTcpMeasurementScheduler scheduler = new LineTcpMeasurementScheduler(cfg, engine, networkPool, dispatchers, writePool);
                 LineTcpConnectionContext ctx1 = new ModeContext(cfg, scheduler, 1, mode, completed);
                 LineTcpConnectionContext ctx2 = new ModeContext(cfg, scheduler, 2, mode, completed);
                 LineTcpConnectionContext ctx3 = new ModeContext(cfg, scheduler, 3, mode, completed)) {
                pendingIo.add(ctx1);
                pendingIo.add(ctx2);
                pendingIo.add(ctx3);
                final Job netIoJob = capturedJobs.getQuick(0);

                // Pass 1: all 3 return TABLE_BUSY and enter deferredContexts [1, 2, 3].
                netIoJob.run(Job.RUNNING_STATUS);
                Assert.assertEquals(0, completed.size());

                // Pass 2: ctx1 completes, ctx2 hits QUEUE_FULL (saved to busyContext, early return), ctx3 remains queued.
                mode.set(1);
                nowMillis.addAndGet(10L);
                Assert.assertTrue(netIoJob.run(Job.RUNNING_STATUS));
                Assert.assertEquals(1, completed.size());
                Assert.assertEquals(1, completed.getQuick(0));

                // Pass 3: release queue full -> ctx2 (busyContext) completes first, then ctx3 completes; no duplicates.
                mode.set(2);
                nowMillis.addAndGet(10L);
                netIoJob.run(Job.RUNNING_STATUS);
                Assert.assertEquals(3, completed.size());
                Assert.assertEquals(1, completed.getQuick(0));
                Assert.assertEquals(2, completed.getQuick(1));
                Assert.assertEquals(3, completed.getQuick(2));
            } finally {
                networkPool.halt();
                writePool.halt();
            }
        });
    }

    private static final class ModeContext extends LineTcpConnectionContext {
        private final io.questdb.std.IntList completed;
        private final int id;
        private final java.util.concurrent.atomic.AtomicInteger mode;

        private ModeContext(
                io.questdb.cutlass.line.tcp.LineTcpReceiverConfiguration configuration,
                LineTcpMeasurementScheduler scheduler,
                int id,
                java.util.concurrent.atomic.AtomicInteger mode,
                io.questdb.std.IntList completed
        ) {
            super(configuration, scheduler);
            this.id = id;
            this.mode = mode;
            this.completed = completed;
        }

        @Override
        public IOContextResult handleIO(NetworkIOJob netIoJob) {
            final int m = mode.get();
            if (m == 0) {
                return IOContextResult.TABLE_BUSY;
            }
            if (m == 1 && id == 2) {
                return IOContextResult.QUEUE_FULL;
            }
            completed.add(id);
            return IOContextResult.NEEDS_READ;
        }

        @Override
        public boolean invalid() {
            return false;
        }
    }

    private static final class OrderRecordingContext extends LineTcpConnectionContext {
        private final java.util.concurrent.atomic.AtomicBoolean busyFlag;
        private final int id;
        private final io.questdb.std.IntList order;

        private OrderRecordingContext(
                io.questdb.cutlass.line.tcp.LineTcpReceiverConfiguration configuration,
                LineTcpMeasurementScheduler scheduler,
                int id,
                java.util.concurrent.atomic.AtomicBoolean busyFlag,
                io.questdb.std.IntList order
        ) {
            super(configuration, scheduler);
            this.id = id;
            this.busyFlag = busyFlag;
            this.order = order;
        }

        @Override
        public IOContextResult handleIO(NetworkIOJob netIoJob) {
            if (busyFlag.get()) {
                return IOContextResult.TABLE_BUSY;
            }
            order.add(id);
            return IOContextResult.NEEDS_READ;
        }

        @Override
        public boolean invalid() {
            return false;
        }
    }

    @Test
    public void testSharedPoolsUseTwoIlpJobs() throws Exception {
        assertMemoryLeak(() -> {
            assertSharedPoolsUseExpectedIlpJobs(8, 2);
            assertSharedPoolsUseExpectedIlpJobs(1, 1);
        });
    }

    private void assertSharedPoolsUseExpectedIlpJobs(int workerCount, int expectedJobCount) {
        CapturingWorkerPool networkPool = null;
        CapturingWorkerPool writePool = null;
        LineTcpMeasurementScheduler scheduler = null;
        Throwable failure = null;
        try {
            // FIBER_HOST on both pools: ILP jobs are ordinary blocking jobs, so the shared-pool
            // job count must not depend on the host pool's mode.
            networkPool = new CapturingWorkerPool("ilp-network-test", workerCount, WorkerPoolMode.FIBER_HOST);
            writePool = new CapturingWorkerPool("ilp-write-test", workerCount, WorkerPoolMode.FIBER_HOST);

            scheduler = new LineTcpMeasurementScheduler(
                    new DefaultLineTcpReceiverConfiguration(configuration),
                    engine,
                    networkPool,
                    null,
                    writePool
            );
            Assert.assertEquals(expectedJobCount, networkPool.getAssignmentCount());
            Assert.assertEquals(expectedJobCount, writePool.getAssignmentCount());
        } catch (Throwable th) {
            failure = th;
        } finally {
            failure = Misc.freeBestEffort(failure, networkPool);
            failure = Misc.freeBestEffort(failure, writePool);
            failure = Misc.freeBestEffort(failure, scheduler);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    private static final class CapturingWorkerPool extends TestWorkerPool {
        private int assignedJobCount;

        private CapturingWorkerPool(String poolName, int workerCount, WorkerPoolMode mode) {
            super(poolName, workerCount, Metrics.DISABLED, mode);
        }

        @Override
        public void assign(int worker, Job job) {
            super.assign(worker, job);
            assignedJobCount++;
        }

        private int getAssignmentCount() {
            return assignedJobCount;
        }
    }

    private static final class TrackingNetworkIOJob implements NetworkIOJob {
        private static final int MEMORY_SIZE = Long.BYTES;
        private long address = Unsafe.malloc(MEMORY_SIZE, MemoryTag.NATIVE_DEFAULT);
        private final RuntimeException cleanupFailure;
        private int closeCount;

        private TrackingNetworkIOJob(RuntimeException cleanupFailure) {
            this.cleanupFailure = cleanupFailure;
        }

        @Override
        public void addTableUpdateDetails(Utf8String tableNameUtf8, TableUpdateDetails tableUpdateDetails) {
        }

        @Override
        public void close() {
            address = Unsafe.free(address, MEMORY_SIZE, MemoryTag.NATIVE_DEFAULT);
            closeCount++;
            throw cleanupFailure;
        }

        @Override
        public TableUpdateDetails getLocalTableDetails(DirectUtf8Sequence tableNameUtf8) {
            return null;
        }

        @Override
        public Pool<SymbolCache> getSymbolCachePool() {
            return null;
        }

        @Override
        public int getWorkerId() {
            return 0;
        }

        @Override
        public void releaseWalTableDetails() {
        }

        @Override
        public boolean run(Job.WorkerContext workerContext) {
            return false;
        }

        private int getCloseCount() {
            return closeCount;
        }
    }
}
