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

package io.questdb.test.griffin.batch;

import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Unit tests for {@link BufferOwner#retainTracker(MemoryTracker)},
 * {@link BufferOwner#releaseRetainedTracker(MemoryTracker, Throwable)},
 * {@link BufferOwner#releaseWithRetainedTracker(MemoryTracker, Throwable)}, and {@link BufferOwner#tryPin()} /
 * {@link BufferOwner#unpin(Throwable)} with {@code onPin()} / {@code onUnpin()} propagation.
 */
public class BufferOwnerTrackerHandoffTest {

    @Test
    public void testReleaseRetainedTrackerFoldsPrimaryAndReleaseFailures() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final IllegalStateException primary = new IllegalStateException("primary");
            Assert.assertNull(BufferOwner.releaseRetainedTracker(null, null));
            Assert.assertSame(primary, BufferOwner.releaseRetainedTracker(null, primary));

            final RuntimeException releaseErr = new RuntimeException("release-failed");
            final StubTracker failingTracker = new StubTracker(true, releaseErr);
            try {
                Assert.assertTrue(BufferOwner.retainTracker(failingTracker));
                final Throwable returned = BufferOwner.releaseRetainedTracker(failingTracker, null);
                Assert.assertSame(releaseErr, returned);

                final Throwable folded = BufferOwner.releaseRetainedTracker(failingTracker, primary);
                Assert.assertSame(primary, folded);
                Assert.assertEquals(1, primary.getSuppressed().length);
                Assert.assertSame(releaseErr, primary.getSuppressed()[0]);
            } finally {
                failingTracker.forceDestroy();
            }
        });
    }

    @Test
    public void testReleaseWithRetainedTrackerFoldsReturnedAndThrownReleaseFailures() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // Case 1: free() returns a cleanup failure AND tracker.releaseRetained() throws.
            final RuntimeException freeReturned = new RuntimeException("free-returned");
            final RuntimeException releaseErr = new RuntimeException("tracker-release");
            final StubTracker tracker1 = new StubTracker(true, releaseErr);
            try {
                final StubOwner owner = new StubOwner(tracker1, null, freeReturned, null);
                owner.acquire();
                Assert.assertTrue(BufferOwner.retainTracker(tracker1));
                final Throwable result = owner.callReleaseWithRetainedTracker(tracker1, null);
                Assert.assertSame(freeReturned, result);
                Assert.assertEquals(1, freeReturned.getSuppressed().length);
                Assert.assertSame(releaseErr, freeReturned.getSuppressed()[0]);
                Assert.assertTrue(owner.isUnreferenced());
                Assert.assertEquals(1, tracker1.releaseRetainedCalls.get());
            } finally {
                tracker1.forceDestroy();
            }

            // Case 2: free() throws directly AND tracker.releaseRetained() throws, with a pre-existing primary failure.
            final IllegalStateException primary = new IllegalStateException("primary-error");
            final RuntimeException freeThrown = new RuntimeException("free-thrown");
            final RuntimeException releaseErr2 = new RuntimeException("tracker-release-2");
            final StubTracker tracker2 = new StubTracker(true, releaseErr2);
            try {
                final StubOwner owner = new StubOwner(tracker2, null, null, freeThrown);
                owner.acquire();
                Assert.assertTrue(BufferOwner.retainTracker(tracker2));
                final Throwable result = owner.callReleaseWithRetainedTracker(tracker2, primary);
                Assert.assertSame(primary, result);
                Assert.assertEquals(2, primary.getSuppressed().length);
                Assert.assertSame(freeThrown, primary.getSuppressed()[0]);
                Assert.assertSame(releaseErr2, primary.getSuppressed()[1]);
                Assert.assertTrue(owner.isUnreferenced());
                Assert.assertEquals(1, tracker2.releaseRetainedCalls.get());
            } finally {
                tracker2.forceDestroy();
            }
        });
    }

    @Test
    public void testRetainAndReleaseRetainedTrackerNullAndLifecycle() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Assert.assertTrue(BufferOwner.retainTracker(null));

            final StubTracker nonRetainable = new StubTracker(false, null);
            try {
                Assert.assertFalse(BufferOwner.retainTracker(nonRetainable));
            } finally {
                nonRetainable.forceDestroy();
            }

            final StubTracker tracker = new StubTracker(true, null);
            try {
                Assert.assertTrue(BufferOwner.retainTracker(tracker));
                tracker.close();
                Assert.assertFalse("tracker must stay live while retained", tracker.isDestroyed);

                Assert.assertNull(BufferOwner.releaseRetainedTracker(tracker, null));
                Assert.assertTrue("tracker must destroy after last retained release", tracker.isDestroyed);
                Assert.assertFalse("closed tracker must refuse new retains", BufferOwner.retainTracker(tracker));
            } finally {
                tracker.forceDestroy();
            }
        });
    }

    @Test
    public void testRetainAndReleaseRetainedTrackerDetachesResourceGroupAcrossThreads() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long groupBlock = Unsafe.malloc(Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
            final long processBlock = Unsafe.malloc(Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
            Vect.memset(groupBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
            Vect.memset(processBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
            Unsafe.putLongVolatile(groupBlock + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, 1L << 20);
            Unsafe.putLongVolatile(processBlock + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, 2L << 20);
            final StubTracker tracker = new StubTracker(true, null);
            tracker.attachResourceMemory(groupBlock, processBlock);
            long ptr = 0;
            final long allocBytes = 4096;
            try {
                ptr = Unsafe.malloc(allocBytes, MemoryTag.NATIVE_TABLE_READER, tracker);
                Assert.assertTrue(BufferOwner.retainTracker(tracker));
                // Match query thread teardown: detach local carrier delta and close owner reference while handoff is live.
                MemoryTracker.detachResourceMemoryCurrentThread();
                tracker.close();
                Assert.assertFalse("resource group tracker must remain open until handoff settles", tracker.isResourceClosed);

                final long addr = ptr;
                ptr = 0;
                final AtomicReference<Throwable> workerErr = new AtomicReference<>();
                final Thread worker = new Thread(() -> {
                    try {
                        Unsafe.free(addr, allocBytes, MemoryTag.NATIVE_TABLE_READER, tracker);
                        final Throwable failure = BufferOwner.releaseRetainedTracker(tracker, null);
                        if (failure != null) {
                            workerErr.set(failure);
                        }
                    } catch (Throwable th) {
                        workerErr.set(th);
                    }
                }, "tracker-handoff-worker");
                worker.start();
                worker.join(20_000);
                Assert.assertFalse("worker thread hung", worker.isAlive());
                if (workerErr.get() != null) {
                    throw new AssertionError("worker failed", workerErr.get());
                }
                Assert.assertTrue("resource memory must close on final releaseRetained", tracker.isResourceClosed);
                Assert.assertEquals(0L, Unsafe.getLongVolatile(groupBlock + Unsafe.MEMORY_TRACKER_USED_OFFSET));
                Assert.assertEquals(0L, Unsafe.getLongVolatile(processBlock + Unsafe.MEMORY_TRACKER_USED_OFFSET));
            } finally {
                if (ptr != 0) {
                    Unsafe.free(ptr, allocBytes, MemoryTag.NATIVE_TABLE_READER, tracker);
                }
                MemoryTracker.detachResourceMemoryCurrentThread();
                tracker.forceDestroy();
                Unsafe.free(groupBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
                Unsafe.free(processBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
            }
        });
    }

    @Test
    public void testTryPinPropagatesOnPinAndHandlesRefusedTracker() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // 1) Refused tracker releases owner ref cleanly and does NOT invoke onPin().
            final StubTracker refused = new StubTracker(false, null);
            try {
                final StubOwner pages = new StubOwner(refused, null, null, null);
                final StubOwner top = new StubOwner(refused, pages, null, null);
                pages.acquire();
                top.acquire();
                Assert.assertFalse(top.tryPin());
                Assert.assertNull(top.pin());
                Assert.assertEquals(0, top.onPinCalls.get());
                Assert.assertEquals(0, pages.onPinCalls.get());
                Assert.assertEquals(0, top.onUnpinCalls.get());
                Assert.assertEquals(0, pages.onUnpinCalls.get());
                Assert.assertFalse(top.isShared());
                Assert.assertNull(top.release(null));
                Assert.assertNull(pages.release(null));
            } finally {
                refused.forceDestroy();
            }

            // 2) Accepted tracker invokes onPin()/onUnpin() down the getPages() chain; unpin() releases owner and tracker.
            final StubTracker live = new StubTracker(true, null);
            try {
                final StubOwner leafPages = new StubOwner(live, null, null, null);
                final StubOwner midPages = new StubOwner(live, leafPages, null, null);
                final StubOwner top = new StubOwner(live, midPages, null, null);
                leafPages.acquire();
                midPages.acquire();
                top.acquire();

                try (QuietCloseable pin = top.pin()) {
                    Assert.assertNotNull(pin);
                    Assert.assertEquals(1, top.onPinCalls.get());
                    Assert.assertEquals(1, midPages.onPinCalls.get());
                    Assert.assertEquals(1, leafPages.onPinCalls.get());
                    Assert.assertEquals(0, top.onUnpinCalls.get());
                    Assert.assertTrue(top.isShared());
                    // Writer releases its reference while pin is open; owner stays alive until pin closes.
                    Assert.assertNull(top.release(null));
                    Assert.assertFalse(top.isUnreferenced());
                    live.close();
                    Assert.assertFalse(live.isDestroyed);
                }
                Assert.assertEquals(1, top.onUnpinCalls.get());
                Assert.assertEquals(1, midPages.onUnpinCalls.get());
                Assert.assertEquals(1, leafPages.onUnpinCalls.get());
                Assert.assertTrue(top.isUnreferenced());
                Assert.assertTrue(live.isDestroyed);
                Assert.assertNull(midPages.release(null));
                Assert.assertNull(leafPages.release(null));
            } finally {
                live.forceDestroy();
            }

            // 3) Null tracker tryPin/unpin succeeds cleanly and propagates onPin()/onUnpin().
            final StubOwner pages = new StubOwner(null, null, null, null);
            final StubOwner top = new StubOwner(null, pages, null, null);
            pages.acquire();
            top.acquire();
            Assert.assertTrue(top.tryPin());
            Assert.assertEquals(1, top.onPinCalls.get());
            Assert.assertEquals(1, pages.onPinCalls.get());
            Assert.assertNull(top.unpin(null));
            Assert.assertEquals(1, top.onUnpinCalls.get());
            Assert.assertEquals(1, pages.onUnpinCalls.get());
            Assert.assertNull(top.release(null));
            Assert.assertNull(pages.release(null));

            // 4) OutputsAllocation.onPin()/onUnpin() propagate through source and handle source == null cleanly.
            final BufferPool pool = new BufferPool();
            final StubTracker poolTracker = new StubTracker(true, null);
            try {
                pool.open(poolTracker);
                final StubOwner underlyingPages = new StubOwner(poolTracker, null, null, null);
                final StubOwner sourceOwner = new StubOwner(poolTracker, underlyingPages, null, null);
                underlyingPages.acquire();
                sourceOwner.acquire();

                final NativeOutputs outputsWithSource = pool.takeOutputs(NativeOutputs.Kind.VALUES);
                outputsWithSource.setSource(sourceOwner);
                try (QuietCloseable pin = outputsWithSource.allocation.pin()) {
                    Assert.assertNotNull(pin);
                    Assert.assertEquals(1, sourceOwner.onPinCalls.get());
                    Assert.assertEquals(1, underlyingPages.onPinCalls.get());
                    Assert.assertEquals(0, sourceOwner.onUnpinCalls.get());
                    Assert.assertEquals(0, underlyingPages.onUnpinCalls.get());
                }
                Assert.assertEquals(1, sourceOwner.onUnpinCalls.get());
                Assert.assertEquals(1, underlyingPages.onUnpinCalls.get());
                Assert.assertNull(outputsWithSource.allocation.release(null));

                final NativeOutputs outputsWithoutSource = pool.takeOutputs(NativeOutputs.Kind.VALUES);
                try (QuietCloseable pin = outputsWithoutSource.allocation.pin()) {
                    Assert.assertNotNull(pin);
                }
                Assert.assertNull(outputsWithoutSource.allocation.release(null));

                Assert.assertNull(pool.release(null));
                Assert.assertNull(sourceOwner.release(null));
                Assert.assertNull(underlyingPages.release(null));
                poolTracker.close();
                Assert.assertTrue("pool tracker must destroy after all pins close", poolTracker.isDestroyed);
            } finally {
                poolTracker.forceDestroy();
            }
        });
    }

    @Test
    public void testTryPinReleasesOwnerAndTrackerWhenOnPinOrOnUnpinThrows() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // 1) onPin() throws: tryPin() must release both owner ref and retained tracker ref, then rethrow.
            final RuntimeException onPinErr = new RuntimeException("onPin-failed");
            final StubTracker tracker1 = new StubTracker(true, null);
            try {
                final StubOwner owner = new StubOwner(tracker1, null, null, null, onPinErr, null);
                owner.acquire();
                final RuntimeException thrown = Assert.assertThrows(RuntimeException.class, owner::tryPin);
                Assert.assertSame(onPinErr, thrown);
                Assert.assertFalse("owner reference leaked on onPin() failure", owner.isShared());
                Assert.assertEquals(1, tracker1.releaseRetainedCalls.get());
                Assert.assertNull(owner.release(null));
                tracker1.close();
                Assert.assertTrue("retained tracker leaked on onPin() failure", tracker1.isDestroyed);
            } finally {
                tracker1.forceDestroy();
            }

            // 2) onPin() throws AND tracker.releaseRetained() throws: release failure folds onto onPin() error.
            final RuntimeException onPinErr2 = new RuntimeException("onPin-failed-2");
            final RuntimeException releaseErr = new RuntimeException("tracker-release-failed");
            final StubTracker tracker2 = new StubTracker(true, releaseErr);
            try {
                final StubOwner owner = new StubOwner(tracker2, null, null, null, onPinErr2, null);
                owner.acquire();
                final RuntimeException thrown = Assert.assertThrows(RuntimeException.class, owner::tryPin);
                Assert.assertSame(onPinErr2, thrown);
                Assert.assertEquals(1, onPinErr2.getSuppressed().length);
                Assert.assertSame(releaseErr, onPinErr2.getSuppressed()[0]);
                Assert.assertFalse(owner.isShared());
                Assert.assertNull(owner.release(null));
            } finally {
                tracker2.forceDestroy();
            }

            // 3) onUnpin() throws: unpin() still releases owner and tracker, folding onUnpin() error onto primary.
            final IllegalStateException primary = new IllegalStateException("primary-unpin");
            final RuntimeException onUnpinErr = new RuntimeException("onUnpin-failed");
            final StubTracker tracker3 = new StubTracker(true, null);
            try {
                final StubOwner owner = new StubOwner(tracker3, null, null, null, null, onUnpinErr);
                owner.acquire();
                Assert.assertTrue(owner.tryPin());
                final Throwable result = owner.unpin(primary);
                Assert.assertSame(primary, result);
                Assert.assertEquals(1, primary.getSuppressed().length);
                Assert.assertSame(onUnpinErr, primary.getSuppressed()[0]);
                Assert.assertFalse(owner.isShared());
                Assert.assertNull(owner.release(null));
                tracker3.close();
                Assert.assertTrue("tracker must destroy after failing onUnpin()", tracker3.isDestroyed);
            } finally {
                tracker3.forceDestroy();
            }
        });
    }

    private static final class StubOwner extends BufferOwner {
        private final @Nullable Throwable freeReturned;
        private final @Nullable RuntimeException freeThrown;
        private final AtomicInteger onPinCalls = new AtomicInteger();
        private final @Nullable RuntimeException onPinThrown;
        private final AtomicInteger onUnpinCalls = new AtomicInteger();
        private final @Nullable RuntimeException onUnpinThrown;
        private final @Nullable BufferOwner pages;
        private final @Nullable MemoryTracker tracker;

        private StubOwner(
                @Nullable MemoryTracker tracker,
                @Nullable BufferOwner pages,
                @Nullable Throwable freeReturned,
                @Nullable RuntimeException freeThrown
        ) {
            this(tracker, pages, freeReturned, freeThrown, null, null);
        }

        private StubOwner(
                @Nullable MemoryTracker tracker,
                @Nullable BufferOwner pages,
                @Nullable Throwable freeReturned,
                @Nullable RuntimeException freeThrown,
                @Nullable RuntimeException onPinThrown,
                @Nullable RuntimeException onUnpinThrown
        ) {
            this.tracker = tracker;
            this.pages = pages;
            this.freeReturned = freeReturned;
            this.freeThrown = freeThrown;
            this.onPinThrown = onPinThrown;
            this.onUnpinThrown = onUnpinThrown;
        }

        @Override
        public long getCapacity() {
            return 0;
        }

        @Override
        public @Nullable BufferOwner getPages() {
            return pages;
        }

        @Nullable Throwable callReleaseWithRetainedTracker(@Nullable MemoryTracker retained, @Nullable Throwable failure) {
            return releaseWithRetainedTracker(retained, failure);
        }

        @Override
        protected @Nullable Throwable free(@Nullable Throwable failure) {
            if (freeThrown != null) {
                throw freeThrown;
            }
            if (freeReturned != null) {
                return failure == null ? freeReturned : Misc.foldCleanupFailure(failure, freeReturned);
            }
            return failure;
        }

        @Override
        protected @Nullable MemoryTracker getMemoryTracker() {
            return tracker;
        }

        @Override
        protected void onPin() {
            onPinCalls.incrementAndGet();
            if (onPinThrown != null) {
                throw onPinThrown;
            }
            super.onPin();
        }

        @Override
        protected void onUnpin() {
            onUnpinCalls.incrementAndGet();
            if (onUnpinThrown != null) {
                throw onUnpinThrown;
            }
            super.onUnpin();
        }
    }

    private static final class StubTracker extends MemoryTracker {
        private final boolean isRetainable;
        private final @Nullable RuntimeException releaseFailure;
        private final AtomicInteger releaseRetainedCalls = new AtomicInteger();
        private boolean hasResourceMemory;
        private boolean isDestroyed;
        private boolean isOwnerClosed;
        private boolean isResourceClosed;
        private int references = 1;

        private StubTracker(boolean isRetainable, @Nullable RuntimeException releaseFailure) {
            this.isRetainable = isRetainable;
            this.releaseFailure = releaseFailure;
        }

        @Override
        public synchronized void close() {
            if (!isOwnerClosed) {
                isOwnerClosed = true;
                releaseRef();
            }
        }

        @Override
        public long getQueryId() {
            return 1L;
        }

        @Override
        public MemoryTrackerWorkload getWorkload() {
            return MemoryTrackerWorkload.QUERY;
        }

        @Override
        public synchronized void releaseRetained() {
            releaseRetainedCalls.incrementAndGet();
            if (releaseFailure != null) {
                throw releaseFailure;
            }
            if (references <= (isOwnerClosed ? 0 : 1)) {
                throw new IllegalStateException("no retained reference");
            }
            releaseRef();
        }

        @Override
        public synchronized boolean tryRetain() {
            if (!isRetainable || references == 0) {
                return false;
            }
            references++;
            return true;
        }

        void attachResourceMemory(long groupBlock, long processBlock) {
            hasResourceMemory = true;
            configureResourceMemory(groupBlock, processBlock);
        }

        private synchronized void forceDestroy() {
            if (hasResourceMemory && !isResourceClosed) {
                try {
                    closeResourceMemory();
                } finally {
                    clearResourceMemory();
                    isResourceClosed = true;
                }
            }
            if (!isDestroyed && nativeAddress() != 0) {
                destroyNativeBlock();
                isDestroyed = true;
            }
        }

        private void releaseRef() {
            if (--references == 0) {
                if (hasResourceMemory && !isResourceClosed) {
                    try {
                        closeResourceMemory();
                    } finally {
                        clearResourceMemory();
                        isResourceClosed = true;
                    }
                }
                if (!isDestroyed && nativeAddress() != 0) {
                    destroyNativeBlock();
                    isDestroyed = true;
                }
            }
        }
    }
}
