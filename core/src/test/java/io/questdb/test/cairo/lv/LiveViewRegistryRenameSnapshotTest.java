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

package io.questdb.test.cairo.lv;

import io.questdb.cairo.CairoError;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.lv.LiveViewCheckpointOutputUniqueness;
import io.questdb.cairo.lv.LiveViewDefinition;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRegistry;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/**
 * {@link LiveViewRegistry#renameView} re-keys {@code viewsByName} with a
 * {@code remove(oldName)} / {@code put(newName)} pair. Both branches hold the registry monitor
 * across the {@code remove}, token/name update, {@code put}, and {@code republishViews()} sequence
 * (inside the base-table fan-out write lock for non-stub views), so a concurrent registration or
 * removal on another base table can never rebuild {@code allViews} inside the gap and publish a
 * snapshot omitting the renamed instance.
 * <p>
 * These are narrow registry unit tests: they allocate no native memory, so they need no
 * {@code assertMemoryLeak()} (matching the other narrow tests in this package). The interleaving is
 * forced with latches through {@link LiveViewInstance#updateToken}, which {@code renameView} calls
 * inside the gap in both of its branches - no test-only hook is added to production code.
 */
public class LiveViewRegistryRenameSnapshotTest {

    @Test
    public void testClearAndDiscardSuspendedRepairsContinueWhenViewThrows() {
        // When one LiveViewInstance throws CairoError during discardSuspendedRepairs() or clear(),
        // LiveViewRegistry must still process every remaining view and clear its maps before rethrowing.
        final LiveViewRegistry registry = new LiveViewRegistry();
        final TestInstance first = new TestInstance(definitionOf("lv_throw_1", "base_a"), tokenOf("lv_throw_1", 101), null);
        final TestInstance second = new TestInstance(definitionOf("lv_throw_2", "base_b"), tokenOf("lv_throw_2", 102), null);
        first.throwOnDiscard = true;
        first.throwNonErrorOnClose = true;
        second.throwOnClose = true;
        registry.registerView(first);
        registry.registerView(second);

        try {
            registry.discardSuspendedRepairs();
            Assert.fail("expected CairoError from discardSuspendedRepairs()");
        } catch (CairoError expected) {
            Assert.assertTrue(expected.getMessage().contains("injected discard failure"));
        }
        Assert.assertTrue("first view discard must have run", first.hasBeenDiscarded);
        Assert.assertTrue("second view discard must still run after first throws", second.hasBeenDiscarded);

        try {
            registry.clear();
            Assert.fail("expected CairoError from clear()");
        } catch (CairoError expected) {
            Assert.assertTrue(expected.getMessage().contains("injected close failure"));
            Assert.assertEquals("earlier non-Error failure must be attached as suppressed", 1, expected.getSuppressed().length);
            Assert.assertTrue(expected.getSuppressed()[0].getMessage().contains("injected non-error close failure"));
        }
        Assert.assertTrue("first view close must have run", first.hasBeenClosed());
        Assert.assertTrue("second view close must still run after first throws", second.hasBeenClosed());
        Assert.assertNull("viewsByName must be cleared even when a view close throws", registry.getViewInstance("lv_throw_1"));
        Assert.assertNull("viewsByName must be cleared even when a view close throws", registry.getViewInstance("lv_throw_2"));
        final ObjList<LiveViewInstance> remaining = new ObjList<>();
        registry.getViews(remaining);
        Assert.assertEquals("allViews snapshot must be empty after clear()", 0, remaining.size());
    }

    @Test
    public void testConcurrentRegisterDuringRenameGapKeepsViewInSnapshot() throws Exception {
        final LiveViewRegistry registry = new LiveViewRegistry();
        final CountDownLatch inGap = new CountDownLatch(1);
        final CountDownLatch releaseRename = new CountDownLatch(1);
        final AtomicReference<Throwable> renameError = new AtomicReference<>();
        final AtomicReference<Throwable> mutatorError = new AtomicReference<>();

        final TableToken pendingToken = tokenOf("lv_pending", 1);
        final TestInstance renamed = new TestInstance(
                definitionOf("lv_pending", "base_a"),
                pendingToken,
                () -> {
                    inGap.countDown();
                    awaitLatch(releaseRename, "release of renameView");
                }
        );
        registry.registerView(renamed);

        // A second view over a DIFFERENT base table. registerView takes that base table's DepList
        // write lock, not the renamed view's, so it reaches republishViews() while renameView is
        // parked in the remove/put gap and must block on the registry monitor instead of publishing
        // a torn allViews snapshot missing the renamed view.
        final TestInstance other = new TestInstance(definitionOf("lv_other", "base_b"), tokenOf("lv_other", 2), null);

        final Thread renamer = startRenamer(registry, "lv_pending", pendingToken.renamed("lv"), renameError);
        awaitLatch(inGap, "the rename to reach the remove/put gap");

        final CountDownLatch mutatorDone = new CountDownLatch(1);
        final Thread mutator = new Thread(() -> {
            try {
                registry.registerView(other);
            } catch (Throwable th) {
                mutatorError.set(th);
            } finally {
                mutatorDone.countDown();
            }
        }, "lv-other-register");
        mutator.start();

        // Wait until the concurrent mutator has inserted into viewsByName and blocked on
        // republishViews()'s monitor, then assert allViews STILL includes renamed.
        awaitBlockedOnRepublish(mutator, () -> registry.getViewInstance("lv_other") == other);
        final ObjList<LiveViewInstance> midGapSink = new ObjList<>();
        registry.getViews(midGapSink);
        Assert.assertTrue(
                "allViews must never omit the renamed view while renameView is in the remove/put gap",
                hasInstance(midGapSink, renamed)
        );
        Assert.assertFalse("republishViews must wait for renameView to finish", mutatorDone.await(20, TimeUnit.MILLISECONDS));

        releaseRename.countDown();
        renamer.join(TimeUnit.SECONDS.toMillis(30));
        mutator.join(TimeUnit.SECONDS.toMillis(30));

        Assert.assertNull("the rename must not fail", renameError.get());
        Assert.assertNull("the concurrent register must not fail", mutatorError.get());
        Assert.assertFalse("the rename thread must finish", renamer.isAlive());
        Assert.assertFalse("the concurrent register thread must finish", mutator.isAlive());
        Assert.assertSame("the rename must re-key the name map", renamed, registry.getViewInstance("lv"));

        final ObjList<LiveViewInstance> sink = new ObjList<>();
        // getViews is exactly what live_views() reads - LiveViewsFunctionFactory.
        registry.getViews(sink);
        Assert.assertTrue(
                "the renamed view must survive a concurrent republish in the live_views() snapshot",
                hasInstance(sink, renamed)
        );
        Assert.assertTrue(hasInstance(sink, other));
        Assert.assertEquals(2, sink.size());

        // getShardedViews is the refresh pool's idle-scan surface - LiveViewRefreshJob.
        registry.getShardedViews(sink, 0, 1);
        Assert.assertTrue("the renamed view must stay in the idle-scan shard", hasInstance(sink, renamed));

        // clear() frees instances by walking allViews, so a view missing from the snapshot is one
        // engine teardown never closes.
        registry.clear();
        Assert.assertTrue("engine teardown must free the renamed view", renamed.hasBeenClosed());
        Assert.assertTrue("engine teardown must free the other view", other.hasBeenClosed());
    }

    @Test
    public void testConcurrentRemoveDuringRenameGapKeepsViewInSnapshot() throws Exception {
        final LiveViewRegistry registry = new LiveViewRegistry();
        final CountDownLatch inGap = new CountDownLatch(1);
        final CountDownLatch releaseRename = new CountDownLatch(1);
        final AtomicReference<Throwable> renameError = new AtomicReference<>();
        final AtomicReference<Throwable> mutatorError = new AtomicReference<>();

        final TableToken pendingToken = tokenOf("lv_pending", 1);
        final TestInstance renamed = new TestInstance(
                definitionOf("lv_pending", "base_a"),
                pendingToken,
                () -> {
                    inGap.countDown();
                    awaitLatch(releaseRename, "release of renameView");
                }
        );
        final TestInstance doomed = new TestInstance(definitionOf("lv_doomed", "base_b"), tokenOf("lv_doomed", 2), null);
        registry.registerView(renamed);
        registry.registerView(doomed);

        final Thread renamer = startRenamer(registry, "lv_pending", pendingToken.renamed("lv"), renameError);
        awaitLatch(inGap, "the rename to reach the remove/put gap");

        final Thread mutator = new Thread(() -> {
            try {
                // The DROP path's republish, on an unrelated base table.
                Assert.assertSame(doomed, registry.removeView("lv_doomed"));
            } catch (Throwable th) {
                mutatorError.set(th);
            }
        }, "lv-other-remove");
        mutator.start();

        awaitBlockedOnRepublish(mutator, () -> registry.getViewInstance("lv_doomed") == null);
        final ObjList<LiveViewInstance> midGapSink = new ObjList<>();
        registry.getViews(midGapSink);
        Assert.assertTrue(
                "allViews must never omit the renamed view while a concurrent DROP on another base waits on republish",
                hasInstance(midGapSink, renamed)
        );

        releaseRename.countDown();
        renamer.join(TimeUnit.SECONDS.toMillis(30));
        mutator.join(TimeUnit.SECONDS.toMillis(30));

        Assert.assertNull("the rename must not fail", renameError.get());
        Assert.assertNull("the concurrent remove must not fail", mutatorError.get());
        Assert.assertSame("the rename must re-key the name map", renamed, registry.getViewInstance("lv"));

        final ObjList<LiveViewInstance> sink = new ObjList<>();
        registry.getViews(sink);
        Assert.assertTrue("a concurrent DROP must not evict the renamed view", hasInstance(sink, renamed));
        Assert.assertFalse("the dropped view must be gone", hasInstance(sink, doomed));
        Assert.assertEquals(1, sink.size());

        registry.clear();
        Assert.assertTrue("engine teardown must free the renamed view", renamed.hasBeenClosed());
    }

    @Test
    public void testConcurrentRenameUnrelatedBaseMutatorAndDropNeverOmitsOrStrandsInstance() throws Exception {
        // Part 1: deterministic latch-driven interleaving of renameView on base B1 + unrelated
        // registerView on base B2 + drop on base B1 (mirroring WalEvents.dropTable's findByDir +
        // markAsDropped + removeView retry loop + close).
        final LiveViewRegistry registry = new LiveViewRegistry();
        final CountDownLatch inGap = new CountDownLatch(1);
        final CountDownLatch releaseRename = new CountDownLatch(1);
        final AtomicReference<Throwable> renameError = new AtomicReference<>();
        final AtomicReference<Throwable> b2Error = new AtomicReference<>();
        final AtomicReference<Throwable> dropError = new AtomicReference<>();

        final TableToken pendingToken = tokenOf("lv_b1_pending", 1);
        final TestInstance renamed = new TestInstance(
                definitionOf("lv_b1_pending", "base_1"),
                pendingToken,
                () -> {
                    inGap.countDown();
                    awaitLatch(releaseRename, "release of B1 renameView");
                }
        );
        final TestInstance otherB2 = new TestInstance(definitionOf("lv_b2", "base_2"), tokenOf("lv_b2", 2), null);
        registry.registerView(renamed);

        final Thread renamer = startRenamer(registry, "lv_b1_pending", pendingToken.renamed("lv_b1_final"), renameError);
        awaitLatch(inGap, "B1 renameView to reach the remove/put gap");

        // Unrelated base B2 mutator enters republishViews() while B1 renameView is in the gap.
        final Thread b2Mutator = new Thread(() -> {
            try {
                registry.registerView(otherB2);
            } catch (Throwable th) {
                b2Error.set(th);
            }
        }, "lv-b2-register");
        b2Mutator.start();
        awaitBlockedOnRepublish(b2Mutator, () -> registry.getViewInstance("lv_b2") == otherB2);

        // Drop thread on B1 mirrors WalEvents.dropTable: look up by name/dir (via allViews),
        // mark dropped, then spin removeView(instance.getLiveViewToken().getTableName(), instance)
        // until removed or no longer found in allViews, then close.
        final CountDownLatch dropFoundAndMarked = new CountDownLatch(1);
        final Thread dropper = new Thread(() -> {
            try {
                final LiveViewInstance found = findLiveViewInstanceByDir(registry, pendingToken);
                Assert.assertSame(
                        "findLiveViewInstance must find the instance in allViews during the rename gap",
                        renamed,
                        found
                );
                found.markAsDropped();
                dropFoundAndMarked.countDown();
                while (!registry.removeView(found.getLiveViewToken().getTableName(), found)) {
                    if (findLiveViewInstanceByDir(registry, pendingToken) != found) {
                        break;
                    }
                    Os.pause();
                }
                found.close();
            } catch (Throwable th) {
                dropError.set(th);
            }
        }, "lv-b1-drop");
        dropper.start();

        awaitLatch(dropFoundAndMarked, "drop thread to find and mark the instance during the gap");
        releaseRename.countDown();

        renamer.join(TimeUnit.SECONDS.toMillis(30));
        b2Mutator.join(TimeUnit.SECONDS.toMillis(30));
        dropper.join(TimeUnit.SECONDS.toMillis(30));

        Assert.assertNull("rename must not fail", renameError.get());
        Assert.assertNull("B2 mutator must not fail", b2Error.get());
        Assert.assertNull("drop must not fail", dropError.get());
        Assert.assertTrue("dropped instance must be marked dropped", renamed.isDropped());
        Assert.assertTrue("dropped instance must be closed", renamed.hasBeenClosed());
        Assert.assertNull("old name must not remain in viewsByName", registry.getViewInstance("lv_b1_pending"));
        Assert.assertNull("closed instance must never be stranded under newName", registry.getViewInstance("lv_b1_final"));

        final ObjList<LiveViewInstance> sink = new ObjList<>();
        registry.getViews(sink);
        Assert.assertFalse("closed instance must not remain in allViews", hasInstance(sink, renamed));
        Assert.assertTrue("unrelated B2 view must remain in allViews", hasInstance(sink, otherB2));
        registry.getViewsForBaseTable("base_1", sink);
        Assert.assertEquals("B1 fan-out list must be empty", 0, sink.size());
        registry.clear();

        // Part 2: concurrent stress with rename on B1 + continuous register/remove on B2 + drop on B1.
        final LiveViewRegistry stressRegistry = new LiveViewRegistry();
        final AtomicBoolean stopB2 = new AtomicBoolean();
        final AtomicReference<Throwable> stressB2Error = new AtomicReference<>();
        final Thread b2Churn = new Thread(() -> {
            try {
                int seq = 0;
                while (!stopB2.get()) {
                    final String name = "lv_b2_churn_" + (seq & 7);
                    final TestInstance inst = new TestInstance(
                            definitionOf(name, "base_2"),
                            tokenOf(name, 10_000 + (seq++ & 7)),
                            null
                    );
                    stressRegistry.registerView(inst);
                    stressRegistry.removeView(name, inst);
                }
            } catch (Throwable th) {
                stressB2Error.set(th);
            }
        }, "lv-b2-churn");
        b2Churn.start();
        try {
            for (int i = 0; i < 100; i++) {
                final int iter = i;
                final String oldName = "lv_b1_old_" + iter;
                final String newName = "lv_b1_new_" + iter;
                final TableToken tok = tokenOf(oldName, 100 + iter);
                final TestInstance inst = new TestInstance(definitionOf(oldName, "base_1"), tok, null);
                stressRegistry.registerView(inst);

                final CyclicBarrier start = new CyclicBarrier(2);
                final AtomicReference<Throwable> rErr = new AtomicReference<>();
                final AtomicReference<Throwable> dErr = new AtomicReference<>();
                final Thread rThread = new Thread(() -> {
                    try {
                        start.await(30, TimeUnit.SECONDS);
                        stressRegistry.renameView(oldName, tok.renamed(newName));
                    } catch (Throwable th) {
                        rErr.set(th);
                    }
                });
                final Thread dThread = new Thread(() -> {
                    try {
                        start.await(30, TimeUnit.SECONDS);
                        final LiveViewInstance found = findLiveViewInstanceByDir(stressRegistry, tok);
                        Assert.assertSame("allViews must never omit live instance [iter=" + iter + ']', inst, found);
                        found.markAsDropped();
                        while (!stressRegistry.removeView(found.getLiveViewToken().getTableName(), found)) {
                            if (findLiveViewInstanceByDir(stressRegistry, tok) != found) {
                                break;
                            }
                            Os.pause();
                        }
                        found.close();
                    } catch (Throwable th) {
                        dErr.set(th);
                    }
                });
                rThread.start();
                dThread.start();
                rThread.join(TimeUnit.SECONDS.toMillis(30));
                dThread.join(TimeUnit.SECONDS.toMillis(30));

                Assert.assertNull("iter " + i + " rename failed", rErr.get());
                Assert.assertNull("iter " + i + " drop failed", dErr.get());
                Assert.assertTrue("iter " + i + " must be closed", inst.hasBeenClosed());
                Assert.assertNull("iter " + i + " oldName stranded", stressRegistry.getViewInstance(oldName));
                Assert.assertNull("iter " + i + " newName stranded", stressRegistry.getViewInstance(newName));
                stressRegistry.getViews(sink);
                Assert.assertFalse("iter " + i + " stranded in allViews", hasInstance(sink, inst));
            }
        } finally {
            stopB2.set(true);
            b2Churn.join(TimeUnit.SECONDS.toMillis(30));
            stressRegistry.clear();
        }
        Assert.assertNull("B2 churn thread must not fail", stressB2Error.get());
    }

    @Test
    public void testConcurrentStubRegisterDuringStubRenameGapKeepsViewInSnapshot() throws Exception {
        final LiveViewRegistry registry = new LiveViewRegistry();
        final CountDownLatch inGap = new CountDownLatch(1);
        final CountDownLatch releaseRename = new CountDownLatch(1);
        final AtomicReference<Throwable> renameError = new AtomicReference<>();
        final AtomicReference<Throwable> mutatorError = new AtomicReference<>();

        // A definition-less load-failure stub takes renameView's early-return branch, which holds
        // synchronized (this) across the remove/put/republishViews sequence so no concurrent
        // republishViews() can observe the gap.
        final TableToken pendingToken = tokenOf("lv_stub_pending", 1);
        final TestInstance renamed = new TestInstance(
                pendingToken,
                () -> {
                    inGap.countDown();
                    awaitLatch(releaseRename, "release of stub renameView");
                }
        );
        registry.registerStubView(renamed);

        final TestInstance other = new TestInstance(tokenOf("lv_stub_other", 2), null);

        final Thread renamer = startRenamer(registry, "lv_stub_pending", pendingToken.renamed("lv_stub"), renameError);
        awaitLatch(inGap, "the stub rename to reach the remove/put gap");

        final Thread mutator = new Thread(() -> {
            try {
                registry.registerStubView(other);
            } catch (Throwable th) {
                mutatorError.set(th);
            }
        }, "lv-stub-other-register");
        mutator.start();

        awaitBlockedOnRepublish(mutator, () -> registry.getViewInstance("lv_stub_other") == other);
        final ObjList<LiveViewInstance> midGapSink = new ObjList<>();
        registry.getViews(midGapSink);
        Assert.assertTrue("allViews must never omit the renamed stub during the gap", hasInstance(midGapSink, renamed));

        releaseRename.countDown();
        renamer.join(TimeUnit.SECONDS.toMillis(30));
        mutator.join(TimeUnit.SECONDS.toMillis(30));

        Assert.assertNull("the rename must not fail", renameError.get());
        Assert.assertNull("the concurrent stub register must not fail", mutatorError.get());
        Assert.assertSame("the stub rename must re-key the name map", renamed, registry.getViewInstance("lv_stub"));
        Assert.assertNull("the pending name must be dead", registry.getViewInstance("lv_stub_pending"));

        final ObjList<LiveViewInstance> sink = new ObjList<>();
        registry.getViews(sink);
        Assert.assertTrue("the renamed stub must survive a concurrent republish", hasInstance(sink, renamed));
        Assert.assertTrue(hasInstance(sink, other));
        Assert.assertEquals(2, sink.size());

        registry.clear();
        Assert.assertTrue("engine teardown must free the renamed stub", renamed.hasBeenClosed());
        Assert.assertTrue("engine teardown must free the other stub", other.hasBeenClosed());
    }

    @Test
    public void testRenameRefusesDroppedInstanceStillInNameMapAcrossAllBranches() {
        // Kills mutations removing any of the three instance.isDropped() checks in renameView
        // (fast path before getDefinition(), stub synchronized re-check, and non-stub synchronized re-check)
        // when markAsDropped() runs before removeView() removes the old name from viewsByName.
        final LiveViewRegistry registry = new LiveViewRegistry();

        // 1. Pre-dropped non-stub instance still present in viewsByName (fast path + non-stub re-check).
        final TableToken preDroppedTok = tokenOf("lv_predropped", 1);
        final TestInstance preDropped = new TestInstance(definitionOf("lv_predropped", "base_drop"), preDroppedTok, null);
        registry.registerView(preDropped);
        preDropped.markAsDropped();
        preDropped.resetGetDefinitionCalled();
        Assert.assertNull(
                "renameView must refuse an already-dropped view still in viewsByName",
                registry.renameView("lv_predropped", preDroppedTok.renamed("lv_predropped_new"))
        );
        Assert.assertFalse(
                "fast-path isDropped() check must short-circuit before getDefinition()",
                preDropped.wasGetDefinitionCalled()
        );
        Assert.assertNull(registry.getViewInstance("lv_predropped_new"));
        Assert.assertSame(preDropped, registry.getViewInstance("lv_predropped"));

        // 2. Normal view marked dropped AFTER fast-path isDropped() check but BEFORE synchronized re-check
        //    (hooked inside getDefinition(), mirroring WalEvents.dropTable between markAsDropped and removeView).
        final TableToken racingTok = tokenOf("lv_racing_drop", 2);
        final TestInstance racingView = new TestInstance(definitionOf("lv_racing_drop", "base_drop"), racingTok, null);
        racingView.dropOnGetDefinition();
        registry.registerView(racingView);
        Assert.assertNull(
                "renameView must refuse a non-stub view marked dropped before acquiring locks",
                registry.renameView("lv_racing_drop", racingTok.renamed("lv_racing_drop_new"))
        );
        Assert.assertTrue(racingView.isDropped());
        Assert.assertNull("dropped view must not be moved to newName", registry.getViewInstance("lv_racing_drop_new"));
        Assert.assertSame(racingView, registry.getViewInstance("lv_racing_drop"));
        Assert.assertEquals("lv_racing_drop", racingView.getLiveViewToken().getTableName());

        // 3. Definition-less stub marked dropped AFTER fast-path isDropped() check but BEFORE stub synchronized re-check.
        final TableToken racingStubTok = tokenOf("lv_racing_stub_drop", 3);
        final TestInstance racingStub = new TestInstance(racingStubTok, null);
        racingStub.dropOnGetDefinition();
        registry.registerStubView(racingStub);
        Assert.assertNull(
                "renameView must refuse a stub view marked dropped before acquiring monitor",
                registry.renameView("lv_racing_stub_drop", racingStubTok.renamed("lv_racing_stub_drop_new"))
        );
        Assert.assertTrue(racingStub.isDropped());
        Assert.assertNull("dropped stub must not be moved to newName", registry.getViewInstance("lv_racing_stub_drop_new"));
        Assert.assertSame(racingStub, registry.getViewInstance("lv_racing_stub_drop"));
        Assert.assertEquals("lv_racing_stub_drop", racingStub.getLiveViewToken().getTableName());

        registry.clear();
    }

    @Test
    public void testSingleThreadedRenameKeepsSnapshotConsistentWithNameMap() {
        // The uncontended baseline the old reasoning covered: it must keep working.
        final LiveViewRegistry registry = new LiveViewRegistry();
        final TableToken pendingToken = tokenOf("lv_pending", 1);
        final TestInstance instance = new TestInstance(definitionOf("lv_pending", "base_a"), pendingToken, null);
        registry.registerView(instance);

        Assert.assertSame(instance, registry.renameView("lv_pending", pendingToken.renamed("lv")));

        final ObjList<LiveViewInstance> sink = new ObjList<>();
        registry.getViews(sink);
        Assert.assertEquals(1, sink.size());
        Assert.assertSame(instance, sink.getQuick(0));
        Assert.assertSame(instance, registry.getViewInstance("lv"));
        Assert.assertNull(registry.getViewInstance("lv_pending"));
        Assert.assertEquals("lv", instance.getDefinition().getViewName());
        Assert.assertEquals("lv", instance.getLiveViewToken().getTableName());

        registry.clear();
        Assert.assertTrue(instance.hasBeenClosed());
    }

    private static void awaitBlockedOnRepublish(Thread mutator, BooleanSupplier mapUpdated) {
        final long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
        while (!mapUpdated.getAsBoolean() || mutator.getState() != Thread.State.BLOCKED) {
            if (System.currentTimeMillis() > deadline) {
                Assert.fail("timed out waiting for " + mutator.getName()
                        + " to update viewsByName and block on republishViews (state=" + mutator.getState() + ')');
            }
            Os.sleep(1);
        }
    }

    private static void awaitLatch(CountDownLatch latch, String what) {
        try {
            Assert.assertTrue("timed out waiting for " + what, latch.await(30, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted waiting for " + what, e);
        }
    }

    private static LiveViewDefinition definitionOf(String viewName, String baseTableName) {
        return new LiveViewDefinition(
                viewName,
                "SELECT * FROM " + baseTableName,
                baseTableName,
                tokenOf(baseTableName, 1_000),
                ColumnType.TIMESTAMP,
                1,
                's',
                1,
                's',
                PartitionBy.DAY,
                0,
                LiveViewDefinition.START_FROM_NOW,
                null,
                new ObjList<>(),
                new IntList(),
                new GenericRecordMetadata()
        );
    }

    private static LiveViewInstance findLiveViewInstanceByDir(LiveViewRegistry registry, TableToken token) {
        final LiveViewInstance byName = registry.getViewInstance(token.getTableName());
        if (byName != null && Chars.equals(byName.getLiveViewToken().getDirName(), token.getDirName())) {
            return byName;
        }
        final ObjList<LiveViewInstance> views = new ObjList<>();
        registry.getViews(views);
        for (int i = 0, n = views.size(); i < n; i++) {
            final LiveViewInstance candidate = views.getQuick(i);
            if (Chars.equals(candidate.getLiveViewToken().getDirName(), token.getDirName())) {
                return candidate;
            }
        }
        return null;
    }

    private static boolean hasInstance(ObjList<LiveViewInstance> views, LiveViewInstance instance) {
        for (int i = 0, n = views.size(); i < n; i++) {
            if (views.getQuick(i) == instance) {
                return true;
            }
        }
        return false;
    }

    private static Thread startRenamer(
            LiveViewRegistry registry,
            String oldName,
            TableToken updatedToken,
            AtomicReference<Throwable> error
    ) {
        final Thread thread = new Thread(() -> {
            try {
                registry.renameView(oldName, updatedToken);
            } catch (Throwable th) {
                error.set(th);
            }
        }, "lv-renamer");
        thread.start();
        return thread;
    }

    private static TableToken tokenOf(String name, int tableId) {
        return new TableToken(name, name, null, tableId, false, false, false);
    }

    private static final class TestInstance extends LiveViewInstance {
        private final Runnable inGapHook;
        private volatile boolean dropOnNextGetDefinition;
        private volatile boolean getDefinitionCalled;
        private volatile boolean hasBeenClosed;
        private volatile boolean hasBeenDiscarded;
        private volatile boolean hasHookFired;
        private volatile boolean throwNonErrorOnClose;
        private volatile boolean throwOnClose;
        private volatile boolean throwOnDiscard;

        private TestInstance(LiveViewDefinition definition, TableToken token, Runnable inGapHook) {
            super(definition, token, token.getTableId(), false, LiveViewCheckpointOutputUniqueness.NO_KEY_COLUMN);
            this.inGapHook = inGapHook;
        }

        private TestInstance(TableToken token, Runnable inGapHook) {
            super(token, null, token.getTableId());
            this.inGapHook = inGapHook;
        }

        @Override
        public void close() {
            // Records the teardown free instead of running the real one: these instances carry no
            // refresh state, and what the test needs to observe is only whether clear() reached
            // this instance at all.
            hasBeenClosed = true;
            if (throwNonErrorOnClose) {
                throw new RuntimeException("injected non-error close failure");
            }
            if (throwOnClose) {
                throw new CairoError("injected close failure");
            }
        }

        @Override
        public void discardSuspendedRepair() {
            hasBeenDiscarded = true;
            if (throwOnDiscard) {
                throw new CairoError("injected discard failure");
            }
        }

        @Override
        public LiveViewDefinition getDefinition() {
            getDefinitionCalled = true;
            if (dropOnNextGetDefinition) {
                dropOnNextGetDefinition = false;
                markAsDropped();
            }
            return super.getDefinition();
        }

        @Override
        public void updateToken(TableToken updatedToken) {
            // renameView calls this between viewsByName.remove(oldName) and
            // viewsByName.put(newName, this), in both of its branches. Parking here parks the
            // rename inside the gap the finding is about.
            if (inGapHook != null && !hasHookFired) {
                hasHookFired = true;
                inGapHook.run();
            }
            super.updateToken(updatedToken);
        }

        private void dropOnGetDefinition() {
            dropOnNextGetDefinition = true;
        }

        private boolean hasBeenClosed() {
            return hasBeenClosed;
        }

        private void resetGetDefinitionCalled() {
            getDefinitionCalled = false;
        }

        private boolean wasGetDefinitionCalled() {
            return getDefinitionCalled;
        }
    }
}
