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

package io.questdb.test.cairo;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.IDGenerator;
import io.questdb.cairo.IDGeneratorFactory;
import io.questdb.std.LongList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class IDGeneratorTest extends AbstractCairoTest {

    @Test
    public void testASyncMode() throws Exception {
        assertMemoryLeak(() -> {
            Set<Long> set = testGenerateId(configuration, CommitMode.ASYNC, 256, 5000);
            Assert.assertEquals(10000, set.size());
        });
    }

    @Test
    public void testEnsureAtLeastAdvancesFloor() throws Exception {
        assertMemoryLeak(() -> {
            for (int commitMode : new int[]{CommitMode.NOSYNC, CommitMode.ASYNC, CommitMode.SYNC, CommitMode.ADAPTIVE}) {
                for (int step : new int[]{1, 512}) {
                    final String fileName = "id_generator_floor_" + commitMode + "_" + step + ".test";
                    final CairoConfiguration cfg = configWithCommitMode(commitMode);
                    try (IDGenerator generator = IDGeneratorFactory.newIDGenerator(cfg, fileName, step)) {
                        // Safe no-op before open().
                        generator.ensureAtLeast(10);
                        generator.resync();
                        generator.open();
                        Assert.assertEquals(1, generator.getNextId());

                        // Floor inside cached batch for step=512 (or above file for step=1).
                        generator.ensureAtLeast(25);
                        Assert.assertEquals(26, generator.getNextId());

                        // Floor beyond cached end for both step=1 and step=512.
                        generator.ensureAtLeast(600);
                        Assert.assertEquals(601, generator.getNextId());

                        // Lower or non-positive floor must be a no-op.
                        generator.ensureAtLeast(5);
                        generator.ensureAtLeast(0);
                        generator.ensureAtLeast(-1);
                        Assert.assertEquals(602, generator.getNextId());
                    }

                    // Floor must survive close + reopen.
                    try (IDGenerator reopened = IDGeneratorFactory.newIDGenerator(cfg, fileName, step)) {
                        reopened.open();
                        Assert.assertTrue(reopened.getNextId() > 602);
                    }
                }
            }
        });
    }

    @Test
    public void testEnsureAtLeastDoesNotReissueExternallyClaimedIds() throws Exception {
        assertMemoryLeak(() -> {
            for (int step : new int[]{1, 512}) {
                final String fileName = "id_generator_external_floor_" + step + ".test";
                final CairoConfiguration syncCfg = configWithCommitMode(CommitMode.ADAPTIVE);
                final CairoConfiguration externalCfg = configWithCommitMode(CommitMode.NOSYNC);
                try (IDGenerator generator = IDGeneratorFactory.newIDGenerator(syncCfg, fileName, step)) {
                    generator.open();
                    for (int i = 0; i < 10; i++) {
                        generator.getNextId();
                    }

                    // External writer advances the shared mapping past this generator's end.
                    try (IDGenerator external = IDGeneratorFactory.newIDGenerator(externalCfg, fileName, 1)) {
                        external.open();
                        external.ensureAtLeast(600);
                    }

                    // Calling ensureAtLeast with minId <= base must NOT merge (oldEnd, fileId]
                    // into this generator's cached batch.
                    generator.ensureAtLeast(5);
                    Assert.assertEquals(601, generator.getNextId());
                }
            }
        });
    }

    @Test
    public void testGetCurrentAsync() {
        testGetCurrent(CommitMode.ASYNC);
    }

    @Test
    public void testGetCurrentNosync() {
        testGetCurrent(CommitMode.NOSYNC);
    }

    @Test
    public void testGetCurrentSync() {
        testGetCurrent(CommitMode.SYNC);
    }

    @Test
    public void testNoSyncMode() throws Exception {
        assertMemoryLeak(() -> {
            Set<Long> set = testGenerateId(configuration, CommitMode.NOSYNC, 1, 5000);
            Assert.assertEquals(10000, set.size());
        });
    }

    @Test
    public void testRaiseToAsync() throws Exception {
        assertMemoryLeak(() -> testRaiseTo(CommitMode.ASYNC, 7));
    }

    @Test
    public void testRaiseToConcurrentWithNextIdIssuesUniqueIds() throws Exception {
        assertMemoryLeak(() -> {
            testRaiseToConcurrent(CommitMode.NOSYNC, 1);
            testRaiseToConcurrent(CommitMode.SYNC, 64);
        });
    }

    @Test
    public void testRaiseToNosync() throws Exception {
        assertMemoryLeak(() -> testRaiseTo(CommitMode.NOSYNC, 1));
    }

    @Test
    public void testRaiseToSkipsIdsClaimedInTheFile() throws Exception {
        // Another generator on the same file claims ids past this generator's reserved batch; a raise
        // below them must not hand them out again.
        assertMemoryLeak(() -> {
            final String fileName = "id_generator_raise_claimed.test";
            final CairoConfiguration syncConfig = commitModeConfig(CommitMode.SYNC);
            try (IDGenerator generator = IDGeneratorFactory.newIDGenerator(syncConfig, fileName, 4)) {
                generator.open();
                Assert.assertEquals(1, generator.getNextId());
                long claimed = 0;
                try (IDGenerator claimer = IDGeneratorFactory.newIDGenerator(commitModeConfig(CommitMode.NOSYNC), fileName, 1)) {
                    claimer.open();
                    for (int i = 0; i < 10; i++) {
                        claimed = claimer.getNextId();
                    }
                }
                Assert.assertEquals(14, claimed);
                generator.raiseTo(6);
                Assert.assertEquals(15, generator.getNextId());
            }
        });
    }

    @Test
    public void testRaiseToSync() throws Exception {
        assertMemoryLeak(() -> testRaiseTo(CommitMode.SYNC, 7));
    }

    @Test
    public void testSwitchMode() throws Exception {
        assertMemoryLeak(() -> {
            int count = 10000;
            Set<Long> set1 = testGenerateId(configuration, CommitMode.SYNC, 512, count);
            Assert.assertEquals(count * 2, set1.size());
            Set<Long> set2 = testGenerateId(configuration, CommitMode.NOSYNC, 1, count);
            Assert.assertEquals(count * 2, set2.size());
            set1.addAll(set2);
            Assert.assertEquals(count * 4, set1.size());
            Set<Long> set3 = testGenerateId(configuration, CommitMode.ASYNC, 100, count);
            Assert.assertEquals(count * 2, set3.size());
            set1.addAll(set3);
            Assert.assertTrue(set1.size() <= count * 6);
        });
    }

    @Test
    public void testSyncMode() throws Exception {
        assertMemoryLeak(() -> {
            Set<Long> set = testGenerateId(configuration, CommitMode.SYNC, 512, 5000);
            Assert.assertEquals(10000, set.size());
        });
    }

    @Test
    public void testSyncModeDoesNotReissueIdsClaimedAfterOpen() throws Exception {
        // A batching generator caches its watermark at open(), but the file it caches from is not
        // private to it. A replica's _wal_index.d advances by replication, recording ids the primary
        // allocated, while the replica's own generator was opened earlier against a file that still
        // read 0. Promote that replica and the stale watermark hands out ids the old primary already
        // used: the promoted node writes into a WAL directory that still exists on its peer, the wal
        // lock is refused, and replication stalls one transaction short indefinitely.
        //
        // The non-batching generator is immune -- it re-reads the shared mapping on every call -- so
        // this only bites once a syncing commit mode is in force.
        assertMemoryLeak(() -> {
            final String fileName = "id_generator_claimed.test";
            final CairoConfiguration syncConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public int getCommitMode() {
                    return CommitMode.SYNC;
                }
            };
            final CairoConfiguration claimerConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public int getCommitMode() {
                    return CommitMode.NOSYNC;
                }
            };

            try (IDGenerator generator = IDGeneratorFactory.newIDGenerator(syncConfig, fileName, 512)) {
                generator.open();

                // Someone else claims ids and records that in the very file this generator reads its
                // watermark from -- exactly what replication does to a replica's _wal_index.d.
                long claimed = 0;
                try (IDGenerator claimer = IDGeneratorFactory.newIDGenerator(claimerConfig, fileName, 1)) {
                    claimer.open();
                    for (int i = 0; i < 8; i++) {
                        claimed = claimer.getNextId();
                    }
                }

                final long next = generator.getNextId();
                Assert.assertTrue(
                        "a generator must not reissue an id already claimed in its own watermark file"
                                + " [claimed=" + claimed + ", issued=" + next + ']',
                        next > claimed
                );
            }
        });
    }

    @Test
    public void testSyncModeResyncConcurrent() throws Exception {
        assertMemoryLeak(() -> {
            final String concFile = "id_generator_resync_concurrent.test";
            try (IDGenerator generator = IDGeneratorFactory.newIDGenerator(configWithCommitMode(CommitMode.ADAPTIVE), concFile, 16)) {
                generator.open();
                final int count = 500;
                final LongList idsA = new LongList(count);
                final LongList idsB = new LongList(count);
                final CyclicBarrier barrier = new CyclicBarrier(3);
                final AtomicReference<Throwable> error = new AtomicReference<>();

                final Thread t1 = new Thread(() -> {
                    try {
                        barrier.await();
                        for (int i = 0; i < count; i++) {
                            idsA.add(generator.getNextId());
                        }
                    } catch (Throwable th) {
                        error.compareAndSet(null, th);
                    }
                });
                final Thread t2 = new Thread(() -> {
                    try {
                        barrier.await();
                        for (int i = 0; i < count; i++) {
                            generator.resync();
                            generator.ensureAtLeast(i);
                            generator.getCurrentId();
                        }
                    } catch (Throwable th) {
                        error.compareAndSet(null, th);
                    }
                });
                t1.start();
                t2.start();
                barrier.await();
                for (int i = 0; i < count; i++) {
                    idsB.add(generator.getNextId());
                }
                t1.join();
                t2.join();
                if (error.get() != null) {
                    throw new AssertionError(error.get());
                }

                final Set<Long> unique = new HashSet<>(count * 2);
                for (int i = 0; i < idsA.size(); i++) {
                    Assert.assertTrue(unique.add(idsA.getQuick(i)));
                }
                for (int i = 0; i < idsB.size(); i++) {
                    Assert.assertTrue(unique.add(idsB.getQuick(i)));
                }
                Assert.assertEquals(count * 2, unique.size());
            }
        });
    }

    @Test
    public void testSyncModeResyncDiscardsCachedBatch() throws Exception {
        assertMemoryLeak(() -> {
            final CairoConfiguration externalConfig = configWithCommitMode(CommitMode.NOSYNC);
            for (int commitMode : new int[]{CommitMode.SYNC, CommitMode.ASYNC, CommitMode.ADAPTIVE}) {
                final String fileName = "id_generator_resync_" + commitMode + ".test";
                try (IDGenerator generator = IDGeneratorFactory.newIDGenerator(configWithCommitMode(commitMode), fileName, 512)) {
                    // Safe before open().
                    Assert.assertEquals(0, generator.getCurrentId());
                    generator.resync();

                    generator.open();
                    // Allocates 1, writes 512 to file, keeps base=1, end=512.
                    Assert.assertEquals(1, generator.getNextId());
                    Assert.assertEquals(1, generator.getCurrentId());

                    // Another writer claims 2; a monotonic max update leaves the file at 512.
                    // Resync must discard the cached 2..512 batch and be idempotent.
                    generator.resync();
                    generator.resync();
                    Assert.assertEquals(512, generator.getCurrentId());
                    Assert.assertEquals(513, generator.getNextId());

                    // External writer advances the file past the cached end (1024 -> 1500).
                    try (IDGenerator external = IDGeneratorFactory.newIDGenerator(externalConfig, fileName, 1)) {
                        external.open();
                        external.ensureAtLeast(1500);
                    }
                    Assert.assertEquals(1500, generator.getCurrentId());
                    generator.resync();
                    Assert.assertEquals(1501, generator.getNextId());

                    // reset() clears both on-disk and in-memory state.
                    generator.reset();
                    Assert.assertEquals(0, generator.getCurrentId());
                    generator.ensureAtLeast(10);
                    Assert.assertEquals(11, generator.getNextId());
                }
            }
        });
    }

    private CairoConfiguration commitModeConfig(int commitMode) {
        return configWithCommitMode(commitMode);
    }

    private CairoConfiguration configWithCommitMode(int commitMode) {
        return new CairoConfigurationWrapper(configuration) {
            @Override
            public int getCommitMode() {
                return commitMode;
            }
        };
    }

    private Set<Long> testGenerateId(CairoConfiguration configuration, int commitMode, int step, int count) throws Exception {
        try (
                IDGenerator idGenerator = IDGeneratorFactory.newIDGenerator(
                        new CairoConfigurationWrapper(configuration) {
                            @Override
                            public int getCommitMode() {
                                return commitMode;
                            }
                        }, "id_generator.test", step
                )
        ) {
            idGenerator.open();
            final LongList listA = new LongList();
            final LongList listB = new LongList();
            final CyclicBarrier startBarrier = new CyclicBarrier(2);
            final AtomicInteger errors = new AtomicInteger();

            final Thread th = new Thread(() -> {
                try {
                    startBarrier.await();
                    for (int i = 0; i < count; i++) {
                        listA.add(idGenerator.getNextId());
                    }
                } catch (InterruptedException | BrokenBarrierException e) {
                    e.printStackTrace();
                    errors.incrementAndGet();
                }
            });
            th.start();

            try {
                startBarrier.await();
                for (int i = 0; i < count; i++) {
                    listB.add(idGenerator.getNextId());
                }
                th.join();
            } catch (InterruptedException | BrokenBarrierException e) {
                e.printStackTrace();
                errors.incrementAndGet();
            }

            Set<Long> set = new HashSet<>();
            // add both arrays to the set and assert that there are no duplicates
            for (int i = 0, n = listA.size(); i < n; i++) {
                Assert.assertTrue(set.add(listA.getQuick(i)));
            }
            for (int i = 0, n = listB.size(); i < n; i++) {
                Assert.assertTrue(set.add(listB.getQuick(i)));
            }
            return set;
        }
    }

    private void testGetCurrent(int commitMode) {
        try (
                IDGenerator idGenerator = IDGeneratorFactory.newIDGenerator(
                        new CairoConfigurationWrapper(configuration) {
                            @Override
                            public int getCommitMode() {
                                return commitMode;
                            }
                        }, "get_current.test", 7
                )
        ) {
            idGenerator.open();
            Assert.assertEquals(0, idGenerator.getCurrentId());
            Assert.assertEquals(1, idGenerator.getNextId());
            Assert.assertEquals(1, idGenerator.getCurrentId());
            Assert.assertEquals(2, idGenerator.getNextId());
            Assert.assertEquals(2, idGenerator.getCurrentId());
            Assert.assertEquals(3, idGenerator.getNextId());
            Assert.assertEquals(3, idGenerator.getCurrentId());
        }
    }

    // A raise moves the next id past the raised one, survives a reopen, and never lowers the counter: a raise
    // inside the reserved batch, past it, below the current id and to the current id.
    private void testRaiseTo(int commitMode, int step) {
        final String fileName = "id_generator_raise_" + commitMode + ".test";
        final CairoConfiguration config = commitModeConfig(commitMode);
        try (IDGenerator generator = IDGeneratorFactory.newIDGenerator(config, fileName, step)) {
            generator.open();
            Assert.assertEquals(1, generator.getNextId());
            generator.raiseTo(3);
            Assert.assertEquals(3, generator.getCurrentId());
            Assert.assertEquals(4, generator.getNextId());
            generator.raiseTo(100);
            Assert.assertEquals(100, generator.getCurrentId());
            Assert.assertEquals(101, generator.getNextId());
            generator.raiseTo(50);
            Assert.assertEquals(101, generator.getCurrentId());
            generator.raiseTo(101);
            Assert.assertEquals(102, generator.getNextId());
            generator.raiseTo(1_000);
        }
        try (IDGenerator generator = IDGeneratorFactory.newIDGenerator(config, fileName, step)) {
            generator.open();
            Assert.assertTrue("a raise must survive a reopen [current=" + generator.getCurrentId() + ']', generator.getCurrentId() >= 1_000);
            Assert.assertTrue(generator.getNextId() > 1_000);
        }
    }

    private void testRaiseToConcurrent(int commitMode, int step) throws Exception {
        final String fileName = "id_generator_raise_concurrent_" + commitMode + ".test";
        final int count = 5_000;
        try (IDGenerator generator = IDGeneratorFactory.newIDGenerator(commitModeConfig(commitMode), fileName, step)) {
            generator.open();
            final LongList issued = new LongList();
            final CyclicBarrier startBarrier = new CyclicBarrier(2);
            final AtomicInteger errors = new AtomicInteger();
            // Raises to ids the other thread may or may not have issued yet, as a replica raising to the ids of
            // the tables it registers while the node creates its own.
            final Thread raiser = new Thread(() -> {
                try {
                    startBarrier.await();
                    for (int i = 1; i <= count; i++) {
                        generator.raiseTo(2L * i);
                    }
                } catch (Throwable th) {
                    th.printStackTrace();
                    errors.incrementAndGet();
                }
            });
            raiser.start();
            startBarrier.await();
            for (int i = 0; i < count; i++) {
                issued.add(generator.getNextId());
            }
            raiser.join();
            Assert.assertEquals(0, errors.get());
            for (int i = 1, n = issued.size(); i < n; i++) {
                Assert.assertTrue("ids must keep growing", issued.getQuick(i) > issued.getQuick(i - 1));
            }
            Assert.assertTrue(generator.getCurrentId() >= 2L * count);
            Assert.assertTrue(generator.getNextId() > 2L * count);
        }
    }
}