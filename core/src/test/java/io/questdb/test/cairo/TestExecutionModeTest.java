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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.read.ColumnReadMode;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TestExecutionMode.EngineMode;
import io.questdb.test.cairo.TestExecutionMode.ReadMode;
import io.questdb.test.griffin.fuzz.ExplicitReadSettings;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.ComparisonFailure;
import org.junit.Test;
import org.junit.internal.AssumptionViolatedException;
import org.junit.runner.Description;
import org.junit.runners.model.Statement;

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class TestExecutionModeTest extends AbstractCairoTest {

    @Test
    public void testConcurrentThreadSafety() throws Exception {
        final int threads = 8;
        final int drawsPerThread = 1_000;
        final int totalDraws = threads * drawsPerThread;
        final long seed = 9_876_543_210L;
        final String testId = "ConcurrentTest#testDraw";
        final long testIdHash = TestExecutionMode.hashTestId(testId);

        int expectedLegacy = 0;
        int expectedBatch = 0;
        int expectedMmap = 0;
        int expectedIo = 0;
        int expectedDirectIo = 0;
        for (int i = 0; i < totalDraws; i++) {
            if (TestExecutionMode.selectQueryEngine(seed, testIdHash, i) == QueryEngine.LEGACY) {
                expectedLegacy++;
            } else {
                expectedBatch++;
            }
            switch (TestExecutionMode.selectQueryReadMode(seed, testIdHash, i)) {
                case MMAP -> expectedMmap++;
                case IO -> expectedIo++;
                case DIRECT_IO -> expectedDirectIo++;
            }
        }

        try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.RANDOM, ReadMode.RANDOM, seed, testId)) {
            final CyclicBarrier start = new CyclicBarrier(threads);
            final CountDownLatch done = new CountDownLatch(threads);
            final AtomicInteger legacyCount = new AtomicInteger();
            final AtomicInteger batchCount = new AtomicInteger();
            final AtomicInteger mmapCount = new AtomicInteger();
            final AtomicInteger ioCount = new AtomicInteger();
            final AtomicInteger directIoCount = new AtomicInteger();
            final AtomicReference<Throwable> error = new AtomicReference<>();

            for (int t = 0; t < threads; t++) {
                new Thread(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < drawsPerThread; i++) {
                            if (TestExecutionMode.drawQueryEngine() == QueryEngine.LEGACY) {
                                legacyCount.incrementAndGet();
                            } else {
                                batchCount.incrementAndGet();
                            }
                            switch (TestExecutionMode.drawQueryReadMode()) {
                                case MMAP -> mmapCount.incrementAndGet();
                                case IO -> ioCount.incrementAndGet();
                                case DIRECT_IO -> directIoCount.incrementAndGet();
                            }
                        }
                    } catch (Throwable th) {
                        error.compareAndSet(null, th);
                    } finally {
                        TestExecutionMode.clearThreadLocals();
                        done.countDown();
                    }
                }).start();
            }
            done.await();
            Assert.assertNull(error.get());
            Assert.assertEquals(expectedLegacy, legacyCount.get());
            Assert.assertEquals(expectedBatch, batchCount.get());
            Assert.assertEquals(expectedMmap, mmapCount.get());
            Assert.assertEquals(expectedIo, ioCount.get());
            Assert.assertEquals(expectedDirectIo, directIoCount.get());
        }
    }

    @Test
    public void testDeterminismAndDistribution() {
        final long seed1 = 42L;
        final long seed2 = 1_337L;
        final long hash1 = TestExecutionMode.hashTestId("com.example.FooTest#testAlpha");
        final long hash2 = TestExecutionMode.hashTestId("com.example.FooTest#testBeta");

        // Same inputs always yield identical results.
        for (int seq = 0; seq < 200; seq++) {
            Assert.assertEquals(
                    TestExecutionMode.selectQueryEngine(seed1, hash1, seq),
                    TestExecutionMode.selectQueryEngine(seed1, hash1, seq)
            );
            Assert.assertEquals(
                    TestExecutionMode.selectQueryReadMode(seed1, hash1, seq),
                    TestExecutionMode.selectQueryReadMode(seed1, hash1, seq)
            );
        }

        // Different seeds and test IDs diverge.
        boolean isEngineDiffBySeed = false;
        boolean isEngineDiffByTest = false;
        boolean isReadDiffBySeed = false;
        boolean isReadDiffByTest = false;
        for (int seq = 0; seq < 64; seq++) {
            isEngineDiffBySeed |= TestExecutionMode.selectQueryEngine(seed1, hash1, seq)
                    != TestExecutionMode.selectQueryEngine(seed2, hash1, seq);
            isEngineDiffByTest |= TestExecutionMode.selectQueryEngine(seed1, hash1, seq)
                    != TestExecutionMode.selectQueryEngine(seed1, hash2, seq);
            isReadDiffBySeed |= TestExecutionMode.selectQueryReadMode(seed1, hash1, seq)
                    != TestExecutionMode.selectQueryReadMode(seed2, hash1, seq);
            isReadDiffByTest |= TestExecutionMode.selectQueryReadMode(seed1, hash1, seq)
                    != TestExecutionMode.selectQueryReadMode(seed1, hash2, seq);
        }
        Assert.assertTrue(isEngineDiffBySeed);
        Assert.assertTrue(isEngineDiffByTest);
        Assert.assertTrue(isReadDiffBySeed);
        Assert.assertTrue(isReadDiffByTest);

        // Distribution over 3,000 samples: 50/50 for engines and 1/3 each for read modes.
        final int n = 3_000;
        int legacy = 0;
        int batch = 0;
        int mmap = 0;
        int io = 0;
        int directIo = 0;
        int testLegacy = 0;
        int testMmap = 0;
        int testIo = 0;
        int testDirectIo = 0;
        for (int i = 0; i < n; i++) {
            if (TestExecutionMode.selectQueryEngine(seed1, hash1, i) == QueryEngine.LEGACY) {
                legacy++;
            } else {
                batch++;
            }
            switch (TestExecutionMode.selectQueryReadMode(seed1, hash1, i)) {
                case MMAP -> mmap++;
                case IO -> io++;
                case DIRECT_IO -> directIo++;
            }
            final long h = TestExecutionMode.hashTestId("TestClass#testMethod" + i);
            if (TestExecutionMode.selectTestEngine(seed1, h) == QueryEngine.LEGACY) {
                testLegacy++;
            }
            switch (TestExecutionMode.selectTestReadMode(seed1, h)) {
                case MMAP -> testMmap++;
                case IO -> testIo++;
                case DIRECT_IO -> testDirectIo++;
            }
        }
        Assert.assertTrue("legacy=" + legacy, legacy >= 1_300 && legacy <= 1_700);
        Assert.assertTrue("batch=" + batch, batch >= 1_300 && batch <= 1_700);
        Assert.assertTrue("mmap=" + mmap, mmap >= 850 && mmap <= 1_150);
        Assert.assertTrue("io=" + io, io >= 850 && io <= 1_150);
        Assert.assertTrue("directIo=" + directIo, directIo >= 850 && directIo <= 1_150);
        Assert.assertTrue("testLegacy=" + testLegacy, testLegacy >= 1_300 && testLegacy <= 1_700);
        Assert.assertTrue("testMmap=" + testMmap, testMmap >= 850 && testMmap <= 1_150);
        Assert.assertTrue("testIo=" + testIo, testIo >= 850 && testIo <= 1_150);
        Assert.assertTrue("testDirectIo=" + testDirectIo, testDirectIo >= 850 && testDirectIo <= 1_150);
    }

    @Test
    public void testExplicitPinAndObservationPrecedence() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            final String expected = "v\n1\n2\n3\n4\n5\n";

            // 1. Observing isBatchEngine() pins subsequent QueryAssertions to that engine.
            try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.RANDOM, ReadMode.MMAP, 42L, "PinTest#obsEngine")) {
                final QueryEngine testEngine = TestExecutionMode.getTestQueryEngine();
                ((TestSqlExecutionContext) sqlExecutionContext).setQueryEngineUnpinned(testEngine);
                Assert.assertEquals(testEngine == QueryEngine.BATCH, isBatchEngine());
                final int expectedPerQuery = testEngine == QueryEngine.BATCH ? 1 : 0;
                final AtomicInteger batchCompiles = new AtomicInteger();
                engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                    @Override
                    public void onGenerate() {
                        batchCompiles.incrementAndGet();
                    }
                });
                try {
                    for (int i = 0; i < 16; i++) {
                        batchCompiles.set(0);
                        assertQuery("SELECT v FROM t").noLeakCheck().expectSize().returns(expected);
                        Assert.assertEquals("query #" + i, expectedPerQuery, batchCompiles.get());
                    }
                } finally {
                    engine.getBatchTestHooks().setCompileObserver(null);
                }
            }

            // 2. Direct sqlExecutionContext.setQueryEngine(...) from test code pins even when matching testEngine.
            try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.RANDOM, ReadMode.MMAP, 42L, "PinTest#directSet")) {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                Assert.assertTrue(TestExecutionMode.isEnginePinnedOrObserved());
                final AtomicInteger batchCompiles = new AtomicInteger();
                engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                    @Override
                    public void onGenerate() {
                        batchCompiles.incrementAndGet();
                    }
                });
                try {
                    for (int i = 0; i < 16; i++) {
                        assertQuery("SELECT v FROM t").noLeakCheck().expectSize().returns(expected);
                    }
                    Assert.assertEquals(0, batchCompiles.get());
                } finally {
                    engine.getBatchTestHooks().setCompileObserver(null);
                }
            }

            // 3. setProperty(CAIRO_SQL_QUERY_ENGINE, "legacy") pins via overrides and clearing to null restores randomization.
            try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.RANDOM, ReadMode.MMAP, 42L, "PinTest#propEngine")) {
                ((TestSqlExecutionContext) sqlExecutionContext).setQueryEngineUnpinned(QueryEngine.LEGACY);
                final AtomicInteger batchCompiles = new AtomicInteger();
                engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                    @Override
                    public void onGenerate() {
                        batchCompiles.incrementAndGet();
                    }
                });
                setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "legacy");
                try {
                    Assert.assertTrue(staticOverrides.isQueryEnginePinned());
                    Assert.assertEquals(QueryEngine.LEGACY, configuration.getSqlQueryEngine());
                    for (int i = 0; i < 16; i++) {
                        assertQuery("SELECT v FROM t").noLeakCheck().expectSize().returns(expected);
                    }
                    Assert.assertEquals("pinned property must keep all queries on LEGACY", 0, batchCompiles.get());
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, (String) null);
                }
                Assert.assertFalse(staticOverrides.isQueryEnginePinned());
                // After clearing the property to null, randomization resumes and hits both LEGACY and BATCH.
                try {
                    int legacyRuns = 0;
                    int batchRuns = 0;
                    for (int i = 0; i < 24; i++) {
                        batchCompiles.set(0);
                        assertQuery("SELECT v FROM t").noLeakCheck().expectSize().returns(expected);
                        if (batchCompiles.get() > 0) {
                            batchRuns++;
                        } else {
                            legacyRuns++;
                        }
                    }
                    Assert.assertTrue("expected LEGACY runs after clearing pin", legacyRuns > 0);
                    Assert.assertTrue("expected BATCH runs after clearing pin", batchRuns > 0);
                } finally {
                    engine.getBatchTestHooks().setCompileObserver(null);
                }
            }

            // 4. setProperty(CAIRO_SQL_BATCH_READ_MODE, ...) pins mmap, io, and direct_io under ReadMode.RANDOM.
            try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.BATCH, ReadMode.RANDOM, 42L, "PinTest#propRead")) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                try {
                    Assert.assertTrue(staticOverrides.isBatchReadModePinned());
                    for (int i = 0; i < 16; i++) {
                        Assert.assertEquals(ScanReadMode.MMAP, configuration.resolveBatchReadMode());
                    }
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED, "false");
                    for (int i = 0; i < 16; i++) {
                        Assert.assertEquals(ScanReadMode.IO, configuration.resolveBatchReadMode());
                    }
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED, "true");
                    for (int i = 0; i < 16; i++) {
                        Assert.assertEquals(ScanReadMode.DIRECT_IO, configuration.resolveBatchReadMode());
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, (String) null);
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED, (String) null);
                }
            }

            // 5. Observing configuration.getBatchReadMode() before any query pins resolveBatchReadMode() to match.
            try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.BATCH, ReadMode.RANDOM, 42L, "PinTest#obsRead")) {
                final ColumnReadMode observedColMode = configuration.getBatchReadMode();
                final boolean isObservedDirect = configuration.isBatchReadDirectIoEnabled();
                final ScanReadMode expectedScanMode = observedColMode == ColumnReadMode.MMAP
                        ? ScanReadMode.MMAP
                        : (isObservedDirect ? ScanReadMode.DIRECT_IO : ScanReadMode.IO);
                for (int i = 0; i < 20; i++) {
                    Assert.assertEquals(expectedScanMode, configuration.resolveBatchReadMode());
                }
            }

            // 6. Observing configuration.getBatchReadMode() AFTER a query draw locks onto that drawn mode.
            for (long seed = 1L; seed <= 12L; seed++) {
                try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.BATCH, ReadMode.RANDOM, seed, "PinTest#postQueryObs")) {
                    final ScanReadMode firstDraw = configuration.resolveBatchReadMode();
                    final ColumnReadMode observedColMode = configuration.getBatchReadMode();
                    final boolean isObservedDirect = configuration.isBatchReadDirectIoEnabled();
                    final ScanReadMode observedScanMode = observedColMode == ColumnReadMode.MMAP
                            ? ScanReadMode.MMAP
                            : (isObservedDirect ? ScanReadMode.DIRECT_IO : ScanReadMode.IO);
                    Assert.assertEquals("seed=" + seed, firstDraw, observedScanMode);
                    for (int i = 0; i < 16; i++) {
                        Assert.assertEquals("seed=" + seed, firstDraw, configuration.resolveBatchReadMode());
                    }
                }
            }

            // 7. freezeReadMode() holds one drawn mode across nested scopes, is idempotent on double-close,
            // and restores variation after closing the outermost scope.
            try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.BATCH, ReadMode.RANDOM, 42L, "PinTest#freeze")) {
                final EnumSet<ScanReadMode> acrossScopes = EnumSet.noneOf(ScanReadMode.class);
                for (int scopeIdx = 0; scopeIdx < 30; scopeIdx++) {
                    try (QuietCloseable outer = TestExecutionMode.freezeReadMode()) {
                        final ScanReadMode frozen = configuration.resolveBatchReadMode();
                        acrossScopes.add(frozen);
                        // Observing inside freezeReadMode() returns the frozen mode without pinning after close.
                        final ColumnReadMode colMode = configuration.getBatchReadMode();
                        final boolean isDirect = configuration.isBatchReadDirectIoEnabled();
                        final ScanReadMode obs = colMode == ColumnReadMode.MMAP
                                ? ScanReadMode.MMAP
                                : (isDirect ? ScanReadMode.DIRECT_IO : ScanReadMode.IO);
                        Assert.assertEquals(frozen, obs);
                        final QuietCloseable inner = TestExecutionMode.freezeReadMode();
                        for (int i = 0; i < 5; i++) {
                            Assert.assertEquals(frozen, configuration.resolveBatchReadMode());
                        }
                        // Double-closing inner must be idempotent and must not prematurely unfreeze outer.
                        inner.close();
                        inner.close();
                        for (int i = 0; i < 5; i++) {
                            Assert.assertEquals(frozen, configuration.resolveBatchReadMode());
                        }
                    }
                }
                Assert.assertEquals("freezeReadMode must still vary across scopes", 3, acrossScopes.size());
                // Per-query variation resumes after freezeReadMode() closes.
                final EnumSet<ScanReadMode> afterFreeze = EnumSet.noneOf(ScanReadMode.class);
                for (int i = 0; i < 30; i++) {
                    afterFreeze.add(configuration.resolveBatchReadMode());
                }
                Assert.assertEquals("variation must resume after freezeReadMode closes", 3, afterFreeze.size());
            }

            // 8. pinReadMode() agrees with observeTestReadMode() even after prior draws in the same scope.
            try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.BATCH, ReadMode.RANDOM, 42L, "PinTest#pinRead")) {
                configuration.resolveBatchReadMode();
                TestExecutionMode.pinReadMode();
                final ScanReadMode drawn = configuration.resolveBatchReadMode();
                final ScanReadMode observed = TestExecutionMode.observeTestReadMode();
                Assert.assertEquals(drawn, observed);
                for (int i = 0; i < 16; i++) {
                    Assert.assertEquals(drawn, configuration.resolveBatchReadMode());
                }
            }
        });
    }

    @Test
    public void testExplicitReadSettingsSupportsDirectIoAndRandom() {
        final Rnd rnd = new Rnd(123_456L, 789_012L);
        for (int i = 0; i < 100; i++) {
            final ExplicitReadSettings direct = ExplicitReadSettings.of(rnd, "direct_io");
            Assert.assertTrue(direct.isExplicitRead());
            Assert.assertTrue(direct.isDirectIo());

            final ExplicitReadSettings fromNull = ExplicitReadSettings.of(rnd, null);
            final ExplicitReadSettings fromRandom = ExplicitReadSettings.of(rnd, "random");
            Assert.assertEquals(fromNull, fromRandom);
            rnd.nextLong();
        }
        Assert.assertThrows(IllegalArgumentException.class, () -> ExplicitReadSettings.of(rnd, "bogus"));
    }

    @Test
    public void testFailureAnnotationIncludesSeedEngineAndReadMode() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x v FROM long_sequence(3))");

            try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.RANDOM, ReadMode.RANDOM, 12_345L, "FailTest#annotate")) {
                ((TestSqlExecutionContext) sqlExecutionContext).setQueryEngineUnpinned(TestExecutionMode.getTestQueryEngine());
                final AssertionError err = Assert.assertThrows(
                        AssertionError.class,
                        () -> assertQuery("SELECT v FROM t").noLeakCheck().returns("v\n999\n")
                );
                TestUtils.assertContains(err.getMessage(), "[seed=12345, engine=");
                TestUtils.assertContains(err.getMessage(), ", readMode=");
                // Annotating a second time is idempotent.
                Assert.assertSame(err, TestExecutionMode.annotateFailure(err));
            }

            try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.LEGACY, ReadMode.MMAP, 12_345L, "FailTest#noAnnotate")) {
                ((TestSqlExecutionContext) sqlExecutionContext).setQueryEngineUnpinned(QueryEngine.LEGACY);
                final AssertionError err = Assert.assertThrows(
                        AssertionError.class,
                        () -> assertQuery("SELECT v FROM t").noLeakCheck().returns("v\n999\n")
                );
                TestUtils.assertNotContains(err.getMessage(), "[seed=");
            }
        });
    }

    @Test
    public void testParseModesAndSeedValidation() {
        Assert.assertEquals(EngineMode.LEGACY, TestExecutionMode.parseEngineMode("legacy"));
        Assert.assertEquals(EngineMode.LEGACY, TestExecutionMode.parseEngineMode("LEGACY"));
        Assert.assertEquals(EngineMode.BATCH, TestExecutionMode.parseEngineMode("batch"));
        Assert.assertEquals(EngineMode.BATCH, TestExecutionMode.parseEngineMode("Batch"));
        Assert.assertEquals(EngineMode.RANDOM, TestExecutionMode.parseEngineMode("random"));
        Assert.assertEquals(EngineMode.RANDOM, TestExecutionMode.parseEngineMode("RANDOM"));
        for (String invalid : new String[]{null, "", "both", "mmap", "auto"}) {
            final IllegalArgumentException e = Assert.assertThrows(
                    IllegalArgumentException.class,
                    () -> TestExecutionMode.parseEngineMode(invalid)
            );
            TestUtils.assertContains(e.getMessage(), "questdb.test.query.engine must name a query engine (legacy, batch, or random)");
        }

        Assert.assertEquals(ReadMode.MMAP, TestExecutionMode.parseReadMode("mmap"));
        Assert.assertEquals(ReadMode.MMAP, TestExecutionMode.parseReadMode("MMAP"));
        Assert.assertEquals(ReadMode.IO, TestExecutionMode.parseReadMode("io"));
        Assert.assertEquals(ReadMode.IO, TestExecutionMode.parseReadMode("IO"));
        Assert.assertEquals(ReadMode.DIRECT_IO, TestExecutionMode.parseReadMode("direct_io"));
        Assert.assertEquals(ReadMode.DIRECT_IO, TestExecutionMode.parseReadMode("DIRECT_IO"));
        Assert.assertEquals(ReadMode.RANDOM, TestExecutionMode.parseReadMode("random"));
        Assert.assertEquals(ReadMode.RANDOM, TestExecutionMode.parseReadMode("Random"));
        for (String invalid : new String[]{null, "", "direct", "o_direct", "legacy"}) {
            final IllegalArgumentException e = Assert.assertThrows(
                    IllegalArgumentException.class,
                    () -> TestExecutionMode.parseReadMode(invalid)
            );
            TestUtils.assertContains(e.getMessage(), "questdb.test.batch.read.mode must name a batch read mode (mmap, io, direct_io, or random)");
        }

        Assert.assertEquals(99L, TestExecutionMode.parseSeed(null, 99L));
        Assert.assertEquals(99L, TestExecutionMode.parseSeed("", 99L));
        Assert.assertEquals(0L, TestExecutionMode.parseSeed("0", 99L));
        Assert.assertEquals(42L, TestExecutionMode.parseSeed(" 42 ", 99L));
        Assert.assertEquals(Long.MIN_VALUE, TestExecutionMode.parseSeed(String.valueOf(Long.MIN_VALUE), 99L));
        Assert.assertEquals(Long.MAX_VALUE, TestExecutionMode.parseSeed(String.valueOf(Long.MAX_VALUE), 99L));
        Assert.assertThrows(IllegalArgumentException.class, () -> TestExecutionMode.parseSeed("not-a-seed", 99L));
    }

    @Test
    public void testPerQueryRandomEngineInQueryAssertion() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            final String expected = "v\n1\n2\n3\n4\n5\n";

            final ObjList<Boolean> run1 = runRandomEngineSequence(42L, "RandomEngineSeq#test", expected, 24);
            final ObjList<Boolean> run2 = runRandomEngineSequence(42L, "RandomEngineSeq#test", expected, 24);
            Assert.assertEquals(run1, run2);

            int batchCount = 0;
            int legacyCount = 0;
            for (int i = 0, n = run1.size(); i < n; i++) {
                if (run1.getQuick(i)) {
                    batchCount++;
                } else {
                    legacyCount++;
                }
            }
            Assert.assertTrue("expected both LEGACY and BATCH draws, got legacy=" + legacyCount + ", batch=" + batchCount,
                    legacyCount > 0 && batchCount > 0);
        });
    }

    @Test
    public void testPerQueryRandomReadModeAndHintPrecedence() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");

            final List<String> run1 = runRandomReadModeSequence(42L, "RandomReadSeq#test", 30);
            final List<String> run2 = runRandomReadModeSequence(42L, "RandomReadSeq#test", 30);
            Assert.assertEquals(run1, run2);

            Assert.assertTrue("expected MMAP draw: " + run1, run1.contains("MAPPED:buffered"));
            Assert.assertTrue("expected IO draw: " + run1, run1.contains("EXPLICIT:buffered"));
            Assert.assertTrue("expected DIRECT_IO draw: " + run1, run1.contains("EXPLICIT:direct"));

            // Explicit /*+ read_mode(...) */ hints always win over random read mode.
            try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.BATCH, ReadMode.RANDOM, 42L, "HintOverride#test")) {
                ((TestSqlExecutionContext) sqlExecutionContext).setQueryEngineUnpinned(QueryEngine.BATCH);
                final List<String> built = Collections.synchronizedList(new ArrayList<>());
                engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                    @Override
                    public void onGenerate() {
                    }

                    @Override
                    public void onScanBuild(ReadPathPolicy.Path path, ReadPathPolicy.Reason reason, boolean isDirectIo, CharSequence scanName) {
                        built.add(path.name() + ':' + (isDirectIo ? "direct" : "buffered"));
                    }
                });
                try {
                    for (int i = 0; i < 12; i++) {
                        built.clear();
                        try (RecordCursorFactory ignoredFactory = select("SELECT /*+ read_mode(mmap) */ count() FROM t")) {
                            Assert.assertEquals(List.of("MAPPED:buffered"), built);
                        }
                        built.clear();
                        try (RecordCursorFactory ignoredFactory = select("SELECT /*+ read_mode(io) */ count() FROM t")) {
                            Assert.assertEquals(List.of("EXPLICIT:buffered"), built);
                        }
                        built.clear();
                        try (RecordCursorFactory ignoredFactory = select("SELECT /*+ read_mode(direct_io) */ count() FROM t")) {
                            Assert.assertEquals(List.of("EXPLICIT:direct"), built);
                        }
                    }
                } finally {
                    engine.getBatchTestHooks().setCompileObserver(null);
                }
            }
        });
    }

    @Test
    public void testProductionConfigurationAlwaysDelegatesToFromConfiguration() {
        try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.RANDOM, ReadMode.RANDOM, 42L, "ProdHook#test")) {
            final CairoConfiguration prodMmap = new DefaultCairoConfiguration(root);
            final CairoConfiguration prodIo = new DefaultCairoConfiguration(root) {
                @Override
                public ColumnReadMode getBatchReadMode() {
                    return ColumnReadMode.IO;
                }
            };
            final CairoConfiguration prodDirect = new DefaultCairoConfiguration(root) {
                @Override
                public ColumnReadMode getBatchReadMode() {
                    return ColumnReadMode.IO;
                }

                @Override
                public boolean isBatchReadDirectIoEnabled() {
                    return true;
                }
            };
            final CairoConfiguration wrappedDirect = new CairoConfigurationWrapper(prodDirect);
            for (int i = 0; i < 20; i++) {
                Assert.assertEquals(ScanReadMode.MMAP, prodMmap.resolveBatchReadMode());
                Assert.assertEquals(ScanReadMode.IO, prodIo.resolveBatchReadMode());
                Assert.assertEquals(ScanReadMode.DIRECT_IO, prodDirect.resolveBatchReadMode());
                Assert.assertEquals(ScanReadMode.DIRECT_IO, wrappedDirect.resolveBatchReadMode());
                Assert.assertEquals(QueryEngine.LEGACY, prodMmap.resolveSqlQueryEngine(QueryEngine.LEGACY));
                Assert.assertEquals(QueryEngine.BATCH, prodMmap.resolveSqlQueryEngine(QueryEngine.BATCH));
                Assert.assertEquals(QueryEngine.BATCH, wrappedDirect.resolveSqlQueryEngine(QueryEngine.BATCH));
            }
        }
    }

    @Test
    public void testComparisonFailureAndLegacyNaContextPreserved() {
        try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.RANDOM, ReadMode.RANDOM, 77_777L, "FailFormat#test")) {
            // 1. After a BATCH query draws DIRECT_IO, starting a LEGACY query reports readMode=n/a (never stale direct_io).
            TestExecutionMode.beginQueryContext(QueryEngine.BATCH);
            TestExecutionMode.recordActiveReadMode(ScanReadMode.DIRECT_IO);
            Assert.assertEquals("[seed=77777, engine=batch, readMode=direct_io]", TestExecutionMode.formatContext());

            TestExecutionMode.beginQueryContext(QueryEngine.LEGACY);
            Assert.assertEquals("[seed=77777, engine=legacy, readMode=n/a]", TestExecutionMode.formatContext());

            // 2. Starting a BATCH query that fails before ReadPathPolicy draws a read mode also reports readMode=n/a.
            TestExecutionMode.beginQueryContext(QueryEngine.BATCH);
            Assert.assertEquals("[seed=77777, engine=batch, readMode=n/a]", TestExecutionMode.formatContext());

            // 3. ComparisonFailure retains its concrete type, expected, actual, cause, and suppressed exceptions.
            TestExecutionMode.recordActiveReadMode(ScanReadMode.IO);
            final RuntimeException cause = new RuntimeException("root cause");
            final RuntimeException suppressed = new RuntimeException("suppressed");
            final ComparisonFailure withMsg = new ComparisonFailure("plan mismatch", "expectedA", "actualB");
            withMsg.initCause(cause);
            withMsg.addSuppressed(suppressed);
            final AssertionError annotatedWithMsg = TestExecutionMode.annotateFailure(withMsg);
            Assert.assertTrue(annotatedWithMsg instanceof ComparisonFailure);
            final ComparisonFailure cfWithMsg = (ComparisonFailure) annotatedWithMsg;
            Assert.assertEquals("expectedA", cfWithMsg.getExpected());
            Assert.assertEquals("actualB", cfWithMsg.getActual());
            Assert.assertSame(cause, cfWithMsg.getCause());
            Assert.assertEquals(1, cfWithMsg.getSuppressed().length);
            Assert.assertSame(suppressed, cfWithMsg.getSuppressed()[0]);
            TestUtils.assertContains(cfWithMsg.getMessage(), "plan mismatch [seed=77777, engine=batch, readMode=io]");
            Assert.assertSame(cfWithMsg, TestExecutionMode.annotateFailure(cfWithMsg));

            final ComparisonFailure noMsg = new ComparisonFailure(null, "exp1", "act2");
            final AssertionError annotatedNoMsg = TestExecutionMode.annotateFailure(noMsg);
            Assert.assertTrue(annotatedNoMsg instanceof ComparisonFailure);
            final ComparisonFailure cfNoMsg = (ComparisonFailure) annotatedNoMsg;
            Assert.assertEquals("exp1", cfNoMsg.getExpected());
            Assert.assertEquals("act2", cfNoMsg.getActual());
            TestUtils.assertContains(cfNoMsg.getMessage(), "[seed=77777, engine=batch, readMode=io]");
        }
    }

    @Test
    public void testExecutionModeRulePropagatesInternalAssumptionViolatedException() throws Throwable {
        final AssumptionViolatedException internalAssumption = new AssumptionViolatedException("skip via internal superclass");
        final Statement failingStatement = new Statement() {
            @Override
            public void evaluate() {
                throw internalAssumption;
            }
        };
        final Description desc = Description.createTestDescription(TestExecutionModeTest.class, "syntheticSkip");
        try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.RANDOM, ReadMode.RANDOM, 42L, "Skip#test")) {
            final AssumptionViolatedException thrown = Assert.assertThrows(
                    AssumptionViolatedException.class,
                    () -> executionModeRule.apply(failingStatement, desc).evaluate()
            );
            Assert.assertSame(internalAssumption, thrown);
        }
    }

    @Test
    public void testOrderByDescDoesNotPrematurelyPinReadModeAndAgreesWithReadPathPolicy() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE ts_t AS (
                        SELECT x id, (x % 7)::INT v, (x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(200)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final String sql = "SELECT id, v FROM ts_t ORDER BY ts DESC, id";
            try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.BATCH, ReadMode.RANDOM, 42L, "OrderPlan#test")) {
                ((TestSqlExecutionContext) sqlExecutionContext).setQueryEngineUnpinned(QueryEngine.BATCH);
                final EnumSet<ScanReadMode> modesSeen = EnumSet.noneOf(ScanReadMode.class);
                final StringSink sink = new StringSink();
                for (int i = 0; i < 30; i++) {
                    sink.clear();
                    printSql("EXPLAIN " + sql, sink);
                    Assert.assertFalse(
                            "OrderPlanning must not call getBatchReadMode() and prematurely pin observedReadMode",
                            TestExecutionMode.isReadModeObserved()
                    );
                    final String plan = sink.toString();
                    final boolean isIo = plan.contains("read: io");
                    final boolean isDirect = plan.contains("read: direct_io");
                    final ScanReadMode mode = isDirect ? ScanReadMode.DIRECT_IO : (isIo ? ScanReadMode.IO : ScanReadMode.MMAP);
                    modesSeen.add(mode);
                    // OrderPlanning requests a backward scan ONLY when the scan read mode is mapped (MMAP).
                    // Under explicit reads (IO / DIRECT_IO), OrderPlanning and ReadPathPolicy must agree.
                    final boolean hasBackwardScan = plan.contains("order: ts desc");
                    Assert.assertEquals(
                            "OrderPlanning backward scan and ReadPathPolicy mode disagreed on iter " + i + ":\n" + plan,
                            !mode.isExplicit(),
                            hasBackwardScan
                    );
                }
                Assert.assertEquals("ORDER BY ts DESC, id must still draw all 3 read modes across compiles", 3, modesSeen.size());
            }
        });
    }

    @Test
    public void testWorkerThreadLocalDoesNotLeakAcrossScopes() throws Exception {
        final CountDownLatch scope1Recorded = new CountDownLatch(1);
        final CountDownLatch scope2Ready = new CountDownLatch(1);
        final CountDownLatch scope2Checked = new CountDownLatch(1);
        final AtomicReference<String> scope2Formatted = new AtomicReference<>();
        final AtomicReference<ScanReadMode> scope2Observed = new AtomicReference<>();
        final AtomicReference<Throwable> workerError = new AtomicReference<>();

        final Thread worker = new Thread(() -> {
            try {
                // Scope 1: record BATCH + DIRECT_IO on this pooled worker thread.
                TestExecutionMode.beginQueryContext(QueryEngine.BATCH);
                TestExecutionMode.recordActiveReadMode(ScanReadMode.DIRECT_IO);
                scope1Recorded.countDown();

                scope2Ready.await();
                // Scope 2: same worker thread without ever clearing its ThreadLocal must ignore scope 1's state.
                scope2Formatted.set(TestExecutionMode.formatContext());
                scope2Observed.set(TestExecutionMode.observeTestReadMode());
            } catch (Throwable th) {
                workerError.set(th);
            } finally {
                scope2Checked.countDown();
            }
        }, "test-exec-mode-tl-worker");

        try (var scope1 = TestExecutionMode.withModeForTesting(EngineMode.RANDOM, ReadMode.RANDOM, 111L, "TL#scope1")) {
            worker.start();
            scope1Recorded.await();
        }

        // Pick a seed/testId whose default test engine is LEGACY and test read mode is MMAP (not BATCH/DIRECT_IO).
        long scope2Seed = 1L;
        while (TestExecutionMode.selectTestEngine(scope2Seed, TestExecutionMode.hashTestId("TL#scope2")) != QueryEngine.LEGACY
                || TestExecutionMode.selectTestReadMode(scope2Seed, TestExecutionMode.hashTestId("TL#scope2")) != ScanReadMode.MMAP) {
            scope2Seed++;
        }
        try (var scope2 = TestExecutionMode.withModeForTesting(EngineMode.RANDOM, ReadMode.RANDOM, scope2Seed, "TL#scope2")) {
            scope2Ready.countDown();
            scope2Checked.await();
        }
        worker.join(10_000);
        if (workerError.get() != null) {
            throw new AssertionError("worker failed", workerError.get());
        }
        Assert.assertEquals(
                "[seed=" + scope2Seed + ", engine=legacy, readMode=n/a]",
                scope2Formatted.get()
        );
        Assert.assertEquals(ScanReadMode.MMAP, scope2Observed.get());
    }

    private ObjList<Boolean> runRandomEngineSequence(long seed, String testId, String expected, int queries) throws Exception {
        final ObjList<Boolean> wasBatch = new ObjList<>(queries);
        try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.RANDOM, ReadMode.MMAP, seed, testId)) {
            final QueryEngine initial = TestExecutionMode.getTestQueryEngine();
            ((TestSqlExecutionContext) sqlExecutionContext).setQueryEngineUnpinned(initial);
            final AtomicInteger batchCompiles = new AtomicInteger();
            engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                @Override
                public void onGenerate() {
                    batchCompiles.incrementAndGet();
                }
            });
            try {
                for (int i = 0; i < queries; i++) {
                    batchCompiles.set(0);
                    assertQuery("SELECT v FROM t").noLeakCheck().expectSize().returns(expected);
                    Assert.assertEquals(initial, sqlExecutionContext.getQueryEngine());
                    wasBatch.add(batchCompiles.get() > 0);
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
            }
        }
        return wasBatch;
    }

    private List<String> runRandomReadModeSequence(long seed, String testId, int queries) throws Exception {
        final List<String> observed = new ArrayList<>(queries);
        try (var ignored = TestExecutionMode.withModeForTesting(EngineMode.BATCH, ReadMode.RANDOM, seed, testId)) {
            ((TestSqlExecutionContext) sqlExecutionContext).setQueryEngineUnpinned(QueryEngine.BATCH);
            final List<String> built = Collections.synchronizedList(new ArrayList<>());
            engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                @Override
                public void onGenerate() {
                }

                @Override
                public void onScanBuild(ReadPathPolicy.Path path, ReadPathPolicy.Reason reason, boolean isDirectIo, CharSequence scanName) {
                    built.add(path.name() + ':' + (isDirectIo ? "direct" : "buffered"));
                }
            });
            try {
                for (int i = 0; i < queries; i++) {
                    built.clear();
                    try (RecordCursorFactory ignoredFactory = select("SELECT sum(v) FROM t")) {
                        Assert.assertEquals(1, built.size());
                        observed.add(built.getFirst());
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
            }
        }
        return observed;
    }
}
