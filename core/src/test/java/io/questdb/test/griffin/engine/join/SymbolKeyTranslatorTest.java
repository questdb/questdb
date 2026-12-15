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

package io.questdb.test.griffin.engine.join;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.engine.join.SymbolKeyTranslator;
import io.questdb.griffin.engine.join.IntHashJoinBuild;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.LimitedMemoryTracker;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

/**
 * Pins the ways {@link SymbolKeyTranslator} translates probe symbol keys into build symbol keys.
 * Lazily, a probe key looks its text up in the build dictionary the first time a probe meets it.
 * When the build dictionary is small next to the probe dictionary, the translation opens filled
 * instead: each build key looks its text up in the probe dictionary once, into a cache indexed by
 * probe key for the fused GROUP BY, and into a hash map of the build's texts, the build map, for
 * the parallel hash join. Either way, every probe key must translate to the same build key. The
 * fill relies on a probe dictionary that holds each text once and looks a text up cheaply, so it
 * runs only over a probe dictionary that the caller found eligible.
 * <p>
 * The shared translation opens only for a probe that reads enough rows: for the fused GROUP BY,
 * one row per 256 keys of the probe dictionary; for the parallel hash join, one row per four keys
 * that its build holds, at most as many as the build dictionary's, when it fills the build map, and
 * one row per key of the probe dictionary when it opens the cache unresolved. Below that, each view
 * translates through a lazy cache of its own, and every probe key must still translate to the build
 * key that its text has in the build dictionary.
 * <p>
 * The parallel hash join fills the build map from the keys of its frozen build, which a cursor
 * yields: a build that holds as many keys as its dictionary has texts fills from the dictionary, in
 * its order, a build of at least one key per 16 texts fills from its keys in the dictionary's order,
 * and a sparser build in the cursor's order. A probe key whose text no build row holds reads
 * VALUE_NOT_FOUND, under which the build holds no row either.
 */
public class SymbolKeyTranslatorTest extends AbstractCairoTest {
    private static final SqlExecutionCircuitBreaker NOOP = SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
    // The server default of cairo.sql.join.symbol.translation.cache.capacity: the entries past which a
    // view's own cache stops allocating.
    private static final int SLOT_CACHE_CAPACITY = 1_000_000;
    // The reach of an execution whose probe rows the caller does not know, which keeps the shared cache.
    private static final long UNKNOWN_REACH = Long.MAX_VALUE;

    @Test
    public void testAutoScaledProbeDictionaryIsEligible() throws Exception {
        assertMemoryLeak(() -> {
            Assert.assertTrue(configuration.autoScaleSymbolCapacity());
            execute("CREATE TABLE t (s SYMBOL CAPACITY 128)");
            // One commit of 2,000 texts outgrows the declared capacity fifteen times over, and
            // auto-scaling raises the capacity right after it.
            execute("INSERT INTO t SELECT 's' || x FROM long_sequence(2_000)");
            try (TableReader reader = getReader("t")) {
                Assert.assertEquals(2_000, reader.getSymbolMapReader(0).getSymbolCount());
                Assert.assertEquals(1_024, reader.getSymbolMapReader(0).getSymbolCapacity());
                Assert.assertTrue(SymbolKeyTranslator.isEligibleProbeDictionary(reader.getSymbolTable(0)));
            }
        });
    }

    @Test
    public void testBreakerTripWhileFillingFromTheBuildReleasesTheCache() throws Exception {
        assertMemoryLeak(() -> {
            // 300,000 probe keys clear in two MiB chunks, and 2,048 build keys resolve across
            // several breaker checks after them.
            final int buildKeyCount = 2_048;
            GeneratedDictionary probe = new GeneratedDictionary(300_000, 1);
            GeneratedDictionary build = new GeneratedDictionary(buildKeyCount, 7);
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(16 << 20);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                CountingSqlExecutionCircuitBreaker counting = new CountingSqlExecutionCircuitBreaker(NOOP);
                translator.of(probe, build, true, UNKNOWN_REACH, false, null, SLOT_CACHE_CAPACITY, tracker, counting);
                Assert.assertEquals(buildKeyCount, probe.keyOfCalls);
                final long checkCount = counting.getCheckCount();
                translator.close();
                Assert.assertEquals(0, tracker.getUsed());

                boolean isTrippedWhileResolving = false;
                for (long tripAt = 1; tripAt <= checkCount; tripAt++) {
                    probe.keyOfCalls = 0;
                    TrippingCircuitBreaker breaker = new TrippingCircuitBreaker(tripAt);
                    CairoException error = Assert.assertThrows(CairoException.class, () -> translator.of(probe, build, true, UNKNOWN_REACH, false, null, SLOT_CACHE_CAPACITY, tracker, breaker));
                    Assert.assertTrue(error.isCancellation());
                    // A trip releases the cache, whichever loop it lands in.
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(0, translator.getSizeInBytes());
                    Assert.assertFalse(translator.isFilledFromBuild());
                    isTrippedWhileResolving |= probe.keyOfCalls > 0 && probe.keyOfCalls < buildKeyCount;
                }
                // The breaker trips between build keys, not only while the cache clears.
                Assert.assertTrue(isTrippedWhileResolving);

                // The same translator opens again and translates every key.
                translator.of(probe, build, true, UNKNOWN_REACH, false, null, SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertTrue(translator.isFilledFromBuild());
                Assert.assertEquals(translator.getSizeInBytes(), tracker.getUsed());
                view.of(translator, probe, build);
                build.keyOfCalls = 0;
                for (int key = 0; key < 300_000; key++) {
                    Assert.assertEquals(key % 7 == 0 && key / 7 < buildKeyCount ? key / 7 : SymbolTable.VALUE_NOT_FOUND, view.translate(key));
                }
                Assert.assertEquals(0, build.keyOfCalls);
                view.close();
                translator.close();
                Assert.assertEquals(0, tracker.getUsed());

                // A memory limit the cache exceeds fails the fill before it starts and leaves the
                // translator reusable too.
                tracker.setLimit(1_024);
                probe.keyOfCalls = 0;
                CairoException error = Assert.assertThrows(CairoException.class, () -> translator.of(probe, build, true, UNKNOWN_REACH, false, null, SLOT_CACHE_CAPACITY, tracker, NOOP));
                Assert.assertTrue(error.isOutOfMemory());
                Assert.assertEquals(0, probe.keyOfCalls);
                Assert.assertEquals(0, tracker.getUsed());
                Assert.assertEquals(0, translator.getSizeInBytes());
                Assert.assertFalse(translator.isFilledFromBuild());
            }
        });
    }

    @Test
    public void testBreakerTripWhileFillingTheBuildMapReleasesIt() throws Exception {
        assertMemoryLeak(() -> {
            // 2,048 build keys resolve across two breaker checks, at build keys 0 and 1,024, and the
            // build map takes their 2,048 entries, of which build key b holds probe key 7 * b.
            final int buildKeyCount = 2_048;
            GeneratedDictionary probe = new GeneratedDictionary(300_000, 1);
            GeneratedDictionary build = new GeneratedDictionary(buildKeyCount, 7);
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(16 << 20);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                CountingSqlExecutionCircuitBreaker counting = new CountingSqlExecutionCircuitBreaker(NOOP);
                translator.of(probe, build, true, UNKNOWN_REACH, true, everyKey(build), SLOT_CACHE_CAPACITY, tracker, counting);
                Assert.assertTrue(translator.isBuildMapped());
                Assert.assertEquals(buildKeyCount, probe.keyOfCalls);
                Assert.assertEquals(2, counting.getCheckCount());
                Assert.assertEquals(buildMapSize(buildKeyCount), translator.getSizeInBytes());
                translator.close();
                Assert.assertEquals(0, tracker.getUsed());

                for (long tripAt = 1; tripAt <= 2; tripAt++) {
                    probe.keyOfCalls = 0;
                    TrippingCircuitBreaker breaker = new TrippingCircuitBreaker(tripAt);
                    CairoException error = Assert.assertThrows(CairoException.class, () -> translator.of(probe, build, true, UNKNOWN_REACH, true, everyKey(build), SLOT_CACHE_CAPACITY, tracker, breaker));
                    Assert.assertTrue(error.isCancellation());
                    // The second check trips after the first 1,024 build keys resolved.
                    Assert.assertEquals((tripAt - 1) * 1_024, probe.keyOfCalls);
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(0, translator.getSizeInBytes());
                    Assert.assertFalse(translator.isFilledFromBuild());
                    Assert.assertFalse(translator.isBuildMapped());
                }

                // A memory limit that the growing map exceeds fails the fill part-way and leaves the
                // translator reusable: the map's first 256 bytes and its first doubling, to 512 bytes,
                // which it takes while it still holds the 256, fit 1,024 bytes, and the next doubling,
                // to 1,024 bytes next to the 512, does not.
                tracker.setLimit(1_024);
                probe.keyOfCalls = 0;
                CairoException error = Assert.assertThrows(CairoException.class, () -> translator.of(probe, build, true, UNKNOWN_REACH, true, everyKey(build), SLOT_CACHE_CAPACITY, tracker, NOOP));
                Assert.assertTrue(error.isOutOfMemory());
                // The map doubles as its 32nd entry arrives.
                Assert.assertEquals(32, probe.keyOfCalls);
                Assert.assertEquals(0, tracker.getUsed());
                Assert.assertEquals(0, translator.getSizeInBytes());
                Assert.assertFalse(translator.isBuildMapped());

                tracker.setLimit(16 << 20);
                translator.of(probe, build, true, UNKNOWN_REACH, true, everyKey(build), SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertEquals(translator.getSizeInBytes(), tracker.getUsed());
                view.of(translator, probe, build);
                build.keyOfCalls = 0;
                for (int key = 0; key < 300_000; key++) {
                    Assert.assertEquals(key % 7 == 0 && key / 7 < buildKeyCount ? key / 7 : SymbolTable.VALUE_NOT_FOUND, view.translate(key));
                }
                Assert.assertEquals(0, build.keyOfCalls);
                view.close();
                translator.close();
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testBuildMapFillOrderTurnsAtOneKeyPer16Texts() throws Exception {
        assertMemoryLeak(() -> {
            // A build of 256 keys, which the cursor yields scrambled, and of which build key b holds the text of
            // probe key 7 * b. Over a dictionary of 4,096 texts, they are exactly one key per 16 texts, and the
            // fill looks them up in the dictionary's order; over a dictionary of 4,097 texts, they are fewer,
            // and the fill looks them up in the cursor's order. Either way, each key looks its text up once.
            // The key of rank r in ascending order is 16 * r + r % 16, 0 to 4,095.
            final int[] keys = new int[256];
            for (int i = 0; i < keys.length; i++) {
                final int rank = (i * 167) % 256;
                keys[i] = 16 * rank + rank % 16;
            }
            final boolean[] isHeld = new boolean[4_096];
            for (int key : keys) {
                isHeld[key] = true;
            }
            for (int buildDictionaryKeyCount : new int[]{4_096, 4_097}) {
                final boolean isDictionaryOrder = buildDictionaryKeyCount == 4_096;
                final String message = "build dictionary keys " + buildDictionaryKeyCount;
                GeneratedDictionary probe = new GeneratedDictionary(300_000, 1);
                GeneratedDictionary build = new GeneratedDictionary(buildDictionaryKeyCount, 7, true);
                BuildKeys buildKeys = new BuildKeys(keys.length, keys);
                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(1 << 20);
                     SymbolKeyTranslator translator = new SymbolKeyTranslator();
                     SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                    translator.of(probe, build, true, UNKNOWN_REACH, true, buildKeys, SLOT_CACHE_CAPACITY, tracker, NOOP);
                    Assert.assertTrue(message, translator.isBuildMapped());
                    Assert.assertEquals(message, 1, buildKeys.toTopCalls);
                    Assert.assertEquals(message, 256, buildKeys.nextCalls);
                    Assert.assertNotNull(message, build.valueOfKeys);
                    Assert.assertEquals(message, 256, build.valueOfKeys.size());
                    for (int i = 0; i < 256; i++) {
                        final int expectedKey = isDictionaryOrder ? 16 * i + i % 16 : keys[i];
                        Assert.assertEquals(message + ", lookup " + i, expectedKey, build.valueOfKeys.getQuick(i));
                    }
                    Assert.assertEquals(message, 256, probe.keyOfCalls);
                    Assert.assertEquals(message, 0, build.keyOfCalls);
                    Assert.assertEquals(message, buildMapSize(256), translator.getSizeInBytes());
                    Assert.assertEquals(message, translator.getSizeInBytes(), tracker.getUsed());
                    view.of(translator, probe, build);
                    for (int key = 0; key < 300_000; key++) {
                        final boolean isMapped = key % 7 == 0 && key / 7 < 4_096 && isHeld[key / 7];
                        Assert.assertEquals(message + ", key " + key, isMapped ? key / 7 : SymbolTable.VALUE_NOT_FOUND, view.translate(key));
                    }
                    Assert.assertEquals(message, 0, build.keyOfCalls);
                    view.close();
                    translator.close();
                    Assert.assertEquals(message, 0, tracker.getUsed());
                }
            }
        });
    }

    @Test
    public void testBuildMapFillsADenseBuildInDictionaryOrder() throws Exception {
        assertMemoryLeak(() -> {
            // A build of 1,000 keys over a dictionary of 4,097 texts, at least one key per 16 texts, of which
            // build key b holds the text of probe key 7 * b: the fill looks each key up once, in the
            // dictionary's order, whatever order the cursor yields them in. The cursor also yields repeats,
            // NULL's key and keys past the dictionary, which look nothing up, and bounds its distinct keys
            // at 1,003.
            final int[] distinct = new int[1_000];
            distinct[0] = 0;
            distinct[1] = 63;
            distinct[2] = 64;
            distinct[3] = 4_096;
            for (int i = 4; i < 1_000; i++) {
                distinct[i] = 4 * (i - 4) + 1;
            }
            final int[] keys = new int[1_007];
            for (int i = 0; i < 1_000; i++) {
                keys[i] = distinct[(i * 389) % 1_000];
            }
            final int[] extra = {0, 4_096, 64, SymbolTable.VALUE_IS_NULL, 4_097, 5_000, 63};
            System.arraycopy(extra, 0, keys, 1_000, extra.length);
            final boolean[] isHeld = new boolean[4_097];
            for (int key : distinct) {
                isHeld[key] = true;
            }
            GeneratedDictionary probe = new GeneratedDictionary(300_000, 1);
            GeneratedDictionary build = new GeneratedDictionary(4_097, 7, true);
            BuildKeys buildKeys = new BuildKeys(1_003, keys);
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(1 << 20);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                translator.of(probe, build, true, UNKNOWN_REACH, true, buildKeys, SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertTrue(translator.isBuildMapped());
                Assert.assertEquals(1, buildKeys.toTopCalls);
                Assert.assertEquals(keys.length, buildKeys.nextCalls);
                // The held keys, each once, in ascending order.
                Assert.assertNotNull(build.valueOfKeys);
                Assert.assertEquals(1_000, build.valueOfKeys.size());
                for (int key = 0, i = 0; key < 4_097; key++) {
                    if (isHeld[key]) {
                        Assert.assertEquals(key, build.valueOfKeys.getQuick(i++));
                    }
                }
                Assert.assertEquals(1_000, probe.keyOfCalls);
                Assert.assertEquals(0, build.keyOfCalls);
                // The bitmap went back once the map filled.
                Assert.assertEquals(buildMapSize(1_000), translator.getSizeInBytes());
                Assert.assertEquals(translator.getSizeInBytes(), tracker.getUsed());
                view.of(translator, probe, build);
                for (int key = 0; key < 300_000; key++) {
                    final boolean isMapped = key % 7 == 0 && key / 7 < 4_097 && isHeld[key / 7];
                    Assert.assertEquals("key " + key, isMapped ? key / 7 : SymbolTable.VALUE_NOT_FOUND, view.translate(key));
                }
                Assert.assertEquals(0, build.keyOfCalls);
                Assert.assertEquals(0, probe.valueOfCalls);
                view.close();
                translator.close();
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testBuildMapCompositeKeyDeduplicatesDenseAndSparseBuilds() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Dense composite key (M6): K >= B (8,000 composite keys over B = 4,096 dictionary
            //    entries, holding only 100 distinct SYMBOL values). Because isDistinct() is false,
            //    fillBuildMap() uses the bitmap key-order pass instead of walking all 4,096 texts.
            final int[] denseKeys = new int[8_000];
            for (int i = 0; i < denseKeys.length; i++) {
                denseKeys[i] = (i % 100) * 41;
            }
            final GeneratedDictionary probe = new GeneratedDictionary(40_000, 1);
            final GeneratedDictionary build = new GeneratedDictionary(4_096, 2, true);
            final BuildKeys denseCursor = new BuildKeys(denseKeys.length, denseKeys, false);
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(1 << 20);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                translator.of(probe, build, true, 10_000, 1, true, denseCursor, SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertTrue(translator.isBuildMapped());
                Assert.assertTrue(translator.isFilledFromBuild());
                Assert.assertEquals(1, denseCursor.toTopCalls);
                Assert.assertEquals(denseKeys.length, denseCursor.nextCalls);
                // Only the 100 present symbols are looked up in the probe dictionary, not all 4,096.
                Assert.assertEquals(100, probe.keyOfCalls);
                Assert.assertEquals(0, build.keyOfCalls);
                Assert.assertEquals(8L * 256, translator.getSizeInBytes());
                Assert.assertEquals(translator.getSizeInBytes(), tracker.getUsed());
                view.of(translator, probe, build);
                for (int i = 0; i < 100; i++) {
                    final int bk = i * 41;
                    Assert.assertEquals(bk, view.translate(bk * 2));
                }
                Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, view.translate(2));
            }

            // 2. Empty build dictionary with non-distinct cursor (buildKeyCount == 0): no zero-byte
            //    bitmap allocation and empty buildMap.
            final GeneratedDictionary emptyBuild = new GeneratedDictionary(0, 2, true);
            final BuildKeys emptyCursor = new BuildKeys(0, new int[0], false);
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(1 << 20);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator()) {
                translator.of(probe, emptyBuild, true, 10_000, 1, true, emptyCursor, SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertTrue(translator.isBuildMapped());
                Assert.assertEquals(0, emptyCursor.toTopCalls);
            }

            // 3. Sparse composite key (M8): K * 16 < B (500 composite keys over B = 10,000 texts,
            //    covering 50 distinct symbols repeated 10 times each). seenBuildKeys deduplicates
            //    every repeat so probe.keyOf is called 50 times (not 500) and build.keyOf 0 times.
            final int[] sparseKeys = new int[500];
            for (int i = 0; i < sparseKeys.length; i++) {
                sparseKeys[i] = (i % 50) * 199;
            }
            final GeneratedDictionary sparseProbe = new GeneratedDictionary(100_000, 1);
            final GeneratedDictionary sparseBuild = new GeneratedDictionary(10_000, 2, true);
            final BuildKeys sparseCursor = new BuildKeys(sparseKeys.length, sparseKeys, false);
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(1 << 20);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                translator.of(sparseProbe, sparseBuild, true, 1_000, 1, true, sparseCursor, SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertTrue(translator.isBuildMapped());
                Assert.assertEquals(1, sparseCursor.toTopCalls);
                Assert.assertEquals(sparseKeys.length, sparseCursor.nextCalls);
                Assert.assertEquals(50, sparseProbe.keyOfCalls);
                Assert.assertEquals(0, sparseBuild.keyOfCalls);
                // 50 entries in 128 slots of 8 bytes; seenBuildKeys scratch map is closed and freed.
                Assert.assertEquals(8L * 128, translator.getSizeInBytes());
                Assert.assertEquals(translator.getSizeInBytes(), tracker.getUsed());
                view.of(translator, sparseProbe, sparseBuild);
                for (int i = 0; i < 50; i++) {
                    final int bk = i * 199;
                    Assert.assertEquals(bk, view.translate(bk * 2));
                }
                Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, view.translate(2));
            }

            // 4. OOM while growing seenBuildKeys releases all tracked memory cleanly.
            try (LimitedMemoryTracker tightTracker = new LimitedMemoryTracker(512);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator()) {
                final BuildKeys oomCursor = new BuildKeys(sparseKeys.length, sparseKeys, false);
                final CairoException e = Assert.assertThrows(
                        CairoException.class,
                        () -> translator.of(sparseProbe, sparseBuild, true, 1_000, 1, true, oomCursor, SLOT_CACHE_CAPACITY, tightTracker, NOOP)
                );
                Assert.assertTrue(e.isOutOfMemory());
                Assert.assertEquals(0, tightTracker.getUsed());
            }

            // 5. Duplicate text under two different build keys still resolves via buildKeyTable.keyOf().
            final Dictionary dupProbe = new Dictionary(new String[]{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "p"});
            final Dictionary dupBuild = new Dictionary(true, "a", "a");
            final BuildKeys dupCursor = new BuildKeys(2, new int[]{0, 1}, false);
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(1 << 20);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                translator.of(dupProbe, dupBuild, true, 100, 1, true, dupCursor, SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertTrue(translator.isBuildMapped());
                // key 1 had the same text as key 0 (different buildKey != 0), so keyOf() picked key 1.
                Assert.assertEquals(1, dupBuild.keyOfCalls);
                view.of(translator, dupProbe, dupBuild);
                Assert.assertEquals(1, view.translate(0));
            }
        });
    }

    @Test
    public void testBuildMapThresholdScalesWithParallelism() throws Exception {
        assertMemoryLeak(() -> {
            // 100 build keys over a 10,000-text probe dictionary:
            //   parallelism = 1 -> threshold ceil(100 * 1 / 4) = 25
            //   parallelism = 4 -> threshold ceil(100 * 4 / 4) = 100
            //   parallelism = 8 -> threshold ceil(100 * 8 / 4) = 200
            final int[] keys = new int[100];
            for (int i = 0; i < 100; i++) {
                keys[i] = i;
            }
            final GeneratedDictionary probe = new GeneratedDictionary(10_000, 1);
            final GeneratedDictionary build = new GeneratedDictionary(100, 2, true);
            final BuildKeys buildKeys = new BuildKeys(100, keys);
            for (int parallelism : new int[]{1, 4, 8}) {
                final long threshold = (100L * parallelism + 3) / 4;
                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(1 << 20);
                     SymbolKeyTranslator translator = new SymbolKeyTranslator()) {
                    translator.of(probe, build, true, threshold - 1, parallelism, true, buildKeys, SLOT_CACHE_CAPACITY, tracker, NOOP);
                    Assert.assertTrue("parallelism " + parallelism, translator.isSlotCached());
                    Assert.assertFalse("parallelism " + parallelism, translator.isBuildMapped());
                    // Widening below threshold stays slot-cached; widening to threshold opens build map.
                    Assert.assertFalse("parallelism " + parallelism, translator.widen(threshold - 1, parallelism, NOOP));
                    Assert.assertTrue("parallelism " + parallelism, translator.isSlotCached());
                    Assert.assertTrue("parallelism " + parallelism, translator.widen(threshold, parallelism, NOOP));
                    Assert.assertFalse("parallelism " + parallelism, translator.isSlotCached());
                    Assert.assertTrue("parallelism " + parallelism, translator.isBuildMapped());
                }
            }
        });
    }

    @Test
    public void testBuildMapFillsFromTheKeysOfASparseBuild() throws Exception {
        assertMemoryLeak(() -> {
            // A build of 100 keys over a dictionary of 4,096 texts, fewer than one key per 16 texts, of which
            // build key b holds the text of probe key 2 * b: the build map opens from ceil(100 / 4) = 25
            // probe rows, and the fill looks the 100 keys up, in the cursor's order, rather than the
            // dictionary's 4,096 texts. A probe key whose text no build row holds reads VALUE_NOT_FOUND from
            // the map, which finds no build row, as that text's build key does. A cursor of 106 keys, see
            // below, opens the map from ceil(106 / 4) = 27 rows.
            final int[] keys = new int[100];
            keys[0] = 4_095;
            for (int i = 1; i < 100; i++) {
                keys[i] = (99 - i) * 41;
            }
            final boolean[] isHeld = new boolean[4_096];
            for (int key : keys) {
                isHeld[key] = true;
            }
            // The same keys, then three repeats, NULL's key and two keys past the dictionary: each repeat
            // looks its text up again, and finds the entry that the key filled, as a composite key's SYMBOL
            // column repeats.
            final int[] repeatingKeys = new int[106];
            System.arraycopy(keys, 0, repeatingKeys, 0, 100);
            final int[] extra = {4_095, 0, 41, SymbolTable.VALUE_IS_NULL, 4_096, 9_000};
            System.arraycopy(extra, 0, repeatingKeys, 100, extra.length);
            for (int[] cursorKeys : new int[][]{keys, repeatingKeys}) {
                final int repeatCount = cursorKeys.length == 100 ? 0 : 3;
                final String message = "repeats " + repeatCount;
                final long buildMapProbeRows = (cursorKeys.length + 3) / 4;
                GeneratedDictionary probe = new GeneratedDictionary(10_000, 1);
                GeneratedDictionary build = new GeneratedDictionary(4_096, 2, true);
                BuildKeys buildKeys = new BuildKeys(cursorKeys.length, cursorKeys);
                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(1 << 20);
                     SymbolKeyTranslator translator = new SymbolKeyTranslator();
                     SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                    translator.of(probe, build, true, buildMapProbeRows - 1, true, buildKeys, SLOT_CACHE_CAPACITY, tracker, NOOP);
                    Assert.assertTrue(message, translator.isSlotCached());
                    Assert.assertEquals(message, 0, buildKeys.toTopCalls);
                    translator.of(probe, build, true, buildMapProbeRows, true, buildKeys, SLOT_CACHE_CAPACITY, tracker, NOOP);
                    Assert.assertTrue(message, translator.isBuildMapped());
                    Assert.assertTrue(message, translator.isFilledFromBuild());
                    Assert.assertEquals(message, 1, buildKeys.toTopCalls);
                    Assert.assertEquals(message, cursorKeys.length, buildKeys.nextCalls);
                    // Each key in the dictionary looked its text up, in the cursor's order.
                    Assert.assertNotNull(build.valueOfKeys);
                    Assert.assertEquals(message, 100 + repeatCount, build.valueOfKeys.size());
                    for (int i = 0; i < 100 + repeatCount; i++) {
                        Assert.assertEquals(message, cursorKeys[i], build.valueOfKeys.getQuick(i));
                    }
                    Assert.assertEquals(message, 100 + repeatCount, probe.keyOfCalls);
                    // Repeating the same buildKey does not re-probe buildKeyTable.keyOf().
                    Assert.assertEquals(message, 0, build.keyOfCalls);
                    // 100 entries in 256 slots of eight bytes.
                    Assert.assertEquals(message, 8 * 256, translator.getSizeInBytes());
                    Assert.assertEquals(message, translator.getSizeInBytes(), tracker.getUsed());
                    view.of(translator, probe, build);
                    build.keyOfCalls = 0;
                    for (int key = 0; key < 10_000; key++) {
                        final boolean isMapped = key % 2 == 0 && key / 2 < 4_096 && isHeld[key / 2];
                        Assert.assertEquals(message + ", key " + key, isMapped ? key / 2 : SymbolTable.VALUE_NOT_FOUND, view.translate(key));
                    }
                    // The map answered every probe key without a lookup.
                    Assert.assertEquals(message, 0, build.keyOfCalls);
                    Assert.assertEquals(message, 0, probe.valueOfCalls);
                    view.close();
                    translator.close();
                    Assert.assertEquals(message, 0, tracker.getUsed());
                }
            }
        });
    }

    @Test
    public void testBuildMapFillsTheDictionaryWhenTheBuildHoldsAsManyKeys() throws Exception {
        assertMemoryLeak(() -> {
            // A build of as many keys as its dictionary has texts, 4,096, holds every text, or every text but
            // one when NULL is among its keys: the fill walks the dictionary, in its order, and reads no key
            // of the cursor, as for an unfiltered build. A build of one key fewer reads the cursor, and looks
            // the keys it yields up in the dictionary's order, the text it lacks aside.
            final int[] everyKey = new int[4_096];
            final int[] everyKeyButLastAndNull = new int[4_096];
            final int[] everyKeyBut100 = new int[4_095];
            for (int i = 0; i < 4_096; i++) {
                final int key = (i * 1_373) % 4_096;
                everyKey[i] = key;
                everyKeyButLastAndNull[i] = key == 4_095 ? SymbolTable.VALUE_IS_NULL : key;
            }
            for (int i = 0, j = 0; i < 4_096; i++) {
                if (everyKey[i] != 100) {
                    everyKeyBut100[j++] = everyKey[i];
                }
            }
            assertDictionaryOrderFill("every key", new BuildKeys(4_096, everyKey), -1, false);
            assertDictionaryOrderFill("every key but the last, and NULL", new BuildKeys(4_096, everyKeyButLastAndNull), -1, false);
            assertDictionaryOrderFill("every key but 100", new BuildKeys(4_095, everyKeyBut100), 100, true);
        });
    }

    @Test
    public void testBuildMapRulesCountTheBuildKeys() throws Exception {
        assertMemoryLeak(() -> {
            // A probe dictionary of 8,000 keys and a build dictionary of 4,000, more than an eighth of them,
            // which no longer decides the rules: the build's keys do. A build of 1,000 keys, an eighth of the
            // probe's, fills the build map, which opens from ceil(1,000 / 4) = 250 probe rows. A build of
            // 1,001 keys does not, and the cache opens unresolved once the probe reads a row per probe key.
            // A build of more keys than its dictionary has texts counts the texts, as the rules did.
            assertBuildKeysReach(8_000, 4_000, 1_000, 249, true, false);
            assertBuildKeysReach(8_000, 4_000, 1_000, 250, false, true);
            assertBuildKeysReach(8_000, 4_000, 1_000, UNKNOWN_REACH, false, true);
            assertBuildKeysReach(8_000, 4_000, 1_001, 7_999, true, false);
            assertBuildKeysReach(8_000, 4_000, 1_001, 8_000, false, false);
            assertBuildKeysReach(8_000, 4_000, 5_000, 7_999, true, false);
            assertBuildKeysReach(8_000, 4_000, 5_000, 8_000, false, false);
            // A build without keys opens an empty map for a probe without rows.
            assertBuildKeysReach(8_000, 4_000, 0, 0, false, true);
        });
    }

    @Test
    public void testBuildMapTranslatesLikeTheDictionaries() throws Exception {
        assertMemoryLeak(() -> {
            // 40,000 build keys, more than the fused GROUP BY's cap of 32,768, against 360,000 probe keys:
            // build key b holds the text of probe key 9 * b, so the build map takes the 40,000 entries,
            // and a probe of 10,000 rows opens it. The views read the probe dictionary as a writer grew
            // it by 9 keys since, whose keys resolve through the dictionaries, uncached.
            final int buildKeyCount = 40_000;
            final int probeKeyCount = 360_000;
            GeneratedDictionary probe = new GeneratedDictionary(probeKeyCount, 1);
            GeneratedDictionary grown = new GeneratedDictionary(probeKeyCount + 9, 1);
            GeneratedDictionary build = new GeneratedDictionary(buildKeyCount, 9);
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(16 << 20);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                translator.of(probe, build, true, 10_000, true, everyKey(build), SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertTrue(translator.isBuildMapped());
                Assert.assertTrue(translator.isFilledFromBuild());
                Assert.assertFalse(translator.isSlotCached());
                // 40,000 entries in 131,072 slots of eight bytes, a megabyte, where a cache of the probe
                // dictionary would take 1,440,000 bytes.
                Assert.assertEquals(1 << 20, translator.getSizeInBytes());
                Assert.assertEquals(translator.getSizeInBytes(), tracker.getUsed());
                Assert.assertEquals(buildKeyCount, probe.keyOfCalls);
                view.of(translator, grown, build);
                for (int pass = 0; pass < 2; pass++) {
                    for (int key = 0; key < probeKeyCount; key++) {
                        Assert.assertEquals(key % 9 == 0 && key / 9 < buildKeyCount ? key / 9 : SymbolTable.VALUE_NOT_FOUND, view.translate(key));
                    }
                }
                // The map answered every key of the snapshot without a lookup.
                Assert.assertEquals(0, build.keyOfCalls);
                Assert.assertEquals(0, grown.valueOfCalls);
                // The writer's keys, whose texts s360000 to s360008 lie past the build's last text, s359991,
                // NULL, and another negative key resolve without the map, on every call but NULL's.
                GeneratedDictionary oracleProbe = new GeneratedDictionary(probeKeyCount + 9, 1);
                GeneratedDictionary oracleBuild = new GeneratedDictionary(buildKeyCount, 9);
                for (int pass = 0; pass < 2; pass++) {
                    for (int key = probeKeyCount; key < probeKeyCount + 9; key++) {
                        Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, view.translate(key));
                    }
                    Assert.assertEquals(SymbolTable.VALUE_IS_NULL, view.translate(SymbolTable.VALUE_IS_NULL));
                    Assert.assertEquals(oracleBuild.keyOf(oracleProbe.valueOf(-1)), view.translate(-1));
                }
                Assert.assertEquals(2 * 10, build.keyOfCalls);
                Assert.assertEquals(2 * 10, grown.valueOfCalls);
                view.close();
                translator.close();
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testBuildMapTranslatesWithoutHeapAllocation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p AS (SELECT ('k' || x)::SYMBOL s FROM long_sequence(1_000))");
            execute("CREATE TABLE b AS (SELECT ('k' || (x * 2))::SYMBOL s FROM long_sequence(100))");
            try (
                    TableReader probeReader = getReader("p");
                    TableReader buildReader = getReader("b");
                    TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope();
                    SymbolKeyTranslator translator = new SymbolKeyTranslator();
                    SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()
            ) {
                final StaticSymbolTable probe = probeReader.getSymbolMapReader(0);
                final StaticSymbolTable build = buildReader.getSymbolMapReader(0);
                Assert.assertTrue(SymbolKeyTranslator.isEligibleProbeDictionary(probeReader.getSymbolTable(0)));
                // 1,000 probe texts hold eight per build text of the 100: a probe of 25 rows fills the map.
                translator.of(probe, build, true, 25, true, everyKey(build), SLOT_CACHE_CAPACITY, null, NOOP);
                Assert.assertTrue(translator.isBuildMapped());
                view.of(translator, probe, build);
                // Probe key i holds k(i + 1), which build key (i + 1) / 2 - 1 holds when i + 1 is even and at
                // most 200.
                long expected = 0;
                for (int key = 0; key < 1_000; key++) {
                    expected += (key + 1) % 2 == 0 && key + 1 <= 200 ? (key + 1) / 2 - 1 : SymbolTable.VALUE_NOT_FOUND;
                }
                long minAllocated = Long.MAX_VALUE;
                for (int attempt = 0; attempt < 10; attempt++) {
                    long checksum = 0;
                    final long before = scope.getBean().getCurrentThreadAllocatedBytes();
                    for (int i = 0; i < 100_000; i++) {
                        checksum += view.translate(i % 1_000);
                    }
                    minAllocated = Math.min(minAllocated, scope.getBean().getCurrentThreadAllocatedBytes() - before);
                    Assert.assertEquals(100 * expected, checksum);
                }
                Assert.assertEquals(0, minAllocated);
            }
        });
    }

    @Test
    public void testCancellationAtEachCheckOfTheClearOfATwoChunkBitmap() throws Exception {
        assertMemoryLeak(() -> {
            // A build of 562,500 keys, every 16th key of a dictionary of 9,000,000 texts, exactly one key per 16
            // of them, which the cursor yields scrambled, and of which build key b holds the text of probe key b
            // in a probe dictionary of 10,000,000 texts. The fill's bitmap of the dictionary's keys takes
            // 1,125,000 bytes, which it clears in two chunks, a MiB and the rest, with a check before each, then
            // marks the cursor's keys, which spread over both chunks, and looks them up in the dictionary's
            // order. A cancellation at either check of the clear fails the fill before the cursor rewinds, and
            // one at the cursor's first check fails it before its first key; none looks a text up, each
            // releases the map and the bitmap, and the translator opens again.
            final int keyCount = 562_500;
            final int[] keys = new int[keyCount];
            for (int i = 0; i < keyCount; i++) {
                keys[i] = 16 * (int) ((i * 7_919L) % keyCount);
            }
            GeneratedDictionary probe = new GeneratedDictionary(10_000_000, 1);
            GeneratedDictionary build = new GeneratedDictionary(9_000_000, 1, true);
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(64 << 20);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                CountingSqlExecutionCircuitBreaker counting = new CountingSqlExecutionCircuitBreaker(NOOP);
                translator.of(probe, build, true, UNKNOWN_REACH, true, new BuildKeys(keyCount, keys), SLOT_CACHE_CAPACITY, tracker, counting);
                Assert.assertTrue(translator.isBuildMapped());
                // The clear's two checks, the cursor's 550, one per 1,024 of its keys, and the lookups' 550.
                Assert.assertEquals(2 + 550 + 550, counting.getCheckCount());
                // Each key once, in ascending order: 0, 16, 32, up to 8,999,984.
                Assert.assertNotNull(build.valueOfKeys);
                Assert.assertEquals(keyCount, build.valueOfKeys.size());
                for (int i = 0; i < keyCount; i++) {
                    if (build.valueOfKeys.getQuick(i) != 16 * i) {
                        Assert.fail("lookup " + i + " of key " + build.valueOfKeys.getQuick(i));
                    }
                }
                Assert.assertEquals(keyCount, probe.keyOfCalls);
                Assert.assertEquals(buildMapSize(keyCount), translator.getSizeInBytes());
                Assert.assertEquals(translator.getSizeInBytes(), tracker.getUsed());
                translator.close();
                Assert.assertEquals(0, tracker.getUsed());

                for (int tripAt = 1; tripAt <= 3; tripAt++) {
                    final String message = "trip at " + tripAt;
                    probe.keyOfCalls = 0;
                    BuildKeys buildKeys = new BuildKeys(keyCount, keys);
                    TrippingCircuitBreaker breaker = new TrippingCircuitBreaker(tripAt);
                    CairoException error = Assert.assertThrows(CairoException.class,
                            () -> translator.of(probe, build, true, UNKNOWN_REACH, true, buildKeys, SLOT_CACHE_CAPACITY, tracker, breaker));
                    Assert.assertTrue(message, error.isCancellation());
                    Assert.assertEquals(message, tripAt < 3 ? 0 : 1, buildKeys.toTopCalls);
                    Assert.assertEquals(message, 0, buildKeys.nextCalls);
                    Assert.assertEquals(message, keyCount, build.valueOfKeys.size());
                    Assert.assertEquals(message, 0, probe.keyOfCalls);
                    Assert.assertEquals(message, 0, tracker.getUsed());
                    Assert.assertEquals(message, 0, translator.getSizeInBytes());
                    Assert.assertFalse(message, translator.isBuildMapped());
                    Assert.assertFalse(message, translator.isFilledFromBuild());
                }

                // The same translator opens again and translates every key.
                probe.keyOfCalls = 0;
                translator.of(probe, build, true, UNKNOWN_REACH, true, new BuildKeys(keyCount, keys), SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertTrue(translator.isBuildMapped());
                Assert.assertEquals(keyCount, probe.keyOfCalls);
                Assert.assertEquals(buildMapSize(keyCount), translator.getSizeInBytes());
                Assert.assertEquals(translator.getSizeInBytes(), tracker.getUsed());
                view.of(translator, probe, build);
                for (int key = 0; key < 10_000_000; key++) {
                    final int expected = key % 16 == 0 && key < 9_000_000 ? key : SymbolTable.VALUE_NOT_FOUND;
                    final int actual = view.translate(key);
                    if (actual != expected) {
                        Assert.fail("key " + key + " translated to " + actual + ", expected " + expected);
                    }
                }
                Assert.assertEquals(0, build.keyOfCalls);
                view.close();
                translator.close();
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testCancellationAtEachCheckOfTheDenseFill() throws Exception {
        // A build of every ninth of 2,048 keys over a dictionary of 20,000 texts, at least one key per
        // 16 texts, of which build key b holds the text of probe key 7 * b. The fill clears its bitmap of
        // the dictionary's keys, 2,504 bytes, in one chunk after a check, marks the cursor's keys, whose
        // walk checks before its keys 0 and 1,024, then looks the marked keys up, with a check before
        // the lookups 0 and 1,024. A cancellation at each of the five checks fails the fill, releases
        // the map and the bitmap, and leaves the translator reusable. The first four checks come before any
        // lookup, and the fifth after 1,024 of them.
        assertCancellationAtEachCheckOfTheBuildMapFill(300_000, 20_000, 0, 0, 0, 0, 1_024);
    }

    @Test
    public void testCancellationAtEachCheckOfTheKeyListWalk() throws Exception {
        // The build of testCancellationAtEachCheckOfTheKeyTableWalk(), which lists the keys of its presized
        // table: its cursor reads the ten keys of the list after one check, rather than the 2^21 slots, and
        // the fill adds its check before its first lookup, two checks in all.
        assertCancellationAtEachCheckOfTheBuildKeyWalk(true, 2);
    }

    @Test
    public void testCancellationAtEachCheckOfTheKeyTableWalk() throws Exception {
        // An INT build presized for 2^20 keys holds ten, NULL among them, in its key table of 2^21 slots,
        // 16 MiB. Its cursor walks the slots with a check per MiB of them, as a rehash does, and the fill
        // of the nine keys with a text, fewer than one per 16 of the dictionary's 4,096 texts, adds a
        // check before its first lookup: 17 checks.
        assertCancellationAtEachCheckOfTheBuildKeyWalk(false, 17);
    }

    @Test
    public void testCancellationAtEachCheckOfTheSparseFill() throws Exception {
        // Over a dictionary of 40,000 texts, the same 2,048 keys as testCancellationAtEachCheckOfTheDenseFill()'s
        // are fewer than one per 16 texts (2,048 * 16 = 32,768 < 40,000), so the fill looks them up in the
        // cursor's order, with a check before the lookups 0 and 1,024, each right after the cursor's own check
        // before its keys 0 and 1,024 yielded the key: four checks. A cancellation at the cursor's second check
        // or at the fill's comes after 1,024 lookups, with the map grown to 1,024 entries, and releases it.
        assertCancellationAtEachCheckOfTheBuildMapFill(300_000, 40_000, 0, 0, 1_024, 1_024);
        // A probe dictionary of 64,512 texts lacks the texts of the first 1,024 keys that the fill looks up,
        // s128961 down to s64512, and holds those of the other 1,024. A lookup that finds nothing counts toward
        // the next check as one that finds its text does, so the checks fall where they fell above, and the map
        // takes 1,024 entries.
        assertCancellationAtEachCheckOfTheBuildMapFill(64_512, 40_000, 0, 0, 1_024, 1_024);
    }

    @Test
    public void testListedAndSlotWalkedBuildsFillTheSameMap() throws Exception {
        assertMemoryLeak(() -> {
            // The same 2,000 keys, inserted in a scrambled order, and NULL's, on a build that lists the keys of its
            // presized table, 32,768 slots, a list of 2,048 keys, and on a build that walks the slots of its
            // table, the same. Over a dictionary of 40,000 texts, fewer than one key per 16 of them, the fill
            // looks the keys up in the cursor's order: the listed build's in the order the rows met them, and
            // the other's in its slots' order. Over 20,000 texts, at least one per 16, the fill looks both up in
            // the dictionary's order. Either way, every probe key translates to the same build key through
            // either build's map, as the dictionaries say: build key b holds the text of probe key 7 * b.
            final int[] keys = new int[2_000];
            final boolean[] isHeld = new boolean[20_000];
            for (int i = 0; i < keys.length; i++) {
                keys[i] = (i * 7_919) % 20_000;
                isHeld[keys[i]] = true;
            }
            try (LimitedMemoryTracker buildTracker = new LimitedMemoryTracker(64 << 20);
                 LimitedMemoryTracker tracker = new LimitedMemoryTracker(1 << 20);
                 IntHashJoinBuild listedBuild = new IntHashJoinBuild(false, 64, 64, false, true);
                 IntHashJoinBuild slotWalkedBuild = new IntHashJoinBuild(false, 64, 64);
                 SymbolKeyTranslator listedTranslator = new SymbolKeyTranslator();
                 SymbolKeyTranslator slotWalkedTranslator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View listedView = new SymbolKeyTranslator.View();
                 SymbolKeyTranslator.View slotWalkedView = new SymbolKeyTranslator.View()) {
                for (IntHashJoinBuild intBuild : new IntHashJoinBuild[]{listedBuild, slotWalkedBuild}) {
                    intBuild.open(buildTracker, NOOP);
                    intBuild.reserve(-1, 1 << 14);
                    for (int key : keys) {
                        intBuild.append(key, 0);
                        intBuild.append(SymbolTable.VALUE_IS_NULL, 0);
                    }
                    intBuild.freeze();
                }
                Assert.assertEquals(2_001, listedBuild.getListedKeyCount());
                Assert.assertEquals(0, slotWalkedBuild.getListedKeyCount());
                final SymbolKeyTranslator.BuildKeyCursor listedKeys = listedBuild.newKeyCursor();
                final SymbolKeyTranslator.BuildKeyCursor slotWalkedKeys = slotWalkedBuild.newKeyCursor();
                for (int buildKeyCount : new int[]{40_000, 20_000}) {
                    final String message = "build dictionary keys " + buildKeyCount;
                    final GeneratedDictionary probe = new GeneratedDictionary(300_000, 1);
                    final GeneratedDictionary listedBuildKeys = new GeneratedDictionary(buildKeyCount, 7, true);
                    final GeneratedDictionary slotWalkedBuildKeys = new GeneratedDictionary(buildKeyCount, 7, true);
                    listedTranslator.of(probe, listedBuildKeys, true, UNKNOWN_REACH, true, listedKeys, SLOT_CACHE_CAPACITY, tracker, NOOP);
                    slotWalkedTranslator.of(probe, slotWalkedBuildKeys, true, UNKNOWN_REACH, true, slotWalkedKeys, SLOT_CACHE_CAPACITY, tracker, NOOP);
                    Assert.assertTrue(message, listedTranslator.isBuildMapped());
                    Assert.assertTrue(message, slotWalkedTranslator.isBuildMapped());
                    Assert.assertNotNull(listedBuildKeys.valueOfKeys);
                    Assert.assertNotNull(slotWalkedBuildKeys.valueOfKeys);
                    Assert.assertEquals(message, 2_000, listedBuildKeys.valueOfKeys.size());
                    Assert.assertEquals(message, 2_000, slotWalkedBuildKeys.valueOfKeys.size());
                    if (buildKeyCount == 40_000) {
                        for (int i = 0; i < keys.length; i++) {
                            Assert.assertEquals(message + ", lookup " + i, keys[i], listedBuildKeys.valueOfKeys.getQuick(i));
                        }
                    } else {
                        for (int key = 0, i = 0; key < 20_000; key++) {
                            if (isHeld[key]) {
                                Assert.assertEquals(message + ", lookup " + i, key, listedBuildKeys.valueOfKeys.getQuick(i));
                                Assert.assertEquals(message + ", lookup " + i, key, slotWalkedBuildKeys.valueOfKeys.getQuick(i));
                                i++;
                            }
                        }
                    }
                    listedView.of(listedTranslator, probe, listedBuildKeys);
                    slotWalkedView.of(slotWalkedTranslator, probe, slotWalkedBuildKeys);
                    for (int key = 0; key < 300_000; key++) {
                        final boolean isMapped = key % 7 == 0 && key / 7 < 20_000 && isHeld[key / 7];
                        final int expected = isMapped ? key / 7 : SymbolTable.VALUE_NOT_FOUND;
                        final int translated = slotWalkedView.translate(key);
                        if (translated != expected || listedView.translate(key) != translated) {
                            Assert.fail(message + ", key " + key + " translates to " + translated + ", expected " + expected);
                        }
                    }
                    listedView.close();
                    slotWalkedView.close();
                    listedTranslator.close();
                    slotWalkedTranslator.close();
                    Assert.assertEquals(message, 0, tracker.getUsed());
                }
                listedBuild.close();
                slotWalkedBuild.close();
                Assert.assertEquals(0, buildTracker.getUsed());
            }
        });
    }

    @Test
    public void testEmptyBuildOpensAnEmptyBuildMap() throws Exception {
        assertMemoryLeak(() -> {
            // A LEFT join's build without rows holds no key: its build map opens empty, for a probe of no row,
            // without a lookup, where the dictionary of 4,096 texts would take 4,096 lookups once the probe
            // read ceil(4,096 / 4) = 1,024 rows, and every probe key reads VALUE_NOT_FOUND.
            GeneratedDictionary probe = new GeneratedDictionary(100_000, 1);
            GeneratedDictionary build = new GeneratedDictionary(4_096, 7);
            BuildKeys buildKeys = new BuildKeys(0, new int[0]);
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(1 << 20);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                translator.of(probe, build, true, 0, true, buildKeys, SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertTrue(translator.isBuildMapped());
                Assert.assertTrue(translator.isFilledFromBuild());
                Assert.assertFalse(translator.isSlotCached());
                Assert.assertEquals(0, probe.keyOfCalls);
                Assert.assertEquals(0, build.valueOfCalls);
                // The map's first 32 slots.
                Assert.assertEquals(8 * 32, translator.getSizeInBytes());
                Assert.assertEquals(translator.getSizeInBytes(), tracker.getUsed());
                view.of(translator, probe, build);
                for (int key = 0; key < 100_000; key++) {
                    Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, view.translate(key));
                }
                Assert.assertEquals(SymbolTable.VALUE_IS_NULL, view.translate(SymbolTable.VALUE_IS_NULL));
                Assert.assertEquals(0, build.keyOfCalls);
                Assert.assertEquals(0, probe.valueOfCalls);
                view.close();
                translator.close();
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testFillFromTheBuildMatchesLazyResolution() throws Exception {
        assertMemoryLeak(() -> {
            // Each probe dictionary is at least eight times its build dictionary, so the cache
            // fills from the build, and the lazy cache over the same dictionaries is the oracle.
            assertFillMatchesLazyResolution("overlapping, with texts each side lacks and the empty string on both",
                    concat(new String[]{""}, sequence("p", 39)), "p5", "", "absent", "p38", "p0");
            assertFillMatchesLazyResolution("disjoint", sequence("p", 16), "q0", "q1");
            assertFillMatchesLazyResolution("shared texts under the same keys", sequence("p", 24), "p0", "p1", "p2");
            assertFillMatchesLazyResolution("shared texts under reversed keys", sequence("p", 24), "p2", "p1", "p0");
            assertFillMatchesLazyResolution("empty build", sequence("p", 8));
            assertFillMatchesLazyResolution("the empty string in the build only", sequence("p", 16), "", "p3");
            assertFillMatchesLazyResolution("the empty string in the probe only", concat(new String[]{""}, sequence("p", 15)), "q", "p3");
        });
    }

    @Test
    public void testFillFromTheBuildResolvesATextTheBuildHoldsTwiceAsKeyOfDoes() throws Exception {
        assertMemoryLeak(() -> {
            // A table's dictionary holds each text once. If a build dictionary held one twice,
            // the cache would still take the key that the build's keyOf() picks, as it does
            // lazily, whichever of the two that is.
            for (boolean isLastKeyPicked : new boolean[]{false, true}) {
                for (boolean isParallelHashJoin : new boolean[]{false, true}) {
                    Dictionary probe = new Dictionary(sequence("p", 24));
                    Dictionary build = new Dictionary(isLastKeyPicked, "p4", "p9", "p4");
                    try (SymbolKeyTranslator translator = new SymbolKeyTranslator();
                         SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                        translator.of(probe, build, true, UNKNOWN_REACH, isParallelHashJoin, buildKeys(isParallelHashJoin, build), SLOT_CACHE_CAPACITY, null, NOOP);
                        Assert.assertEquals(isParallelHashJoin, translator.isBuildMapped());
                        Assert.assertEquals(3, probe.keyOfCalls);
                        view.of(translator, probe, build);
                        Assert.assertEquals(isLastKeyPicked ? 2 : 0, view.translate(4));
                        Assert.assertEquals(1, view.translate(9));
                        Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, view.translate(5));
                    }
                }
                assertFillMatchesLazyResolution("a build text held twice, last key picked: " + isLastKeyPicked,
                        sequence("p", 24), isLastKeyPicked, "p4", "p9", "p4");
            }
        });
    }

    @Test
    public void testFillsFromTheBuildOnlyWhenTheBuildDictionaryIsSmall() throws Exception {
        assertMemoryLeak(() -> {
            // Build key b holds the text of probe key 9 * b, so some build texts lie past the
            // probe dictionary. The last argument is the number of probe lookups that opening
            // the cache makes: the build key count when the cache fills from the build, else 0.
            assertFill(1_000, 8_000, 1_000);
            assertFill(1_000, 7_999, 0);
            assertFill(32_768, 262_144, 32_768);
            assertFill(32_769, 262_152, 0);
            // A count far past the cap, whose product with the ratio would overflow an int. The
            // cap check rejects it first; without that check, the gate's long product does.
            assertFill(Integer.MAX_VALUE / 8 + 1, 64, 0);
            // An empty build dictionary fills the cache with misses and looks nothing up.
            assertFill(0, 1, 0);
            assertFill(0, 0, 0);
        });
    }

    @Test
    public void testFillSkipsBuildKeysWithoutAProbeKeyOfTheSnapshot() throws Exception {
        assertMemoryLeak(() -> {
            // The probe dictionary reports the 32 keys that its owner read, and holds two more, p32 and
            // p33, which a writer appended since. Build key 1 has no text, and build keys 2 and 3 hold
            // p32 and p33. Filling from the build looks the three texts up, and keeps p3's build key
            // alone, so each operator's views resolve p32 and p33 through the dictionaries, uncached.
            for (boolean isParallelHashJoin : new boolean[]{false, true}) {
                final String message = "parallel hash join " + isParallelHashJoin;
                Dictionary probe = new Dictionary(32, sequence("p", 34));
                Dictionary build = new Dictionary("p3", null, "p32", "p33");
                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(1 << 20);
                     SymbolKeyTranslator translator = new SymbolKeyTranslator();
                     SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                    translator.of(probe, build, true, UNKNOWN_REACH, isParallelHashJoin, buildKeys(isParallelHashJoin, build), SLOT_CACHE_CAPACITY, tracker, NOOP);
                    Assert.assertTrue(message, translator.isFilledFromBuild());
                    Assert.assertEquals(message, isParallelHashJoin, translator.isBuildMapped());
                    Assert.assertEquals(message, 3, probe.keyOfCalls);
                    // The build map's 32 slots hold p3's entry; the cache covers the 32 keys.
                    Assert.assertEquals(message, isParallelHashJoin ? 8 * 32 : 4 * 32, translator.getSizeInBytes());
                    Assert.assertEquals(message, translator.getSizeInBytes(), tracker.getUsed());
                    view.of(translator, probe, build);
                    for (int pass = 0; pass < 2; pass++) {
                        for (int key = 0; key < 32; key++) {
                            Assert.assertEquals(message + ", key " + key, key == 3 ? 0 : SymbolTable.VALUE_NOT_FOUND, view.translate(key));
                        }
                        Assert.assertEquals(message, 2, view.translate(32));
                        Assert.assertEquals(message, 3, view.translate(33));
                    }
                    // Only the keys past the snapshot looked their texts up, on every call.
                    Assert.assertEquals(message, 4, build.keyOfCalls);
                    Assert.assertEquals(message, 4, probe.valueOfCalls);
                }
            }
        });
    }

    @Test
    public void testIneligibleProbeDictionaryTranslatesLazily() throws Exception {
        assertMemoryLeak(() -> {
            // A live view served from memory can hold a text under two keys: here y under 9,
            // which keyOf() returns, and 10, which the rows carry. The counts call for a fill
            // from the build, but the dictionary is ineligible, so the cache opens unresolved
            // and both keys resolve to y's build key.
            Dictionary probe = new Dictionary(concat(sequence("k", 9), new String[]{"y", "y"}));
            Dictionary build = new Dictionary("y");
            try (SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                translator.of(probe, build, false, UNKNOWN_REACH, false, null, SLOT_CACHE_CAPACITY, null, NOOP);
                Assert.assertFalse(translator.isFilledFromBuild());
                Assert.assertEquals(11 * Integer.BYTES, translator.getSizeInBytes());
                Assert.assertEquals(0, probe.keyOfCalls);
                view.of(translator, probe, build);
                for (int pass = 0; pass < 2; pass++) {
                    for (int key = 0; key < 9; key++) {
                        Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, view.translate(key));
                    }
                    Assert.assertEquals(0, view.translate(9));
                    Assert.assertEquals(0, view.translate(10));
                }
                // Each probe key looked its text up in the build dictionary once.
                Assert.assertEquals(11, build.keyOfCalls);
                Assert.assertEquals(0, probe.keyOfCalls);
                Assert.assertEquals(11, probe.valueOfOnceCalls);
                Assert.assertEquals(0, probe.valueOfCalls);

                // Found eligible, the same dictionaries fill from the build, which writes y's
                // build key at key 9 alone. This is why only a dictionary that holds each text
                // once is eligible.
                translator.of(probe, build, true, UNKNOWN_REACH, false, null, SLOT_CACHE_CAPACITY, null, NOOP);
                Assert.assertTrue(translator.isFilledFromBuild());
                Assert.assertEquals(1, probe.keyOfCalls);
                view.of(translator, probe, build);
                Assert.assertEquals(0, view.translate(9));
                Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, view.translate(10));
            }
        });
    }

    @Test
    public void testMemoryLimitWhileFillingFromTheBuildKeys() throws Exception {
        assertMemoryLeak(() -> {
            // A build of every tenth of 100,000 keys, at least one key per 16 of its dictionary's texts, of
            // which build key b holds the text of probe key 2 * b. The fill opens the map's first 32 slots, 256
            // bytes, then takes a bitmap of the dictionary's keys, 12,504 bytes, which a limit of 12,000 bytes
            // refuses before any lookup. Under a limit of 300,000 bytes, the bitmap and the map's doublings fit
            // up to its 8,192nd entry, whose doubling to 32,768 slots takes 262,144 bytes next to the 131,072
            // of its 16,384 slots and the bitmap. Either failure releases the map and the bitmap, and leaves
            // the translator reusable.
            final int[] keys = new int[10_000];
            for (int i = 0; i < keys.length; i++) {
                keys[i] = 10 * ((i * 7_919) % 10_000);
            }
            GeneratedDictionary probe = new GeneratedDictionary(300_000, 1);
            GeneratedDictionary build = new GeneratedDictionary(100_000, 2);
            BuildKeys buildKeys = new BuildKeys(keys.length, keys);
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(12_000);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                for (long limit : new long[]{12_000, 300_000}) {
                    tracker.setLimit(limit);
                    probe.keyOfCalls = 0;
                    CairoException error = Assert.assertThrows(CairoException.class,
                            () -> translator.of(probe, build, true, UNKNOWN_REACH, true, buildKeys, SLOT_CACHE_CAPACITY, tracker, NOOP));
                    Assert.assertTrue(error.isOutOfMemory());
                    Assert.assertEquals("limit " + limit, limit == 12_000 ? 0 : 8_192, probe.keyOfCalls);
                    Assert.assertEquals("limit " + limit, 0, tracker.getUsed());
                    Assert.assertEquals(0, translator.getSizeInBytes());
                    Assert.assertFalse(translator.isBuildMapped());
                    Assert.assertFalse(translator.isFilledFromBuild());
                }

                tracker.setLimit(16 << 20);
                probe.keyOfCalls = 0;
                translator.of(probe, build, true, UNKNOWN_REACH, true, buildKeys, SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertTrue(translator.isBuildMapped());
                Assert.assertEquals(10_000, probe.keyOfCalls);
                // 10,000 entries in 32,768 slots of eight bytes; the bitmap went back.
                Assert.assertEquals(8 * 32_768, translator.getSizeInBytes());
                Assert.assertEquals(translator.getSizeInBytes(), tracker.getUsed());
                view.of(translator, probe, build);
                for (int key = 0; key < 300_000; key++) {
                    final boolean isMapped = key % 20 == 0 && key / 20 < 10_000;
                    Assert.assertEquals("key " + key, isMapped ? key / 2 : SymbolTable.VALUE_NOT_FOUND, view.translate(key));
                }
                view.close();
                translator.close();
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testProbeDictionaryEligibilityFollowsTheSymbolMapLoad() throws Exception {
        // Without auto-scaling, each column keeps its declared capacity of 128.
        setProperty(PropertyKey.CAIRO_AUTO_SCALE_SYMBOL_CAPACITY, "false");
        assertMemoryLeak(() -> {
            Assert.assertFalse(configuration.autoScaleSymbolCapacity());
            execute("CREATE TABLE t (at_limit SYMBOL CAPACITY 128, over_limit SYMBOL CAPACITY 128)");
            // at_limit holds 256 texts, two per unit of its capacity, and over_limit one more.
            execute("INSERT INTO t SELECT CASE WHEN x <= 256 THEN 'a' || x END, 'o' || x FROM long_sequence(257)");
            try (TableReader reader = getReader("t")) {
                for (int column = 0; column < 2; column++) {
                    Assert.assertEquals(128, reader.getSymbolMapReader(column).getSymbolCapacity());
                    Assert.assertEquals(256 + column, reader.getSymbolMapReader(column).getSymbolCount());
                    Assert.assertEquals(column == 0, SymbolKeyTranslator.isEligibleProbeDictionary(reader.getSymbolTable(column)));
                }
                // The check reads the shared symbol map; a view of it does not qualify.
                Assert.assertFalse(SymbolKeyTranslator.isEligibleProbeDictionary(reader.newSymbolTable(0)));
            }
            Assert.assertFalse(SymbolKeyTranslator.isEligibleProbeDictionary(null));
            Assert.assertFalse(SymbolKeyTranslator.isEligibleProbeDictionary(new Dictionary("a")));
        });
    }

    @Test
    public void testParallelHashJoinOpensTheBuildMapAtOneProbeRowPerFourBuildKeys() throws Exception {
        assertMemoryLeak(() -> {
            // The build map fills from the build when the probe dictionary is eligible and holds at least
            // eight keys per build key, and opens once the probe reads ceil(B / 4) rows: 250 rows for
            // 1,000 build keys, whatever the probe dictionary's size.
            assertJoinReach(300_000, 1_000, true, 249, true);
            assertJoinReach(300_000, 1_000, true, 250, false);
            assertJoinReach(300_000, 1_000, true, UNKNOWN_REACH, false);
            assertJoinReach(8_000, 1_000, true, 249, true);
            assertJoinReach(8_000, 1_000, true, 250, false);
            assertJoinReach(300_000, 1_001, true, 250, true);
            assertJoinReach(300_000, 1_001, true, 251, false);
            // No cap on the build keys: 32,769 build keys, one past the fused GROUP BY's cap, fill the
            // map from 8,193 rows.
            assertJoinReach(300_000, 32_769, true, 8_192, true);
            assertJoinReach(300_000, 32_769, true, 8_193, false);
            // The most build keys that a probe dictionary of Integer.MAX_VALUE keys fills from need
            // 67,108,864 rows, which no int sum overflows to.
            assertJoinReach(Integer.MAX_VALUE, 268_435_455, true, 67_108_863, true);
            // The cache opens unresolved once the probe reads a row per probe key: when the probe
            // dictionary holds fewer than eight keys per build key, or is ineligible.
            assertJoinReach(7_999, 1_000, true, 7_998, true);
            assertJoinReach(7_999, 1_000, true, 7_999, false);
            assertJoinReach(300_000, 37_501, true, 299_999, true);
            assertJoinReach(300_000, 37_501, true, 300_000, false);
            assertJoinReach(300_000, 1_000, false, 299_999, true);
            assertJoinReach(300_000, 1_000, false, 300_000, false);
            assertJoinReach(300_000, 1_000, false, UNKNOWN_REACH, false);
            assertJoinReach(16, 3, true, 15, true);
            assertJoinReach(16, 3, true, 16, false);
            // Two build keys fill the map over 16 probe keys, which a single probe row opens.
            assertJoinReach(16, 2, true, 0, true);
            assertJoinReach(16, 2, true, 1, false);
            // An empty build dictionary fills an empty map, for a probe without rows.
            assertJoinReach(300_000, 0, true, 0, false);
            assertJoinReach(0, 0, true, 0, false);
            // A probe dictionary without keys opens the cache, empty, for a probe without rows.
            assertJoinReach(0, 1_000, true, 0, false);
            assertJoinReach(1, 1_000, true, 0, true);
            // An unresolved cache of Integer.MAX_VALUE keys needs as many rows. A rule that overflowed an
            // int would open a shared cache of 8 GiB, which the tracker's limit of 16 MiB fails.
            assertJoinReach(Integer.MAX_VALUE, 1_000, false, Integer.MAX_VALUE - 1L, true);
        });
    }

    @Test
    public void testSharedCacheOpensAtOneProbeRowPer256Keys() throws Exception {
        assertMemoryLeak(() -> {
            // The fused GROUP BY's shared cache opens once the probe reads ceil(P / 256) rows, whether it
            // fills from the build or not: 1,172 rows for 300,000 keys, one for 256 keys and two for
            // 257. A dictionary without keys opens it, empty, for a probe without rows.
            assertReach(300_000, 1_171, true);
            assertReach(300_000, 1_172, false);
            assertReach(300_000, UNKNOWN_REACH, false);
            assertReach(256, 1, false);
            assertReach(257, 1, true);
            assertReach(257, 2, false);
            assertReach(1, 0, true);
            assertReach(0, 0, false);
            // ceil(Integer.MAX_VALUE / 256) is 8,388,608, so a probe of one row fewer translates through
            // the views and allocates nothing. A rule that overflowed an int would open a shared cache
            // of 8 GiB, which the tracker's limit of 16 MiB fails.
            assertReach(Integer.MAX_VALUE, 8_388_607, true);
            // Neither the probe dictionary's eligibility nor the build's size moves the bound.
            assertReach(300_000, 32_769, true, 1_171, false, true);
            assertReach(300_000, 32_769, true, 1_172, false, false);
            assertReach(300_000, 1_000, false, 1_171, false, true);
            assertReach(300_000, 1_000, false, 1_172, false, false);
        });
    }

    @Test
    public void testSlotCacheMemoryLimitFailsTranslationAndReleases() throws Exception {
        assertMemoryLeak(() -> {
            // 1,000 probe keys and a probe of 3 rows: ceil(1,000 / 256) = 4 rows open the shared cache.
            GeneratedDictionary probe = new GeneratedDictionary(1_000, 1);
            GeneratedDictionary build = new GeneratedDictionary(1_000, 3);
            GeneratedDictionary oracleProbe = new GeneratedDictionary(1_000, 1);
            GeneratedDictionary oracleBuild = new GeneratedDictionary(1_000, 3);
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(100);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                translator.of(probe, build, true, 3, false, null, SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertTrue(translator.isSlotCached());
                view.of(translator, probe, build);
                Assert.assertEquals(0, tracker.getUsed());
                // The first miss opens the view's cache: a page table of 256 bytes, past the limit.
                CairoException error = Assert.assertThrows(CairoException.class, () -> view.translate(0));
                Assert.assertTrue(error.isOutOfMemory());
                Assert.assertEquals(0, tracker.getUsed());
                view.close();
                Assert.assertEquals(0, tracker.getUsed());

                // The page table and the page of keys 0 to 255 fit, and the 256-byte hash map that key
                // 600 waits in, its page not allowed yet, does not.
                tracker.setLimit(256 + 1_024 + 100);
                view.of(translator, probe, build);
                for (int key = 0; key < 4; key++) {
                    Assert.assertEquals(oracleBuild.keyOf(oracleProbe.valueOf(key)), view.translate(key));
                }
                Assert.assertEquals(256 + 1_024, tracker.getUsed());
                error = Assert.assertThrows(CairoException.class, () -> view.translate(600));
                Assert.assertTrue(error.isOutOfMemory());
                Assert.assertEquals(256 + 1_024, tracker.getUsed());
                view.close();
                Assert.assertEquals(0, tracker.getUsed());

                // Under a limit of 1 MiB, the same view binds again and translates every key.
                tracker.setLimit(1 << 20);
                view.of(translator, probe, build);
                for (int key = 0; key < 1_000; key++) {
                    Assert.assertEquals(oracleBuild.keyOf(oracleProbe.valueOf(key)), view.translate(key));
                }
                Assert.assertTrue(tracker.getUsed() > 0);
                view.close();
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testSlotCacheStartsEmptyOnEveryBinding() throws Exception {
        assertMemoryLeak(() -> {
            // A TRUNCATE renumbers a table's texts: the second probe dictionary holds other texts under
            // the keys of the first. The build holds b0 to b4 under keys 0 to 4 and a0 to a9 under 5 to 14.
            Dictionary first = new Dictionary(sequence("a", 10));
            Dictionary second = new Dictionary(sequence("b", 10));
            Dictionary build = new Dictionary(concat(sequence("b", 5), sequence("a", 10)));
            try (SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                translator.of(first, build, false, 0, false, null, SLOT_CACHE_CAPACITY, null, NOOP);
                Assert.assertTrue(translator.isSlotCached());
                view.of(translator, first, build);
                for (int key = 0; key < 10; key++) {
                    Assert.assertEquals(key + 5, view.translate(key));
                }
                translator.of(second, build, false, 0, false, null, SLOT_CACHE_CAPACITY, null, NOOP);
                Assert.assertTrue(translator.isSlotCached());
                view.of(translator, second, build);
                build.keyOfCalls = 0;
                for (int key = 0; key < 10; key++) {
                    Assert.assertEquals(key < 5 ? key : SymbolTable.VALUE_NOT_FOUND, view.translate(key));
                }
                // Every key resolved anew, through the second dictionary.
                Assert.assertEquals(10, build.keyOfCalls);
            }
        });
    }

    @Test
    public void testSlotCacheStopsAllocatingAtTheCapacity() throws Exception {
        assertMemoryLeak(() -> {
            // 1,000 probe keys, every one in the build under the same key, and a probe of 3 rows.
            GeneratedDictionary probe = new GeneratedDictionary(1_000, 1);
            GeneratedDictionary build = new GeneratedDictionary(1_000, 1);
            for (int capacity : new int[]{4, 0}) {
                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(1 << 20);
                     SymbolKeyTranslator translator = new SymbolKeyTranslator();
                     SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                    translator.of(probe, build, true, 3, false, null, capacity, tracker, NOOP);
                    Assert.assertTrue(translator.isSlotCached());
                    view.of(translator, probe, build);
                    build.keyOfCalls = 0;
                    for (int pass = 0; pass < 2; pass++) {
                        for (int key = 0; key < 1_000; key++) {
                            Assert.assertEquals(key, view.translate(key));
                        }
                    }
                    // With a capacity of 4, the first four keys open the page table and the page of keys
                    // 0 to 255, which then keeps those keys at no cost, and keys 256 to 999 resolve again
                    // on the second pass: 744 lookups. With 0, the cache never opens, and every key
                    // resolves on both passes.
                    Assert.assertEquals("capacity " + capacity, capacity == 4 ? 1_000 + 744 : 2_000, build.keyOfCalls);
                    Assert.assertEquals("capacity " + capacity, capacity == 4 ? 256 + 1_024 : 0, tracker.getUsed());
                    view.close();
                    Assert.assertEquals(0, tracker.getUsed());
                }
            }
        });
    }

    @Test
    public void testSlotModeOverATextHeldUnderTwoKeys() throws Exception {
        assertMemoryLeak(() -> {
            // A live view served from memory can hold a text under two keys: y under 9, which keyOf()
            // returns, and 10, which rows carry. The counts call for a fill from the build, which would
            // write y's build key at key 9 alone, but a probe without rows translates through the views,
            // which never fill, so both keys resolve by their text.
            Dictionary probe = new Dictionary(concat(sequence("k", 9), new String[]{"y", "y"}));
            Dictionary build = new Dictionary("y");
            try (SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                translator.of(probe, build, true, 0, false, null, SLOT_CACHE_CAPACITY, null, NOOP);
                Assert.assertTrue(translator.isSlotCached());
                Assert.assertFalse(translator.isFilledFromBuild());
                Assert.assertEquals(0, translator.getSizeInBytes());
                Assert.assertEquals(0, probe.keyOfCalls);
                view.of(translator, probe, build);
                for (int key = 0; key < 9; key++) {
                    Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, view.translate(key));
                }
                Assert.assertEquals(0, view.translate(9));
                Assert.assertEquals(0, view.translate(10));
                Assert.assertEquals(0, probe.keyOfCalls);
            }
        });
    }

    @Test
    public void testSlotModeReleasesAFilledSharedCache() throws Exception {
        assertMemoryLeak(() -> {
            // One translator opens a shared cache that fills from the build, then, without close(), opens
            // for a probe that reads no row: it releases the cache, and its views translate through their
            // own caches. Build key b holds the text of probe key 9 * b.
            GeneratedDictionary probe = new GeneratedDictionary(300_000, 1);
            GeneratedDictionary build = new GeneratedDictionary(1_000, 9);
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(16 << 20);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                translator.of(probe, build, true, UNKNOWN_REACH, false, null, SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertTrue(translator.isFilledFromBuild());
                Assert.assertEquals(300_000 * Integer.BYTES, tracker.getUsed());

                translator.of(probe, build, true, 0, false, null, SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertTrue(translator.isSlotCached());
                Assert.assertFalse(translator.isFilledFromBuild());
                Assert.assertEquals(0, translator.getSizeInBytes());
                Assert.assertEquals(0, tracker.getUsed());
                view.of(translator, probe, build);
                build.keyOfCalls = 0;
                for (int pass = 0; pass < 2; pass++) {
                    for (int key = 0; key < 10_000; key++) {
                        Assert.assertEquals("pass " + pass + ", key " + key,
                                key % 9 == 0 && key / 9 < 1_000 ? key / 9 : SymbolTable.VALUE_NOT_FOUND, view.translate(key));
                    }
                    // Each key looked its text up in the build dictionary once, on the first pass.
                    Assert.assertEquals(10_000, build.keyOfCalls);
                }
                view.close();
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testSlotModeTranslatesLikeTheDictionaries() throws Exception {
        assertMemoryLeak(() -> {
            final String longText = "L".repeat(1_000);
            // The probe dictionary that the owner saw holds the empty string, a 4-byte UTF-8 text, a text
            // of 1,000 characters, texts the build lacks and texts the build holds under other keys. The
            // views read it grown by two texts: one the build lacks, and one it holds.
            final String[] probeTexts = {"", "a", "\uD83D\uDE00x", longText, "absent1", "shared", "absent2"};
            final String[] grownTexts = concat(probeTexts, new String[]{"late", "past"});
            final String[] buildTexts = {"past", "shared", "", "\uD83D\uDE00x", "a", longText, "other"};
            final int keyCount = grownTexts.length;
            Dictionary oracleProbe = new Dictionary(grownTexts);
            Dictionary oracleBuild = new Dictionary(buildTexts);
            Dictionary firstProbe = new Dictionary(grownTexts);
            Dictionary firstBuild = new Dictionary(buildTexts);
            Dictionary secondProbe = new Dictionary(grownTexts);
            Dictionary secondBuild = new Dictionary(buildTexts);
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(1 << 20);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View first = new SymbolKeyTranslator.View();
                 SymbolKeyTranslator.View second = new SymbolKeyTranslator.View()) {
                // A probe that reads no row translates through the views.
                translator.of(new Dictionary(probeTexts), new Dictionary(buildTexts), true, 0, false, null, SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertTrue(translator.isSlotCached());
                Assert.assertEquals(0, translator.getSizeInBytes());
                first.of(translator, firstProbe, firstBuild);
                second.of(translator, secondProbe, secondBuild);
                Assert.assertEquals(0, tracker.getUsed());
                for (int pass = 0; pass < 2; pass++) {
                    for (int key = 0; key < keyCount; key++) {
                        Assert.assertEquals("pass " + pass + ", key " + key, oracleBuild.keyOf(oracleProbe.valueOf(key)), first.translate(key));
                    }
                    // Each key, those past the owner's dictionary too, looked its text up once.
                    Assert.assertEquals(keyCount, firstBuild.keyOfCalls);
                }
                Assert.assertEquals(0, secondBuild.keyOfCalls);
                for (int key = 0; key < keyCount; key++) {
                    Assert.assertEquals("key " + key, oracleBuild.keyOf(oracleProbe.valueOf(key)), second.translate(key));
                }
                // The second view caches its own lookups.
                Assert.assertEquals(keyCount, secondBuild.keyOfCalls);
                Assert.assertEquals(keyCount, firstBuild.keyOfCalls);
                // NULL translates without a lookup, and the other negative keys resolve uncached on every
                // call, as with the shared cache.
                for (int pass = 0; pass < 2; pass++) {
                    Assert.assertEquals(SymbolTable.VALUE_IS_NULL, first.translate(SymbolTable.VALUE_IS_NULL));
                    for (int key : new int[]{-1, -2}) {
                        Assert.assertEquals(oracleBuild.keyOf(oracleProbe.valueOf(key)), first.translate(key));
                    }
                }
                Assert.assertEquals(keyCount + 4, firstBuild.keyOfCalls);
                // Each view's cache took its page table of 256 bytes and the 1 KiB page of keys 0 to 255.
                Assert.assertEquals(2 * (256 + 1_024), tracker.getUsed());
                first.close();
                Assert.assertEquals(256 + 1_024, tracker.getUsed());
                second.close();
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testSlotModeTranslatesWithoutHeapAllocation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p AS (SELECT ('k' || x)::SYMBOL s FROM long_sequence(1_000))");
            execute("CREATE TABLE b AS (SELECT ('k' || (x * 2))::SYMBOL s FROM long_sequence(500))");
            try (
                    TableReader probeReader = getReader("p");
                    TableReader buildReader = getReader("b");
                    TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope();
                    SymbolKeyTranslator translator = new SymbolKeyTranslator();
                    SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()
            ) {
                final StaticSymbolTable probe = probeReader.getSymbolMapReader(0);
                final StaticSymbolTable build = buildReader.getSymbolMapReader(0);
                translator.of(probe, build, true, 0, false, null, SLOT_CACHE_CAPACITY, null, NOOP);
                Assert.assertTrue(translator.isSlotCached());
                long minAllocated = Long.MAX_VALUE;
                for (int attempt = 0; attempt < 10; attempt++) {
                    // Each attempt starts from an empty cache: 1,000 lookups, then 99,000 hits.
                    view.of(translator, probe, build);
                    long checksum = 0;
                    final long before = scope.getBean().getCurrentThreadAllocatedBytes();
                    for (int i = 0; i < 100_000; i++) {
                        checksum += view.translate(i % 1_000);
                    }
                    minAllocated = Math.min(minAllocated, scope.getBean().getCurrentThreadAllocatedBytes() - before);
                    // Probe key i holds k(i + 1), which build key (i + 1) / 2 - 1 holds when i + 1 is even.
                    long expected = 0;
                    for (int key = 0; key < 1_000; key++) {
                        expected += (key + 1) % 2 == 0 ? (key + 1) / 2 - 1 : SymbolTable.VALUE_NOT_FOUND;
                    }
                    Assert.assertEquals(100 * expected, checksum);
                }
                Assert.assertEquals(0, minAllocated);
            }
        });
    }

    @Test
    public void testSmallBuildDictionaryResolvesFromTheBuildSide() throws Exception {
        assertMemoryLeak(() -> {
            // 64 probe texts against 4 build texts, one of which the probe lacks: 4 * 8 <= 64.
            Dictionary probe = new Dictionary(sequence("c", 64));
            Dictionary build = new Dictionary("c7", "c1", "x", "c40");
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(1 << 20);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                translator.of(probe, build, true, UNKNOWN_REACH, false, null, SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertEquals(64 * Integer.BYTES, translator.getSizeInBytes());
                Assert.assertEquals(translator.getSizeInBytes(), tracker.getUsed());
                final int probeLookupsWhileOpening = probe.keyOfCalls;
                final int buildLookupsWhileOpening = build.keyOfCalls;
                view.of(translator, probe, build);
                for (int pass = 0; pass < 2; pass++) {
                    for (int key = 0; key < 64; key++) {
                        final int expected = key == 7 ? 0 : key == 1 ? 1 : key == 40 ? 3 : SymbolTable.VALUE_NOT_FOUND;
                        Assert.assertEquals(expected, view.translate(key));
                    }
                }
                Assert.assertEquals(SymbolTable.VALUE_IS_NULL, view.translate(SymbolTable.VALUE_IS_NULL));
                // Translating every probe key, twice, looks no text up in the build dictionary:
                // opening the cache looked each build text up in the probe dictionary once.
                Assert.assertEquals("build lookups while translating", 0, build.keyOfCalls - buildLookupsWhileOpening);
                Assert.assertEquals("probe lookups while opening", 4, probeLookupsWhileOpening);
                Assert.assertEquals("build lookups while opening", 0, buildLookupsWhileOpening);
                Assert.assertEquals(4, probe.keyOfCalls);
                Assert.assertEquals(0, probe.valueOfCalls);
                Assert.assertEquals(0, build.valueOfCalls);
                Assert.assertEquals(4, build.valueOfOnceCalls);
                view.close();
                translator.close();
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testWidenOpensTheBuildMap() throws Exception {
        assertMemoryLeak(() -> {
            // 1,000 build keys against 300,000 probe keys: a probe of 249 rows translates through the
            // views, and widening it to 250 rows fills the build map, which the views then read. Build
            // key b holds the text of probe key 9 * b.
            GeneratedDictionary probe = new GeneratedDictionary(300_000, 1);
            GeneratedDictionary build = new GeneratedDictionary(1_000, 9);
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(16 << 20);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                translator.of(probe, build, true, 249, true, everyKey(build), SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertTrue(translator.isSlotCached());
                view.of(translator, probe, build);
                for (int key = 0; key < 100; key++) {
                    Assert.assertEquals(key % 9 == 0 ? key / 9 : SymbolTable.VALUE_NOT_FOUND, view.translate(key));
                }
                Assert.assertEquals(100, build.keyOfCalls);
                Assert.assertTrue(tracker.getUsed() > 0);
                // Widening to fewer rows than the map needs keeps the views' caches.
                Assert.assertFalse(translator.widen(249, NOOP));
                Assert.assertTrue(translator.isSlotCached());
                Assert.assertEquals(0, probe.keyOfCalls);

                Assert.assertTrue(translator.widen(250, NOOP));
                Assert.assertTrue(translator.isBuildMapped());
                Assert.assertEquals(1_000, probe.keyOfCalls);
                view.rebind(translator);
                // The view released its own cache, which the map supersedes.
                Assert.assertEquals(buildMapSize(1_000), tracker.getUsed());
                build.keyOfCalls = 0;
                for (int key = 0; key < 300_000; key++) {
                    Assert.assertEquals(key % 9 == 0 && key / 9 < 1_000 ? key / 9 : SymbolTable.VALUE_NOT_FOUND, view.translate(key));
                }
                Assert.assertEquals(0, build.keyOfCalls);
                // The translation is shared now, so a wider probe changes nothing.
                Assert.assertFalse(translator.widen(UNKNOWN_REACH, NOOP));
                Assert.assertEquals(1_000, probe.keyOfCalls);

                // Reopened for a probe without rows, the translator releases the map, and the view
                // rebinds to its own cache.
                translator.of(probe, build, true, 0, true, everyKey(build), SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertTrue(translator.isSlotCached());
                Assert.assertFalse(translator.isBuildMapped());
                Assert.assertEquals(0, translator.getSizeInBytes());
                view.of(translator, probe, build);
                Assert.assertEquals(0, tracker.getUsed());
                Assert.assertEquals(0, view.translate(0));
                Assert.assertEquals(1, build.keyOfCalls);
                view.close();
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    // Opens the parallel hash join's translation over a probe dictionary of probeKeyCount keys and a build
    // dictionary of buildDictionaryKeyCount keys, of which build key b holds the text of probe key 9 * b,
    // for a build that holds the keys 0 to buildKeyCount and a probe of probeRowCount rows, and checks which
    // way it translates: through the views, the build map, filled from the build's keys that the build
    // dictionary holds, or else the cache, opened unresolved.
    @Test
    public void testWideningFillsFromTheBuildKeys() throws Exception {
        assertMemoryLeak(() -> {
            // A build of every 20th of 20,000 keys, fewer than one key per 16 of its dictionary's texts, of
            // which build key b holds the text of probe key 9 * b: a probe of 249 rows translates through the
            // views, and widening it to ceil(1,000 / 4) = 250 rows fills the build map from the 1,000 keys,
            // through the cursor that the translator kept with the dictionaries.
            final int[] keys = new int[1_000];
            for (int i = 0; i < keys.length; i++) {
                keys[i] = 20 * i;
            }
            GeneratedDictionary probe = new GeneratedDictionary(300_000, 1);
            GeneratedDictionary build = new GeneratedDictionary(20_000, 9);
            BuildKeys buildKeys = new BuildKeys(keys.length, keys);
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(16 << 20);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                translator.of(probe, build, true, 249, true, buildKeys, SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertTrue(translator.isSlotCached());
                view.of(translator, probe, build);
                // The views resolve through the dictionaries: s9 is build key 1's text, which no build row
                // holds, and s1 no build key's.
                Assert.assertEquals(0, view.translate(0));
                Assert.assertEquals(1, view.translate(9));
                Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, view.translate(1));
                Assert.assertEquals(3, build.keyOfCalls);
                Assert.assertFalse(translator.widen(249, NOOP));
                Assert.assertTrue(translator.isSlotCached());
                Assert.assertEquals(0, buildKeys.toTopCalls);
                Assert.assertEquals(0, probe.keyOfCalls);

                Assert.assertTrue(translator.widen(250, NOOP));
                Assert.assertTrue(translator.isBuildMapped());
                Assert.assertEquals(1, buildKeys.toTopCalls);
                Assert.assertEquals(1_000, probe.keyOfCalls);
                view.rebind(translator);
                // The view released its own cache, which the map supersedes.
                Assert.assertEquals(buildMapSize(1_000), tracker.getUsed());
                build.keyOfCalls = 0;
                for (int key = 0; key < 300_000; key++) {
                    final boolean isMapped = key % 180 == 0 && key / 180 < 1_000;
                    Assert.assertEquals("key " + key, isMapped ? key / 9 : SymbolTable.VALUE_NOT_FOUND, view.translate(key));
                }
                Assert.assertEquals(0, build.keyOfCalls);
                view.close();
                translator.close();
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    private static void assertBuildKeysReach(
            int probeKeyCount,
            int buildDictionaryKeyCount,
            int buildKeyCount,
            long probeRowCount,
            boolean isSlotCached,
            boolean isBuildMapped
    ) {
        final String message = "probe keys " + probeKeyCount + ", build dictionary keys " + buildDictionaryKeyCount
                + ", build keys " + buildKeyCount + ", probe rows " + probeRowCount;
        GeneratedDictionary probe = new GeneratedDictionary(probeKeyCount, 1);
        GeneratedDictionary build = new GeneratedDictionary(buildDictionaryKeyCount, 9);
        BuildKeys buildKeys = new BuildKeys(buildKeyCount, null);
        try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(16 << 20);
             SymbolKeyTranslator translator = new SymbolKeyTranslator()) {
            translator.of(probe, build, true, probeRowCount, true, buildKeys, SLOT_CACHE_CAPACITY, tracker, NOOP);
            Assert.assertEquals(message, isSlotCached, translator.isSlotCached());
            Assert.assertEquals(message, isBuildMapped, translator.isBuildMapped());
            Assert.assertEquals(message, isBuildMapped, translator.isFilledFromBuild());
            final long expectedSize;
            if (isSlotCached) {
                expectedSize = 0;
                Assert.assertEquals(message, 0, probe.keyOfCalls);
            } else if (isBuildMapped) {
                // Each key in the build dictionary looks its text up, and the map takes those whose text
                // lies within the probe dictionary.
                final int lookupCount = Math.min(buildKeyCount, buildDictionaryKeyCount);
                Assert.assertEquals(message, lookupCount, probe.keyOfCalls);
                expectedSize = buildMapSize((int) Math.min(lookupCount, (probeKeyCount + 8L) / 9));
            } else {
                Assert.assertEquals(message, 0, probe.keyOfCalls);
                expectedSize = (long) probeKeyCount * Integer.BYTES;
            }
            Assert.assertEquals(message, expectedSize, translator.getSizeInBytes());
            Assert.assertEquals(message, expectedSize, tracker.getUsed());
            translator.close();
            Assert.assertEquals(message, 0, tracker.getUsed());
        }
    }

    // An INT build presized for 2^20 keys, which lists the keys of its presized table or not, holds ten, NULL among
    // them, in its key table of 2^21 slots, and the fill of the nine keys with a text, fewer than one per 16 of the
    // dictionary's 4,096 texts, opens the build map from ceil(10 / 4) = 3 probe rows, after the given checks of the
    // cursor's walk and its own. A cancellation at each check fails the fill and leaves the translator reusable.
    // Build key b holds the text of probe key 7 * b.
    private static void assertCancellationAtEachCheckOfTheBuildKeyWalk(boolean hasKeyLists, int checkCount) throws Exception {
        assertMemoryLeak(() -> {
            try (LimitedMemoryTracker buildTracker = new LimitedMemoryTracker(64 << 20);
                 LimitedMemoryTracker tracker = new LimitedMemoryTracker(1 << 20);
                 IntHashJoinBuild intBuild = new IntHashJoinBuild(false, 64, 64, false, hasKeyLists);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                intBuild.open(buildTracker, NOOP);
                intBuild.reserve(-1, 1 << 20);
                intBuild.append(SymbolTable.VALUE_IS_NULL, 0);
                for (int i = 0; i < 9; i++) {
                    intBuild.append(400 * i, 0);
                    intBuild.append(400 * i, 0);
                }
                intBuild.freeze();
                Assert.assertEquals(hasKeyLists ? 10 : 0, intBuild.getListedKeyCount());
                final SymbolKeyTranslator.BuildKeyCursor buildKeys = intBuild.newKeyCursor();
                Assert.assertEquals(10, buildKeys.getKeyCount());
                GeneratedDictionary probe = new GeneratedDictionary(300_000, 1);
                GeneratedDictionary build = new GeneratedDictionary(4_096, 7);
                CountingSqlExecutionCircuitBreaker counting = new CountingSqlExecutionCircuitBreaker(NOOP);
                translator.of(probe, build, true, 3, true, buildKeys, SLOT_CACHE_CAPACITY, tracker, counting);
                Assert.assertTrue(translator.isBuildMapped());
                Assert.assertEquals(9, probe.keyOfCalls);
                Assert.assertEquals(checkCount, counting.getCheckCount());
                translator.close();
                Assert.assertEquals(0, tracker.getUsed());

                for (int tripAt = 1; tripAt <= checkCount; tripAt++) {
                    probe.keyOfCalls = 0;
                    TrippingCircuitBreaker breaker = new TrippingCircuitBreaker(tripAt);
                    CairoException error = Assert.assertThrows(CairoException.class,
                            () -> translator.of(probe, build, true, 3, true, buildKeys, SLOT_CACHE_CAPACITY, tracker, breaker));
                    Assert.assertTrue(error.isCancellation());
                    Assert.assertTrue("trip at " + tripAt, probe.keyOfCalls < 9);
                    Assert.assertEquals("trip at " + tripAt, 0, tracker.getUsed());
                    Assert.assertEquals(0, translator.getSizeInBytes());
                    Assert.assertFalse(translator.isBuildMapped());
                }

                probe.keyOfCalls = 0;
                translator.of(probe, build, true, 3, true, buildKeys, SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertEquals(9, probe.keyOfCalls);
                view.of(translator, probe, build);
                for (int key = 0; key < 300_000; key++) {
                    final boolean isMapped = key % 2_800 == 0 && key / 2_800 < 9;
                    Assert.assertEquals("key " + key, isMapped ? key / 7 : SymbolTable.VALUE_NOT_FOUND, view.translate(key));
                }
                view.close();
                translator.close();
                Assert.assertEquals(0, tracker.getUsed());
                intBuild.close();
                Assert.assertEquals(0, buildTracker.getUsed());
            }
        });
    }

    // Fills the parallel hash join's build map from 2,048 build keys, every ninth key from 18,423 down to 0, in
    // that order, over a build dictionary of buildDictionaryKeyCount texts, of which build key b holds the text
    // of probe key 7 * b, in a probe dictionary of probeKeyCount texts. The fill looks each key's text up once
    // and checks the breaker lookupsAtCheck.length times, the cursor's checks included; a cancellation at each
    // check finds the given lookups made, releases the map, and leaves the translator to open again and map
    // each key whose text the probe dictionary holds.
    private static void assertCancellationAtEachCheckOfTheBuildMapFill(
            int probeKeyCount,
            int buildDictionaryKeyCount,
            int... lookupsAtCheck
    ) throws Exception {
        assertMemoryLeak(() -> {
            final String message = "probe keys " + probeKeyCount + ", build dictionary keys " + buildDictionaryKeyCount;
            final int[] keys = new int[2_048];
            for (int i = 0; i < keys.length; i++) {
                keys[i] = 9 * (keys.length - 1 - i);
            }
            // Build key 9 * j holds the text of probe key 63 * j, which the probe dictionary holds below its
            // key count.
            final int mappedKeyCount = Math.min(keys.length, (probeKeyCount + 62) / 63);
            final int checkCount = lookupsAtCheck.length;
            GeneratedDictionary probe = new GeneratedDictionary(probeKeyCount, 1);
            GeneratedDictionary build = new GeneratedDictionary(buildDictionaryKeyCount, 7);
            BuildKeys buildKeys = new BuildKeys(keys.length, keys);
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(16 << 20);
                 SymbolKeyTranslator translator = new SymbolKeyTranslator();
                 SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
                CountingSqlExecutionCircuitBreaker counting = new CountingSqlExecutionCircuitBreaker(NOOP);
                translator.of(probe, build, true, UNKNOWN_REACH, true, buildKeys, SLOT_CACHE_CAPACITY, tracker, counting);
                Assert.assertTrue(message, translator.isBuildMapped());
                Assert.assertEquals(message, 2_048, probe.keyOfCalls);
                Assert.assertEquals(message, checkCount, counting.getCheckCount());
                translator.close();
                Assert.assertEquals(message, 0, tracker.getUsed());

                for (int tripAt = 1; tripAt <= checkCount; tripAt++) {
                    final String tripMessage = message + ", trip at " + tripAt;
                    probe.keyOfCalls = 0;
                    TrippingCircuitBreaker breaker = new TrippingCircuitBreaker(tripAt);
                    CairoException error = Assert.assertThrows(tripMessage, CairoException.class,
                            () -> translator.of(probe, build, true, UNKNOWN_REACH, true, buildKeys, SLOT_CACHE_CAPACITY, tracker, breaker));
                    Assert.assertTrue(tripMessage, error.isCancellation());
                    Assert.assertEquals(tripMessage, lookupsAtCheck[tripAt - 1], probe.keyOfCalls);
                    Assert.assertEquals(tripMessage, 0, tracker.getUsed());
                    Assert.assertEquals(tripMessage, 0, translator.getSizeInBytes());
                    Assert.assertFalse(tripMessage, translator.isBuildMapped());
                    Assert.assertFalse(tripMessage, translator.isFilledFromBuild());
                }

                // The same translator opens again and translates every key.
                translator.of(probe, build, true, UNKNOWN_REACH, true, buildKeys, SLOT_CACHE_CAPACITY, tracker, NOOP);
                Assert.assertEquals(message, buildMapSize(mappedKeyCount), translator.getSizeInBytes());
                Assert.assertEquals(message, translator.getSizeInBytes(), tracker.getUsed());
                view.of(translator, probe, build);
                build.keyOfCalls = 0;
                for (int key = 0; key < probeKeyCount; key++) {
                    final boolean isMapped = key % 63 == 0 && key / 63 < 2_048;
                    Assert.assertEquals(message + ", key " + key, isMapped ? key / 7 : SymbolTable.VALUE_NOT_FOUND, view.translate(key));
                }
                Assert.assertEquals(message, 0, build.keyOfCalls);
                view.close();
                translator.close();
                Assert.assertEquals(message, 0, tracker.getUsed());
            }
        });
    }

    // Fills the parallel hash join's build map from the cursor's keys over a build dictionary of 4,096
    // texts, of which build key b holds the text of probe key 7 * b, and checks that the fill looked each
    // text but that of missingKey up once, in the dictionary's order, and read the cursor or not.
    private static void assertDictionaryOrderFill(String message, BuildKeys buildKeys, int missingKey, boolean isCursorRead) {
        GeneratedDictionary probe = new GeneratedDictionary(300_000, 1);
        GeneratedDictionary build = new GeneratedDictionary(4_096, 7, true);
        try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(1 << 20);
             SymbolKeyTranslator translator = new SymbolKeyTranslator();
             SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
            translator.of(probe, build, true, UNKNOWN_REACH, true, buildKeys, SLOT_CACHE_CAPACITY, tracker, NOOP);
            Assert.assertTrue(message, translator.isBuildMapped());
            Assert.assertEquals(message, isCursorRead ? 1 : 0, buildKeys.toTopCalls);
            Assert.assertEquals(message, isCursorRead ? buildKeys.getYieldCount() : 0, buildKeys.nextCalls);
            final int lookupCount = missingKey < 0 ? 4_096 : 4_095;
            Assert.assertNotNull(message, build.valueOfKeys);
            Assert.assertEquals(message, lookupCount, build.valueOfKeys.size());
            for (int key = 0, i = 0; key < 4_096; key++) {
                if (key != missingKey) {
                    Assert.assertEquals(message, key, build.valueOfKeys.getQuick(i++));
                }
            }
            Assert.assertEquals(message, lookupCount, probe.keyOfCalls);
            Assert.assertEquals(message, buildMapSize(lookupCount), translator.getSizeInBytes());
            Assert.assertEquals(message, translator.getSizeInBytes(), tracker.getUsed());
            view.of(translator, probe, build);
            for (int key = 0; key < 300_000; key++) {
                final boolean isMapped = key % 7 == 0 && key / 7 < 4_096 && key / 7 != missingKey;
                Assert.assertEquals(message + ", key " + key, isMapped ? key / 7 : SymbolTable.VALUE_NOT_FOUND, view.translate(key));
            }
            Assert.assertEquals(message, 0, build.keyOfCalls);
        }
    }

    private static void assertFill(int buildKeyCount, int probeKeyCount, int probeLookupsWhileOpening) {
        final String message = "build=" + buildKeyCount + ", probe=" + probeKeyCount;
        // An empty build dictionary fills from the build without a single lookup.
        final boolean isFilledFromBuild = probeLookupsWhileOpening > 0 || buildKeyCount == 0;
        GeneratedDictionary probe = new GeneratedDictionary(probeKeyCount, 1);
        GeneratedDictionary build = new GeneratedDictionary(buildKeyCount, 9);
        try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(16 << 20);
             SymbolKeyTranslator translator = new SymbolKeyTranslator();
             SymbolKeyTranslator.View view = new SymbolKeyTranslator.View()) {
            translator.of(probe, build, true, UNKNOWN_REACH, false, null, SLOT_CACHE_CAPACITY, tracker, NOOP);
            Assert.assertEquals(message, (long) probeKeyCount * Integer.BYTES, translator.getSizeInBytes());
            Assert.assertEquals(message, translator.getSizeInBytes(), tracker.getUsed());
            Assert.assertEquals(message, probeLookupsWhileOpening, probe.keyOfCalls);
            Assert.assertEquals(message, isFilledFromBuild, translator.isFilledFromBuild());
            view.of(translator, probe, build);
            for (int key = 0; key < probeKeyCount; key++) {
                final int expected = key % 9 == 0 && key / 9 < buildKeyCount ? key / 9 : SymbolTable.VALUE_NOT_FOUND;
                Assert.assertEquals(message, expected, view.translate(key));
            }
            // A cache filled from the build answers every probe key; a lazy one looks each up once.
            Assert.assertEquals(message, isFilledFromBuild ? 0 : probeKeyCount, build.keyOfCalls);
            view.close();
            translator.close();
            Assert.assertFalse(message, translator.isFilledFromBuild());
            Assert.assertEquals(message, 0, tracker.getUsed());
        }
    }

    private static void assertFillMatchesLazyResolution(String scenario, String[] probeTexts, String... buildTexts) {
        assertFillMatchesLazyResolution(scenario, probeTexts, false, buildTexts);
    }

    // Runs the scenario for the fused GROUP BY, whose fill writes the cache, and for the parallel hash
    // join, whose fill puts the build map's entries.
    private static void assertFillMatchesLazyResolution(String scenario, String[] probeTexts, boolean isLastKeyPicked, String... buildTexts) {
        assertFillMatchesLazyResolution(scenario + ", fused GROUP BY", probeTexts, isLastKeyPicked, false, buildTexts);
        assertFillMatchesLazyResolution(scenario + ", parallel hash join", probeTexts, isLastKeyPicked, true, buildTexts);
    }

    private static void assertFillMatchesLazyResolution(
            String scenario,
            String[] probeTexts,
            boolean isLastKeyPicked,
            boolean isParallelHashJoin,
            String... buildTexts
    ) {
        // The translation covers the probe dictionary as the owner saw it. The views read a probe
        // dictionary that grew by two texts since, the second one a build text the snapshot
        // lacks when there is one, and their keys, like NULL and a negative key, resolve
        // without the translation.
        final int probeKeyCount = probeTexts.length;
        String lateText = "late2";
        for (String buildText : buildTexts) {
            if (new Dictionary(probeTexts).keyOf(buildText) == SymbolTable.VALUE_NOT_FOUND) {
                lateText = buildText;
                break;
            }
        }
        Dictionary snapshot = new Dictionary(probeTexts);
        Dictionary grown = new Dictionary(concat(probeTexts, new String[]{"late", lateText}));
        Dictionary lazyGrown = new Dictionary(concat(probeTexts, new String[]{"late", lateText}));
        Dictionary eagerBuild = new Dictionary(isLastKeyPicked, buildTexts);
        Dictionary lazyBuild = new Dictionary(isLastKeyPicked, buildTexts);
        try (SymbolKeyTranslator eager = new SymbolKeyTranslator();
             SymbolKeyTranslator lazy = new SymbolKeyTranslator();
             SymbolKeyTranslator.View eagerView = new SymbolKeyTranslator.View();
             SymbolKeyTranslator.View lazyView = new SymbolKeyTranslator.View()) {
            eager.of(snapshot, eagerBuild, true, UNKNOWN_REACH, isParallelHashJoin, buildKeys(isParallelHashJoin, eagerBuild), SLOT_CACHE_CAPACITY, null, NOOP);
            // The translation filled from the build: one probe lookup per build key.
            Assert.assertTrue(scenario, eager.isFilledFromBuild());
            Assert.assertEquals(scenario, isParallelHashJoin, eager.isBuildMapped());
            Assert.assertEquals(scenario, buildTexts.length, snapshot.keyOfCalls);
            lazy.of(probeKeyCount, null, NOOP);
            eagerView.of(eager, grown, eagerBuild);
            lazyView.of(lazy, lazyGrown, lazyBuild);
            final int buildLookupsWhileOpening = eagerBuild.keyOfCalls;
            for (int key = 0; key < probeKeyCount; key++) {
                Assert.assertEquals(scenario + ", probe key " + key, lazyView.translate(key), eagerView.translate(key));
            }
            // No probe key of the translation looks its text up in either dictionary.
            Assert.assertEquals(scenario, buildLookupsWhileOpening, eagerBuild.keyOfCalls);
            Assert.assertEquals(scenario, 0, grown.valueOfCalls + grown.valueOfOnceCalls);
            for (int key : new int[]{probeKeyCount, probeKeyCount + 1, probeKeyCount + 2, -1, SymbolTable.VALUE_IS_NULL}) {
                Assert.assertEquals(scenario + ", probe key " + key, lazyView.translate(key), eagerView.translate(key));
            }
        }
    }

    // assertReach() for the parallel hash join's rule.
    private static void assertJoinReach(int probeKeyCount, int buildKeyCount, boolean isProbeDictionaryEligible, long probeRowCount, boolean isSlotCached) {
        assertReach(probeKeyCount, buildKeyCount, isProbeDictionaryEligible, probeRowCount, true, isSlotCached);
    }

    // Opens a translator by the fused GROUP BY's rule over a probe dictionary of probeKeyCount keys and
    // an eligible build dictionary of 1,000 keys, which fills a shared cache when the probe dictionary
    // holds 8,000 keys or more, for a probe of probeRowCount rows, and checks which way it translates.
    private static void assertReach(int probeKeyCount, long probeRowCount, boolean isSlotCached) {
        assertReach(probeKeyCount, 1_000, true, probeRowCount, false, isSlotCached);
    }

    // Opens a translator by the rule of either operator over a probe dictionary of probeKeyCount keys
    // and a build dictionary of buildKeyCount keys, for a probe of probeRowCount rows, and checks which
    // way it translates: the views, or a shared translation, which fills from the build when the probe
    // dictionary is eligible and holds eight times as many keys as the build, into the build map for
    // the parallel hash join, and into the cache for the fused GROUP BY, whose build holds at most
    // 32,768 keys.
    private static void assertReach(
            int probeKeyCount,
            int buildKeyCount,
            boolean isProbeDictionaryEligible,
            long probeRowCount,
            boolean isParallelHashJoin,
            boolean isSlotCached
    ) {
        final String message = "probe keys " + probeKeyCount + ", build keys " + buildKeyCount + ", eligible " + isProbeDictionaryEligible
                + ", probe rows " + probeRowCount + ", parallel hash join " + isParallelHashJoin;
        GeneratedDictionary probe = new GeneratedDictionary(probeKeyCount, 1);
        GeneratedDictionary build = new GeneratedDictionary(buildKeyCount, 9);
        try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(16 << 20);
             SymbolKeyTranslator translator = new SymbolKeyTranslator()) {
            CountingSqlExecutionCircuitBreaker counting = new CountingSqlExecutionCircuitBreaker(NOOP);
            translator.of(probe, build, isProbeDictionaryEligible, probeRowCount, isParallelHashJoin, buildKeys(isParallelHashJoin, build), SLOT_CACHE_CAPACITY, tracker, counting);
            Assert.assertEquals(message, isSlotCached, translator.isSlotCached());
            if (isSlotCached) {
                // Nothing allocated, cleared, filled or checked.
                Assert.assertEquals(message, 0, translator.getSizeInBytes());
                Assert.assertEquals(message, 0, tracker.getUsed());
                Assert.assertEquals(message, 0, counting.getCheckCount());
                Assert.assertEquals(message, 0, probe.keyOfCalls);
                Assert.assertFalse(message, translator.isFilledFromBuild());
            } else {
                final boolean isFilledFromBuild = isProbeDictionaryEligible
                        && (isParallelHashJoin || buildKeyCount <= 32_768)
                        && probeKeyCount >= 8L * buildKeyCount;
                final boolean isBuildMapped = isFilledFromBuild && isParallelHashJoin;
                // Build key b holds the text of probe key 9 * b, so the build map holds the build keys
                // whose text lies within the probe dictionary.
                final long expectedSize = isBuildMapped
                        ? buildMapSize((int) Math.min(buildKeyCount, (probeKeyCount + 8L) / 9))
                        : (long) probeKeyCount * Integer.BYTES;
                Assert.assertEquals(message, expectedSize, translator.getSizeInBytes());
                Assert.assertEquals(message, translator.getSizeInBytes(), tracker.getUsed());
                Assert.assertEquals(message, isFilledFromBuild, translator.isFilledFromBuild());
                Assert.assertEquals(message, isBuildMapped, translator.isBuildMapped());
                Assert.assertEquals(message, isFilledFromBuild ? buildKeyCount : 0, probe.keyOfCalls);
            }
            translator.close();
            Assert.assertFalse(message, translator.isSlotCached());
            Assert.assertFalse(message, translator.isBuildMapped());
            Assert.assertEquals(message, 0, translator.getSizeInBytes());
            Assert.assertEquals(message, 0, tracker.getUsed());
        }
    }

    // The keys of a build that holds every key of its dictionary, for the parallel hash join, and none
    // for the fused GROUP BY, which takes no build keys.
    private static BuildKeys buildKeys(boolean isParallelHashJoin, StaticSymbolTable build) {
        return isParallelHashJoin ? everyKey(build) : null;
    }

    // The bytes of a build map of the given entries: DirectIntIntHashMap's table of 8-byte slots starts
    // at 32 slots and doubles whenever its entries reach half its slots.
    private static long buildMapSize(int entryCount) {
        long slotCount = 32;
        while (entryCount >= slotCount / 2) {
            slotCount *= 2;
        }
        return 8 * slotCount;
    }

    private static String[] concat(String[] head, String[] tail) {
        String[] texts = new String[head.length + tail.length];
        System.arraycopy(head, 0, texts, 0, head.length);
        System.arraycopy(tail, 0, texts, head.length, tail.length);
        return texts;
    }

    // The keys of a build that holds every key of its dictionary, 0 to the dictionary's key count.
    private static BuildKeys everyKey(StaticSymbolTable build) {
        return new BuildKeys(build.getSymbolCount(), null);
    }

    private static String[] sequence(String prefix, int count) {
        String[] texts = new String[count];
        for (int i = 0; i < count; i++) {
            texts[i] = prefix + i;
        }
        return texts;
    }

    /**
     * The keys of a frozen build as its cursor yields them, in the given order, repeats and NULL's key
     * included, under a key count that bounds the distinct ones; without keys, the keys 0 to the key
     * count, in order. It counts its rewinds and the keys it yields, and checks the breaker before every
     * 1,024th key, as a walk of the build's storage would.
     */
    private static class BuildKeys implements SymbolKeyTranslator.BuildKeyCursor {
        private final boolean isDistinct;
        private final long keyCount;
        private final int @Nullable [] keys;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private int index;
        private int nextCalls;
        private int toTopCalls;

        private BuildKeys(long keyCount, int @Nullable [] keys) {
            this(keyCount, keys, true);
        }

        private BuildKeys(long keyCount, int @Nullable [] keys, boolean isDistinct) {
            this.keyCount = keyCount;
            this.keys = keys;
            this.isDistinct = isDistinct;
        }

        @Override
        public long getKeyCount() {
            return keyCount;
        }

        @Override
        public boolean hasNext() {
            return index < getYieldCount();
        }

        @Override
        public boolean isDistinct() {
            return isDistinct;
        }

        @Override
        public int next() {
            if ((index & 1_023) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            nextCalls++;
            final int key = keys != null ? keys[index] : index;
            index++;
            return key;
        }

        @Override
        public void toTop(SqlExecutionCircuitBreaker circuitBreaker) {
            this.circuitBreaker = circuitBreaker;
            toTopCalls++;
            index = 0;
        }

        // The keys that a walk from the first one yields.
        private long getYieldCount() {
            return keys != null ? keys.length : keyCount;
        }
    }

    /**
     * A dictionary of explicit texts that counts its lookups. It finds a text it holds twice
     * under the first of its keys, or under the last one when isLastKeyPicked is set. A null text
     * is a key without a text. It may report fewer keys than it holds, as a dictionary that a
     * writer grew after its owner read the count does.
     */
    private static class Dictionary implements StaticSymbolTable {
        private final boolean isLastKeyPicked;
        private final int symbolCount;
        private final ObjList<String> texts = new ObjList<>();
        private int keyOfCalls;
        private int valueOfCalls;
        private int valueOfOnceCalls;

        private Dictionary(String... texts) {
            this(false, texts);
        }

        private Dictionary(boolean isLastKeyPicked, String... texts) {
            this(isLastKeyPicked, texts.length, texts);
        }

        private Dictionary(int symbolCount, String... texts) {
            this(false, symbolCount, texts);
        }

        private Dictionary(boolean isLastKeyPicked, int symbolCount, String... texts) {
            this.isLastKeyPicked = isLastKeyPicked;
            this.symbolCount = symbolCount;
            for (String text : texts) {
                this.texts.add(text);
            }
        }

        @Override
        public boolean containsNullValue() {
            return false;
        }

        @Override
        public int getSymbolCount() {
            return symbolCount;
        }

        @Override
        public int keyOf(CharSequence value) {
            keyOfCalls++;
            if (value == null) {
                return SymbolTable.VALUE_IS_NULL;
            }
            int found = SymbolTable.VALUE_NOT_FOUND;
            for (int key = 0, n = texts.size(); key < n; key++) {
                final String text = texts.getQuick(key);
                if (text != null && Chars.equals(value, text)) {
                    found = key;
                    if (!isLastKeyPicked) {
                        break;
                    }
                }
            }
            return found;
        }

        @Override
        public CharSequence valueBOf(int key) {
            return valueOf(key);
        }

        @Override
        public CharSequence valueOf(int key) {
            valueOfCalls++;
            return textAt(key);
        }

        @Override
        public CharSequence valueOfOnce(int key) {
            valueOfOnceCalls++;
            return textAt(key);
        }

        private CharSequence textAt(int key) {
            return key >= 0 && key < texts.size() ? texts.getQuick(key) : null;
        }
    }

    /**
     * A dictionary of the texts "s" + key * stride, generated on demand rather than held, so that
     * it scales to the build and probe sizes the fill rule turns on. It counts its keyOf() and
     * valueOf() calls, valueOfOnce() among the latter.
     */
    private static class GeneratedDictionary implements StaticSymbolTable {
        private final int keyCount;
        private final StringSink sink = new StringSink();
        private final int stride;
        private int keyOfCalls;
        private int valueOfCalls;
        // The keys of the valueOf() calls, in call order, for a dictionary that records them.
        @Nullable
        private IntList valueOfKeys;

        private GeneratedDictionary(int keyCount, int stride) {
            this.keyCount = keyCount;
            this.stride = stride;
        }

        private GeneratedDictionary(int keyCount, int stride, boolean isRecordingValueOfKeys) {
            this(keyCount, stride);
            valueOfKeys = isRecordingValueOfKeys ? new IntList() : null;
        }

        @Override
        public boolean containsNullValue() {
            return false;
        }

        @Override
        public int getSymbolCount() {
            return keyCount;
        }

        @Override
        public int keyOf(CharSequence value) {
            keyOfCalls++;
            if (value == null) {
                return SymbolTable.VALUE_IS_NULL;
            }
            final int length = value.length();
            // Only the generated spelling matches: an "s" and digits without a leading zero.
            if (length < 2 || length > 12 || value.charAt(0) != 's' || (length > 2 && value.charAt(1) == '0')) {
                return SymbolTable.VALUE_NOT_FOUND;
            }
            long number = 0;
            for (int i = 1; i < length; i++) {
                final char c = value.charAt(i);
                if (c < '0' || c > '9') {
                    return SymbolTable.VALUE_NOT_FOUND;
                }
                number = number * 10 + (c - '0');
            }
            return number % stride == 0 && number / stride < keyCount ? (int) (number / stride) : SymbolTable.VALUE_NOT_FOUND;
        }

        @Override
        public CharSequence valueBOf(int key) {
            return valueOf(key);
        }

        @Override
        public CharSequence valueOf(int key) {
            valueOfCalls++;
            if (valueOfKeys != null) {
                valueOfKeys.add(key);
            }
            if (key < 0 || key >= keyCount) {
                return null;
            }
            sink.clear();
            sink.put('s').put((long) key * stride);
            return sink;
        }
    }

    // Trips on the given check, counting from one, and passes every other one.
    private static class TrippingCircuitBreaker extends CountingSqlExecutionCircuitBreaker {
        private final long tripAt;

        private TrippingCircuitBreaker(long tripAt) {
            super(NOOP);
            this.tripAt = tripAt;
        }

        @Override
        public void statefulThrowExceptionIfTrippedTimeThrottled() {
            super.statefulThrowExceptionIfTrippedTimeThrottled();
            if (getCheckCount() == tripAt) {
                throw CairoException.queryCancelled();
            }
        }
    }
}
