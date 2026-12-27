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

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.RecordSinkSPI;
import io.questdb.cairo.SingleColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.engine.join.FrozenHashJoinBuild;
import io.questdb.griffin.engine.join.IntHashJoinBuild;
import io.questdb.griffin.engine.join.MapHashJoinBuild;
import io.questdb.griffin.engine.join.SymbolKeyTranslator;
import io.questdb.griffin.engine.table.HashJoinBuildFrames;
import io.questdb.std.BitSet;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.LimitedMemoryTracker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongPredicate;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;
import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_DESC;

public class MapHashJoinBuildTest extends AbstractCairoTest {
    private static final SqlExecutionCircuitBreaker NOOP = SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
    // Every payload column reads the row id, which the rows below set to their payload value.
    private static final RowIdPayloadSource PAYLOADS = new RowIdPayloadSource();

    @Test
    public void testAgreesWithTheIntKeyedBuild() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = new Rnd();
            final int rows = 5_000;
            final int[] keys = new int[rows];
            for (int i = 0; i < rows; i++) {
                // A narrow key range makes most rows collide into duplicate chains.
                keys[i] = rnd.nextInt(64) - 32;
            }
            try (IntHashJoinBuild intBuild = new IntHashJoinBuild(true, 4, 64);
                 MapHashJoinBuild mapBuild = new MapHashJoinBuild(configuration, new SingleColumnType(ColumnType.LONG), true, 4, 1024, 64)) {
                intBuild.open(null, NOOP);
                mapBuild.open(null, NOOP);
                final LongKeySink sink = new LongKeySink();
                for (int i = 0; i < rows; i++) {
                    intBuild.append(keys[i], i);
                    mapBuild.append(source(keys[i], i), sink);
                }
                FrozenHashJoinBuild.IntKeyed intFrozen = intBuild.freeze(PAYLOADS);
                FrozenHashJoinBuild.RecordKeyed mapFrozen = mapBuild.freeze(PAYLOADS);
                Assert.assertEquals(intFrozen.getRowCount(), mapFrozen.getRowCount());
                Assert.assertEquals(intFrozen.getKeyCount(), mapFrozen.getKeyCount());
                FrozenHashJoinBuild.IntProbe intProbe = intFrozen.newProbe();
                FrozenHashJoinBuild.RecordProbe mapProbe = mapFrozen.newProbe(new LongKeySink());
                try {
                    for (int key = -40; key < 40; key++) {
                        final StringBuilder expected = new StringBuilder();
                        intProbe.findUnchecked(key);
                        while (intProbe.hasNext()) {
                            intProbe.next();
                            if (expected.length() > 0) {
                                expected.append(' ');
                            }
                            expected.append(intProbe.getRecord().getInt(0));
                        }
                        TestUtils.assertEquals("key " + key, expected.toString(), chainOf(mapProbe, key));
                    }
                } finally {
                    Misc.free(mapProbe);
                    Misc.free(intProbe);
                }
            }
        });
    }

    @Test
    public void testExpiredBuildRejectsProbes() throws Exception {
        assertMemoryLeak(() -> {
            try (MapHashJoinBuild build = new MapHashJoinBuild(configuration, new SingleColumnType(ColumnType.LONG), true, 4, 1024, 64, true)) {
                build.open(null, NOOP);
                build.append(source(1, 10), new LongKeySink());
                FrozenHashJoinBuild.RecordKeyed frozen = build.freeze(PAYLOADS);
                FrozenHashJoinBuild.RecordProbe probe = frozen.newProbe(new LongKeySink());
                try {
                    build.close();
                    // The reusable snapshot object outlives the execution, so the probe has to
                    // refuse it until the next freeze rebinds it.
                    Assert.assertThrows(IllegalStateException.class, probe::reopen);
                    Assert.assertThrows(IllegalStateException.class, () -> frozen.newProbe(new LongKeySink()));
                    build.open(null, NOOP);
                    Assert.assertThrows(IllegalStateException.class, probe::reopen);
                    build.append(source(1, 11), new LongKeySink());
                    build.freeze(PAYLOADS);
                    probe.reopen();
                    TestUtils.assertEquals("11", chainOf(probe, 1));
                } finally {
                    Misc.free(probe);
                }
            }
        });
    }

    @Test
    public void testBuildIsNotMutableAfterFreeze() throws Exception {
        assertMemoryLeak(() -> {
            try (MapHashJoinBuild build = newLongKeyBuild()) {
                Assert.assertThrows(IllegalStateException.class, () -> build.append(new Source(), new LongKeySink()));
                build.open(null, NOOP);
                Assert.assertThrows(IllegalStateException.class, () -> build.open(null, NOOP));
                build.append(source(1, 10), new LongKeySink());
                build.freeze(PAYLOADS);
                Assert.assertThrows(IllegalStateException.class, () -> build.append(new Source(), new LongKeySink()));
                Assert.assertThrows(IllegalStateException.class, build::freeze);
            }
        });
    }

    @Test
    public void testCancellationDuringBuildReleasesEverything() throws Exception {
        assertMemoryLeak(() -> {
            final int rows = 4_096;
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(64 * 1024 * 1024);
                 MapHashJoinBuild build = newLongKeyBuild()) {
                final CountingSqlExecutionCircuitBreaker counting = new CountingSqlExecutionCircuitBreaker(NOOP);
                build.open(tracker, counting);
                build.build(new SourceCursor(rows), new LongKeySink(), rows, rows, PAYLOADS);
                final long checks = counting.getCheckCount();
                build.close();
                Assert.assertEquals(0, tracker.getUsed());
                Assert.assertTrue("checks: " + checks, checks > 0);
                for (long failAt = 1; failAt <= checks; failAt++) {
                    final long failureCheck = failAt;
                    final CountingSqlExecutionCircuitBreaker breaker = new CountingSqlExecutionCircuitBreaker(NOOP) {
                        @Override
                        public void statefulThrowExceptionIfTripped() {
                            super.statefulThrowExceptionIfTripped();
                            failAtCheck();
                        }

                        @Override
                        public void statefulThrowExceptionIfTrippedNoThrottle() {
                            super.statefulThrowExceptionIfTrippedNoThrottle();
                            failAtCheck();
                        }

                        @Override
                        public void statefulThrowExceptionIfTrippedTimeThrottled() {
                            super.statefulThrowExceptionIfTrippedTimeThrottled();
                            failAtCheck();
                        }

                        private void failAtCheck() {
                            if (getCheckCount() == failureCheck) {
                                throw CairoException.queryCancelled(1);
                            }
                        }
                    };
                    try {
                        // open() checks the breaker before its first allocation, so the whole
                        // execution, not only the build loop, has to be cancellable here.
                        build.open(tracker, breaker);
                        build.build(new SourceCursor(rows), new LongKeySink(), rows, rows, PAYLOADS);
                        Assert.fail("expected cancellation at check " + failAt);
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isCancellation());
                    }
                    Assert.assertEquals("cancelled build releases all allocations", 0, tracker.getUsed());
                    Assert.assertEquals(0, build.getSizeInBytes());
                }
                build.open(tracker, NOOP);
                build.build(new SourceCursor(rows), new LongKeySink(), rows, rows, PAYLOADS);
                Assert.assertTrue(tracker.getUsed() > 0);
                build.close();
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testCompositeKeyThroughGeneratedSink() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL, i INT, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                      ('a', 1, 'x', 0),
                      ('b', 2, 'y', 1_000),
                      ('a', 1, 'x', 2_000),
                      ('c', 3, NULL, 3_000),
                      ('c', 3, NULL, 4_000)""");
            final ArrayColumnTypes keyTypes = new ArrayColumnTypes()
                    .add(ColumnType.STRING)
                    .add(ColumnType.INT)
                    .add(ColumnType.VARCHAR);
            // A factory keeps one cursor, so the probe scans t through a factory of its own.
            try (RecordCursorFactory factory = select("t");
                 RecordCursorFactory probeFactory = select("t");
                 RecordCursor probeCursor = probeFactory.getCursor(sqlExecutionContext);
                 // Probes read the TIMESTAMP payload through the build frames, so they stay open while probing.
                 HashJoinBuildFrames frames = new HashJoinBuildFrames(configuration, indexes(3), factory.getMetadata());
                 MapHashJoinBuild build = new MapHashJoinBuild(configuration, keyTypes, true, 4, 1024, 64)) {
                final ListColumnFilter keyFilter = new ListColumnFilter();
                keyFilter.add(1);
                keyFilter.add(2);
                keyFilter.add(3);
                final BitSet symbolAsString = new BitSet();
                symbolAsString.set(0);
                final BytecodeAssembler asm = new BytecodeAssembler();
                // The build and the probe stage the same key layout through their own sinks,
                // as the two sides of a join do.
                final RecordSink buildSink = RecordSinkFactory.getInstance(configuration, asm, factory.getMetadata(), keyFilter, symbolAsString);
                final RecordSink probeSink = RecordSinkFactory.getInstance(configuration, asm, factory.getMetadata(), keyFilter, symbolAsString);
                FrozenHashJoinBuild.RecordKeyed frozen = FrameBuilds.buildMap(configuration, build, frames, factory, buildSink, sqlExecutionContext);
                Assert.assertEquals(5, frozen.getRowCount());
                Assert.assertEquals(3, frozen.getKeyCount());
                FrozenHashJoinBuild.RecordProbe probe = frozen.newProbe(probeSink);
                try {
                    final Record record = probeCursor.getRecord();
                    final List<String> matches = new ArrayList<>();
                    while (probeCursor.hasNext()) {
                        probe.findUnchecked(record);
                        final StringBuilder line = new StringBuilder().append(record.getTimestamp(3)).append(" ->");
                        while (probe.hasNext()) {
                            probe.next();
                            line.append(' ').append(probe.getRecord().getTimestamp(0));
                        }
                        matches.add(line.toString());
                    }
                    TestUtils.assertEquals("[0 -> 2000 0, 1000 -> 1000, 2000 -> 2000 0, 3000 -> 4000 3000, 4000 -> 4000 3000]",
                            matches.toString());
                } finally {
                    Misc.free(probe);
                }
            }
        });
    }

    @Test
    public void testConcurrentProbesOverOneFrozenBuild() throws Exception {
        assertMemoryLeak(() -> {
            final int rows = 10_000;
            final int workers = 4;
            try (MapHashJoinBuild build = newLongKeyBuild()) {
                build.open(sqlExecutionContext.getMemoryTracker(), NOOP);
                final FrozenHashJoinBuild.RecordKeyed frozen = build.build(new SourceCursor(rows), new LongKeySink(), rows, rows, PAYLOADS);
                final ExecutorService pool = Executors.newFixedThreadPool(workers);
                final CountDownLatch start = new CountDownLatch(1);
                final AtomicInteger errors = new AtomicInteger();
                final ObjList<Future<?>> futures = new ObjList<>();
                try {
                    for (int i = 0; i < workers; i++) {
                        futures.add(pool.submit(() -> {
                            // Each worker owns its probe and its key sink, as a slot does.
                            FrozenHashJoinBuild.RecordProbe probe = frozen.newProbe(new LongKeySink());
                            try {
                                start.await();
                                final Source probeRecord = new Source();
                                for (int row = 0; row < rows; row++) {
                                    probeRecord.longKey = row;
                                    probe.findUnchecked(probeRecord);
                                    if (!probe.hasNext()) {
                                        errors.incrementAndGet();
                                        continue;
                                    }
                                    probe.next();
                                    if (probe.getRecord().getInt(0) != row * 10) {
                                        errors.incrementAndGet();
                                    }
                                    if (probe.hasNext()) {
                                        errors.incrementAndGet();
                                    }
                                }
                            } catch (Throwable th) {
                                errors.incrementAndGet();
                            } finally {
                                Misc.free(probe);
                            }
                        }));
                    }
                    start.countDown();
                    for (int i = 0, n = futures.size(); i < n; i++) {
                        futures.getQuick(i).get(60, TimeUnit.SECONDS);
                    }
                } finally {
                    pool.shutdownNow();
                    Assert.assertTrue(pool.awaitTermination(60, TimeUnit.SECONDS));
                }
                Assert.assertEquals(0, errors.get());
            }
        });
    }

    @Test
    public void testDuplicateChainIteratesInReverseInputOrder() throws Exception {
        assertMemoryLeak(() -> {
            try (MapHashJoinBuild build = newLongKeyBuild()) {
                build.open(null, NOOP);
                final LongKeySink sink = new LongKeySink();
                build.append(source(7, 1), sink);
                build.append(source(8, 2), sink);
                build.append(source(7, 3), sink);
                build.append(source(7, 4), sink);
                FrozenHashJoinBuild.RecordKeyed frozen = build.freeze(PAYLOADS);
                Assert.assertEquals(4, frozen.getRowCount());
                Assert.assertEquals(2, frozen.getKeyCount());
                FrozenHashJoinBuild.RecordProbe probe = frozen.newProbe(new LongKeySink());
                try {
                    TestUtils.assertEquals("4 3 1", chainOf(probe, 7));
                    TestUtils.assertEquals("2", chainOf(probe, 8));
                    TestUtils.assertEquals("", chainOf(probe, 9));
                    // A miss also clears the payload record of the previous match.
                    probe.find(source(9, 0));
                    Assert.assertFalse(probe.hasNext());
                } finally {
                    Misc.free(probe);
                }
            }
        });
    }

    @Test
    public void testFindSingleUncheckedOnUniqueBuild() throws Exception {
        assertMemoryLeak(() -> {
            try (MapHashJoinBuild build = newLongKeyBuild()) {
                build.open(null, NOOP);
                final LongKeySink sink = new LongKeySink();
                build.append(source(0, 10), sink);
                build.append(source(Numbers.LONG_NULL, 20), sink);
                build.append(source(-3, 30), sink);
                FrozenHashJoinBuild.RecordKeyed frozen = build.freeze(PAYLOADS);
                Assert.assertEquals(frozen.getRowCount(), frozen.getKeyCount());
                FrozenHashJoinBuild.RecordProbe probe = frozen.newProbe(new LongKeySink());
                try {
                    final Source probeRecord = new Source();
                    for (long[] pair : new long[][]{{0, 10}, {Numbers.LONG_NULL, 20}, {-3, 30}}) {
                        probeRecord.longKey = pair[0];
                        Assert.assertTrue(probe.findSingleUnchecked(probeRecord));
                        Assert.assertEquals(pair[1], probe.getRecord().getInt(0));
                        Assert.assertFalse(probe.hasNext());
                    }
                    probeRecord.longKey = 17;
                    Assert.assertFalse(probe.findSingleUnchecked(probeRecord));
                    Assert.assertFalse(probe.hasNext());
                } finally {
                    Misc.free(probe);
                }
            }
            // An empty build answers every lookup without touching the payload.
            try (MapHashJoinBuild build = newLongKeyBuild()) {
                build.open(null, NOOP);
                FrozenHashJoinBuild.RecordKeyed frozen = build.freeze(PAYLOADS);
                FrozenHashJoinBuild.RecordProbe probe = frozen.newProbe(new LongKeySink());
                try {
                    Assert.assertFalse(probe.findSingleUnchecked(source(1, 1)));
                    Assert.assertFalse(probe.hasNext());
                } finally {
                    Misc.free(probe);
                }
            }
        });
    }

    @Test
    public void testFrameAppendChecksCancellationFromEitherEndAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            // One frame of 150_000 rows, which a frame append checks the breaker in after its 65_536th
            // and its 131_072nd row, from whichever end of the frame, or of its row list, it starts.
            execute("CREATE TABLE t (l LONG, v LONG, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO t SELECT x % 1_000, x, x::TIMESTAMP FROM long_sequence(150_000)");
            final java.util.function.Function<Record, String> keyOf = record -> String.valueOf(record.getLong(0));
            final ListColumnFilter keyFilter = new ListColumnFilter();
            keyFilter.add(1);
            for (String sql : new String[]{"t", "t ORDER BY ts DESC"}) {
                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(Long.MAX_VALUE);
                     RecordCursorFactory factory = select(sql);
                     RecordCursorFactory serialFactory = select(sql);
                     HashJoinBuildFrames frames = new HashJoinBuildFrames(configuration, indexes(1), factory.getMetadata());
                     MapHashJoinBuild build = new MapHashJoinBuild(configuration, new SingleColumnType(ColumnType.LONG), true, 4, 1024, 16)) {
                    final int order = FrameBuilds.scanOrder(factory);
                    Assert.assertEquals(sql.endsWith("DESC") ? ORDER_DESC : ORDER_ASC, order);
                    frames.open(factory, order, sqlExecutionContext);
                    frames.loadFrames();
                    Assert.assertEquals(1, frames.getFrameCount());
                    final BytecodeAssembler asm = new BytecodeAssembler();
                    final RecordSink buildSink = RecordSinkFactory.getInstance(configuration, asm, factory.getMetadata(), keyFilter, null);
                    final RecordSink probeSink = RecordSinkFactory.getInstance(configuration, asm, factory.getMetadata(), keyFilter, null);
                    final Map<String, List<Long>> expected = FrameBuilds.longChains(serialFactory, keyOf, 1, null, sqlExecutionContext);
                    // Every row, and a row list of every row.
                    for (LongPredicate keep : new LongPredicate[]{null, rowId -> true}) {
                        final String label = sql + ", filtered: " + (keep != null);
                        final AppendCheckBreaker counting = new AppendCheckBreaker(-1);
                        FrameBuilds.buildMapSerial(configuration, build, frames, buildSink, keep, order, tracker, counting);
                        Assert.assertEquals(label, 2, counting.appendChecks);
                        build.close();
                        Assert.assertEquals(label, 0, tracker.getUsed());
                        for (int trip = 1; trip <= 2; trip++) {
                            final AppendCheckBreaker cancelling = new AppendCheckBreaker(trip);
                            final CairoException error = Assert.assertThrows(CairoException.class, () -> FrameBuilds.buildMapSerial(
                                    configuration, build, frames, buildSink, keep, order, tracker, cancelling));
                            Assert.assertTrue(label, error.isCancellation());
                            Assert.assertEquals(label, trip, cancelling.appendChecks);
                            Assert.assertEquals(label + ": cancellation releases every allocation", 0, tracker.getUsed());
                            Assert.assertEquals(label, 0, build.getSizeInBytes());
                        }
                        // The build is still usable.
                        final FrozenHashJoinBuild.RecordKeyed frozen = FrameBuilds.buildMapSerial(configuration, build, frames,
                                buildSink, keep, order, tracker, NOOP);
                        FrameBuilds.assertRecordChains(configuration, frozen, probeSink, frames, keyOf, expected);
                        build.close();
                        Assert.assertEquals(label, 0, tracker.getUsed());
                    }
                }
            }
        });
    }

    @Test
    public void testFrameBuildsChainKeysAsLongChainInScanOrder() throws Exception {
        assertMemoryLeak(() -> {
            // Six daily partitions of 100 rows, the first two of them Parquet, in frames of 20 rows.
            // Every key of either layout repeats within frames, across frames, and across partitions
            // and formats; l holds zero and NULL, s NULL and the empty string.
            execute("CREATE TABLE t (l LONG, i INT, s VARCHAR, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t
                    SELECT CASE WHEN x % 13 = 0 THEN NULL ELSE x % 5 - 2 END,
                           CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 3)::INT END,
                           CASE WHEN x % 17 = 0 THEN NULL WHEN x % 19 = 0 THEN '' ELSE 'k' || (x % 4) END,
                           x, timestamp_sequence('2020-01-01', 864_000_000L)
                    FROM long_sequence(600)
                    """);
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2020-01-03'");
            sqlExecutionContext.changePageFrameSizes(20, 20);
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(Long.MAX_VALUE)) {
                // l alone stages into an Unordered8Map; i and s into an OrderedMap of var-size keys.
                final int[][] keyColumns = {{0}, {1, 2}};
                final ColumnTypes[] keyTypes = {
                        new ArrayColumnTypes().add(ColumnType.LONG),
                        new ArrayColumnTypes().add(ColumnType.INT).add(ColumnType.VARCHAR)
                };
                for (int layout = 0; layout < keyColumns.length; layout++) {
                    final int[] columns = keyColumns[layout];
                    final java.util.function.Function<Record, String> keyOf = record -> {
                        final StringBuilder key = new StringBuilder();
                        for (int column : columns) {
                            switch (column) {
                                case 0 -> key.append(record.getLong(0));
                                case 1 -> key.append(record.getInt(1));
                                default -> {
                                    final Utf8Sequence value = record.getVarcharA(2);
                                    key.append(value == null ? "<null>" : "'" + value + "'");
                                }
                            }
                            key.append('|');
                        }
                        return key.toString();
                    };
                    // A forward scan, and a backward one, which hands its frames over from the last and
                    // meets each frame's rows from the last: the owner appends each frame's rows, or the
                    // rows the filter keeps, in the scan's order. The serial hash join's cursor reads
                    // the scan through a factory of its own: a factory serves one open scan at a time.
                    for (String sql : new String[]{"t", "t ORDER BY ts DESC"}) {
                        try (RecordCursorFactory factory = select(sql);
                             RecordCursorFactory serialFactory = select(sql);
                             HashJoinBuildFrames frames = new HashJoinBuildFrames(configuration, indexes(3), factory.getMetadata());
                             MapHashJoinBuild build = new MapHashJoinBuild(configuration, keyTypes[layout], true, 4, 1024, 16)) {
                            final int order = FrameBuilds.scanOrder(factory);
                            Assert.assertEquals(sql.endsWith("DESC") ? ORDER_DESC : ORDER_ASC, order);
                            frames.open(factory, order, sqlExecutionContext);
                            frames.loadFrames();
                            Assert.assertTrue(frames.getFrameCount() > 20);
                            Assert.assertTrue(frames.hasDecodedFrames());
                            final ListColumnFilter keyFilter = new ListColumnFilter();
                            for (int column : columns) {
                                keyFilter.add(column + 1);
                            }
                            final BytecodeAssembler asm = new BytecodeAssembler();
                            final RecordSink buildSink = RecordSinkFactory.getInstance(configuration, asm, factory.getMetadata(), keyFilter, null);
                            final RecordSink probeSink = RecordSinkFactory.getInstance(configuration, asm, factory.getMetadata(), keyFilter, null);
                            for (LongPredicate keepValue : new LongPredicate[]{null, v -> v % 3 != 1}) {
                                final Map<String, List<Long>> expected = FrameBuilds.longChains(serialFactory, keyOf, 3, keepValue,
                                        sqlExecutionContext);
                                final LongPredicate keep = keepValue != null ? FrameBuilds.keepByValue(configuration, frames, 3, keepValue) : null;
                                final FrozenHashJoinBuild.RecordKeyed frozen = FrameBuilds.buildMapSerial(configuration, build, frames,
                                        buildSink, keep, order, tracker, NOOP);
                                FrameBuilds.assertRecordChains(configuration, frozen, probeSink, frames, keyOf, expected);
                                build.close();
                                Assert.assertEquals(sql, 0, tracker.getUsed());
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testHandlesRoundTripAndStayUniqueAcrossExecutions() throws Exception {
        assertMemoryLeak(() -> {
            try (MapHashJoinBuild build = new MapHashJoinBuild(configuration, new SingleColumnType(ColumnType.LONG), true, 4, 1024, 64, true)) {
                final LongList handles = new LongList();
                for (int execution = 0; execution < 2; execution++) {
                    build.open(null, NOOP);
                    final LongKeySink sink = new LongKeySink();
                    build.append(source(1, 10), sink);
                    build.append(source(1, 11), sink);
                    build.append(source(2, 20), sink);
                    FrozenHashJoinBuild.RecordKeyed frozen = build.freeze(PAYLOADS);
                    FrozenHashJoinBuild.RecordProbe probe = frozen.newProbe(new LongKeySink());
                    try {
                        probe.findUnchecked(source(1, 0));
                        final long first = probe.next();
                        final long second = probe.next();
                        Assert.assertFalse(probe.hasNext());
                        // recordAt repositions the payload without disturbing the iterator.
                        probe.recordAt(first);
                        Assert.assertEquals(11, probe.getRecord().getInt(0));
                        probe.recordAt(second);
                        Assert.assertEquals(10, probe.getRecord().getInt(0));
                        Assert.assertEquals(-1, handles.indexOf(first));
                        Assert.assertEquals(-1, handles.indexOf(second));
                        handles.add(first);
                        handles.add(second);
                    } finally {
                        Misc.free(probe);
                    }
                    build.close();
                }
            }
        });
    }

    @Test
    public void testKeyRowCountCancellationReleasesEitherMapAndReuses() throws Exception {
        assertMemoryLeak(() -> {
            // A LONG key takes the Unordered8Map and a STRING key the OrderedMap.
            for (boolean isLongKey : new boolean[]{true, false}) {
                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(64 * 1024 * 1024);
                     MapHashJoinBuild build = new MapHashJoinBuild(configuration,
                             new SingleColumnType(isLongKey ? ColumnType.LONG : ColumnType.STRING), false, 4, 1024, 64)) {
                    // The first execution cancels as the count starts, the second counts to the end.
                    for (boolean isCancelled : new boolean[]{true, false}) {
                        final CountingSqlExecutionCircuitBreaker breaker = new CountingSqlExecutionCircuitBreaker(NOOP) {
                            private final StackWalker walker = StackWalker.getInstance();

                            @Override
                            public void statefulThrowExceptionIfTrippedTimeThrottled() {
                                super.statefulThrowExceptionIfTrippedTimeThrottled();
                                if (isCancelled && walker.walk(frames -> frames.anyMatch(frame -> frame.getMethodName().equals("countChains")))) {
                                    throw CairoException.queryCancelled(1);
                                }
                            }
                        };
                        build.open(tracker, breaker);
                        final RecordSink sink = isLongKey ? new LongKeySink() : new StrKeySink();
                        // Seventeen keys of 100 rows each, a NULL key among them, and 300 keys of one row.
                        for (int r = 0; r < 2_000; r++) {
                            final long key = r < 1_700 ? r % 17 : r;
                            build.append(isLongKey ? source(key == 0 ? Numbers.LONG_NULL : key, r) : source(key == 0 ? null : "k" + key, r), sink);
                        }
                        final FrozenHashJoinBuild.RecordKeyed frozen = build.freeze();
                        Assert.assertEquals(2_000, frozen.getRowCount());
                        Assert.assertEquals(317, frozen.getKeyCount());
                        if (isCancelled) {
                            final CairoException error = Assert.assertThrows(CairoException.class, frozen::countKeyRows);
                            Assert.assertTrue(error.isCancellation());
                            Assert.assertEquals("a cancelled count releases the map and the rows", 0, tracker.getUsed());
                            Assert.assertEquals(0, build.getSizeInBytes());
                            continue;
                        }
                        final long used = tracker.getUsed();
                        frozen.countKeyRows();
                        Assert.assertEquals("the count runs in place", used, tracker.getUsed());
                        final FrozenHashJoinBuild.RecordProbe probe = frozen.newProbe(isLongKey ? new LongKeySink() : new StrKeySink());
                        try {
                            for (int key = 0; key < 17; key++) {
                                Assert.assertEquals(100, probe.findRowCountUnchecked(
                                        isLongKey ? source(key == 0 ? Numbers.LONG_NULL : key, 0) : source(key == 0 ? null : "k" + key, 0)));
                            }
                            Assert.assertEquals(1, probe.findRowCountUnchecked(isLongKey ? source(1_999, 0) : source("k1999", 0)));
                            Assert.assertEquals(0, probe.findRowCountUnchecked(isLongKey ? source(2_000, 0) : source("k2000", 0)));
                            Assert.assertFalse(probe.hasNext());
                        } finally {
                            Misc.free(probe);
                        }
                        build.close();
                        Assert.assertEquals(0, tracker.getUsed());
                    }
                }
            }
        });
    }

    @Test
    public void testKeyColumnCursorYieldsTheColumnOfEachKey() throws Exception {
        assertMemoryLeak(() -> {
            // Six daily partitions of 100 rows in frames of 20 rows, whose SYMBOL s repeats with INT i and with
            // VARCHAR vc, NULL in each column included. The cursor over s yields s's key once per distinct
            // staged key of the frozen build, a fixed-size and a var-size one, with s first or last, from
            // the serial build's map and from a parallel build's maps, one per partition, and from a build
            // that drops some rows. The model is the distinct staged keys of the rows the build keeps.
            execute("CREATE TABLE t (s SYMBOL, i INT, vc VARCHAR, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t
                    SELECT CASE WHEN x % 13 = 0 THEN NULL ELSE 's' || (x % 7) END,
                           CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 3)::INT END,
                           CASE WHEN x % 17 = 0 THEN NULL ELSE 'k' || (x % 4) END,
                           x, timestamp_sequence('2020-01-01', 864_000_000L)
                    FROM long_sequence(600)
                    """);
            sqlExecutionContext.changePageFrameSizes(20, 20);
            // The key columns of each layout, by the table's column index, and the position of s among them.
            final int[][] keyColumns = {{0, 1}, {1, 0}, {0, 2}, {2, 0}};
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(Long.MAX_VALUE)) {
                for (int[] columns : keyColumns) {
                    final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
                    final ListColumnFilter keyFilter = new ListColumnFilter();
                    int symbolPosition = -1;
                    for (int p = 0; p < columns.length; p++) {
                        keyTypes.add(columns[p] == 0 ? ColumnType.SYMBOL : columns[p] == 1 ? ColumnType.INT : ColumnType.VARCHAR);
                        keyFilter.add(columns[p] + 1);
                        if (columns[p] == 0) {
                            symbolPosition = p;
                        }
                    }
                    try (RecordCursorFactory factory = select("t");
                         HashJoinBuildFrames frames = new HashJoinBuildFrames(configuration, indexes(3), factory.getMetadata());
                         MapHashJoinBuild build = new MapHashJoinBuild(configuration, keyTypes, true, 4, 1024, 16)) {
                        final SymbolKeyTranslator.BuildKeyCursor cursor = build.newKeyColumnCursor(symbolPosition);
                        final RecordSink buildSink = RecordSinkFactory.getInstance(configuration, new BytecodeAssembler(), factory.getMetadata(), keyFilter, null);
                        frames.open(factory, ORDER_ASC, sqlExecutionContext);
                        frames.loadFrames();
                        for (LongPredicate keepValue : new LongPredicate[]{null, v -> v % 3 != 1}) {
                            final List<Integer> expected = distinctKeySymbols(columns, keepValue);
                            final LongPredicate keep = keepValue != null ? FrameBuilds.keepByValue(configuration, frames, 3, keepValue) : null;
                            for (boolean isPartitioned : new boolean[]{false, true}) {
                                final String label = "columns " + columns[0] + "," + columns[1] + ", filtered " + (keepValue != null)
                                        + ", partitioned " + isPartitioned;
                                final FrozenHashJoinBuild.RecordKeyed frozen = isPartitioned
                                        ? FrameBuilds.buildMapPartitioned(configuration, build, frames, buildSink, 64, -1, keep, tracker, NOOP)
                                        : FrameBuilds.buildMapSerial(configuration, build, frames, buildSink, keep, ORDER_ASC, tracker, NOOP);
                                Assert.assertEquals(label, isPartitioned, build.getPartitionCount() > 1);
                                Assert.assertEquals(label, expected.size(), frozen.getKeyCount());
                                Assert.assertEquals(label, expected.size(), cursor.getKeyCount());
                                // Two walks yield the same keys.
                                for (int walk = 0; walk < 2; walk++) {
                                    final CountingSqlExecutionCircuitBreaker counting = new CountingSqlExecutionCircuitBreaker(NOOP);
                                    final List<Integer> yielded = new ArrayList<>();
                                    cursor.toTop(counting);
                                    while (cursor.hasNext()) {
                                        yielded.add(cursor.next());
                                    }
                                    Assert.assertFalse(label, cursor.hasNext());
                                    yielded.sort(null);
                                    Assert.assertEquals(label, expected, yielded);
                                    // A check before the first key, as fewer keys than a build check's rows follow.
                                    Assert.assertEquals(label, 1, counting.getCheckCount());
                                }
                                build.close();
                                Assert.assertEquals(label, 0, tracker.getUsed());
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testMapChoiceFollowsTheKey() throws Exception {
        assertMemoryLeak(() -> {
            // Unordered8Map admits exactly these three, and compares the full type int, so a
            // nanosecond timestamp is not one of them.
            for (int keyType : new int[]{ColumnType.LONG, ColumnType.TIMESTAMP, ColumnType.DATE}) {
                assertMapChoice(new SingleColumnType(keyType), false);
            }
            for (int keyType : new int[]{ColumnType.INT, ColumnType.SHORT, ColumnType.DOUBLE,
                    ColumnType.TIMESTAMP_NANO, ColumnType.STRING, ColumnType.VARCHAR, ColumnType.UUID}) {
                assertMapChoice(new SingleColumnType(keyType), true);
            }
            // Every multi-column key goes to the ordered map, eight-byte columns included.
            assertMapChoice(new ArrayColumnTypes().add(ColumnType.LONG).add(ColumnType.LONG), true);
        });
    }

    @Test
    public void testKeyCountHintAloneSizesTheMap() throws Exception {
        assertMemoryLeak(() -> {
            final int rows = 1_000;
            // An INT payload makes a 16-byte row. The map is an Unordered8Map: 16 bytes an entry
            // plus one for the zero key, its 16-entry minimum for the four keys it is constructed
            // for and 2_048 entries for 1_000 keys, at a 0.7 load factor.
            final long[][] hints = {{-1, -1}, {rows, -1}, {rows, rows}, {-1, rows}};
            final long[] sizes = {17 * 16, 17 * 16 + rows * 16, 2_049 * 16 + rows * 16, 2_049 * 16};
            try (MapHashJoinBuild build = newLongKeyBuild()) {
                for (int i = 0; i < hints.length; i++) {
                    // An empty cursor leaves exactly what the hints bought.
                    build.open(sqlExecutionContext.getMemoryTracker(), NOOP);
                    build.build(new SourceCursor(0), new LongKeySink(), hints[i][0], hints[i][1], PAYLOADS);
                    Assert.assertEquals(sizes[i], build.getSizeInBytes());
                    build.close();
                }
            }
        });
    }

    @Test
    public void testMemoryLimitDuringBuildReleasesEverything() throws Exception {
        assertMemoryLeak(() -> {
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(1024);
                 MapHashJoinBuild build = newLongKeyBuild()) {
                build.open(tracker, NOOP);
                try {
                    build.build(new SourceCursor(100_000), new LongKeySink(), -1, -1, PAYLOADS);
                    Assert.fail("expected the tracker to reject an allocation");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                }
                Assert.assertEquals(0, tracker.getUsed());
                Assert.assertEquals(0, build.getSizeInBytes());
            }
        });
    }

    @Test
    public void testNullAndZeroKeysMatchEachOther() throws Exception {
        assertMemoryLeak(() -> {
            // Zero marks an empty slot in the unordered map, so its entry lives past the table;
            // NULL is an ordinary entry. Both have to match themselves and nothing else.
            for (long key : new long[]{0, Numbers.LONG_NULL}) {
                try (MapHashJoinBuild build = newLongKeyBuild()) {
                    build.open(null, NOOP);
                    final LongKeySink sink = new LongKeySink();
                    build.append(source(key, 1), sink);
                    build.append(source(key, 2), sink);
                    build.append(source(key == 0 ? 5 : 0, 3), sink);
                    FrozenHashJoinBuild.RecordKeyed frozen = build.freeze(PAYLOADS);
                    Assert.assertEquals(2, frozen.getKeyCount());
                    FrozenHashJoinBuild.RecordProbe probe = frozen.newProbe(new LongKeySink());
                    try {
                        TestUtils.assertEquals("2 1", chainOf(probe, key));
                        TestUtils.assertEquals("", chainOf(probe, 7));
                    } finally {
                        Misc.free(probe);
                    }
                }
            }
            // The same on the ordered map, where a NULL string key is a length-prefixed entry.
            try (MapHashJoinBuild build = new MapHashJoinBuild(configuration, new SingleColumnType(ColumnType.STRING), true, 4, 1024, 64)) {
                build.open(null, NOOP);
                final StrKeySink sink = new StrKeySink();
                build.append(source(null, 1), sink);
                build.append(source(null, 2), sink);
                build.append(source("a", 3), sink);
                FrozenHashJoinBuild.RecordKeyed frozen = build.freeze(PAYLOADS);
                Assert.assertEquals(2, frozen.getKeyCount());
                FrozenHashJoinBuild.RecordProbe probe = frozen.newProbe(new StrKeySink());
                try {
                    TestUtils.assertEquals("2 1", chainOfStr(probe, null));
                    TestUtils.assertEquals("3", chainOfStr(probe, "a"));
                    TestUtils.assertEquals("", chainOfStr(probe, "b"));
                } finally {
                    Misc.free(probe);
                }
            }
        });
    }

    @Test
    public void testProbeReleasesStagingBufferAndReopens() throws Exception {
        assertMemoryLeak(() -> {
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(64 * 1024 * 1024);
                 MapHashJoinBuild build = new MapHashJoinBuild(configuration, new SingleColumnType(ColumnType.STRING), true, 4, 1024, 64, true)) {
                build.open(tracker, NOOP);
                build.append(source("a", 1), new StrKeySink());
                FrozenHashJoinBuild.RecordKeyed frozen = build.freeze(PAYLOADS);
                final long buildBytes = tracker.getUsed();
                FrozenHashJoinBuild.RecordProbe probe = frozen.newProbe(new StrKeySink());
                try {
                    // The ordered map's view stages keys in native memory of its own.
                    Assert.assertTrue(tracker.getUsed() > buildBytes);
                    TestUtils.assertEquals("1", chainOfStr(probe, "a"));
                    probe.close();
                    Assert.assertEquals(buildBytes, tracker.getUsed());
                    // A closed probe comes back for the next execution.
                    build.close();
                    build.open(tracker, NOOP);
                    build.append(source("a", 2), new StrKeySink());
                    build.append(source("b", 3), new StrKeySink());
                    build.freeze(PAYLOADS);
                    probe.reopen();
                    TestUtils.assertEquals("2", chainOfStr(probe, "a"));
                    TestUtils.assertEquals("3", chainOfStr(probe, "b"));
                } finally {
                    Misc.free(probe);
                }
                build.close();
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testRowCountHintPresizesTheBuild() throws Exception {
        assertMemoryLeak(() -> {
            final int rows = 20_000;
            try (MapHashJoinBuild build = newLongKeyBuild()) {
                build.open(sqlExecutionContext.getMemoryTracker(), NOOP);
                final FrozenHashJoinBuild.RecordKeyed frozen = build.build(new SourceCursor(rows), new LongKeySink(), rows, rows, PAYLOADS);
                Assert.assertEquals(rows, frozen.getRowCount());
                Assert.assertEquals(rows, frozen.getKeyCount());
            }
            // A hint the row heap cannot hold is an error before the map ever sees it.
            try (MapHashJoinBuild build = newLongKeyBuild()) {
                build.open(sqlExecutionContext.getMemoryTracker(), NOOP);
                try {
                    build.build(new SourceCursor(8), new LongKeySink(), Long.MAX_VALUE / 64, Long.MAX_VALUE / 64, PAYLOADS);
                    Assert.fail("expected the row heap to reject the hint");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "buffer overflow");
                }
            }
        });
    }

    @Test
    public void testSizeInBytesSumsMapAndRowHeap() throws Exception {
        assertMemoryLeak(() -> {
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(64 * 1024 * 1024);
                 MapHashJoinBuild build = newLongKeyBuild()) {
                Assert.assertEquals(0, build.getSizeInBytes());
                build.open(tracker, NOOP);
                build.build(new SourceCursor(1_000), new LongKeySink(), 1_000, 1_000, PAYLOADS);
                // The map and the row heap carry different memory tags, so the build's own
                // figure has to sum them; it can only undercount by unused map capacity.
                Assert.assertEquals(tracker.getUsed(), build.getSizeInBytes());
                Assert.assertTrue(build.getSizeInBytes() > 1_000 * 16L);
                build.close();
                Assert.assertEquals(0, build.getSizeInBytes());
                Assert.assertEquals(0, tracker.getUsed());
            }
            // The same for the ordered map, whose bytes are a key heap plus an offset table.
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(64 * 1024 * 1024);
                 MapHashJoinBuild build = new MapHashJoinBuild(configuration, new SingleColumnType(ColumnType.STRING), true, 4, 1024, 64)) {
                build.open(tracker, NOOP);
                final StrKeySink sink = new StrKeySink();
                for (int i = 0; i < 1_000; i++) {
                    build.append(source("key-" + i, i), sink);
                }
                build.freeze(PAYLOADS);
                Assert.assertEquals(tracker.getUsed(), build.getSizeInBytes());
                build.close();
                Assert.assertEquals(0, build.getSizeInBytes());
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testSymbolPayloadResolvesThroughTheSource() throws Exception {
        assertMemoryLeak(() -> {
            final Symbols symbols = new Symbols("zero", "one", "two");
            try (MapHashJoinBuild build = new MapHashJoinBuild(configuration, new SingleColumnType(ColumnType.LONG), true, 4, 1024, 64)) {
                build.open(null, NOOP);
                build.append(source(1, 2), new LongKeySink());
                // Payload columns cannot be read without a source.
                Assert.assertThrows(IllegalArgumentException.class, () -> build.freeze());
            }
            try (MapHashJoinBuild build = new MapHashJoinBuild(configuration, new SingleColumnType(ColumnType.LONG), true, 4, 1024, 64)) {
                build.open(null, NOOP);
                // The rows' ids are the SYMBOL keys their payload column reads.
                build.append(source(1, 2), new LongKeySink());
                build.append(source(1, 0), new LongKeySink());
                FrozenHashJoinBuild.RecordKeyed frozen = build.freeze(new RowIdPayloadSource(symbols, 0));
                FrozenHashJoinBuild.RecordProbe probe = frozen.newProbe(new LongKeySink());
                try {
                    probe.findUnchecked(source(1, 0));
                    probe.next();
                    TestUtils.assertEquals("zero", probe.getRecord().getSymA(0));
                    probe.next();
                    TestUtils.assertEquals("two", probe.getRecord().getSymA(0));
                    // Each probe takes its own flyweights, which only the source can hand out.
                    Assert.assertEquals(1, symbols.newSymbolTableCalls);
                    TestUtils.assertEquals("one", probe.newSymbolTable(0).valueOf(1));
                    Assert.assertEquals(2, symbols.newSymbolTableCalls);
                } finally {
                    Misc.free(probe);
                }
            }
        });
    }

    @Test
    public void testVarSizeKeyOutgrowsTheStagingBuffer() throws Exception {
        assertMemoryLeak(() -> {
            final StringBuilder longKey = new StringBuilder();
            for (int i = 0; i < 4_096; i++) {
                longKey.append((char) ('a' + (i % 26)));
            }
            try (MapHashJoinBuild build = new MapHashJoinBuild(configuration, new SingleColumnType(ColumnType.STRING), true, 4, 64, 64)) {
                build.open(sqlExecutionContext.getMemoryTracker(), NOOP);
                final StrKeySink sink = new StrKeySink();
                build.append(source(longKey.toString(), 1), sink);
                build.append(source(longKey.substring(0, 4_095), 2), sink);
                FrozenHashJoinBuild.RecordKeyed frozen = build.freeze(PAYLOADS);
                FrozenHashJoinBuild.RecordProbe probe = frozen.newProbe(new StrKeySink());
                try {
                    // The staging buffer starts at 64 bytes and has to grow for each of these.
                    TestUtils.assertEquals("1", chainOfStr(probe, longKey.toString()));
                    TestUtils.assertEquals("2", chainOfStr(probe, longKey.substring(0, 4_095)));
                    TestUtils.assertEquals("", chainOfStr(probe, longKey + "tail"));
                } finally {
                    Misc.free(probe);
                }
            }
        });
    }

    private static void assertMapChoice(ColumnTypes keyTypes, boolean isOrderedExpected) throws Exception {
        try (MapHashJoinBuild build = new MapHashJoinBuild(configuration, keyTypes, true, 4, 1024, 64)) {
            Assert.assertEquals(keyTypes.getColumnType(0) + " ordered", isOrderedExpected, mapOf(build, "orderedMap") != null);
            Assert.assertEquals(keyTypes.getColumnType(0) + " unordered8", !isOrderedExpected, mapOf(build, "unordered8Map") != null);
        }
    }

    private static String chainOf(FrozenHashJoinBuild.RecordProbe probe, long key) {
        final Source probeRecord = new Source();
        probeRecord.longKey = key;
        return drain(probe, probeRecord);
    }

    private static String chainOfStr(FrozenHashJoinBuild.RecordProbe probe, CharSequence key) {
        final Source probeRecord = new Source();
        probeRecord.strKey = key;
        return drain(probe, probeRecord);
    }

    private static String drain(FrozenHashJoinBuild.RecordProbe probe, Source probeRecord) {
        probe.findUnchecked(probeRecord);
        final StringBuilder sink = new StringBuilder();
        while (probe.hasNext()) {
            probe.next();
            if (sink.length() > 0) {
                sink.append(' ');
            }
            sink.append(probe.getRecord().getInt(0));
        }
        return sink.toString();
    }

    // The key of s, the table's SYMBOL column 0, in each distinct staged key of the given key columns over
    // t's rows whose v the predicate keeps, every row for null; in ascending order.
    private static List<Integer> distinctKeySymbols(int[] columns, LongPredicate keepValue) throws Exception {
        final Set<String> stagedKeys = new HashSet<>();
        final List<Integer> symbols = new ArrayList<>();
        try (RecordCursorFactory factory = select("t");
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                if (keepValue != null && !keepValue.test(record.getLong(3))) {
                    continue;
                }
                final StringBuilder stagedKey = new StringBuilder();
                for (int column : columns) {
                    switch (column) {
                        case 0 -> stagedKey.append(record.getInt(0));
                        case 1 -> stagedKey.append(record.getInt(1));
                        default -> {
                            final Utf8Sequence value = record.getVarcharA(2);
                            stagedKey.append(value == null ? "<null>" : "'" + value + "'");
                        }
                    }
                    stagedKey.append('|');
                }
                if (stagedKeys.add(stagedKey.toString())) {
                    symbols.add(record.getInt(0));
                }
            }
        }
        symbols.sort(null);
        return symbols;
    }

    private static IntList indexes(int... columns) {
        final IntList list = new IntList();
        for (int column : columns) {
            list.add(column);
        }
        return list;
    }

    private static Object mapOf(MapHashJoinBuild build, String name) throws Exception {
        final Field field = MapHashJoinBuild.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(build);
    }

    private static MapHashJoinBuild newLongKeyBuild() {
        return new MapHashJoinBuild(configuration, new SingleColumnType(ColumnType.LONG), true, 4, 1024, 64);
    }

    private static Source source(long key, int payload) {
        final Source source = new Source();
        source.longKey = key;
        source.payload = payload;
        return source;
    }

    private static Source source(CharSequence key, int payload) {
        final Source source = new Source();
        source.strKey = key;
        source.payload = payload;
        return source;
    }

    /**
     * Stages a single LONG key column, as a generated sink over one LONG column would.
     */
    /**
     * Counts the checks that a frame append makes per run of rows, and cancels on the given one,
     * counting from one; -1 never cancels. The row heap's own checks as it grows do not count.
     */
    private static class AppendCheckBreaker extends CountingSqlExecutionCircuitBreaker {
        private final int tripAt;
        private final StackWalker walker = StackWalker.getInstance();
        private int appendChecks;

        private AppendCheckBreaker(int tripAt) {
            super(NOOP);
            this.tripAt = tripAt;
        }

        @Override
        public void statefulThrowExceptionIfTrippedTimeThrottled() {
            super.statefulThrowExceptionIfTrippedTimeThrottled();
            final String site = walker.walk(frames -> frames
                    .filter(frame -> frame.getClassName().startsWith("io.questdb.griffin.engine.join."))
                    .findFirst()
                    .map(StackWalker.StackFrame::getMethodName)
                    .orElse(""));
            if (site.equals("appendFrame") && ++appendChecks == tripAt) {
                throw CairoException.queryCancelled(1);
            }
        }
    }

    private static class LongKeySink implements RecordSink {
        @Override
        public void copy(Record r, RecordSinkSPI w) {
            w.putLong(r.getLong(0));
        }

        @Override
        public void setFunctions(ObjList<Function> keyFunctions) {
        }
    }

    /**
     * Column 0 carries every key flavour, column 1 the payload value, which is also the row id.
     */
    private static class Source implements Record {
        private long longKey;
        private int payload;
        private CharSequence strKey;

        @Override
        public boolean getBool(int col) {
            return payload != 0;
        }

        @Override
        public byte getByte(int col) {
            return (byte) payload;
        }

        @Override
        public char getChar(int col) {
            return (char) payload;
        }

        @Override
        public long getDate(int col) {
            return payload;
        }

        @Override
        public double getDouble(int col) {
            return payload;
        }

        @Override
        public float getFloat(int col) {
            return payload;
        }

        @Override
        public int getInt(int col) {
            return payload;
        }

        @Override
        public long getLong(int col) {
            return col == 0 ? longKey : payload;
        }

        @Override
        public long getRowId() {
            return payload;
        }

        @Override
        public short getShort(int col) {
            return (short) payload;
        }

        @Override
        public CharSequence getStrA(int col) {
            return strKey;
        }

        @Override
        public long getTimestamp(int col) {
            return payload;
        }
    }

    /**
     * Replays rows whose LONG key is the row number and whose INT payload is ten times it.
     */
    private static class SourceCursor implements RecordCursor {
        private final Source record = new Source();
        private final int rows;
        private int row = -1;

        private SourceCursor(int rows) {
            this.rows = rows;
        }

        @Override
        public void close() {
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public Record getRecordB() {
            throw new UnsupportedOperationException();
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public boolean hasNext() {
            if (++row < rows) {
                record.longKey = row;
                record.payload = row * 10;
                return true;
            }
            return false;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long size() {
            return rows;
        }

        @Override
        public void toTop() {
            row = -1;
        }
    }

    /**
     * Stages a single STRING key column.
     */
    private static class StrKeySink implements RecordSink {
        @Override
        public void copy(Record r, RecordSinkSPI w) {
            w.putStr(r.getStrA(0));
        }

        @Override
        public void setFunctions(ObjList<Function> keyFunctions) {
        }
    }

    /**
     * One static dictionary, handing out an independent flyweight per request.
     */
    private static class Symbols implements SymbolTableSource {
        private final ObjList<String> dictionary = new ObjList<>();
        private int newSymbolTableCalls;

        private Symbols(String... values) {
            for (String value : values) {
                dictionary.add(value);
            }
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return newSymbolTable(columnIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            newSymbolTableCalls++;
            return new Table();
        }

        private class Table implements StaticSymbolTable {
            @Override
            public boolean containsNullValue() {
                return false;
            }

            @Override
            public int getSymbolCount() {
                return dictionary.size();
            }

            @Override
            public int keyOf(CharSequence value) {
                final int index = dictionary.indexOf(value);
                return index < 0 ? SymbolTable.VALUE_NOT_FOUND : index;
            }

            @Override
            public CharSequence valueBOf(int key) {
                return valueOf(key);
            }

            @Override
            public CharSequence valueOf(int key) {
                return key == SymbolTable.VALUE_IS_NULL ? null : dictionary.getQuick(key);
            }
        }
    }
}
