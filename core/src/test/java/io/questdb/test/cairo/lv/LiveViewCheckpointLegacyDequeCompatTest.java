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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.Reopenable;
import io.questdb.cairo.lv.LiveViewStatePageReader;
import io.questdb.cairo.lv.LiveViewStatePageWriter;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.functions.window.MaxDecimalWindowFunctionFactory;
import io.questdb.griffin.engine.functions.window.MaxDoubleWindowFunctionFactory;
import io.questdb.griffin.engine.functions.window.MaxLongWindowFunctionFactory;
import io.questdb.griffin.engine.functions.window.WindowDateFunction;
import io.questdb.griffin.engine.functions.window.WindowTimestampFunction;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.griffin.engine.window.WindowRecordCursorFactory;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies that partitioned bounded {@code ROWS} {@code max}/{@code min} window functions
 * normalize legacy 10.3.0 checkpoint images where {@code dequeStartIndex >= dequeBufferSize}.
 */
public class LiveViewCheckpointLegacyDequeCompatTest extends AbstractCairoTest {

    private static final String BASE_TABLE_DDL = """
            CREATE TABLE base (
                ts TIMESTAMP,
                k INT,
                xd DOUBLE,
                xl LONG,
                xdate DATE,
                xts TIMESTAMP,
                d8 DECIMAL(2, 1),
                d16 DECIMAL(4, 1),
                d32 DECIMAL(9, 2),
                d64 DECIMAL(18, 2),
                d128 DECIMAL(38, 4),
                d256 DECIMAL(76, 4)
            ) TIMESTAMP(ts) PARTITION BY DAY WAL
            """;
    private static final String CURRENT_ROW_FRAME = "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW";
    private static final long DEQUE_BUFFER_SIZE = 4L;
    private static final long LEGACY_EXACT_BOUNDARY_SHIFT = 1L;
    private static final long LEGACY_MULTI_WRAP_SHIFT = 3L;
    private static final int LOGICAL_NULL = Integer.MIN_VALUE;
    private static final int[] SUFFIX_MAX = {
            40, 40, 30, 55, LOGICAL_NULL, 25, 85, LOGICAL_NULL, LOGICAL_NULL, LOGICAL_NULL, -10, -20, 75
    };
    private static final String TRAILING_FRAME = "ROWS BETWEEN 4 PRECEDING AND 1 PRECEDING";

    @Test
    public void testMaxMinDateAndTimestampLegacyUnboundedDeque() throws Exception {
        assertMemoryLeak(() -> {
            execute(BASE_TABLE_DDL);
            verifyCurrentRowFrame(ColumnKind.DATE);
            verifyCurrentRowFrame(ColumnKind.TIMESTAMP);
        });
    }

    @Test
    public void testMaxMinDecimal128LegacyUnboundedDeque() throws Exception {
        assertMemoryLeak(() -> {
            execute(BASE_TABLE_DDL);
            verifyCurrentRowFrame(ColumnKind.DECIMAL128);
        });
    }

    @Test
    public void testMaxMinDecimal16LegacyUnboundedDeque() throws Exception {
        assertMemoryLeak(() -> {
            execute(BASE_TABLE_DDL);
            verifyCurrentRowFrame(ColumnKind.DECIMAL16);
        });
    }

    @Test
    public void testMaxMinDecimal256LegacyUnboundedDeque() throws Exception {
        assertMemoryLeak(() -> {
            execute(BASE_TABLE_DDL);
            verifyCurrentRowFrame(ColumnKind.DECIMAL256);
        });
    }

    @Test
    public void testMaxMinDecimal32LegacyUnboundedDeque() throws Exception {
        assertMemoryLeak(() -> {
            execute(BASE_TABLE_DDL);
            verifyCurrentRowFrame(ColumnKind.DECIMAL32);
        });
    }

    @Test
    public void testMaxMinDecimal64LegacyUnboundedDeque() throws Exception {
        assertMemoryLeak(() -> {
            execute(BASE_TABLE_DDL);
            verifyCurrentRowFrame(ColumnKind.DECIMAL64);
        });
    }

    @Test
    public void testMaxMinDecimal8LegacyUnboundedDeque() throws Exception {
        assertMemoryLeak(() -> {
            execute(BASE_TABLE_DDL);
            verifyCurrentRowFrame(ColumnKind.DECIMAL8);
        });
    }

    @Test
    public void testMaxMinDoubleLegacyUnboundedDeque() throws Exception {
        assertMemoryLeak(() -> {
            execute(BASE_TABLE_DDL);
            verifyCurrentRowFrame(ColumnKind.DOUBLE);
        });
    }

    @Test
    public void testMaxMinLongLegacyUnboundedDeque() throws Exception {
        assertMemoryLeak(() -> {
            execute(BASE_TABLE_DDL);
            verifyCurrentRowFrame(ColumnKind.LONG);
        });
    }

    @Test
    public void testTrailingRowsFrameLegacyUnboundedDeque() throws Exception {
        assertMemoryLeak(() -> {
            execute(BASE_TABLE_DDL);
            final ObjList<DequeScenario> maxScenarios = buildTrailingScenarios(true);
            final ObjList<DequeScenario> minScenarios = buildTrailingScenarios(false);
            final ObjList<ColumnKind> kinds = new ObjList<>(4);
            kinds.add(ColumnKind.DOUBLE);
            kinds.add(ColumnKind.LONG);
            kinds.add(ColumnKind.TIMESTAMP);
            kinds.add(ColumnKind.DECIMAL64);
            for (int i = 0, n = kinds.size(); i < n; i++) {
                final ColumnKind kind = kinds.getQuick(i);
                verifyLegacyDequeRestore(kind, true, TRAILING_FRAME, 4, 1, maxScenarios);
                verifyLegacyDequeRestore(kind, false, TRAILING_FRAME, 4, 1, minScenarios);
            }
        });
    }

    private static void assertExpectedFunctionClass(ColumnKind kind, WindowFunction fn) {
        Assert.assertTrue(
                "expected " + kind.expectedFunctionClass.getSimpleName() + ", got " + fn.getClass().getName(),
                kind.expectedFunctionClass.isInstance(fn)
        );
    }

    private static void assertOutputMatchesOracle(
            ColumnKind kind,
            WindowFunction fn,
            int expectedLogical,
            Decimal128 expected128,
            Decimal128 actual128,
            Decimal256 expected256,
            Decimal256 actual256,
            String context
    ) {
        final boolean isNull = expectedLogical == LOGICAL_NULL;
        switch (kind) {
            case DOUBLE -> {
                final double expected = isNull ? Double.NaN : toDouble(expectedLogical);
                Assert.assertEquals(context, expected, fn.getDouble(null), 0.0);
            }
            case LONG -> {
                final long expected = isNull ? Numbers.LONG_NULL : toLong(expectedLogical);
                Assert.assertEquals(context, expected, fn.getLong(null));
            }
            case DATE -> {
                final long expected = isNull ? Numbers.LONG_NULL : toDate(expectedLogical);
                Assert.assertEquals(context, expected, fn.getDate(null));
            }
            case TIMESTAMP -> {
                final long expected = isNull ? Numbers.LONG_NULL : toTimestamp(expectedLogical);
                Assert.assertEquals(context, expected, fn.getTimestamp(null));
            }
            case DECIMAL8 -> {
                final byte expected = isNull ? Decimals.DECIMAL8_NULL : toDecimal8(expectedLogical);
                Assert.assertEquals(context, expected, fn.getDecimal8(null));
            }
            case DECIMAL16 -> {
                final short expected = isNull ? Decimals.DECIMAL16_NULL : toDecimal16(expectedLogical);
                Assert.assertEquals(context, expected, fn.getDecimal16(null));
            }
            case DECIMAL32 -> {
                final int expected = isNull ? Decimals.DECIMAL32_NULL : toDecimal32(expectedLogical);
                Assert.assertEquals(context, expected, fn.getDecimal32(null));
            }
            case DECIMAL64 -> {
                final long expected = isNull ? Decimals.DECIMAL64_NULL : toDecimal64(expectedLogical);
                Assert.assertEquals(context, expected, fn.getDecimal64(null));
            }
            case DECIMAL128 -> {
                fillDecimal128(expectedLogical, expected128);
                fn.getDecimal128(null, actual128);
                Assert.assertEquals(context + " nullity", isNull, actual128.isNull());
                Assert.assertEquals(context + " high", expected128.getHigh(), actual128.getHigh());
                Assert.assertEquals(context + " low", expected128.getLow(), actual128.getLow());
            }
            case DECIMAL256 -> {
                fillDecimal256(expectedLogical, expected256);
                fn.getDecimal256(null, actual256);
                Assert.assertEquals(context + " nullity", isNull, actual256.isNull());
                Assert.assertEquals(context + " hh", expected256.getHh(), actual256.getHh());
                Assert.assertEquals(context + " hl", expected256.getHl(), actual256.getHl());
                Assert.assertEquals(context + " lh", expected256.getLh(), actual256.getLh());
                Assert.assertEquals(context + " ll", expected256.getLl(), actual256.getLl());
            }
        }
    }

    private static ObjList<DequeScenario> buildCurrentRowScenarios(boolean isMax) {
        final ObjList<DequeScenario> scenarios = new ObjList<>(4);
        scenarios.add(new DequeScenario(
                1,
                "wrapped-non-empty",
                orient(new int[]{90, 80, 70, 60, LOGICAL_NULL, 50}, isMax),
                3L,
                2L,
                LEGACY_MULTI_WRAP_SHIFT
        ));
        scenarios.add(new DequeScenario(
                2,
                "empty-nonzero-start",
                orient(new int[]{90, LOGICAL_NULL, LOGICAL_NULL, LOGICAL_NULL}, isMax),
                1L,
                0L,
                LEGACY_MULTI_WRAP_SHIFT
        ));
        // The first suffix row transiently occupies all 4 deque slots before evicting the front.
        scenarios.add(new DequeScenario(
                3,
                "full-wrapped",
                orient(new int[]{90, 80, 70, 60, 50}, isMax),
                2L,
                DEQUE_BUFFER_SIZE - 1L,
                LEGACY_MULTI_WRAP_SHIFT
        ));
        // Shift by 1 * dequeBufferSize to hit the exact dequeStartIndex == dequeBufferSize boundary.
        scenarios.add(new DequeScenario(
                4,
                "empty-zero-start",
                orient(new int[]{90, 80, 70, 60, LOGICAL_NULL, LOGICAL_NULL, LOGICAL_NULL}, isMax),
                0L,
                0L,
                LEGACY_EXACT_BOUNDARY_SHIFT
        ));
        return scenarios;
    }

    private static ObjList<DequeScenario> buildTrailingScenarios(boolean isMax) {
        final ObjList<DequeScenario> scenarios = new ObjList<>(4);
        scenarios.add(new DequeScenario(
                1,
                "trailing-wrapped-non-empty",
                orient(new int[]{90, 80, 70, 60, LOGICAL_NULL, 50, 40}, isMax),
                3L,
                2L,
                LEGACY_MULTI_WRAP_SHIFT
        ));
        scenarios.add(new DequeScenario(
                2,
                "trailing-empty-nonzero-start",
                orient(new int[]{90, LOGICAL_NULL, LOGICAL_NULL, LOGICAL_NULL, LOGICAL_NULL}, isMax),
                1L,
                0L,
                LEGACY_MULTI_WRAP_SHIFT
        ));
        scenarios.add(new DequeScenario(
                3,
                "trailing-full-wrapped",
                orient(new int[]{90, 80, 70, 60, 50, 40}, isMax),
                2L,
                DEQUE_BUFFER_SIZE - 1L,
                LEGACY_MULTI_WRAP_SHIFT
        ));
        scenarios.add(new DequeScenario(
                4,
                "trailing-empty-zero-start",
                orient(new int[]{90, 80, 70, 60, LOGICAL_NULL, LOGICAL_NULL, LOGICAL_NULL, LOGICAL_NULL}, isMax),
                0L,
                0L,
                LEGACY_EXACT_BOUNDARY_SHIFT
        ));
        return scenarios;
    }

    private static int[] concat(int[] prefix, int[] suffix) {
        final int[] all = new int[prefix.length + suffix.length];
        System.arraycopy(prefix, 0, all, 0, prefix.length);
        System.arraycopy(suffix, 0, all, prefix.length, suffix.length);
        return all;
    }

    private static void fillDecimal128(int logicalValue, Decimal128 sink) {
        if (logicalValue == LOGICAL_NULL) {
            sink.ofRawNull();
        } else {
            sink.ofRaw(logicalValue, (logicalValue + 1_000L) * 1_000_003L);
        }
    }

    private static void fillDecimal256(int logicalValue, Decimal256 sink) {
        if (logicalValue == LOGICAL_NULL) {
            sink.ofRawNull();
        } else {
            sink.ofRaw(
                    logicalValue,
                    0x1111_2222_3333_4444L,
                    0x5555_6666_7777_8888L,
                    (logicalValue + 1_000L) * 1_000_003L
            );
        }
    }

    private static int oracleSlidingWindow(int[] allValues, int rowIndex, int frameLoOffset, int frameHiOffset, boolean isMax) {
        final int lo = Math.max(0, rowIndex - frameLoOffset);
        final int hi = rowIndex - frameHiOffset;
        int best = LOGICAL_NULL;
        for (int i = lo; i <= hi; i++) {
            final int v = allValues[i];
            if (v != LOGICAL_NULL) {
                if (best == LOGICAL_NULL || (isMax ? v > best : v < best)) {
                    best = v;
                }
            }
        }
        return best;
    }

    private static int[] orient(int[] maxSequence, boolean isMax) {
        if (isMax) {
            return maxSequence;
        }
        final int[] minSequence = new int[maxSequence.length];
        for (int i = 0; i < maxSequence.length; i++) {
            final int v = maxSequence[i];
            minSequence[i] = v == LOGICAL_NULL ? LOGICAL_NULL : -v;
        }
        return minSequence;
    }

    private static long toDate(int logicalValue) {
        return 1_700_000_000_000L + logicalValue * 1_000L;
    }

    private static short toDecimal16(int logicalValue) {
        return (short) (logicalValue * 100);
    }

    private static int toDecimal32(int logicalValue) {
        return logicalValue * 1_000_000;
    }

    private static long toDecimal64(int logicalValue) {
        return logicalValue * 1_000_000_000_000L;
    }

    private static byte toDecimal8(int logicalValue) {
        return (byte) logicalValue;
    }

    private static double toDouble(int logicalValue) {
        return logicalValue * 1.25;
    }

    private static long toLong(int logicalValue) {
        return logicalValue * 1_000_000_000_000L;
    }

    private static long toTimestamp(int logicalValue) {
        return 1_700_000_000_000_000L + logicalValue * 1_000_000L;
    }

    private static WindowRecordCursorFactory unwrapWindowFactory(RecordCursorFactory factory, String sql) {
        RecordCursorFactory root = factory;
        while (root instanceof QueryProgress) {
            root = root.getBaseFactory();
        }
        Assert.assertTrue(sql, root instanceof WindowRecordCursorFactory);
        return (WindowRecordCursorFactory) root;
    }

    private void verifyCurrentRowFrame(ColumnKind kind) throws Exception {
        verifyLegacyDequeRestore(kind, true, CURRENT_ROW_FRAME, 3, 0, buildCurrentRowScenarios(true));
        verifyLegacyDequeRestore(kind, false, CURRENT_ROW_FRAME, 3, 0, buildCurrentRowScenarios(false));
    }

    private void verifyLegacyDequeRestore(
            ColumnKind kind,
            boolean isMax,
            String frameClause,
            int frameLoOffset,
            int frameHiOffset,
            ObjList<DequeScenario> scenarios
    ) throws Exception {
        final String fnName = isMax ? "max" : "min";
        final String sql = "SELECT ts, k, " + fnName + "(" + kind.columnName + ") OVER (PARTITION BY k ORDER BY ts "
                + frameClause + ") AS v FROM base";

        final MemoryCARW buffer = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
        sqlExecutionContext.setLiveViewCompile(true);
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory srcFactory = select(compiler, sql, sqlExecutionContext);
                RecordCursorFactory restoredFactory = select(compiler, sql, sqlExecutionContext)
        ) {
            final WindowRecordCursorFactory srcWindowFactory = unwrapWindowFactory(srcFactory, sql);
            final WindowRecordCursorFactory restoredWindowFactory = unwrapWindowFactory(restoredFactory, sql);

            final ObjList<WindowFunction> srcFunctions = srcWindowFactory.getWindowFunctions();
            final ObjList<WindowFunction> restoredFunctions = restoredWindowFactory.getWindowFunctions();
            Assert.assertEquals(1, srcFunctions.size());
            Assert.assertEquals(1, restoredFunctions.size());

            final WindowFunction srcFn = srcFunctions.getQuick(0);
            final WindowFunction restoredFn = restoredFunctions.getQuick(0);
            assertExpectedFunctionClass(kind, srcFn);
            assertExpectedFunctionClass(kind, restoredFn);
            Assert.assertTrue(sql + " must support whole-state checkpoints", srcFn.supportsCheckpointState());
            Assert.assertFalse(sql + " must not use ring checkpoints", srcFn.supportsCheckpointRingState());
            Assert.assertEquals(kind.expectedColumnType, srcFn.getType());

            final RecordMetadata baseMeta = srcWindowFactory.getBaseFactory().getMetadata();
            final int keyColIdx = baseMeta.getColumnIndex("k");
            final int valColIdx = baseMeta.getColumnIndex(kind.columnName);
            final SyntheticRecord record = new SyntheticRecord(keyColIdx, valColIdx);

            final Decimal128 expected128 = new Decimal128();
            final Decimal128 actual128 = new Decimal128();
            final Decimal256 expected256 = new Decimal256();
            final Decimal256 actual256 = new Decimal256();

            if (srcFn instanceof Reopenable reopenable) {
                reopenable.reopen();
            }
            final int scenarioCount = scenarios.size();
            final int[] suffix = orient(SUFFIX_MAX, isMax);
            final ObjList<int[]> fullSequences = new ObjList<>(scenarioCount);
            final long[] pageStarts = new long[scenarioCount];
            final long[] pageLengths = new long[scenarioCount];

            for (int s = 0; s < scenarioCount; s++) {
                final DequeScenario scenario = scenarios.getQuick(s);
                final int[] allValues = concat(scenario.prefix, suffix);
                fullSequences.add(allValues);

                for (int i = 0; i < scenario.prefix.length; i++) {
                    record.of(scenario.partitionKey, scenario.prefix[i]);
                    srcFn.computeNext(record);
                    final int expected = oracleSlidingWindow(allValues, i, frameLoOffset, frameHiOffset, isMax);
                    assertOutputMatchesOracle(
                            kind,
                            srcFn,
                            expected,
                            expected128,
                            actual128,
                            expected256,
                            actual256,
                            sql + " [" + scenario.label + "] prefix row " + i
                    );
                }
            }

            final Map srcMap = srcFn.getPartitionMap();
            Assert.assertNotNull(srcMap);
            final LiveViewStatePageWriter writer = new LiveViewStatePageWriter();
            for (int s = 0; s < scenarioCount; s++) {
                final DequeScenario scenario = scenarios.getQuick(s);
                final MapKey srcKey = srcMap.withKey();
                srcKey.putInt(scenario.partitionKey);
                final MapValue srcValue = srcKey.findValue();
                Assert.assertNotNull(scenario.label + ": missing source partition state", srcValue);

                final long pageStart = buffer.getAppendOffset();
                writer.of(buffer);
                final long stateLength = writer.freeze(srcFn, srcValue);
                pageStarts[s] = pageStart;
                pageLengths[s] = stateLength;

                final long origStart = buffer.getLong(pageStart + Long.BYTES);
                final long origEnd = buffer.getLong(pageStart + 2L * Long.BYTES);
                final long origSize = origEnd - origStart;
                Assert.assertTrue(
                        scenario.label + ": expected normalized dequeStartIndex before shift, got " + origStart,
                        origStart >= 0 && origStart < DEQUE_BUFFER_SIZE
                );
                Assert.assertEquals(scenario.label + ": unexpected pre-shift dequeStartIndex", scenario.expectedStart, origStart);
                Assert.assertEquals(scenario.label + ": unexpected pre-shift dequeSize", scenario.expectedSize, origSize);

                // Shift persisted dequeStartIndex and dequeEndIndex to synthesize a legacy 10.3.0 unbounded checkpoint.
                final long legacyShift = scenario.shiftMultiplier * DEQUE_BUFFER_SIZE;
                buffer.putLong(pageStart + Long.BYTES, origStart + legacyShift);
                buffer.putLong(pageStart + 2L * Long.BYTES, origEnd + legacyShift);
            }

            restoredFn.onCheckpointRestoreBegin();
            final Map dstMap = restoredFn.getPartitionMap();
            Assert.assertNotNull(dstMap);
            final LiveViewStatePageReader reader = new LiveViewStatePageReader();
            for (int s = 0; s < scenarioCount; s++) {
                final DequeScenario scenario = scenarios.getQuick(s);
                final MapKey dstKey = dstMap.withKey();
                dstKey.putInt(scenario.partitionKey);
                final MapValue dstValue = dstKey.createValue();
                Assert.assertTrue(scenario.label + ": expected new partition entry on restore", dstValue.isNew());

                reader.of(buffer, pageStarts[s], pageLengths[s]);
                final long consumed = restoredFn.restoreCheckpointState(reader, 0, dstValue);
                Assert.assertEquals(scenario.label + ": restored byte count mismatch", pageLengths[s], consumed);

                final long restoredStart = dstValue.getLong(3);
                final long restoredEnd = dstValue.getLong(4);
                Assert.assertTrue(
                        scenario.label + ": restored dequeStartIndex out of bounds: " + restoredStart,
                        restoredStart >= 0 && restoredStart < DEQUE_BUFFER_SIZE
                );
                Assert.assertEquals(scenario.label + ": normalized dequeStartIndex mismatch", scenario.expectedStart, restoredStart);
                Assert.assertEquals(scenario.label + ": normalized dequeSize mismatch", scenario.expectedSize, restoredEnd - restoredStart);
            }

            for (int step = 0; step < suffix.length; step++) {
                for (int s = 0; s < scenarioCount; s++) {
                    final DequeScenario scenario = scenarios.getQuick(s);
                    final int[] allValues = fullSequences.getQuick(s);
                    final int rowIndex = scenario.prefix.length + step;
                    record.of(scenario.partitionKey, suffix[step]);
                    restoredFn.computeNext(record);
                    final int expected = oracleSlidingWindow(allValues, rowIndex, frameLoOffset, frameHiOffset, isMax);
                    assertOutputMatchesOracle(
                            kind,
                            restoredFn,
                            expected,
                            expected128,
                            actual128,
                            expected256,
                            actual256,
                            sql + " [" + scenario.label + "] suffix step " + step
                    );
                }
            }
        } finally {
            sqlExecutionContext.setLiveViewCompile(false);
            Misc.free(buffer);
        }
    }

    private enum ColumnKind {
        DOUBLE("xd", ColumnType.DOUBLE, MaxDoubleWindowFunctionFactory.MaxMinOverPartitionRowsFrameFunction.class),
        LONG("xl", ColumnType.LONG, MaxLongWindowFunctionFactory.MaxMinOverPartitionRowsFrameFunction.class),
        DATE("xdate", ColumnType.DATE, WindowDateFunction.class),
        TIMESTAMP("xts", ColumnType.TIMESTAMP, WindowTimestampFunction.class),
        DECIMAL8("d8", ColumnType.getDecimalType(2, 1), MaxDecimalWindowFunctionFactory.Decimal8MaxMinOverPartitionRowsFrameFunction.class),
        DECIMAL16("d16", ColumnType.getDecimalType(4, 1), MaxDecimalWindowFunctionFactory.Decimal16MaxMinOverPartitionRowsFrameFunction.class),
        DECIMAL32("d32", ColumnType.getDecimalType(9, 2), MaxDecimalWindowFunctionFactory.Decimal32MaxMinOverPartitionRowsFrameFunction.class),
        DECIMAL64("d64", ColumnType.getDecimalType(18, 2), MaxDecimalWindowFunctionFactory.Decimal64MaxMinOverPartitionRowsFrameFunction.class),
        DECIMAL128("d128", ColumnType.getDecimalType(38, 4), MaxDecimalWindowFunctionFactory.Decimal128MaxMinOverPartitionRowsFrameFunction.class),
        DECIMAL256("d256", ColumnType.getDecimalType(76, 4), MaxDecimalWindowFunctionFactory.Decimal256MaxMinOverPartitionRowsFrameFunction.class);

        private final String columnName;
        private final int expectedColumnType;
        private final Class<?> expectedFunctionClass;

        ColumnKind(String columnName, int expectedColumnType, Class<?> expectedFunctionClass) {
            this.columnName = columnName;
            this.expectedColumnType = expectedColumnType;
            this.expectedFunctionClass = expectedFunctionClass;
        }
    }

    private record DequeScenario(
            int partitionKey,
            String label,
            int[] prefix,
            long expectedStart,
            long expectedSize,
            long shiftMultiplier
    ) {
    }

    private static final class SyntheticRecord implements Record {
        private final int keyColIdx;
        private final int valColIdx;
        private int logicalValue;
        private int partitionKey;

        private SyntheticRecord(int keyColIdx, int valColIdx) {
            this.keyColIdx = keyColIdx;
            this.valColIdx = valColIdx;
        }

        @Override
        public long getDate(int col) {
            Assert.assertEquals(valColIdx, col);
            return logicalValue == LOGICAL_NULL ? Numbers.LONG_NULL : toDate(logicalValue);
        }

        @Override
        public void getDecimal128(int col, Decimal128 sink) {
            Assert.assertEquals(valColIdx, col);
            fillDecimal128(logicalValue, sink);
        }

        @Override
        public short getDecimal16(int col) {
            Assert.assertEquals(valColIdx, col);
            return logicalValue == LOGICAL_NULL ? Decimals.DECIMAL16_NULL : toDecimal16(logicalValue);
        }

        @Override
        public void getDecimal256(int col, Decimal256 sink) {
            Assert.assertEquals(valColIdx, col);
            fillDecimal256(logicalValue, sink);
        }

        @Override
        public int getDecimal32(int col) {
            Assert.assertEquals(valColIdx, col);
            return logicalValue == LOGICAL_NULL ? Decimals.DECIMAL32_NULL : toDecimal32(logicalValue);
        }

        @Override
        public long getDecimal64(int col) {
            Assert.assertEquals(valColIdx, col);
            return logicalValue == LOGICAL_NULL ? Decimals.DECIMAL64_NULL : toDecimal64(logicalValue);
        }

        @Override
        public byte getDecimal8(int col) {
            Assert.assertEquals(valColIdx, col);
            return logicalValue == LOGICAL_NULL ? Decimals.DECIMAL8_NULL : toDecimal8(logicalValue);
        }

        @Override
        public double getDouble(int col) {
            Assert.assertEquals(valColIdx, col);
            return logicalValue == LOGICAL_NULL ? Double.NaN : toDouble(logicalValue);
        }

        @Override
        public int getInt(int col) {
            Assert.assertEquals(keyColIdx, col);
            return partitionKey;
        }

        @Override
        public long getLong(int col) {
            Assert.assertEquals(valColIdx, col);
            return logicalValue == LOGICAL_NULL ? Numbers.LONG_NULL : toLong(logicalValue);
        }

        @Override
        public long getTimestamp(int col) {
            Assert.assertEquals(valColIdx, col);
            return logicalValue == LOGICAL_NULL ? Numbers.LONG_NULL : toTimestamp(logicalValue);
        }

        private void of(int partitionKey, int logicalValue) {
            this.partitionKey = partitionKey;
            this.logicalValue = logicalValue;
        }
    }
}
