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

package io.questdb.test.cairo.wal;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableDefinitionExtension;
import io.questdb.cairo.TableStructure;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalEventReader;
import io.questdb.cairo.wal.WalTxnType;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.AlterOperationBuilder;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

public class WalRemoteDataSourceCommitTsTest extends AbstractCairoTest {
    private static final RecordingRemoteExtension EXTENSION = new RecordingRemoteExtension();

    @BeforeClass
    public static void setUpStatic() throws Exception {
        engineFactory = configuration -> new CairoEngine(configuration) {
            @Override
            protected TableDefinitionExtension newTableDefinitionExtension(CairoConfiguration configuration) {
                return EXTENSION;
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Before
    public void setUp() {
        super.setUp();
        EXTENSION.clear();
    }

    @Test
    public void testAlterOperationRemoteSourcePassesLongNullSourceCommitTs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");

            final long sourceEpoch = 7L;
            final long sourceTxn = 42L;
            final AlterOperationBuilder builder = new AlterOperationBuilder().ofAddColumn(0, token, 0);
            builder.ofAddColumn("extra", 2, ColumnType.LONG, 0, false, IndexType.NONE, 0);
            final AlterOperation alterOp = builder.build();
            alterOp.withContext(sqlExecutionContext);
            alterOp.setRemoteSource(sourceEpoch, sourceTxn);

            final long seqTxn;
            try (WalWriter walWriter = engine.getWalWriter(token)) {
                seqTxn = walWriter.apply(alterOp, true);
            }
            drainWalQueue();

            Assert.assertEquals(1, EXTENSION.events.size());
            final AppliedEvent ev = EXTENSION.events.getQuick(0);
            Assert.assertEquals(token, ev.tableToken);
            Assert.assertEquals(seqTxn, ev.localSeqTxn);
            Assert.assertEquals(sourceEpoch, ev.sourceEpoch);
            Assert.assertEquals(sourceTxn, ev.sourceTxn);
            Assert.assertEquals(Numbers.LONG_NULL, ev.sourceCommitTs);
        });
    }

    @Test
    public void testCommitRemoteDataLegacyOverloadsDefaultToLongNull() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");

            final long ts1 = MicrosFormatUtils.parseTimestamp("2024-01-01T01:00:00.000000Z");
            final long ts2 = MicrosFormatUtils.parseTimestamp("2024-01-01T02:00:00.000000Z");
            final long rangeLo = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final long rangeHi = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");

            int walId;
            long seqTxn1;
            long seqTxn2;
            try (WalWriter walWriter = engine.getWalWriter(token)) {
                walId = walWriter.getWalId();
                TableWriter.Row r1 = walWriter.newRow(ts1);
                r1.putSym(1, "sym1");
                r1.putInt(2, 1);
                r1.append();
                seqTxn1 = walWriter.commitRemoteData(10L, 100L);
            }
            drainWalQueue();

            Assert.assertEquals(1, EXTENSION.events.size());
            Assert.assertEquals(seqTxn1, EXTENSION.events.getQuick(0).localSeqTxn);
            Assert.assertEquals(10L, EXTENSION.events.getQuick(0).sourceEpoch);
            Assert.assertEquals(100L, EXTENSION.events.getQuick(0).sourceTxn);
            Assert.assertEquals(Numbers.LONG_NULL, EXTENSION.events.getQuick(0).sourceCommitTs);

            EXTENSION.clear();
            try (WalWriter walWriter = engine.getWalWriter(token)) {
                TableWriter.Row r2 = walWriter.newRow(ts2);
                r2.putSym(1, "sym2");
                r2.putInt(2, 2);
                r2.append();
                seqTxn2 = walWriter.commitRemoteData(10L, 101L, rangeLo, rangeHi, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
            }

            try (Path path = new Path();
                 WalEventReader reader = new WalEventReader(configuration)) {
                segmentPath(path, token, walId);
                WalEventCursor cursor = reader.of(path, 0);
                Assert.assertEquals(WalTxnType.REMOTE_DATA, cursor.getType());
                Assert.assertEquals(Numbers.LONG_NULL, cursor.getRemoteDataInfo().getSourceCommitTs());
                Assert.assertEquals(WalUtils.WAL_DEDUP_MODE_DEFAULT, cursor.getRemoteDataInfo().getDedupMode());

                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(WalTxnType.REMOTE_DATA, cursor.getType());
                Assert.assertEquals(Numbers.LONG_NULL, cursor.getRemoteDataInfo().getSourceCommitTs());
                Assert.assertEquals(WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE, cursor.getRemoteDataInfo().getDedupMode());
                Assert.assertEquals(rangeLo, cursor.getRemoteDataInfo().getReplaceRangeTsLow());
                Assert.assertEquals(rangeHi, cursor.getRemoteDataInfo().getReplaceRangeTsHi());
            }

            drainWalQueue();
            Assert.assertEquals(1, EXTENSION.events.size());
            Assert.assertEquals(seqTxn2, EXTENSION.events.getQuick(0).localSeqTxn);
            Assert.assertEquals(10L, EXTENSION.events.getQuick(0).sourceEpoch);
            Assert.assertEquals(101L, EXTENSION.events.getQuick(0).sourceTxn);
            Assert.assertEquals(Numbers.LONG_NULL, EXTENSION.events.getQuick(0).sourceCommitTs);
        });
    }

    @Test
    public void testCommitRemoteDataSourceCommitTsRoundTripDefaultDedup() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");

            final long ts1 = MicrosFormatUtils.parseTimestamp("2024-02-01T01:00:00.000000Z");
            final long ts2 = MicrosFormatUtils.parseTimestamp("2024-02-01T02:00:00.000000Z");
            final long sourceEpoch = 3L;
            final long sourceTxn1 = 11L;
            final long sourceCommitTs1 = MicrosFormatUtils.parseTimestamp("2024-02-01T01:05:00.123456Z");
            final long sourceTxn2 = 12L;
            final long sourceCommitTs2 = MicrosFormatUtils.parseTimestamp("2024-02-01T02:05:00.654321Z");

            int walId;
            long seqTxn1;
            long seqTxn2;
            try (WalWriter walWriter = engine.getWalWriter(token)) {
                walId = walWriter.getWalId();
                // First commit without symbol diffs (null symbol)
                TableWriter.Row r1 = walWriter.newRow(ts1);
                r1.putInt(2, 10);
                r1.append();
                seqTxn1 = walWriter.commitRemoteData(sourceEpoch, sourceTxn1, sourceCommitTs1);

                // Second commit with symbol diffs
                TableWriter.Row r2 = walWriter.newRow(ts2);
                r2.putSym(1, "alpha");
                r2.putInt(2, 20);
                r2.append();
                seqTxn2 = walWriter.commitRemoteData(sourceEpoch, sourceTxn2, sourceCommitTs2);
            }

            // Verify raw WAL-E round-trip via WalEventReader / WalEventCursor.RemoteDataInfo.
            try (Path path = new Path();
                 WalEventReader reader = new WalEventReader(configuration)) {
                segmentPath(path, token, walId);
                WalEventCursor cursor = reader.of(path, 0);

                Assert.assertEquals(WalTxnType.REMOTE_DATA, cursor.getType());
                WalEventCursor.RemoteDataInfo info1 = cursor.getRemoteDataInfo();
                Assert.assertEquals(sourceEpoch, info1.getSourceEpoch());
                Assert.assertEquals(sourceTxn1, info1.getSourceTxn());
                Assert.assertEquals(sourceCommitTs1, info1.getSourceCommitTs());
                Assert.assertEquals(WalUtils.WAL_DEDUP_MODE_DEFAULT, info1.getDedupMode());

                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(WalTxnType.REMOTE_DATA, cursor.getType());
                WalEventCursor.RemoteDataInfo info2 = cursor.getRemoteDataInfo();
                Assert.assertEquals(sourceEpoch, info2.getSourceEpoch());
                Assert.assertEquals(sourceTxn2, info2.getSourceTxn());
                Assert.assertEquals(sourceCommitTs2, info2.getSourceCommitTs());
                Assert.assertEquals(WalUtils.WAL_DEDUP_MODE_DEFAULT, info2.getDedupMode());
                Assert.assertNotNull(info2.nextSymbolMapDiff());
            }

            // Apply through ApplyWal2TableJob (both txns may be applied in one block; latest must be reported).
            drainWalQueue();

            Assert.assertFalse(EXTENSION.events.size() == 0);
            final AppliedEvent last = EXTENSION.events.getLast();
            Assert.assertEquals(token, last.tableToken);
            Assert.assertEquals(seqTxn2, last.localSeqTxn);
            Assert.assertEquals(sourceEpoch, last.sourceEpoch);
            Assert.assertEquals(sourceTxn2, last.sourceTxn);
            Assert.assertEquals(sourceCommitTs2, last.sourceCommitTs);
            Assert.assertTrue(seqTxn2 > seqTxn1);

            assertQuery("SELECT * FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(
                            "ts\ts\tv\n" +
                                    "2024-02-01T01:00:00.000000Z\t\t10\n" +
                                    "2024-02-01T02:00:00.000000Z\talpha\t20\n"
                    );
        });
    }

    @Test
    public void testCommitRemoteDataSourceCommitTsRoundTripReplaceRange() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");

            final long rangeLo = MicrosFormatUtils.parseTimestamp("2024-03-01T00:00:00.000000Z");
            final long rangeHi = MicrosFormatUtils.parseTimestamp("2024-03-02T00:00:00.000000Z");
            final long tsOld = MicrosFormatUtils.parseTimestamp("2024-03-01T05:00:00.000000Z");
            final long tsNew = MicrosFormatUtils.parseTimestamp("2024-03-01T06:00:00.000000Z");
            final long sourceEpoch = 5L;
            final long sourceTxn1 = 20L;
            final long sourceCommitTs1 = MicrosFormatUtils.parseTimestamp("2024-03-01T05:10:00.000000Z");
            final long sourceTxn2 = 21L;
            final long sourceCommitTs2 = MicrosFormatUtils.parseTimestamp("2024-03-01T06:10:00.999999Z");

            try (WalWriter walWriter = engine.getWalWriter(token)) {
                TableWriter.Row r = walWriter.newRow(tsOld);
                r.putSym(1, "old");
                r.putInt(2, 1);
                r.append();
                walWriter.commitRemoteData(sourceEpoch, sourceTxn1, sourceCommitTs1);
            }
            drainWalQueue();
            EXTENSION.clear();

            int walId;
            long seqTxn2;
            try (WalWriter walWriter = engine.getWalWriter(token)) {
                walId = walWriter.getWalId();
                TableWriter.Row r = walWriter.newRow(tsNew);
                r.putSym(1, "replaced");
                r.putInt(2, 2);
                r.append();
                seqTxn2 = walWriter.commitRemoteData(
                        sourceEpoch,
                        sourceTxn2,
                        sourceCommitTs2,
                        rangeLo,
                        rangeHi,
                        WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE
                );
            }

            try (Path path = new Path();
                 WalEventReader reader = new WalEventReader(configuration)) {
                segmentPath(path, token, walId);
                WalEventCursor cursor = reader.of(path, 1);
                Assert.assertEquals(WalTxnType.REMOTE_DATA, cursor.getType());
                WalEventCursor.RemoteDataInfo info = cursor.getRemoteDataInfo();
                Assert.assertEquals(sourceEpoch, info.getSourceEpoch());
                Assert.assertEquals(sourceTxn2, info.getSourceTxn());
                Assert.assertEquals(sourceCommitTs2, info.getSourceCommitTs());
                Assert.assertEquals(WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE, info.getDedupMode());
                Assert.assertEquals(rangeLo, info.getReplaceRangeTsLow());
                Assert.assertEquals(rangeHi, info.getReplaceRangeTsHi());
                Assert.assertNotNull(info.nextSymbolMapDiff());
            }

            drainWalQueue();

            Assert.assertEquals(1, EXTENSION.events.size());
            final AppliedEvent ev = EXTENSION.events.getQuick(0);
            Assert.assertEquals(token, ev.tableToken);
            Assert.assertEquals(seqTxn2, ev.localSeqTxn);
            Assert.assertEquals(sourceEpoch, ev.sourceEpoch);
            Assert.assertEquals(sourceTxn2, ev.sourceTxn);
            Assert.assertEquals(sourceCommitTs2, ev.sourceCommitTs);

            assertQuery("SELECT * FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(
                            "ts\ts\tv\n" +
                                    "2024-03-01T06:00:00.000000Z\treplaced\t2\n"
                    );
        });
    }

    @Test
    public void testDefaultSixArgExtensionDelegatesToFiveArg() {
        final LongList recorded = new LongList();
        final TableDefinitionExtension legacyExt = new TableDefinitionExtension() {
            @Override
            public void convertDefinitionFiles(
                    FilesFacade ff,
                    Path path,
                    int dirLen,
                    TableToken tableToken,
                    @Nullable TableStructure structure,
                    int commitMode
            ) {
            }

            @Override
            public ReadOnlyObjList<String> getDefinitionFileNames() {
                return TableDefinitionExtension.NONE.getDefinitionFileNames();
            }

            @Override
            public ReadOnlyObjList<String> getTablesColumnNames() {
                return TableDefinitionExtension.NONE.getTablesColumnNames();
            }

            @Override
            public boolean isTransactionLogForeign(TableToken tableToken) {
                return false;
            }

            @Override
            public Reader newReader() {
                return Reader.NONE;
            }

            @Override
            public void onRemoteSourceTxnApplied(
                    TableToken tableToken,
                    long localSeqTxn,
                    long sourceEpoch,
                    long sourceTxn,
                    int commitMode
            ) {
                recorded.add(localSeqTxn);
                recorded.add(sourceEpoch);
                recorded.add(sourceTxn);
                recorded.add(commitMode);
            }

            @Override
            public void writeDefinitionFiles(
                    FilesFacade ff,
                    Path path,
                    int dirLen,
                    TableToken tableToken,
                    TableStructure structure,
                    int commitMode
            ) {
            }
        };

        legacyExt.onRemoteSourceTxnApplied(null, 5L, 2L, 99L, 123456789L, 1);
        Assert.assertEquals(4, recorded.size());
        Assert.assertEquals(5L, recorded.getQuick(0));
        Assert.assertEquals(2L, recorded.getQuick(1));
        Assert.assertEquals(99L, recorded.getQuick(2));
        Assert.assertEquals(1L, recorded.getQuick(3));
    }

    private static void segmentPath(Path path, TableToken tableToken, int walId) {
        path.of(configuration.getDbRoot())
                .concat(tableToken)
                .slash().putAscii(WalUtils.WAL_NAME_BASE).put(walId)
                .slash().put(WalUtils.SEG_MIN_ID);
    }

    private record AppliedEvent(
            TableToken tableToken,
            long localSeqTxn,
            long sourceEpoch,
            long sourceTxn,
            long sourceCommitTs,
            int commitMode
    ) {
    }

    private static class RecordingRemoteExtension implements TableDefinitionExtension {
        private final ObjList<AppliedEvent> events = new ObjList<>();

        @Override
        public void convertDefinitionFiles(
                FilesFacade ff,
                Path path,
                int dirLen,
                TableToken tableToken,
                @Nullable TableStructure structure,
                int commitMode
        ) {
        }

        @Override
        public ReadOnlyObjList<String> getDefinitionFileNames() {
            return TableDefinitionExtension.NONE.getDefinitionFileNames();
        }

        @Override
        public ReadOnlyObjList<String> getTablesColumnNames() {
            return TableDefinitionExtension.NONE.getTablesColumnNames();
        }

        @Override
        public boolean isTransactionLogForeign(TableToken tableToken) {
            return false;
        }

        @Override
        public Reader newReader() {
            return Reader.NONE;
        }

        @Override
        public void onRemoteSourceTxnApplied(
                TableToken tableToken,
                long localSeqTxn,
                long sourceEpoch,
                long sourceTxn,
                long sourceCommitTs,
                int commitMode
        ) {
            events.add(new AppliedEvent(tableToken, localSeqTxn, sourceEpoch, sourceTxn, sourceCommitTs, commitMode));
        }

        @Override
        public void writeDefinitionFiles(
                FilesFacade ff,
                Path path,
                int dirLen,
                TableToken tableToken,
                TableStructure structure,
                int commitMode
        ) {
        }

        private void clear() {
            events.clear();
        }
    }
}
