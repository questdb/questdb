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

import io.questdb.PropertyKey;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterSegmentCopyInfo;
import io.questdb.cairo.wal.WalTxnDetails;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TableModel;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class WalTxnDetailsCopySegmentsTest extends AbstractCairoTest {

    @Test
    public void testLastSegmentUsageSetForZeroRowNonReplaceRangeCommit() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createWalTable();
            final long replaceLo = io.questdb.std.datetime.microtime.MicrosFormatUtils.parseTimestamp("2024-05-02T00:00:00.000000Z");
            final long replaceHi = io.questdb.std.datetime.microtime.MicrosFormatUtils.parseTimestamp("2024-05-03T00:00:00.000000Z");
            try (
                    WalWriter wal1 = engine.getWalWriter(tableToken);
                    WalWriter wal2 = engine.getWalWriter(tableToken)
            ) {
                // Two 0-row non-REPLACE_RANGE seed commits (seqTxn 1, 2) in wal1/0.
                wal1.commitRebaseSeed();
                // Row-bearing commit (seqTxn 3) followed by a 0-row REPLACE_RANGE commit (seqTxn 4) in wal2/0.
                commit(wal2, "2024-05-01T10:05", "2024-05-01T10:07");
                wal2.commitWithParams(replaceLo, replaceHi, io.questdb.cairo.wal.WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
            }
            try (TableWriter writer = getWriter(tableToken)) {
                try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(tableToken, writer.getAppliedSeqTxn())) {
                    writer.readWalTxnDetails(cursor);
                }
                final WalTxnDetails walTxnDetails = writer.getWalTnxDetails();
                Assert.assertFalse("earlier 0-row commit in wal1/0 is not last segment usage", walTxnDetails.isLastSegmentUsage(1));
                Assert.assertTrue("last 0-row non-REPLACE_RANGE commit in wal1/0 must mark last segment usage", walTxnDetails.isLastSegmentUsage(2));
                Assert.assertTrue("last row-bearing commit in wal2/0 must mark last segment usage despite trailing 0-row REPLACE_RANGE", walTxnDetails.isLastSegmentUsage(3));
                Assert.assertFalse("0-row REPLACE_RANGE commit must not steal last segment usage", walTxnDetails.isLastSegmentUsage(4));
            }
        });
    }

    @Test
    public void testLastSegmentUsageSetWhenTrailingNonDataSharesSegment() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createWalTable();
            try (
                    WalWriter wal1 = engine.getWalWriter(tableToken);
                    WalWriter wal2 = engine.getWalWriter(tableToken)
            ) {
                commit(wal1, "2024-05-01T10:00", "2024-05-01T10:02"); // seqTxn 1 (DATA in wal1/0)
                wal1.truncateSoft();                                  // seqTxn 2 (TRUNCATE in wal1/0)
                commit(wal2, "2024-05-01T10:05", "2024-05-01T10:07"); // seqTxn 3 (DATA in wal2/0)
                wal2.truncateSoft();                                  // seqTxn 4 (TRUNCATE in wal2/0)
            }
            try (TableWriter writer = getWriter(tableToken)) {
                try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(tableToken, writer.getAppliedSeqTxn())) {
                    writer.readWalTxnDetails(cursor);
                }
                final WalTxnDetails walTxnDetails = writer.getWalTnxDetails();
                Assert.assertTrue("last data txn in wal1/0 must mark last segment usage despite trailing TRUNCATE", walTxnDetails.isLastSegmentUsage(1));
                Assert.assertTrue("last data txn in wal2/0 must mark last segment usage despite trailing TRUNCATE", walTxnDetails.isLastSegmentUsage(3));
            }
        });
    }

    @Test
    public void testMultipleSegmentsInOrderDataReportNotInOrder() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createWalTable();
            try (
                    WalWriter wal1 = engine.getWalWriter(tableToken);
                    WalWriter wal2 = engine.getWalWriter(tableToken)
            ) {
                commit(wal1, "2024-05-01T10:00", "2024-05-01T10:04");
                commit(wal2, "2024-05-01T10:05", "2024-05-01T10:09");
            }
            // The data is globally ascending, yet the block spans two WALs. The copy loop walks
            // transactions in (walId, segmentId) order rather than time order, so a non-overlap
            // check would be meaningless here and the flag stays false.
            assertBlock(tableToken, 2, 2, false);
        });
    }

    @Test
    public void testMultipleSegmentsOverlappingDataReportNotInOrder() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createWalTable();
            try (
                    WalWriter wal1 = engine.getWalWriter(tableToken);
                    WalWriter wal2 = engine.getWalWriter(tableToken)
            ) {
                commit(wal1, "2024-05-01T10:00", "2024-05-01T10:10");
                commit(wal2, "2024-05-01T10:05", "2024-05-01T10:15");
            }
            assertBlock(tableToken, 2, 2, false);
        });
    }

    @Test
    public void testPrepareCopySegmentsResetsIsLastSegmentUseAcrossSegments() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createWalTable();
            try (
                    WalWriter wal1 = engine.getWalWriter(tableToken);
                    WalWriter wal2 = engine.getWalWriter(tableToken)
            ) {
                // Txn 1 (wal1/0): sole transaction in wal1/0 -> isLastSegmentUsage == true.
                commit(wal1, "2024-05-01T10:00", "2024-05-01T10:01");
                // Txn 2 (wal2/0): first of two transactions in wal2/0 -> isLastSegmentUsage == false.
                commit(wal2, "2024-05-01T10:02", "2024-05-01T10:03");
                // Txn 3 (wal2/0): second transaction in wal2/0 -> outside the 2-txn block below.
                commit(wal2, "2024-05-01T10:04", "2024-05-01T10:05");
            }

            try (
                    TableWriter writer = getWriter(tableToken);
                    TableWriterSegmentCopyInfo copyInfo = new TableWriterSegmentCopyInfo()
            ) {
                final long startSeqTxn = writer.getAppliedSeqTxn() + 1;
                try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(tableToken, writer.getAppliedSeqTxn())) {
                    writer.readWalTxnDetails(cursor);
                }
                final WalTxnDetails walTxnDetails = writer.getWalTnxDetails();
                Assert.assertTrue(walTxnDetails.isLastSegmentUsage(1));
                Assert.assertFalse(walTxnDetails.isLastSegmentUsage(2));
                Assert.assertTrue(walTxnDetails.isLastSegmentUsage(3));

                // Prepare a 2-txn block covering Txn 1 (wal1/0, last use) and Txn 2 (wal2/0, NOT last use).
                // Before fixing #8272, isLastSegmentUse stayed true when transitioning from wal1/0 to wal2/0.
                walTxnDetails.prepareCopySegments(startSeqTxn, 2, copyInfo, false);

                Assert.assertEquals(2, copyInfo.getSegmentCount());
                Assert.assertEquals(1, copyInfo.getWalId(0));
                Assert.assertTrue("wal1/0 is on its last segment usage", copyInfo.isLastSegmentUse(0));
                Assert.assertEquals(2, copyInfo.getWalId(1));
                Assert.assertFalse("wal2/0 still has Txn 3 pending and must not inherit true from wal1/0", copyInfo.isLastSegmentUse(1));
            }
        });
    }

    @Test
    public void testSegmentRolloverWithinOneWalReportsNotInOrder() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 2);
            TableToken tableToken = createWalTable();
            try (WalWriter wal = engine.getWalWriter(tableToken)) {
                commit(wal, "2024-05-01T10:00", "2024-05-01T10:04");
                // The rollover threshold moves this transaction into a second segment of the
                // same WAL.
                commit(wal, "2024-05-01T10:05", "2024-05-01T10:09");
            }
            assertBlock(tableToken, 2, 2, false);
        });
    }

    @Test
    public void testSingleSegmentInOrderMultiTimestampTxns() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createWalTable();
            try (WalWriter wal = engine.getWalWriter(tableToken)) {
                commit(wal, "2024-05-01T10:00", "2024-05-01T10:02", "2024-05-01T10:04");
                commit(wal, "2024-05-01T10:05", "2024-05-01T10:07", "2024-05-01T10:09");
                commit(wal, "2024-05-01T10:10", "2024-05-01T10:12", "2024-05-01T10:14");
            }
            // Every transaction spans a range of timestamps and the ranges do not overlap, so the
            // concatenated rows are sorted and the block can skip the O3 sort.
            assertBlock(tableToken, 3, 1, true);
        });
    }

    @Test
    public void testSingleSegmentOverlappingTxns() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createWalTable();
            try (WalWriter wal = engine.getWalWriter(tableToken)) {
                commit(wal, "2024-05-01T10:00", "2024-05-01T10:10");
                // Reaches back inside the previous transaction's range.
                commit(wal, "2024-05-01T10:05", "2024-05-01T10:15");
            }
            assertBlock(tableToken, 2, 1, false);
        });
    }

    @Test
    public void testSingleSegmentSingleTimestampTxns() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createWalTable();
            try (WalWriter wal = engine.getWalWriter(tableToken)) {
                commit(wal, "2024-05-01T10:00", "2024-05-01T10:00");
                commit(wal, "2024-05-01T10:01", "2024-05-01T10:01");
                commit(wal, "2024-05-01T10:02", "2024-05-01T10:02");
            }
            assertBlock(tableToken, 3, 1, true);
        });
    }

    @Test
    public void testSingleSegmentTouchingTxnBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createWalTable();
            try (WalWriter wal = engine.getWalWriter(tableToken)) {
                commit(wal, "2024-05-01T10:00", "2024-05-01T10:05");
                // Starts exactly where the previous transaction ended: duplicate timestamps keep
                // the range non-decreasing, which is all the copy path needs.
                commit(wal, "2024-05-01T10:05", "2024-05-01T10:10");
            }
            assertBlock(tableToken, 2, 1, true);
        });
    }

    @Test
    public void testSingleSegmentTxnDataOutOfOrder() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createWalTable();
            try (WalWriter wal = engine.getWalWriter(tableToken)) {
                commit(wal, "2024-05-01T10:00", "2024-05-01T10:05");
                // The transaction range does not overlap the previous one, so only the rows being
                // written in descending order can make the block unsorted.
                commit(wal, "2024-05-01T10:20", "2024-05-01T10:15", "2024-05-01T10:10");
            }
            assertBlock(tableToken, 2, 1, false);
        });
    }

    @Test
    public void testSingleSegmentTxnFullyBeforePrevious() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createWalTable();
            try (WalWriter wal = engine.getWalWriter(tableToken)) {
                commit(wal, "2024-05-01T10:00", "2024-05-01T10:05");
                commit(wal, "2024-05-01T09:00", "2024-05-01T09:30");
            }
            assertBlock(tableToken, 2, 1, false);
        });
    }

    @Test
    public void testZeroRowSegmentPreservesLastSegmentUseAndNonNegativeRowHi() throws Exception {
        assertMemoryLeak(() -> {
            try (TableWriterSegmentCopyInfo copyInfo = new TableWriterSegmentCopyInfo()) {
                copyInfo.addSegment(1, 0, 0, 0, true);
                copyInfo.addSegment(2, 0, 0, 0, false);
                copyInfo.addSegment(3, 1, 5, 10, true);

                Assert.assertEquals(3, copyInfo.getSegmentCount());
                Assert.assertEquals(0, copyInfo.getRowLo(0));
                Assert.assertEquals(0, copyInfo.getRowHi(0));
                Assert.assertTrue(copyInfo.isLastSegmentUse(0));

                Assert.assertEquals(0, copyInfo.getRowLo(1));
                Assert.assertEquals(0, copyInfo.getRowHi(1));
                Assert.assertFalse(copyInfo.isLastSegmentUse(1));

                Assert.assertEquals(5, copyInfo.getRowLo(2));
                Assert.assertEquals(10, copyInfo.getRowHi(2));
                Assert.assertTrue(copyInfo.isLastSegmentUse(2));
            }
        });
    }

    private void assertBlock(TableToken tableToken, int expectedTxnCount, int expectedSegmentCount, boolean expectedInOrder) {
        try (
                TableWriter writer = getWriter(tableToken);
                TableWriterSegmentCopyInfo copyInfo = new TableWriterSegmentCopyInfo()
        ) {
            final long startSeqTxn = writer.getAppliedSeqTxn() + 1;
            try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(tableToken, writer.getAppliedSeqTxn())) {
                writer.readWalTxnDetails(cursor);
            }
            final WalTxnDetails walTxnDetails = writer.getWalTnxDetails();
            final int blockTransactionCount = (int) (walTxnDetails.getLastSeqTxn() - startSeqTxn + 1);
            Assert.assertEquals("transaction count", expectedTxnCount, blockTransactionCount);

            walTxnDetails.prepareCopySegments(startSeqTxn, blockTransactionCount, copyInfo, false);

            Assert.assertEquals("segment count", expectedSegmentCount, copyInfo.getSegmentCount());
            Assert.assertFalse("segment gaps", copyInfo.hasSegmentGaps());
            Assert.assertEquals("all txn data in order", expectedInOrder, copyInfo.getAllTxnDataInOrder());
        }
    }

    private void commit(WalWriter walWriter, String... timestamps) {
        for (String timestamp : timestamps) {
            TableWriter.Row row = walWriter.newRow(parseFloorPartialTimestamp(timestamp));
            row.append();
        }
        walWriter.commit();
    }

    private TableToken createWalTable() {
        TableModel model = new TableModel(configuration, testName.getMethodName(), PartitionBy.DAY)
                .timestamp("ts")
                .wal();
        return TestUtils.createTable(engine, model);
    }
}
