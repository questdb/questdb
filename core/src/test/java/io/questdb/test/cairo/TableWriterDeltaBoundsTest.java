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

import io.questdb.cairo.AttachDetachStatus;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.PartitionDeltaWriter;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.sql.PartitionFrameSource;
import io.questdb.cairo.vm.api.MemoryCR;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.std.LongList;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import static io.questdb.cairo.wal.WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE;

/**
 * Removes the first or the last partition while a compaction moves the Delta rows of the partition next to it
 * into that partition's base. The compaction does not wait for the table writer, so it can land between the
 * writer's reads of the base and of the Delta rows.
 */
public class TableWriterDeltaBoundsTest extends AbstractCairoTest {
    private static final long DAY_0 = 1_704_067_200_000_000L; // 2024-01-01
    private static final long DAY_1 = DAY_0 + Micros.DAY_MICROS;
    private static final long DAY_2 = DAY_1 + Micros.DAY_MICROS;
    private static final long DELTA_MAX = DAY_1 + 20 * Micros.HOUR_MICROS;
    private static final long DELTA_MIN = DAY_1 + Micros.HOUR_MICROS;
    private static boolean isCompacted;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        configurationFactory = (root, telemetry, overrides) -> new CairoTestConfiguration(root, telemetry, overrides) {
            @Override
            public PartitionDeltaWriter newPartitionDeltaWriter() {
                return new CompactingDeltaWriter();
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testDetachFirstPartition() throws Exception {
        assertBounds(false, DELTA_MIN, DAY_2 + 12 * Micros.HOUR_MICROS, writer ->
                Assert.assertEquals(AttachDetachStatus.OK, writer.detachPartition(DAY_0)));
    }

    @Test
    public void testDropFirstPartition() throws Exception {
        assertBounds(false, DELTA_MIN, DAY_2 + 12 * Micros.HOUR_MICROS, writer -> Assert.assertTrue(writer.removePartition(DAY_0)));
    }

    @Test
    public void testDropLastPartition() throws Exception {
        assertBounds(false, DAY_0 + 12 * Micros.HOUR_MICROS, DELTA_MAX, writer -> Assert.assertTrue(writer.removePartition(DAY_2)));
    }

    @Test
    public void testForceDropFirstPartition() throws Exception {
        assertBounds(false, DELTA_MIN, DAY_2 + 12 * Micros.HOUR_MICROS, writer -> forceDrop(writer, DAY_0));
    }

    @Test
    public void testForceDropLastPartition() throws Exception {
        assertBounds(false, DAY_0 + 12 * Micros.HOUR_MICROS, DELTA_MAX, writer -> forceDrop(writer, DAY_2));
    }

    @Test
    public void testReplaceFirstPartition() throws Exception {
        assertBounds(true, DELTA_MIN, DAY_2 + 12 * Micros.HOUR_MICROS, writer -> replaceWithNothing(writer, DAY_0));
    }

    @Test
    public void testReplaceLastPartition() throws Exception {
        assertBounds(true, DAY_0 + 12 * Micros.HOUR_MICROS, DELTA_MAX, writer -> replaceWithNothing(writer, DAY_2));
    }

    private static void forceDrop(TableWriter writer, long partitionTimestamp) {
        final LongList partitions = new LongList();
        partitions.add(partitionTimestamp);
        writer.forceRemovePartitions(partitions);
    }

    private static void replaceWithNothing(TableWriter writer, long partitionTimestamp) {
        final TableToken token = writer.getTableToken();
        writer.close();
        try (WalWriter walWriter = engine.getWalWriter(token)) {
            walWriter.commitWithParams(partitionTimestamp, partitionTimestamp + Micros.DAY_MICROS, WAL_DEDUP_MODE_REPLACE_RANGE);
        }
        drainWalQueue();
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
    }

    // Without a base, the Runs hold all rows of the Delta partition. A table with such partitions takes no WAL writer.
    private void assertBounds(boolean isWal, long expectedMin, long expectedMax, RemoveAction action) throws Exception {
        for (boolean hasBase : isWal ? new boolean[]{true} : new boolean[]{true, false}) {
            assertMemoryLeak(() -> {
                final String table = "bounds_" + hasBase;
                execute("CREATE TABLE " + table + " (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
                execute("INSERT INTO " + table + " VALUES ('2024-01-01T12:00'), ('2024-01-02T12:00'), ('2024-01-03T12:00')");
                drainWalQueue();
                final TableToken token = engine.verifyTableName(table);
                try (TableWriter writer = getWriter(token)) {
                    writer.getTxWriter().setPartitionDeltaActiveByTimestamp(DAY_1);
                    writer.getTxWriter().setPartitionHasDelta(1, true);
                    if (!hasBase) {
                        writer.getTxWriter().updatePartitionSizeByTimestamp(DAY_1, 0);
                    }
                    writer.bumpPartitionTableVersion();
                    writer.commit();
                    isCompacted = false;
                    action.run(writer);
                }
                engine.releaseAllWriters();
                try (TableWriter writer = getWriter(token)) {
                    final TxWriter txWriter = writer.getTxWriter();
                    Assert.assertEquals("hasBase=" + hasBase, Micros.toUSecString(expectedMin), Micros.toUSecString(txWriter.getMinTimestamp()));
                    Assert.assertEquals("hasBase=" + hasBase, Micros.toUSecString(expectedMax), Micros.toUSecString(txWriter.getMaxTimestamp()));
                }
            });
        }
    }

    @FunctionalInterface
    private interface RemoveAction {
        void run(TableWriter writer) throws Exception;
    }

    // Holds DELTA_MIN and DELTA_MAX in Runs, which a compaction empties right after the writer's first read.
    private static class CompactingDeltaWriter implements PartitionDeltaWriter {
        @Override
        public void initialize(TableWriter writer, int partitionIndex) {
        }

        @Override
        public boolean purge(CairoEngine engine, TableToken tableToken, Path partitionDir) {
            return true;
        }

        @Override
        public void readBaseSource(TableWriter writer, int partitionIndex, PartitionFrameSource target) {
            target.clear();
            isCompacted = true;
        }

        @Override
        public void readTimestampBounds(TableWriter writer, int partitionIndex, long boundsAddr) {
            Unsafe.putLong(boundsAddr, isCompacted ? Long.MAX_VALUE : DELTA_MIN);
            Unsafe.putLong(boundsAddr + Long.BYTES, isCompacted ? Long.MIN_VALUE : DELTA_MAX);
            isCompacted = true;
        }

        @Override
        public boolean rollback(TableWriter writer, int partitionIndex, long seqTxn) {
            return false;
        }

        @Override
        public long writeCommit(
                TableWriter writer,
                long partitionTimestamp,
                long partitionNameTxn,
                ReadOnlyObjList<? extends MemoryCR> o3Columns,
                long sortedTimestampsAddr,
                long srcOooLo,
                long srcOooHi,
                long seqTxn,
                long firstSeqTxn,
                long rowTxnOffsetsAddr,
                long commitTimestamp
        ) {
            return -1;
        }
    }
}
