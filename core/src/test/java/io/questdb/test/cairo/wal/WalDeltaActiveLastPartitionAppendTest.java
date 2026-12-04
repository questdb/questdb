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
import io.questdb.cairo.PartitionDeltaWriter;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.vm.api.MemoryCR;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.CairoTestConfiguration;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

/**
 * A WAL transaction that appends in timestamp order into a Delta-active last partition reaches the
 * partition's Delta writer through the O3 path. The in-order fast append must not take it: it would
 * write the rows into the partition's native files, which a Delta-active partition does not accept,
 * and the WAL apply that follows would refuse to commit them.
 */
public class WalDeltaActiveLastPartitionAppendTest extends AbstractCairoTest {
    private static final long DAY_2020_01_10 = 1_578_614_400_000_000L;
    // rows the stub Delta writer received, over every writer the engine opened
    private static final AtomicLong deltaRows = new AtomicLong();

    @BeforeClass
    public static void setUpStatic() throws Exception {
        configurationFactory = (root, telemetry, overrides) -> new CairoTestConfiguration(root, telemetry, overrides) {
            @Override
            public PartitionDeltaWriter newPartitionDeltaWriter() {
                return new PartitionDeltaWriter() {
                    @Override
                    public void initialize(TableWriter writer, int partitionIndex) {
                    }

                    @Override
                    public boolean purge(Path partitionDir) {
                        return true;
                    }

                    @Override
                    public void readTimestampBounds(TableWriter writer, int partitionIndex, long boundsAddr) {
                        // no Delta rows yet
                        Unsafe.putLong(boundsAddr, Long.MAX_VALUE);
                        Unsafe.putLong(boundsAddr + Long.BYTES, Long.MIN_VALUE);
                    }

                    @Override
                    public boolean rollback(TableWriter writer, int partitionIndex, long seqTxn) {
                        return false;
                    }

                    @Override
                    public void writeCommit(
                            TableWriter writer,
                            long partitionTimestamp,
                            long partitionNameTxn,
                            ReadOnlyObjList<? extends MemoryCR> o3Columns,
                            long sortedTimestampsAddr,
                            long srcOooLo,
                            long srcOooHi,
                            long seqTxn,
                            long commitTimestamp
                    ) {
                        deltaRows.addAndGet(srcOooHi - srcOooLo + 1);
                    }
                };
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testInOrderAppendIntoDeltaActiveLastPartition() throws Exception {
        // The production default: a merge-append table takes neither LAG nor the in-order fast
        // append, so the tests' default (merge-append on) would never reach the fast append.
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO tab VALUES (1, '2020-01-01T00:00:00'), (2, '2020-01-10T00:00:00')");
            drainWalQueue();
            final TableToken token = engine.verifyTableName("tab");
            final long nativeLastPartitionRows;
            try (TableWriter writer = getWriter(token)) {
                writer.getTxWriter().setPartitionDeltaActiveByTimestamp(DAY_2020_01_10);
                writer.bumpPartitionTableVersion();
                writer.commit();
                nativeLastPartitionRows = writer.getTxWriter().getPartitionSize(writer.getPartitionCount() - 1);
            }
            assertEquals(1, nativeLastPartitionRows);
            deltaRows.set(0);

            // One transaction, ordered, above the committed max and inside the last partition: the
            // shape the in-order fast append serves on a partition that is not Delta-active.
            execute("INSERT INTO tab SELECT x::INT, '2020-01-10T01:00:00'::TIMESTAMP + x * 1_000_000L FROM long_sequence(10)");
            drainWalQueue();

            assertFalse("the WAL apply suspended the table", engine.getTableSequencerAPI().isSuspended(token));
            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(token);
            assertEquals("applied transactions", tracker.getSeqTxn(), tracker.getWriterTxn());
            // the Delta writer has the rows, and the partition's native files do not
            assertEquals("rows the Delta writer received", 10, deltaRows.get());
            try (TableWriter writer = getWriter(token)) {
                assertEquals(nativeLastPartitionRows, writer.getTxWriter().getPartitionSize(writer.getPartitionCount() - 1));
                assertEquals(2, writer.getPartitionCount());
            }

            // the writer still applies the next transaction
            execute("INSERT INTO tab VALUES (3, '2020-01-10T02:00:00')");
            drainWalQueue();
            assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertEquals(tracker.getSeqTxn(), tracker.getWriterTxn());
            assertEquals(11, deltaRows.get());
        });
    }
}
