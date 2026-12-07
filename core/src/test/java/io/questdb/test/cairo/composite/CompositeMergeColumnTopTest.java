/*******************************************************************************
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

package io.questdb.test.cairo.composite;

import io.questdb.PropertyKey;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TxReader;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * A merge-append MERGE writes its piece again at the tail of the files, where the rows of a column top become stored
 * values. A BOOLEAN, BYTE or SHORT column reads a top row and a stored 0 alike, until a change to a type with NULL
 * reads the top as NULL. The plain O3 merge keeps a top that ends below the first incoming row, and stores the whole
 * top once the merge reaches it; merge-append has to give the same rows.
 */
public class CompositeMergeColumnTopTest extends AbstractCairoTest {

    @Test
    public void testDedupMergeKeepsColumnTopBelowFirstIncomingRow() throws Exception {
        assertMergeAppendMatchesPlainMerge(
                true,
                "INSERT INTO t (ts, x) VALUES ('2024-01-01T06:00', 3)",
                """
                        ts\tx\tb
                        2024-01-01T01:00:00.000000Z\t1\t
                        2024-01-01T02:00:00.000000Z\t1\t
                        2024-01-01T03:00:00.000000Z\t1\t
                        2024-01-01T04:00:00.000000Z\t1\t
                        2024-01-01T05:00:00.000000Z\t2\t0
                        2024-01-01T06:00:00.000000Z\t3\t0
                        2024-01-01T07:00:00.000000Z\t2\t0
                        2024-01-02T00:00:00.000000Z\t9\t
                        """
        );
    }

    @Test
    public void testMergeIntoColumnTopStoresIt() throws Exception {
        assertMergeAppendMatchesPlainMerge(
                true,
                "INSERT INTO t (ts, x) VALUES ('2024-01-01T03:00', 3)",
                """
                        ts\tx\tb
                        2024-01-01T01:00:00.000000Z\t1\t0
                        2024-01-01T02:00:00.000000Z\t1\t0
                        2024-01-01T03:00:00.000000Z\t3\t0
                        2024-01-01T04:00:00.000000Z\t1\t0
                        2024-01-01T05:00:00.000000Z\t2\t0
                        2024-01-01T06:00:00.000000Z\t2\t0
                        2024-01-01T07:00:00.000000Z\t2\t0
                        2024-01-02T00:00:00.000000Z\t9\t
                        """
        );
    }

    @Test
    public void testMergeKeepsColumnTopBelowFirstIncomingRow() throws Exception {
        assertMergeAppendMatchesPlainMerge(
                false,
                "INSERT INTO t (ts, x) VALUES ('2024-01-01T05:30', 3)",
                """
                        ts\tx\tb
                        2024-01-01T01:00:00.000000Z\t1\t
                        2024-01-01T02:00:00.000000Z\t1\t
                        2024-01-01T03:00:00.000000Z\t1\t
                        2024-01-01T04:00:00.000000Z\t1\t
                        2024-01-01T05:00:00.000000Z\t2\t0
                        2024-01-01T05:30:00.000000Z\t3\t0
                        2024-01-01T06:00:00.000000Z\t2\t0
                        2024-01-01T07:00:00.000000Z\t2\t0
                        2024-01-02T00:00:00.000000Z\t9\t
                        """
        );
    }

    private static boolean isComposite(String day) throws Exception {
        try (TableReader reader = engine.getReader("t")) {
            final TxReader txReader = reader.getTxFile();
            final int partitionIndex = txReader.getPartitionIndex(MicrosTimestampDriver.floor(day));
            return partitionIndex > -1 && txReader.isPartitionComposite(partitionIndex);
        }
    }

    // The rows of x = 1 are the column top of b on 2024-01-01, and the rows of x = 2 append to the day after it.
    // o3Insert merges into the day, then b changes to SYMBOL, which reads a top row as NULL and a stored 0 as '0'.
    private void assertMergeAppendMatchesPlainMerge(boolean isDedup, String o3Insert, String expected) throws Exception {
        assertMemoryLeak(() -> {
            for (boolean isMergeAppend : new boolean[]{true, false}) {
                node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, String.valueOf(isMergeAppend));
                engine.releaseAllWriters();
                execute("DROP TABLE IF EXISTS t");
                execute("CREATE TABLE t (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL" + (isDedup ? " DEDUP UPSERT KEYS(ts)" : ""));
                execute("""
                        INSERT INTO t VALUES
                            ('2024-01-01T01:00', 1), ('2024-01-01T02:00', 1), ('2024-01-01T03:00', 1), ('2024-01-01T04:00', 1),
                            ('2024-01-02T00:00', 9)
                        """);
                drainWalQueue();
                execute("ALTER TABLE t ADD COLUMN b BYTE");
                drainWalQueue();
                execute("INSERT INTO t (ts, x) VALUES ('2024-01-01T05:00', 2), ('2024-01-01T06:00', 2), ('2024-01-01T07:00', 2)");
                drainWalQueue();
                execute(o3Insert);
                drainWalQueue();
                Assert.assertEquals(isMergeAppend, isComposite("2024-01-01"));
                execute("ALTER TABLE t ALTER COLUMN b TYPE SYMBOL");
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t")));
                assertQuery("t")
                        .timestamp("ts")
                        .expectSize()
                        .returns(expected);
            }
        });
    }
}
