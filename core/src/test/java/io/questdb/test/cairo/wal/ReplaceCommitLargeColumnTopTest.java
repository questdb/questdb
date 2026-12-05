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
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.log.LogFactory;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.LogCapture;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.cairo.wal.WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE;

/**
 * A column added to a partition that already holds many rows has a large column top, and its data holds the
 * rows past the top only. A REPLACE RANGE commit over the last rows of such a partition makes the identity
 * check compare the committed rows with that data, see {@link ReplaceCommitIdenticalDataTest}. A check that
 * reads the data at the partition rows instead reads past its end: zeros within the file, which hide a
 * commit of zeros, and past the file and its mapping, a crash of the JVM.
 */
public class ReplaceCommitLargeColumnTopTest extends AbstractCairoTest {
    private static final String IDENTICAL_LOG = "replace commit resulted in identical data [table=";

    @Override
    public void setUp() {
        // The logger drops an INFO record when its queue is full, and the test would then take an identical
        // commit for one that rewrote its partition.
        LogFactory.enableGuaranteedLogging(O3PartitionJob.class);
        super.setUp();
        // the identity check runs on the native O3 merge path only, which this production default selects
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
    }

    @Override
    public void tearDown() throws Exception {
        try {
            super.tearDown();
        } finally {
            LogFactory.disableGuaranteedLogging(O3PartitionJob.class);
        }
    }

    @Test
    public void testColumnTopOf200kRows() throws Exception {
        // the rows past the column data end lie within the file, which the writer extended with zeros
        assertLargeColumnTop(200_000);
    }

    @Test
    public void testColumnTopOf4MRows() throws Exception {
        // the rows past the column data end lie past the file and its mapping
        assertLargeColumnTop(4_000_000);
    }

    private static void appendRow(WalWriter walWriter, String columnType, int i, String value) throws Exception {
        final TableWriter.Row row = walWriter.newRow(MicrosTimestampDriver.floor("2024-01-01T23:0" + i));
        row.putLong(1, 1_001 + i);
        if ("LONG".equals(columnType)) {
            row.putLong(2, Long.parseLong(value));
        } else {
            row.putVarchar(2, new Utf8String(value));
        }
        row.append();
    }

    private static void commitLastTwoRows(TableToken token, String columnType, String value2, String value3) throws Exception {
        try (WalWriter walWriter = engine.getWalWriter(token)) {
            appendRow(walWriter, columnType, 2, value2);
            appendRow(walWriter, columnType, 3, value3);
            walWriter.commitWithParams(
                    MicrosTimestampDriver.floor("2024-01-01T23:02"),
                    MicrosTimestampDriver.floor("2024-01-01T23:04"),
                    WAL_DEDUP_MODE_REPLACE_RANGE
            );
        }
        drainWalQueue();
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
    }

    private void assertLargeColumnTop(int columnTop) throws Exception {
        assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            capture.start();
            try {
                assertLargeColumnTop(capture, "LONG", columnTop, new String[]{"10", "20", "30", "40"}, new String[]{"0", "0"});
                assertLargeColumnTop(
                        capture,
                        "VARCHAR",
                        columnTop,
                        new String[]{"value-10-0123456789", "value-20-0123456789", "value-30-0123456789", "value-40-0123456789"},
                        new String[]{"value-50-0123456789", "value-60-0123456789"}
                );
            } finally {
                capture.stop();
            }
        });
    }

    /**
     * Inserts {@code columnTop} rows, adds column c and inserts four rows from 23:00, with the values. Then it
     * commits the last two rows twice: first with their values, which keeps the partition, then with the
     * other values, which replace them.
     */
    private void assertLargeColumnTop(
            LogCapture capture,
            String columnType,
            int columnTop,
            String[] values,
            String[] otherValues
    ) throws Exception {
        final String table = "t_" + columnType;
        execute("CREATE TABLE " + table + " (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        // 10 ms apart, the rows end before 12:00
        execute("INSERT INTO " + table + "(ts, v) SELECT timestamp_sequence('2024-01-01', 10_000L), x FROM long_sequence(" + columnTop + ")");
        execute("ALTER TABLE " + table + " ADD COLUMN c " + columnType);
        final TableToken token = engine.verifyTableName(table);
        try (WalWriter walWriter = engine.getWalWriter(token)) {
            for (int i = 0; i < values.length; i++) {
                appendRow(walWriter, columnType, i, values[i]);
            }
            walWriter.commit();
        }
        drainWalQueue();
        try (TableReader reader = engine.getReader(token)) {
            Assert.assertEquals(1, reader.getPartitionCount());
            Assert.assertEquals(columnTop, reader.getColumnVersionReader().getColumnTop(reader.getPartitionTimestampByIndex(0), 2));
        }

        final StringSink tableSink = new StringSink();
        token.toSink(tableSink);
        final String identicalMessage = IDENTICAL_LOG + tableSink + ", partitionTimestamp=2024-01-01T00:00:00.000000Z";

        commitLastTwoRows(token, columnType, values[2], values[3]);
        capture.drain();
        capture.assertLogged(identicalMessage);
        assertRows(table, columnTop, values);

        // clears the captured log
        capture.start();
        commitLastTwoRows(token, columnType, otherValues[0], otherValues[1]);
        capture.drain();
        capture.assertNotLogged(identicalMessage);
        assertRows(table, columnTop, new String[]{values[0], values[1], otherValues[0], otherValues[1]});
    }

    private void assertRows(String table, int columnTop, String[] values) throws Exception {
        assertQuery("SELECT * FROM " + table + " WHERE ts >= '2024-01-01T23:00'")
                .noLeakCheck()
                .timestamp("ts")
                .returns("ts\tv\tc\n"
                        + "2024-01-01T23:00:00.000000Z\t1001\t" + values[0] + "\n"
                        + "2024-01-01T23:01:00.000000Z\t1002\t" + values[1] + "\n"
                        + "2024-01-01T23:02:00.000000Z\t1003\t" + values[2] + "\n"
                        + "2024-01-01T23:03:00.000000Z\t1004\t" + values[3] + "\n"
                );
        assertQuery("SELECT count() n, count(c) non_null FROM " + table)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("n\tnon_null\n" + (columnTop + 4) + "\t4\n");
    }
}
