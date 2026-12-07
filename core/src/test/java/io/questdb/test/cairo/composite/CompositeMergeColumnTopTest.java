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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.cairo.wal.WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE;

/**
 * A BOOLEAN, BYTE or SHORT column reads a row of its column top and a stored 0 alike, until a change to a type with
 * NULL reads the top as NULL. The plain O3 merge keeps a top whose first stored row lies below the commit's first row,
 * or at it for a commit without dedup, and stores the whole top otherwise; merge-append has to give the same rows,
 * although a MERGE writes its piece again at the tail of the files, and the pieces a commit leaves alone keep their
 * rows where they are.
 */
public class CompositeMergeColumnTopTest extends AbstractCairoTest {
    // The rows of x = 1 are the column top of b on 2024-01-01, and the rows of x = 2 append to the day after it.
    private static final String HISTORY = """
            INSERT INTO t VALUES
                ('2024-01-01T01:00', 1), ('2024-01-01T02:00', 1), ('2024-01-01T03:00', 1), ('2024-01-01T04:00', 1),
                ('2024-01-02T00:00', 9);
            ALTER TABLE t ADD COLUMN b BYTE;
            INSERT INTO t (ts, x) VALUES ('2024-01-01T05:00', 2), ('2024-01-01T06:00', 2), ('2024-01-01T07:00', 2);
            """;

    @Test
    public void testAppendAtLastTimestampOutsideFileTailKeepsColumnTop() throws Exception {
        // small enough a limit that the rows at 02:30 and 02:45 found pieces at the tail of the files, past the single
        // row at 09:00
        setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, 2);
        assertMergeAppendMatchesPlainMerge(
                false,
                """
                        INSERT INTO t VALUES
                            ('2024-01-01T01:00', 1), ('2024-01-01T02:00', 1), ('2024-01-01T03:00', 1), ('2024-01-01T04:00', 1),
                            ('2024-01-01T05:00', 1), ('2024-01-01T06:00', 1), ('2024-01-01T07:00', 1), ('2024-01-01T08:00', 1),
                            ('2024-01-02T00:00', 9);
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T02:30', 1);
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T09:00', 1);
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T02:45', 1);
                        ALTER TABLE t ADD COLUMN b BYTE;
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T09:00', 2)
                        """,
                false,
                """
                        ts\tx\tb
                        2024-01-01T01:00:00.000000Z\t1\t
                        2024-01-01T02:00:00.000000Z\t1\t
                        2024-01-01T02:30:00.000000Z\t1\t
                        2024-01-01T02:45:00.000000Z\t1\t
                        2024-01-01T03:00:00.000000Z\t1\t
                        2024-01-01T04:00:00.000000Z\t1\t
                        2024-01-01T05:00:00.000000Z\t1\t
                        2024-01-01T06:00:00.000000Z\t1\t
                        2024-01-01T07:00:00.000000Z\t1\t
                        2024-01-01T08:00:00.000000Z\t1\t
                        2024-01-01T09:00:00.000000Z\t1\t
                        2024-01-01T09:00:00.000000Z\t2\t0
                        2024-01-02T00:00:00.000000Z\t9\t
                        """
        );
    }

    @Test
    public void testDedupIdenticalRowAndAppendKeepColumnTop() throws Exception {
        assertMergeAppendMatchesPlainMerge(
                true,
                HISTORY + "INSERT INTO t (ts, x) VALUES ('2024-01-01T05:00', 2), ('2024-01-01T07:30', 5)",
                false,
                """
                        ts\tx\tb
                        2024-01-01T01:00:00.000000Z\t1\t
                        2024-01-01T02:00:00.000000Z\t1\t
                        2024-01-01T03:00:00.000000Z\t1\t
                        2024-01-01T04:00:00.000000Z\t1\t
                        2024-01-01T05:00:00.000000Z\t2\t0
                        2024-01-01T06:00:00.000000Z\t2\t0
                        2024-01-01T07:00:00.000000Z\t2\t0
                        2024-01-01T07:30:00.000000Z\t5\t0
                        2024-01-02T00:00:00.000000Z\t9\t
                        """
        );
    }

    @Test
    public void testDedupIdenticalRowIntoTouchingPiecesKeepsColumnTop() throws Exception {
        // small enough a limit that the day is pre-split, and the incoming row at 03:00 founds a piece touching the one below it
        setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, 2);
        assertMergeAppendMatchesPlainMerge(
                false,
                """
                        INSERT INTO t VALUES
                            ('2024-01-01T01:00', 1), ('2024-01-01T02:00', 1), ('2024-01-01T03:00', 1), ('2024-01-01T04:00', 1),
                            ('2024-01-01T05:00', 1), ('2024-01-01T06:00', 1), ('2024-01-01T07:00', 1), ('2024-01-01T08:00', 1),
                            ('2024-01-02T00:00', 9);
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T03:30', 1);
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T03:00', 1);
                        ALTER TABLE t ADD COLUMN b BYTE;
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T09:00', 2), ('2024-01-01T10:00', 2), ('2024-01-01T11:00', 2);
                        ALTER TABLE t DEDUP ENABLE UPSERT KEYS(ts);
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T09:00', 2)
                        """,
                false,
                """
                        ts\tx\tb
                        2024-01-01T01:00:00.000000Z\t1\t
                        2024-01-01T02:00:00.000000Z\t1\t
                        2024-01-01T03:00:00.000000Z\t1\t
                        2024-01-01T03:00:00.000000Z\t1\t
                        2024-01-01T03:30:00.000000Z\t1\t
                        2024-01-01T04:00:00.000000Z\t1\t
                        2024-01-01T05:00:00.000000Z\t1\t
                        2024-01-01T06:00:00.000000Z\t1\t
                        2024-01-01T07:00:00.000000Z\t1\t
                        2024-01-01T08:00:00.000000Z\t1\t
                        2024-01-01T09:00:00.000000Z\t2\t0
                        2024-01-01T10:00:00.000000Z\t2\t0
                        2024-01-01T11:00:00.000000Z\t2\t0
                        2024-01-02T00:00:00.000000Z\t9\t
                        """
        );
    }

    @Test
    public void testDedupIdenticalRowKeepsColumnTop() throws Exception {
        assertMergeAppendMatchesPlainMerge(
                true,
                HISTORY + "INSERT INTO t (ts, x) VALUES ('2024-01-01T05:00', 2)",
                false,
                """
                        ts\tx\tb
                        2024-01-01T01:00:00.000000Z\t1\t
                        2024-01-01T02:00:00.000000Z\t1\t
                        2024-01-01T03:00:00.000000Z\t1\t
                        2024-01-01T04:00:00.000000Z\t1\t
                        2024-01-01T05:00:00.000000Z\t2\t0
                        2024-01-01T06:00:00.000000Z\t2\t0
                        2024-01-01T07:00:00.000000Z\t2\t0
                        2024-01-02T00:00:00.000000Z\t9\t
                        """
        );
    }

    @Test
    public void testDedupMergeAtFirstStoredRowStoresColumnTop() throws Exception {
        assertMergeAppendMatchesPlainMerge(
                true,
                HISTORY + "INSERT INTO t (ts, x) VALUES ('2024-01-01T05:00', 3)",
                false,
                """
                        ts\tx\tb
                        2024-01-01T01:00:00.000000Z\t1\t0
                        2024-01-01T02:00:00.000000Z\t1\t0
                        2024-01-01T03:00:00.000000Z\t1\t0
                        2024-01-01T04:00:00.000000Z\t1\t0
                        2024-01-01T05:00:00.000000Z\t3\t0
                        2024-01-01T06:00:00.000000Z\t2\t0
                        2024-01-01T07:00:00.000000Z\t2\t0
                        2024-01-02T00:00:00.000000Z\t9\t
                        """
        );
    }

    @Test
    public void testDedupMergeAtLastTimestampStoresColumnTop() throws Exception {
        assertMergeAppendMatchesPlainMerge(
                false,
                """
                        INSERT INTO t VALUES
                            ('2024-01-01T01:00', 1), ('2024-01-01T02:00', 1), ('2024-01-01T03:00', 1), ('2024-01-01T04:00', 1),
                            ('2024-01-02T00:00', 9);
                        ALTER TABLE t ADD COLUMN b BYTE;
                        ALTER TABLE t DEDUP ENABLE UPSERT KEYS(ts, x);
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T04:00', 3)
                        """,
                false,
                """
                        ts\tx\tb
                        2024-01-01T01:00:00.000000Z\t1\t0
                        2024-01-01T02:00:00.000000Z\t1\t0
                        2024-01-01T03:00:00.000000Z\t1\t0
                        2024-01-01T04:00:00.000000Z\t1\t0
                        2024-01-01T04:00:00.000000Z\t3\t0
                        2024-01-02T00:00:00.000000Z\t9\t
                        """
        );
    }

    @Test
    public void testDedupMergeIntoTouchingPiecesKeepsColumnTop() throws Exception {
        // small enough a limit that the day is pre-split, and the incoming row at 03:00 founds a piece touching the one below it
        setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, 2);
        assertMergeAppendMatchesPlainMerge(
                false,
                """
                        INSERT INTO t VALUES
                            ('2024-01-01T01:00', 1), ('2024-01-01T02:00', 1), ('2024-01-01T03:00', 1), ('2024-01-01T04:00', 1),
                            ('2024-01-01T05:00', 1), ('2024-01-01T06:00', 1), ('2024-01-01T07:00', 1), ('2024-01-01T08:00', 1),
                            ('2024-01-02T00:00', 9);
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T03:30', 1);
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T03:00', 1);
                        ALTER TABLE t ADD COLUMN b BYTE;
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T09:00', 2), ('2024-01-01T10:00', 2), ('2024-01-01T11:00', 2);
                        ALTER TABLE t DEDUP ENABLE UPSERT KEYS(ts);
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T10:30', 4)
                        """,
                false,
                """
                        ts\tx\tb
                        2024-01-01T01:00:00.000000Z\t1\t
                        2024-01-01T02:00:00.000000Z\t1\t
                        2024-01-01T03:00:00.000000Z\t1\t
                        2024-01-01T03:00:00.000000Z\t1\t
                        2024-01-01T03:30:00.000000Z\t1\t
                        2024-01-01T04:00:00.000000Z\t1\t
                        2024-01-01T05:00:00.000000Z\t1\t
                        2024-01-01T06:00:00.000000Z\t1\t
                        2024-01-01T07:00:00.000000Z\t1\t
                        2024-01-01T08:00:00.000000Z\t1\t
                        2024-01-01T09:00:00.000000Z\t2\t0
                        2024-01-01T10:00:00.000000Z\t2\t0
                        2024-01-01T10:30:00.000000Z\t4\t0
                        2024-01-01T11:00:00.000000Z\t2\t0
                        2024-01-02T00:00:00.000000Z\t9\t
                        """
        );
    }

    @Test
    public void testDedupMergeKeepsColumnTopBelowFirstIncomingRow() throws Exception {
        assertMergeAppendMatchesPlainMerge(
                true,
                HISTORY + "INSERT INTO t (ts, x) VALUES ('2024-01-01T06:00', 3)",
                true,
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
    public void testMergeAtFirstStoredRowKeepsColumnTop() throws Exception {
        assertMergeAppendMatchesPlainMerge(
                false,
                HISTORY + "INSERT INTO t (ts, x) VALUES ('2024-01-01T05:00', 3)",
                true,
                """
                        ts\tx\tb
                        2024-01-01T01:00:00.000000Z\t1\t
                        2024-01-01T02:00:00.000000Z\t1\t
                        2024-01-01T03:00:00.000000Z\t1\t
                        2024-01-01T04:00:00.000000Z\t1\t
                        2024-01-01T05:00:00.000000Z\t2\t0
                        2024-01-01T05:00:00.000000Z\t3\t0
                        2024-01-01T06:00:00.000000Z\t2\t0
                        2024-01-01T07:00:00.000000Z\t2\t0
                        2024-01-02T00:00:00.000000Z\t9\t
                        """
        );
    }

    @Test
    public void testMergeAtLastColumnTopRowKeepsColumnTop() throws Exception {
        assertMergeAppendMatchesPlainMerge(
                false,
                """
                        INSERT INTO t VALUES
                            ('2024-01-01T01:00', 1), ('2024-01-01T02:00', 1), ('2024-01-01T03:00', 1), ('2024-01-01T04:00', 1),
                            ('2024-01-02T00:00', 9);
                        ALTER TABLE t ADD COLUMN b BYTE;
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T04:00', 2), ('2024-01-01T05:00', 2), ('2024-01-01T06:00', 2);
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T04:00', 3)
                        """,
                true,
                """
                        ts\tx\tb
                        2024-01-01T01:00:00.000000Z\t1\t
                        2024-01-01T02:00:00.000000Z\t1\t
                        2024-01-01T03:00:00.000000Z\t1\t
                        2024-01-01T04:00:00.000000Z\t1\t
                        2024-01-01T04:00:00.000000Z\t2\t0
                        2024-01-01T04:00:00.000000Z\t3\t0
                        2024-01-01T05:00:00.000000Z\t2\t0
                        2024-01-01T06:00:00.000000Z\t2\t0
                        2024-01-02T00:00:00.000000Z\t9\t
                        """
        );
    }

    @Test
    public void testMergeIntoAbsentColumnStoresIt() throws Exception {
        // small enough a limit that the pre-split spares the rows on both sides of the incoming one
        setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, 2);
        assertMergeAppendMatchesPlainMerge(
                false,
                """
                        INSERT INTO t VALUES
                            ('2024-01-01T01:00', 1), ('2024-01-01T02:00', 1), ('2024-01-01T03:00', 1), ('2024-01-01T04:00', 1),
                            ('2024-01-01T05:00', 1), ('2024-01-01T06:00', 1), ('2024-01-01T07:00', 1), ('2024-01-01T08:00', 1),
                            ('2024-01-02T00:00', 9);
                        ALTER TABLE t ADD COLUMN b BYTE;
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T04:30', 3)
                        """,
                false,
                """
                        ts\tx\tb
                        2024-01-01T01:00:00.000000Z\t1\t0
                        2024-01-01T02:00:00.000000Z\t1\t0
                        2024-01-01T03:00:00.000000Z\t1\t0
                        2024-01-01T04:00:00.000000Z\t1\t0
                        2024-01-01T04:30:00.000000Z\t3\t0
                        2024-01-01T05:00:00.000000Z\t1\t0
                        2024-01-01T06:00:00.000000Z\t1\t0
                        2024-01-01T07:00:00.000000Z\t1\t0
                        2024-01-01T08:00:00.000000Z\t1\t0
                        2024-01-02T00:00:00.000000Z\t9\t
                        """
        );
    }

    @Test
    public void testMergeIntoColumnTopStoresIt() throws Exception {
        assertMergeAppendMatchesPlainMerge(
                true,
                HISTORY + "INSERT INTO t (ts, x) VALUES ('2024-01-01T03:00', 3)",
                false,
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
                HISTORY + "INSERT INTO t (ts, x) VALUES ('2024-01-01T05:30', 3)",
                true,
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

    @Test
    public void testMergeKeepsOneColumnTopAndStoresAnother() throws Exception {
        assertMergeAppendMatchesPlainMerge(
                false,
                """
                        INSERT INTO t VALUES
                            ('2024-01-01T01:00', 1), ('2024-01-01T02:00', 1), ('2024-01-01T03:00', 1), ('2024-01-01T04:00', 1),
                            ('2024-01-02T00:00', 9);
                        ALTER TABLE t ADD COLUMN b BYTE;
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T05:00', 2), ('2024-01-01T06:00', 2);
                        ALTER TABLE t ADD COLUMN c SHORT;
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T07:00', 3), ('2024-01-01T08:00', 3);
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T06:30', 4)
                        """,
                false,
                """
                        ts\tx\tb\tc
                        2024-01-01T01:00:00.000000Z\t1\t\t0
                        2024-01-01T02:00:00.000000Z\t1\t\t0
                        2024-01-01T03:00:00.000000Z\t1\t\t0
                        2024-01-01T04:00:00.000000Z\t1\t\t0
                        2024-01-01T05:00:00.000000Z\t2\t0\t0
                        2024-01-01T06:00:00.000000Z\t2\t0\t0
                        2024-01-01T06:30:00.000000Z\t4\t0\t0
                        2024-01-01T07:00:00.000000Z\t3\t0\t0
                        2024-01-01T08:00:00.000000Z\t3\t0\t0
                        2024-01-02T00:00:00.000000Z\t9\t\t
                        """
        );
    }

    @Test
    public void testMergeReachingBelowColumnTopStoresIt() throws Exception {
        // small enough a limit that a piece of these few rows neither absorbs an incoming row next to it nor is
        // left whole by the pre-split
        setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, 2);
        assertMergeAppendMatchesPlainMerge(
                false,
                HISTORY + "INSERT INTO t (ts, x) VALUES ('2024-01-01T00:30', 3), ('2024-01-01T06:30', 3)",
                false,
                """
                        ts\tx\tb
                        2024-01-01T00:30:00.000000Z\t3\t0
                        2024-01-01T01:00:00.000000Z\t1\t0
                        2024-01-01T02:00:00.000000Z\t1\t0
                        2024-01-01T03:00:00.000000Z\t1\t0
                        2024-01-01T04:00:00.000000Z\t1\t0
                        2024-01-01T05:00:00.000000Z\t2\t0
                        2024-01-01T06:00:00.000000Z\t2\t0
                        2024-01-01T06:30:00.000000Z\t3\t0
                        2024-01-01T07:00:00.000000Z\t2\t0
                        2024-01-02T00:00:00.000000Z\t9\t
                        """
        );
    }

    @Test
    public void testMergeReachingBelowSparedColumnTopStoresIt() throws Exception {
        // small enough a limit that the pre-split spares the rows below 07:30, column top included
        setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, 2);
        assertMergeAppendMatchesPlainMerge(
                false,
                HISTORY + """
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T08:00', 2);
                        INSERT INTO t (ts, x) VALUES ('2024-01-01T00:30', 3), ('2024-01-01T07:30', 3)
                        """,
                false,
                """
                        ts\tx\tb
                        2024-01-01T00:30:00.000000Z\t3\t0
                        2024-01-01T01:00:00.000000Z\t1\t0
                        2024-01-01T02:00:00.000000Z\t1\t0
                        2024-01-01T03:00:00.000000Z\t1\t0
                        2024-01-01T04:00:00.000000Z\t1\t0
                        2024-01-01T05:00:00.000000Z\t2\t0
                        2024-01-01T06:00:00.000000Z\t2\t0
                        2024-01-01T07:00:00.000000Z\t2\t0
                        2024-01-01T07:30:00.000000Z\t3\t0
                        2024-01-01T08:00:00.000000Z\t2\t0
                        2024-01-02T00:00:00.000000Z\t9\t
                        """
        );
    }

    @Test
    public void testReplaceIntoColumnTopStoresIt() throws Exception {
        assertMergeAppendMatchesPlainMerge(
                false,
                HISTORY,
                () -> replaceRange("2024-01-01T03:30", "2024-01-01T04:30"),
                false,
                """
                        ts\tx\tb
                        2024-01-01T01:00:00.000000Z\t1\t0
                        2024-01-01T02:00:00.000000Z\t1\t0
                        2024-01-01T03:00:00.000000Z\t1\t0
                        2024-01-01T05:00:00.000000Z\t2\t0
                        2024-01-01T06:00:00.000000Z\t2\t0
                        2024-01-01T07:00:00.000000Z\t2\t0
                        2024-01-02T00:00:00.000000Z\t9\t
                        """
        );
    }

    @Test
    public void testReplaceKeepsColumnTopBelowRange() throws Exception {
        assertMergeAppendMatchesPlainMerge(
                false,
                HISTORY,
                () -> replaceRange("2024-01-01T06:30", "2024-01-01T07:30"),
                true,
                """
                        ts\tx\tb
                        2024-01-01T01:00:00.000000Z\t1\t
                        2024-01-01T02:00:00.000000Z\t1\t
                        2024-01-01T03:00:00.000000Z\t1\t
                        2024-01-01T04:00:00.000000Z\t1\t
                        2024-01-01T05:00:00.000000Z\t2\t0
                        2024-01-01T06:00:00.000000Z\t2\t0
                        2024-01-02T00:00:00.000000Z\t9\t
                        """
        );
    }

    @Test
    public void testReplaceOverNoRowKeepsColumnTop() throws Exception {
        assertMergeAppendMatchesPlainMerge(
                false,
                HISTORY,
                () -> replaceRange("2024-01-01T04:20", "2024-01-01T04:40"),
                false,
                """
                        ts\tx\tb
                        2024-01-01T01:00:00.000000Z\t1\t
                        2024-01-01T02:00:00.000000Z\t1\t
                        2024-01-01T03:00:00.000000Z\t1\t
                        2024-01-01T04:00:00.000000Z\t1\t
                        2024-01-01T05:00:00.000000Z\t2\t0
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

    private static void replaceRange(String lo, String hi) {
        try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("t"))) {
            walWriter.commitWithParams(MicrosTimestampDriver.floor(lo), MicrosTimestampDriver.floor(hi), WAL_DEDUP_MODE_REPLACE_RANGE);
        }
    }

    private void assertMergeAppendMatchesPlainMerge(boolean isDedup, String statements, boolean isComposite, String expected) throws Exception {
        assertMergeAppendMatchesPlainMerge(isDedup, statements, () -> {
        }, isComposite, expected);
    }

    // Runs the statements, applying the WAL after each, then o3Commit, with merge-append on and off. isComposite
    // tells whether merge-append leaves 2024-01-01 composite. Every BOOLEAN, BYTE and SHORT column then changes to
    // SYMBOL, which reads a top row as NULL and a stored 0 as '0'.
    private void assertMergeAppendMatchesPlainMerge(
            boolean isDedup,
            String statements,
            TestUtils.LeakProneCode o3Commit,
            boolean isComposite,
            String expected
    ) throws Exception {
        assertMemoryLeak(() -> {
            for (boolean isMergeAppend : new boolean[]{true, false}) {
                node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, String.valueOf(isMergeAppend));
                engine.releaseAllWriters();
                execute("DROP TABLE IF EXISTS t");
                execute("CREATE TABLE t (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL" + (isDedup ? " DEDUP UPSERT KEYS(ts)" : ""));
                for (String statement : statements.split(";")) {
                    if (!statement.isBlank()) {
                        execute(statement);
                        drainWalQueue();
                    }
                }
                o3Commit.run();
                drainWalQueue();
                Assert.assertEquals(isMergeAppend && isComposite, isComposite("2024-01-01"));
                final ObjList<String> noNullColumns = new ObjList<>();
                try (TableReader reader = engine.getReader("t")) {
                    final TableReaderMetadata metadata = reader.getMetadata();
                    for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                        final int columnType = metadata.getColumnType(i);
                        if (columnType == ColumnType.BOOLEAN || columnType == ColumnType.BYTE || columnType == ColumnType.SHORT) {
                            noNullColumns.add(metadata.getColumnName(i));
                        }
                    }
                }
                for (int i = 0, n = noNullColumns.size(); i < n; i++) {
                    execute("ALTER TABLE t ALTER COLUMN " + noNullColumns.getQuick(i) + " TYPE SYMBOL");
                    drainWalQueue();
                }
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t")));
                assertQuery("t")
                        .timestamp("ts")
                        .expectSize()
                        .returns(expected);
            }
        });
    }
}
