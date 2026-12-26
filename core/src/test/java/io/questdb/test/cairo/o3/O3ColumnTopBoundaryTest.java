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

package io.questdb.test.cairo.o3;

import io.questdb.PropertyKey;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import static io.questdb.cairo.wal.WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE;

/**
 * Verifies the {@code srcDataTop <= prefixHi + 1} boundary in {@code O3OpenColumnJob} across
 * fixed-width, no-sentinel, variable-length (STRING, VARCHAR, BINARY, ARRAY), and indexed SYMBOL
 * (BITMAP and POSTING) columns: branch-2 gap inserts (empty prefix and empty merge data slice),
 * overlapping merges, partition splits right at the column top, and replace-range deletes leaving
 * only column-top rows ({@code dstFixSize == 0} / {@code dstAuxSize == 0}).
 */
public class O3ColumnTopBoundaryTest extends AbstractCairoTest {
    private static final String[] ADDED_COLUMNS = {
            "bool_c", "byte_c", "short_c", "char_c", "int_c",
            "sym_c", "str_c", "vch_c", "bin_c", "arr_c"
    };

    @Override
    @Before
    public void setUp() {
        super.setUp();
        // Disable merge-append so WAL tests exercise O3OpenColumnJob directly.
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, false);
    }

    @Test
    public void testO3Branch2InsertAtExactColumnTopKeepsTopAllTypes() throws Exception {
        for (String indexType : new String[]{"BITMAP", "POSTING"}) {
            assertMemoryLeak(() -> {
                node1.setProperty(PropertyKey.CAIRO_DEFAULT_SYMBOL_INDEX_TYPE, indexType);
                final String t = "t_branch2_" + indexType;
                createTableWithTopAtRow2(t, false);

                // Insert strictly between row 1 (01:00) and row 2 (02:00):
                // prefixHi = 1, srcDataTop = 2 -> srcDataTop == prefixHi + 1.
                // Branch 2 sets mergeType = O3_BLOCK_O3 with mergeDataLo = 2 > mergeDataHi = 1.
                execute(
                        "INSERT INTO " + t + " (ts, v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, bin_c, arr_c) VALUES "
                                + "('2024-01-01T01:30:00.000000Z', 50, true, 7, 70, 'x', 700, 's50', 'str50', 'vch50', from_base64('YmluNTA='), ARRAY[1.5, 2.5])"
                );
                drainWalQueue();

                assertColumnTops(t, 0, 2);
                assertRowsAfterBranch2Insert(t);

                // Reopen from disk and verify indexed symbol lookups + no-sentinel ALTER COLUMN TYPE.
                engine.releaseAllReaders();
                engine.releaseAllWriters();
                assertRowsAfterBranch2Insert(t);
                assertQuery("SELECT v, sym_c FROM " + t + " WHERE sym_c = 's50'")
                        .noLeakCheck()
                        .returns("v\tsym_c\n50\ts50\n");
                assertQuery("SELECT v, sym_c FROM " + t + " WHERE sym_c = 's3'")
                        .noLeakCheck()
                        .returns("v\tsym_c\n3\ts3\n");
                execute("ALTER TABLE " + t + " ALTER COLUMN byte_c TYPE SYMBOL");
                drainWalQueue();
                assertQuery("SELECT v, byte_c FROM " + t + " WHERE ts IN '2024-01-01' ORDER BY ts")
                        .noLeakCheck()
                        .returns("""
                                v\tbyte_c
                                1\t
                                2\t
                                50\t7
                                3\t3
                                4\t4
                                """);
                execute("DROP TABLE " + t);
                drainWalQueue();
            });
        }
    }

    @Test
    public void testO3Branch2InsertBeforeColumnTopMaterializesTop() throws Exception {
        assertMemoryLeak(() -> {
            final String t = "t_before_top";
            createTableWithTopAtRow2(t, false);

            // Insert strictly between row 0 (00:00) and row 1 (01:00):
            // prefixHi = 0, srcDataTop = 2 -> srcDataTop > prefixHi + 1 -> materializes top.
            execute(
                    "INSERT INTO " + t + " (ts, v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, bin_c, arr_c) VALUES "
                            + "('2024-01-01T00:30:00.000000Z', 50, true, 7, 70, 'x', 700, 's50', 'str50', 'vch50', from_base64('YmluNTA='), ARRAY[1.5])"
            );
            drainWalQueue();

            assertColumnTops(t, 0, 0);
            assertQuery("SELECT v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, length(bin_c), arr_c FROM " + t + " WHERE ts IN '2024-01-01' ORDER BY ts")
                    .noLeakCheck()
                    .returns("""
                            v\tbool_c\tbyte_c\tshort_c\tchar_c\tint_c\tsym_c\tstr_c\tvch_c\tlength\tarr_c
                            1\tfalse\t0\t0\t\tnull\t\t\t\t-1\tnull
                            50\ttrue\t7\t70\tx\t700\ts50\tstr50\tvch50\t5\t[1.5]
                            2\tfalse\t0\t0\t\tnull\t\t\t\t-1\tnull
                            3\ttrue\t3\t30\tc\t300\ts3\tstr3\tvch3\t4\t[3.0]
                            4\ttrue\t4\t40\td\t400\ts4\tstr4\tvch4\t4\t[4.0]
                            """);
            execute("ALTER TABLE " + t + " ALTER COLUMN byte_c TYPE SYMBOL");
            drainWalQueue();
            assertQuery("SELECT v, byte_c FROM " + t + " WHERE ts IN '2024-01-01' ORDER BY ts")
                    .noLeakCheck()
                    .returns("""
                            v\tbyte_c
                            1\t0
                            50\t7
                            2\t0
                            3\t3
                            4\t4
                            """);
        });
    }

    @Test
    public void testO3DedupUpsertAtExactColumnTopKeepsTopAllTypes() throws Exception {
        assertMemoryLeak(() -> {
            final String t = "t_dedup_top";
            createTableWithTopAtRow2(t, true);

            // UPSERT of row 2 (02:00:00): dedup merge pulls row 2 into merge, so prefixHi = 1,
            // srcDataTop = 2 -> srcDataTop == prefixHi + 1 -> top 2 stays while row 2 updates.
            execute(
                    "INSERT INTO " + t + " (ts, v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, bin_c, arr_c) VALUES "
                            + "('2024-01-01T02:00:00.000000Z', 33, true, 9, 90, 'z', 900, 's33', 'str33', 'vch33', from_base64('YmluMzM='), ARRAY[9.5])"
            );
            drainWalQueue();

            assertColumnTops(t, 0, 2);
            assertQuery("SELECT v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, arr_c FROM " + t + " WHERE ts IN '2024-01-01' ORDER BY ts")
                    .noLeakCheck()
                    .returns("""
                            v\tbool_c\tbyte_c\tshort_c\tchar_c\tint_c\tsym_c\tstr_c\tvch_c\tarr_c
                            1\tfalse\t0\t0\t\tnull\t\t\t\tnull
                            2\tfalse\t0\t0\t\tnull\t\t\t\tnull
                            33\ttrue\t9\t90\tz\t900\ts33\tstr33\tvch33\t[9.5]
                            4\ttrue\t4\t40\td\t400\ts4\tstr4\tvch4\t[4.0]
                            """);
            execute("ALTER TABLE " + t + " ALTER COLUMN byte_c TYPE SYMBOL");
            drainWalQueue();
            assertQuery("SELECT v, byte_c FROM " + t + " WHERE ts IN '2024-01-01' ORDER BY ts")
                    .noLeakCheck()
                    .returns("""
                            v\tbyte_c
                            1\t
                            2\t
                            33\t9
                            4\t4
                            """);
        });
    }

    @Test
    public void testO3OverlappingMergeAtExactColumnTopKeepsTopAllTypes() throws Exception {
        // Non-dedup overlapping O3 merge starting at prefixHi + 1 == srcDataTop == 2, spanning
        // stored row 2 (02:00): mergeType = O3_BLOCK_MERGE with mergeDataLo = mergeDataHi = 2,
        // exercising the mergeDataLo <= mergeDataHi true branch in mergeVarColumn() and
        // non-mixedIO madvise on dstAuxAddr / dstFixAddr.
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.DEBUG_CAIRO_ALLOW_MIXED_IO, false);
            final String t = "t_overlap_top";
            createTableWithTopAtRow2(t, false);

            execute(
                    "INSERT INTO " + t + " (ts, v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, bin_c, arr_c) VALUES "
                            + "('2024-01-01T01:30:00.000000Z', 50, true, 7, 70, 'x', 700, 's50', 'str50', 'vch50', from_base64('YmluNTA='), ARRAY[1.5, 2.5]), "
                            + "('2024-01-01T02:30:00.000000Z', 51, false, 8, 80, 'y', 800, 's51', 'str51', 'vch51', from_base64('YmluNTE='), ARRAY[3.5])"
            );
            drainWalQueue();

            assertColumnTops(t, 0, 2);
            assertQuery("SELECT v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, length(bin_c), arr_c FROM " + t + " WHERE ts IN '2024-01-01' ORDER BY ts")
                    .noLeakCheck()
                    .returns("""
                            v\tbool_c\tbyte_c\tshort_c\tchar_c\tint_c\tsym_c\tstr_c\tvch_c\tlength\tarr_c
                            1\tfalse\t0\t0\t\tnull\t\t\t\t-1\tnull
                            2\tfalse\t0\t0\t\tnull\t\t\t\t-1\tnull
                            50\ttrue\t7\t70\tx\t700\ts50\tstr50\tvch50\t5\t[1.5,2.5]
                            3\ttrue\t3\t30\tc\t300\ts3\tstr3\tvch3\t4\t[3.0]
                            51\tfalse\t8\t80\ty\t800\ts51\tstr51\tvch51\t5\t[3.5]
                            4\ttrue\t4\t40\td\t400\ts4\tstr4\tvch4\t4\t[4.0]
                            """);

            engine.releaseAllReaders();
            engine.releaseAllWriters();
            execute("ALTER TABLE " + t + " ALTER COLUMN byte_c TYPE SYMBOL");
            drainWalQueue();
            assertQuery("SELECT v, byte_c FROM " + t + " WHERE ts IN '2024-01-01' ORDER BY ts")
                    .noLeakCheck()
                    .returns("""
                            v\tbyte_c
                            1\t
                            2\t
                            50\t7
                            3\t3
                            51\t8
                            4\t4
                            """);
        });
    }

    @Test
    public void testO3PrependRowsBeforeDataMaterializesTopAllTypes() throws Exception {
        // Prepends 2 O3 rows strictly before dataTimestampLo when srcDataTop == 2:
        // prefixType = O3_BLOCK_O3, prefixLo = 0, prefixHi = 1 -> srcDataTop > prefixHi + 1 is FALSE,
        // so prefixType == O3_BLOCK_O3 alone triggers column-top materialization in mergeVarColumn & mergeFixColumn.
        assertMemoryLeak(() -> {
            final String t = "t_prepend_o3";
            execute("CREATE TABLE " + t + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(
                    "INSERT INTO " + t + " (ts, v) VALUES "
                            + "('2024-01-01T01:00:00.000000Z', 1), "
                            + "('2024-01-01T02:00:00.000000Z', 2)"
            );
            addAllColumns(t);
            execute(
                    "INSERT INTO " + t + " (ts, v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, bin_c, arr_c) VALUES "
                            + "('2024-01-01T03:00:00.000000Z', 3, true, 3, 30, 'c', 300, 's3', 'str3', 'vch3', from_base64('YmluMw=='), ARRAY[3.0])"
            );
            drainWalQueue();

            execute(
                    "INSERT INTO " + t + " (ts, v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, bin_c, arr_c) VALUES "
                            + "('2024-01-01T00:10:00.000000Z', 50, true, 50, 500, 'x', 5000, 's50', 'str50', 'vch50', from_base64('YmluNTA='), ARRAY[50.0]), "
                            + "('2024-01-01T00:20:00.000000Z', 51, false, 51, 510, 'y', 5100, 's51', 'str51', 'vch51', from_base64('YmluNTE='), ARRAY[51.0])"
            );
            drainWalQueue();

            assertColumnTops(t, 0, 0);
            assertQuery("SELECT v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, length(bin_c), arr_c FROM " + t + " ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\tbool_c\tbyte_c\tshort_c\tchar_c\tint_c\tsym_c\tstr_c\tvch_c\tlength\tarr_c
                            50\ttrue\t50\t500\tx\t5000\ts50\tstr50\tvch50\t5\t[50.0]
                            51\tfalse\t51\t510\ty\t5100\ts51\tstr51\tvch51\t5\t[51.0]
                            1\tfalse\t0\t0\t\tnull\t\t\t\t-1\tnull
                            2\tfalse\t0\t0\t\tnull\t\t\t\t-1\tnull
                            3\ttrue\t3\t30\tc\t300\ts3\tstr3\tvch3\t4\t[3.0]
                            """);
            execute("ALTER TABLE " + t + " ALTER COLUMN byte_c TYPE SYMBOL");
            drainWalQueue();
            assertQuery("SELECT v, byte_c FROM " + t + " ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\tbyte_c
                            50\t50
                            51\t51
                            1\t0
                            2\t0
                            3\t3
                            """);
        });
    }

    @Test
    public void testO3PartitionSplitAtExactColumnTopKeepsTopAllTypes() throws Exception {
        for (String indexType : new String[]{"BITMAP", "POSTING"}) {
            assertMemoryLeak(() -> {
                node1.setProperty(PropertyKey.CAIRO_DEFAULT_SYMBOL_INDEX_TYPE, indexType);
                node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 2);
                node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MAX_SPLITS, 10);
                final String t = "t_split_" + indexType;
                execute("CREATE TABLE " + t + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                // 10 rows before adding columns -> srcDataTop = 10.
                execute("""
                        INSERT INTO %s (ts, v)
                        SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 60_000_000L), x::INT
                        FROM long_sequence(10)
                        """.formatted(t));
                addAllColumns(t);
                // Append 2 rows after top -> partition has 12 rows, srcDataTop = 10.
                execute(
                        "INSERT INTO " + t + " (ts, v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, bin_c, arr_c) VALUES "
                                + "('2024-01-01T00:11:00.000000Z', 11, true, 11, 110, 'a', 1100, 's11', 'str11', 'vch11', from_base64('YmluMTE='), ARRAY[11.0]), "
                                + "('2024-01-01T00:12:00.000000Z', 12, false, 12, 120, 'b', 1200, 's12', 'str12', 'vch12', from_base64('YmluMTI='), ARRAY[12.0])"
                );
                drainWalQueue();

                // Insert 1 O3 row at 00:10:30 -> prefixHi = 9 (10 rows >= threshold 2 and 9 > 2*(1+0+0)),
                // triggers partition split right at prefixHi + 1 == 10 == srcDataTop!
                execute(
                        "INSERT INTO " + t + " (ts, v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, bin_c, arr_c) VALUES "
                                + "('2024-01-01T00:10:30.000000Z', 50, true, 50, 500, 'x', 5000, 's50', 'str50', 'vch50', from_base64('YmluNTA='), ARRAY[50.0])"
                );
                drainWalQueue();

                final TableToken token = engine.verifyTableName(t);
                try (TableReader reader = engine.getReader(token)) {
                    Assert.assertEquals("expected partition split into 2 parts", 2, reader.getPartitionCount());
                    Assert.assertEquals(10, reader.getTxFile().getPartitionSize(0));
                    Assert.assertEquals(3, reader.getTxFile().getPartitionSize(1));
                }
                // Old split part keeps top 10 (all rows); new split part has top 0.
                assertColumnTops(t, 0, 10);
                assertColumnTops(t, 1, 0);

                assertQuery("SELECT v, bool_c, byte_c, int_c, sym_c, str_c, vch_c, arr_c FROM " + t + " WHERE v >= 10 ORDER BY ts")
                        .noLeakCheck()
                        .returns("""
                                v\tbool_c\tbyte_c\tint_c\tsym_c\tstr_c\tvch_c\tarr_c
                                10\tfalse\t0\tnull\t\t\t\tnull
                                50\ttrue\t50\t5000\ts50\tstr50\tvch50\t[50.0]
                                11\ttrue\t11\t1100\ts11\tstr11\tvch11\t[11.0]
                                12\tfalse\t12\t1200\ts12\tstr12\tvch12\t[12.0]
                                """);
                assertQuery("SELECT v, sym_c FROM " + t + " WHERE sym_c = 's50'")
                        .noLeakCheck()
                        .returns("v\tsym_c\n50\ts50\n");

                execute("ALTER TABLE " + t + " ALTER COLUMN byte_c TYPE SYMBOL");
                drainWalQueue();
                assertQuery("SELECT count() FROM " + t + " WHERE byte_c IS NULL")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n10\n");
                execute("DROP TABLE " + t);
                drainWalQueue();
            });
        }
    }

    @Test
    public void testReplaceDeleteLeavingMultipleColumnTopRowsAllTypes() throws Exception {
        // Empty-O3 tail replace-delete leaving K=2 surviving rows:
        // - when srcDataTop == 2 (== K): keeps columnTop = 2 (dstFixSize = 0, dstAuxSize = 0 for VARCHAR/ARRAY)
        // - when srcDataTop == 3 (> K): materializes columnTop = 0 (matching Parquet's unclamped top check)
        assertMemoryLeak(() -> {
            final String tKeep = "t_replace_keep_k2";
            createTableWithTopAtRow2(tKeep, false);
            final TableToken keepToken = engine.verifyTableName(tKeep);
            try (WalWriter walWriter = engine.getWalWriter(keepToken)) {
                walWriter.commitWithParams(
                        MicrosTimestampDriver.floor("2024-01-01T02:00:00.000000Z"),
                        MicrosTimestampDriver.floor("2024-01-01T10:00:00.000000Z"),
                        WAL_DEDUP_MODE_REPLACE_RANGE
                );
            }
            drainWalQueue();
            assertColumnTops(tKeep, 0, 2);
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            assertQuery("SELECT v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, length(bin_c), arr_c FROM " + tKeep + " WHERE ts IN '2024-01-01' ORDER BY ts")
                    .noLeakCheck()
                    .returns("""
                            v\tbool_c\tbyte_c\tshort_c\tchar_c\tint_c\tsym_c\tstr_c\tvch_c\tlength\tarr_c
                            1\tfalse\t0\t0\t\tnull\t\t\t\t-1\tnull
                            2\tfalse\t0\t0\t\tnull\t\t\t\t-1\tnull
                            """);
            assertQuery("SELECT v FROM " + tKeep + " WHERE sym_c = 's3'")
                    .noLeakCheck()
                    .returns("v\n");
            execute("ALTER TABLE " + tKeep + " ALTER COLUMN byte_c TYPE SYMBOL");
            drainWalQueue();
            assertQuery("SELECT v, byte_c FROM " + tKeep + " WHERE ts IN '2024-01-01' ORDER BY ts")
                    .noLeakCheck()
                    .returns("""
                            v\tbyte_c
                            1\t
                            2\t
                            """);

            final String tMat = "t_replace_mat_k2";
            execute("CREATE TABLE " + tMat + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(
                    "INSERT INTO " + tMat + " (ts, v) VALUES "
                            + "('2024-01-01T00:00:00.000000Z', 1), "
                            + "('2024-01-01T01:00:00.000000Z', 2), "
                            + "('2024-01-01T02:00:00.000000Z', 3)"
            );
            addAllColumns(tMat);
            execute(
                    "INSERT INTO " + tMat + " (ts, v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, bin_c, arr_c) VALUES "
                            + "('2024-01-01T03:00:00.000000Z', 4, true, 4, 40, 'd', 400, 's4', 'str4', 'vch4', from_base64('YmluNA=='), ARRAY[4.0])"
            );
            drainWalQueue();
            final TableToken matToken = engine.verifyTableName(tMat);
            try (WalWriter walWriter = engine.getWalWriter(matToken)) {
                walWriter.commitWithParams(
                        MicrosTimestampDriver.floor("2024-01-01T02:00:00.000000Z"),
                        MicrosTimestampDriver.floor("2024-01-01T10:00:00.000000Z"),
                        WAL_DEDUP_MODE_REPLACE_RANGE
                );
            }
            drainWalQueue();
            assertColumnTops(tMat, 0, 0);
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            assertQuery("SELECT v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, length(bin_c), arr_c FROM " + tMat + " WHERE ts IN '2024-01-01' ORDER BY ts")
                    .noLeakCheck()
                    .returns("""
                            v\tbool_c\tbyte_c\tshort_c\tchar_c\tint_c\tsym_c\tstr_c\tvch_c\tlength\tarr_c
                            1\tfalse\t0\t0\t\tnull\t\t\t\t-1\tnull
                            2\tfalse\t0\t0\t\tnull\t\t\t\t-1\tnull
                            """);
            assertQuery("SELECT v FROM " + tMat + " WHERE sym_c = 's4'")
                    .noLeakCheck()
                    .returns("v\n");
            execute("ALTER TABLE " + tMat + " ALTER COLUMN byte_c TYPE SYMBOL");
            drainWalQueue();
            assertQuery("SELECT v, byte_c FROM " + tMat + " WHERE ts IN '2024-01-01' ORDER BY ts")
                    .noLeakCheck()
                    .returns("""
                            v\tbyte_c
                            1\t0
                            2\t0
                            """);
        });
    }

    @Test
    public void testReplaceDeleteLeavingOnlySingleColumnTopRowAllTypes() throws Exception {
        // Partition has 3 rows: row 0 (00:00) before columns were added (srcDataTop = 1),
        // rows 1..2 (01:00, 02:00) after. Replace-delete removes [01:00, 03:00], leaving only
        // row 0: prefixLo = prefixHi = 0, suffixType = O3_BLOCK_NONE, srcDataNewPartitionSize = 1,
        // srcDataTop = 1 == prefixHi + 1, so rowCount = srcDataNewPartitionSize - srcDataTop = 0
        // (dstFixSize = 0, dstAuxSize = 0 for VARCHAR and ARRAY).
        for (String indexType : new String[]{"BITMAP", "POSTING"}) {
            assertMemoryLeak(() -> {
                node1.setProperty(PropertyKey.CAIRO_DEFAULT_SYMBOL_INDEX_TYPE, indexType);
                final String t = "t_replace_zero_" + indexType;
                execute("CREATE TABLE " + t + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO " + t + " (ts, v) VALUES ('2024-01-01T00:00:00.000000Z', 1)");
                addAllColumns(t);
                execute(
                        "INSERT INTO " + t + " (ts, v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, bin_c, arr_c) VALUES "
                                + "('2024-01-01T01:00:00.000000Z', 2, true, 2, 20, 'b', 200, 's2', 'str2', 'vch2', from_base64('YmluMg=='), ARRAY[2.0]), "
                                + "('2024-01-01T02:00:00.000000Z', 3, false, 3, 30, 'c', 300, 's3', 'str3', 'vch3', from_base64('YmluMw=='), ARRAY[3.0])"
                );
                drainWalQueue();

                final TableToken token = engine.verifyTableName(t);
                try (WalWriter walWriter = engine.getWalWriter(token)) {
                    walWriter.commitWithParams(
                            MicrosTimestampDriver.floor("2024-01-01T01:00:00.000000Z"),
                            MicrosTimestampDriver.floor("2024-01-01T03:00:00.000000Z"),
                            WAL_DEDUP_MODE_REPLACE_RANGE
                    );
                }
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));

                assertColumnTops(t, 0, 1);
                assertQuery("SELECT v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, length(bin_c), arr_c FROM " + t)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                v\tbool_c\tbyte_c\tshort_c\tchar_c\tint_c\tsym_c\tstr_c\tvch_c\tlength\tarr_c
                                1\tfalse\t0\t0\t\tnull\t\t\t\t-1\tnull
                                """);
                assertQuery("SELECT v FROM " + t + " WHERE sym_c = 's2'")
                        .noLeakCheck()
                        .returns("v\n");

                // Subsequent append after zero-length destination files must work and survive reopen.
                execute(
                        "INSERT INTO " + t + " (ts, v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, bin_c, arr_c) VALUES "
                                + "('2024-01-01T04:00:00.000000Z', 4, true, 4, 40, 'd', 400, 's4', 'str4', 'vch4', from_base64('YmluNA=='), ARRAY[4.0])"
                );
                drainWalQueue();
                engine.releaseAllReaders();
                engine.releaseAllWriters();

                assertColumnTops(t, 0, 1);
                assertQuery("SELECT v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, length(bin_c), arr_c FROM " + t + " ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                v\tbool_c\tbyte_c\tshort_c\tchar_c\tint_c\tsym_c\tstr_c\tvch_c\tlength\tarr_c
                                1\tfalse\t0\t0\t\tnull\t\t\t\t-1\tnull
                                4\ttrue\t4\t40\td\t400\ts4\tstr4\tvch4\t4\t[4.0]
                                """);
                assertQuery("SELECT v, sym_c FROM " + t + " WHERE sym_c = 's4'")
                        .noLeakCheck()
                        .returns("v\tsym_c\n4\ts4\n");

                execute("ALTER TABLE " + t + " ALTER COLUMN byte_c TYPE SYMBOL");
                drainWalQueue();
                assertQuery("SELECT v, byte_c FROM " + t + " ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                v\tbyte_c
                                1\t
                                4\t4
                                """);
                execute("DROP TABLE " + t);
                drainWalQueue();
            });
        }
    }

    private void addAllColumns(String table) throws Exception {
        execute("ALTER TABLE " + table + " ADD COLUMN bool_c BOOLEAN");
        execute("ALTER TABLE " + table + " ADD COLUMN byte_c BYTE");
        execute("ALTER TABLE " + table + " ADD COLUMN short_c SHORT");
        execute("ALTER TABLE " + table + " ADD COLUMN char_c CHAR");
        execute("ALTER TABLE " + table + " ADD COLUMN int_c INT");
        execute("ALTER TABLE " + table + " ADD COLUMN sym_c SYMBOL INDEX");
        execute("ALTER TABLE " + table + " ADD COLUMN str_c STRING");
        execute("ALTER TABLE " + table + " ADD COLUMN vch_c VARCHAR");
        execute("ALTER TABLE " + table + " ADD COLUMN bin_c BINARY");
        execute("ALTER TABLE " + table + " ADD COLUMN arr_c DOUBLE[]");
    }

    private void assertColumnTops(String table, int partitionIndex, long expectedTop) {
        final TableToken token = engine.verifyTableName(table);
        try (TableReader reader = engine.getReader(token)) {
            final long partitionTs = reader.getPartitionTimestampByIndex(partitionIndex);
            for (String col : ADDED_COLUMNS) {
                final int writerIndex = reader.getMetadata().getWriterIndex(reader.getMetadata().getColumnIndex(col));
                Assert.assertEquals(
                        "column " + col + " partition " + partitionIndex,
                        expectedTop,
                        reader.getColumnVersionReader().getColumnTop(partitionTs, writerIndex)
                );
            }
        }
    }

    private void assertRowsAfterBranch2Insert(String t) throws Exception {
        assertQuery("SELECT v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, length(bin_c), arr_c FROM " + t + " WHERE ts IN '2024-01-01' ORDER BY ts")
                .noLeakCheck()
                .returns("""
                        v\tbool_c\tbyte_c\tshort_c\tchar_c\tint_c\tsym_c\tstr_c\tvch_c\tlength\tarr_c
                        1\tfalse\t0\t0\t\tnull\t\t\t\t-1\tnull
                        2\tfalse\t0\t0\t\tnull\t\t\t\t-1\tnull
                        50\ttrue\t7\t70\tx\t700\ts50\tstr50\tvch50\t5\t[1.5,2.5]
                        3\ttrue\t3\t30\tc\t300\ts3\tstr3\tvch3\t4\t[3.0]
                        4\ttrue\t4\t40\td\t400\ts4\tstr4\tvch4\t4\t[4.0]
                        """);
    }

    private void createTableWithTopAtRow2(String table, boolean isDedupUpsert) throws Exception {
        execute("CREATE TABLE " + table + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL"
                + (isDedupUpsert ? " DEDUP UPSERT KEYS(ts)" : ""));
        execute(
                "INSERT INTO " + table + " (ts, v) VALUES "
                        + "('2024-01-01T00:00:00.000000Z', 1), "
                        + "('2024-01-01T01:00:00.000000Z', 2)"
        );
        addAllColumns(table);
        execute(
                "INSERT INTO " + table + " (ts, v, bool_c, byte_c, short_c, char_c, int_c, sym_c, str_c, vch_c, bin_c, arr_c) VALUES "
                        + "('2024-01-01T02:00:00.000000Z', 3, true, 3, 30, 'c', 300, 's3', 'str3', 'vch3', from_base64('YmluMw=='), ARRAY[3.0]), "
                        + "('2024-01-01T03:00:00.000000Z', 4, true, 4, 40, 'd', 400, 's4', 'str4', 'vch4', from_base64('YmluNA=='), ARRAY[4.0]), "
                        + "('2024-01-02T00:00:00.000000Z', 99, false, 99, 99, 'n', 99, 's99', 'str99', 'vch99', from_base64('YmluOTk='), ARRAY[99.0])"
        );
        drainWalQueue();
    }
}
