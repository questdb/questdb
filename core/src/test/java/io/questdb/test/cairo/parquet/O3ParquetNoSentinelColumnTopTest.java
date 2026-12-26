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

package io.questdb.test.cairo.parquet;

import io.questdb.PropertyKey;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.std.Rnd;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.fuzz.O3ParquetPathCounts;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntFunction;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static io.questdb.cairo.wal.WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE;
import static io.questdb.test.cairo.parquet.ParquetCommitTestUtils.isDeadBytesRewriteExpected;
import static io.questdb.test.cairo.parquet.ParquetCommitTestUtils.parquetFileSize;
import static io.questdb.test.cairo.parquet.ParquetCommitTestUtils.parquetRowGroupCompressedSize;
import static io.questdb.test.cairo.parquet.ParquetCommitTestUtils.parquetUnusedBytes;
import static io.questdb.test.cairo.parquet.ParquetCommitTestUtils.partitionNameTxn;

/**
 * An O3 commit into a parquet partition keeps the column top of a BOOLEAN, BYTE, SHORT or CHAR
 * column, which has no NULL sentinel and reads its top rows as NULL only through the column top
 * in the file and the NULL definition levels of its chunks. CONVERT TO PARQUET writes the rows of a
 * top as NULLs, and a commit or a conversion that stores them writes 0 or false: such a column has no
 * NULL, and the comparisons take NULL and 0 or false as one value, see {@link #NO_SENTINEL_COLUMNS}. The parquet table {@code pt} goes
 * through the commit, its native twin {@code tw} takes the same SQL; the native rule decides which
 * tops survive: a top stays iff it ends inside the prefix of rows that keep their position, the
 * rows with {@code ts <= o3Lo - (dedup ? 1 : 0)}, or the commit appends (O3OpenColumnJob, O3PartitionJob).
 * <p>
 * Partition 2024-01-01 holds rows {@code v} 1..8 at hours 0..7, row group size 4, and columns
 * c1, c2, c3 of the tested type with top 2 (rows 1, 2). 2024-01-02 holds one row, so 2024-01-01
 * is not the last partition. After the O3 commit each case reads the column three ways, in this
 * order: a lazy ALTER of c2 to the lazy target, read through the {@code _pm} decoder while the
 * partition is still parquet; ALTER c1 TYPE SYMBOL (pre-pass over the footer decoder, which converts
 * the partition to native); and CONVERT TO NATIVE then ALTER c3 TYPE SYMBOL.
 * <p>
 * The lazy targets cover each way the {@code _pm} decoder turns top rows into NULL: through the
 * chunk's {@code null_count} (BOOLEAN to VARCHAR and INT, BYTE to VARCHAR and DOUBLE, SHORT to
 * STRING and DOUBLE) and through the definition levels (BYTE to INT, SHORT to LONG).
 * <p>
 * A run takes each test method through one of the 9 types and lazy targets per WAL mode, not through
 * all of them: the hash of the method name spreads the methods over the pairs, and a shift that
 * each run draws moves every method to another pair, see {@link #setUp()}. Each run covers every
 * pair, and over the runs every method meets every pair. With
 * {@code -Dquestdb.fuzz.parquet.noSentinel.everyTypeTarget=true} every method runs under every
 * pair.
 */
@RunWith(Parameterized.class)
public class O3ParquetNoSentinelColumnTopTest extends AbstractCairoTest {
    // the absent columns of every type, with the SQL literal of the O3 row and whether IS NULL applies: the
    // types without NULL and the arrays, which IS NULL does not take, compare with tw only
    private static final String[][] EVERY_TYPE_COLUMNS = {
            {"cbool", "BOOLEAN", "true", "false"},
            {"cbyte", "BYTE", "9::BYTE", "false"},
            {"cshort", "SHORT", "999::SHORT", "false"},
            {"cchar", "CHAR", "'q'", "false"},
            {"cint", "INT", "7", "true"},
            {"clong", "LONG", "8", "true"},
            {"cfloat", "FLOAT", "1.5", "true"},
            {"cdouble", "DOUBLE", "3.0", "true"},
            {"cdate", "DATE", "'2024-01-01T00:00:00.000Z'::DATE", "true"},
            {"ctimestamp", "TIMESTAMP", "'2024-01-01T00:00:00.000000Z'::TIMESTAMP", "true"},
            {"cipv4", "IPv4", "'1.2.3.4'::IPv4", "true"},
            {"cuuid", "UUID", "'11111111-1111-1111-1111-111111111111'::UUID", "true"},
            {"clong256", "LONG256", "'0x01'::LONG256", "true"},
            {"cgeo1", "GEOHASH(1c)", "#s", "true"},
            {"cgeo4", "GEOHASH(4c)", "#sp05", "true"},
            {"cgeo8", "GEOHASH(8c)", "#sp052w92", "true"},
            {"cgeo12", "GEOHASH(12c)", "#sp052w92p1p8", "true"},
            {"cdec2", "DECIMAL(2,1)", "1.5m", "true"},
            {"cdec18", "DECIMAL(18,2)", "12.34m", "true"},
            {"cdec38", "DECIMAL(38,4)", "1.2345m", "true"},
            {"csym", "SYMBOL", "'sym'", "true"},
            {"cstring", "STRING", "'str'", "true"},
            {"cvarchar", "VARCHAR", "'42'", "true"},
            {"cbinary", "BINARY", "from_base64('Ymlu')", "true"},
            {"carr1", "DOUBLE[]", "ARRAY[1.0, 2.0]", "false"},
            {"carr2", "DOUBLE[][]", "ARRAY[[1.0], [2.0]]", "false"},
    };
    // the columns of the rows that floatRow() renders
    private static final String FLOAT_COLUMNS = "v, ts, c1, c2, c3, d, f";
    // every test method runs under every type and lazy target, see data()
    private static final boolean IS_EVERY_TYPE_TARGET = Boolean.getBoolean("questdb.fuzz.parquet.noSentinel.everyTypeTarget");
    // The columns of BOOLEAN, BYTE, SHORT or CHAR, which have no NULL, in the tested type or a type they changed
    // to. Their top rows read NULL, or 0 or false once a commit or a conversion stored them, and the comparisons
    // with tw take NULL and 0 or false as one value, see normalizeNoSentinelNulls().
    private static final Set<String> NO_SENTINEL_COLUMNS = Set.of("c", "c1", "c2", "c3", "cbool", "cbyte", "cchar", "cshort", "s", "w");
    // the texts of NULL, 0 and false in the types NO_SENTINEL_COLUMNS hold
    private static final Set<String> NULL_OR_ZERO_TEXTS = Set.of("", "0", "0.0", "false", "null");
    private static final String O3_DAY = "2024-01-01";
    // the columns of the rows that twoColumnRow() renders
    private static final String TWO_COLUMN_TOP_COLUMNS = "v, ts, c, s";
    // the tested types, which have no NULL sentinel but CHAR, with the lazy targets of c2
    private static final String[][] TYPE_TARGETS = {
            {"BOOLEAN", "VARCHAR"},
            {"BOOLEAN", "INT"},
            {"BYTE", "VARCHAR"},
            {"BYTE", "DOUBLE"},
            {"BYTE", "INT"},
            {"SHORT", "STRING"},
            {"SHORT", "DOUBLE"},
            {"SHORT", "LONG"},
            {"CHAR", "STRING"},
    };
    // per WAL mode, WITH_WAL first, the shift of TYPE_TARGETS that this run applies to the pair of each test
    // method, see typeTargetOfMethod()

    private static final int[] TYPE_TARGET_SHIFTS = drawTypeTargetShifts();
    // the columns of the rows that rowOf() renders
    private static final String UPSERT_COLUMNS = "v, ts, c1, c2, c3, ci, cv, cg, cd";
    private final boolean isWal;
    // the type and lazy target of the parameters, null when the pair rotates over the test methods
    private final String paramLazyTarget;
    private final String paramType;
    private String lazyTarget;
    private String type;

    // name only names the parameters, see data()
    public O3ParquetNoSentinelColumnTopTest(
            WalMode walMode,
            String type,
            String lazyTarget,
            @SuppressWarnings("unused") String name
    ) {
        this.isWal = walMode == WalMode.WITH_WAL;
        this.paramType = type;
        this.paramLazyTarget = lazyTarget;
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        // The parquet rule follows the column tops the O3 merge of O3OpenColumnJob keeps, the merge that
        // production runs by default. Tests turn merge-append on, and its commits into the composite
        // partitions of the WAL twin tw read 0 in BOOLEAN, BYTE and SHORT rows where that merge keeps a
        // top, which reads NULL after a type change. Ask for the default merge.
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, false);
        if (paramType != null) {
            type = paramType;
            lazyTarget = paramLazyTarget;
        } else {
            final String[] typeTarget = typeTargetOfMethod();
            type = typeTarget[0];
            lazyTarget = typeTarget[1];
        }
        LOG.info().$("type and lazy target [type=").$(type).$(", lazyTarget=").$(lazyTarget).I$();
    }

    // one parameter set per WAL mode, whose test methods take their type and lazy target from
    // typeTargetOfMethod(); with IS_EVERY_TYPE_TARGET, one per WAL mode and pair
    @Parameterized.Parameters(name = "{3}")
    public static Collection<Object[]> data() {
        final List<Object[]> params = new ArrayList<>();
        for (WalMode walMode : WalMode.values()) {
            if (!IS_EVERY_TYPE_TARGET) {
                params.add(new Object[]{walMode, null, null, walMode.name()});
                continue;
            }
            for (String[] typeTarget : TYPE_TARGETS) {
                params.add(new Object[]{walMode, typeTarget[0], typeTarget[1], walMode + "-" + typeTarget[0] + "-" + typeTarget[1]});
            }
        }
        return params;
    }

    @Test
    public void testAbsentColumnAppendRewriteAfterDropColumnKeepsTop() throws Exception {
        // the rewrite drops column cx, present in the parquet file, and writes the null chunks of the
        // absent c1..c3 in the same commit
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createAbsentColumnTables("cx");
            for (String t : tables()) {
                execute("ALTER TABLE " + t + " DROP COLUMN cx");
            }
            drainWalQueue();
            insertO3("2024-01-01T23:00:00.000000Z");
            assertReaders(topRows(8, 8, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testAbsentColumnAppendRewriteKeepsTop() throws Exception {
        // c1..c3 are absent from the parquet file (added after the conversion, top -1): the commit
        // rewrites the file with the new schema; every old row reads NULL, the O3 row keeps its value
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createAbsentColumnTables("");
            insertO3("2024-01-01T23:00:00.000000Z");
            assertReaders(topRows(8, 8, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testAbsentColumnAppendRewriteThenAppendInPlace() throws Exception {
        // the second append updates the rewritten file in place and keeps the top of its null chunks,
        // also after the table reopens
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createAbsentColumnTables("");
            insertO3("2024-01-01T23:00:00.000000Z");
            insertO3("2024-01-01T23:30:00.000000Z");
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            final List<Row> expected = topRows(8, 8, -1, "2024-01-01T23:00:00.000000Z", true);
            expected.add(new Row(50, "2024-01-01T23:30:00.000000Z", Kind.O3));
            assertReaders(expected);
        });
    }

    @Test
    public void testAbsentColumnAppendRewriteThenMergeAfterLazyAlter() throws Exception {
        // after the append rewrite c2 changes lazily to the lazy target, then a row at 02:30 merges into
        // row group 0. The changed type re-encodes every row group of the partition, decoding the null
        // chunks through the _pm decoder. The merge ends the top (8) past the prefix of rows 1..3: c1, c3
        // read 0/false in rows 1..8, as native materializes them; c2 reads NULL there, as native reads the
        // top rows of a column changed to a type with NULL
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createAbsentColumnTables("");
            insertO3("2024-01-01T23:00:00.000000Z");
            for (String t : tables()) {
                execute("ALTER TABLE " + t + " ALTER COLUMN c2 TYPE " + lazyTarget);
            }
            drainWalQueue();
            final String o3c2 = renderAs(o3Text(), lazyTarget);
            final String o3c2Literal = "VARCHAR".equals(lazyTarget) || "STRING".equals(lazyTarget) ? "'" + o3c2 + "'" : o3c2;
            for (String t : tables()) {
                execute("INSERT INTO " + t + " (v, ts, c1, c2, c3, ci, cv) VALUES (50, '2024-01-01T02:30:00.000000Z', "
                        + o3Literal() + ", " + o3c2Literal + ", " + o3Literal() + ", 50, '50')");
            }
            drainWalQueue();
            assertPtMatchesTw();
            final String zero = renderAs(zeroText(), type);
            final String o3 = renderAs(o3Text(), type);
            final StringSink expected = new StringSink();
            expected.put("v\tc1\tc2\tc3\n");
            for (int v = 1; v <= 8; v++) {
                expected.put(v).put('\t').put(zero).put('\t').put(renderAs(null, lazyTarget)).put('\t').put(zero).put('\n');
                if (v == 3) {
                    expected.put("50\t").put(o3).put('\t').put(o3c2).put('\t').put(o3).put('\n');
                }
            }
            expected.put("50\t").put(o3).put('\t').put(o3c2).put('\t').put(o3).put('\n');
            assertQuery("SELECT v, c1, c2, c3 FROM pt WHERE ts IN '" + O3_DAY + "' ORDER BY ts")
                    .noLeakCheck()
                    .returns(expected.toString());
            assertC2NullCount(O3_DAY, 8);
            execute("ALTER TABLE pt CONVERT PARTITION TO NATIVE LIST '" + O3_DAY + "'");
            drainWalQueue();
            assertPtMatchesTw();
        });
    }

    @Test
    public void testAbsentColumnsOfEveryTypeAppendRewriteReadNull() throws Exception {
        // 8 rows in two row groups of 4: the append rewrite copies both with a null chunk per column
        assertAbsentColumnsOfEveryTypeReadNull(8);
    }

    @Test
    public void testAbsentColumnsOfEveryTypeAppendRewriteThenMergeMatchNative() throws Exception {
        // 4 rows in one row group of 4: the append rewrite copies it with a null chunk per column and
        // writes the O3 row in a row group of its own. The row at 02:30 merges into row group 0 and
        // decodes every null chunk through the _pm decoder; the top (4) ends past the prefix of rows
        // 1..3 and is materialized: the types with NULL read NULL in rows 1..4, the others 0/false
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createEveryTypeTables(4);
            insertEveryTypeO3("2024-01-01T23:00:00.000000Z");
            insertEveryTypeO3("2024-01-01T02:30:00.000000Z");
            assertPtMatchesTw();
            assertEveryTypeNullCounts(4, 2);
            assertQuery("SELECT v, cbool, cbyte, cshort, cchar FROM pt WHERE ts IN '" + O3_DAY + "' ORDER BY ts")
                    .noLeakCheck()
                    .returns("""
                            v\tcbool\tcbyte\tcshort\tcchar
                            1\tfalse\t0\t0\t
                            2\tfalse\t0\t0\t
                            3\tfalse\t0\t0\t
                            50\ttrue\t9\t999\tq
                            4\tfalse\t0\t0\t
                            50\ttrue\t9\t999\tq
                            """);
        });
    }

    @Test
    public void testAbsentColumnsOfEveryTypeAppendRewriteWithPartialRowGroupReadNull() throws Exception {
        // 9 rows in row groups of 4, 4 and 1
        assertAbsentColumnsOfEveryTypeReadNull(9);
    }

    @Test
    public void testAppendInPlaceKeepsTop() throws Exception {
        assertShape(4, "2024-01-01T23:00:00.000000Z", true);
    }

    @Test
    public void testAppendRewriteKeepsTop() throws Exception {
        // a single row group forces the rewrite
        assertShape(100, "2024-01-01T23:00:00.000000Z", true);
    }

    @Test
    public void testBoundaryO3AtTopRowKeepsTop() throws Exception {
        // a non-dedup row at the timestamp of the first row after the top goes after it: rows 1..3
        // keep their position, the top (2) is inside that prefix
        assertShape(4, "2024-01-01T02:00:00.000000Z", true);
    }

    @Test
    public void testBoundaryO3JustAfterTopRowKeepsTop() throws Exception {
        assertShape(4, "2024-01-01T02:00:00.000001Z", true);
    }

    @Test
    public void testBoundaryO3JustBeforeLastTopRowMaterializesTop() throws Exception {
        // the O3 row lands before row 2 (the last row of top 2): the prefix is row 1 alone, so
        // the top extends past the prefix and both native and parquet materialize it as 0/false
        assertShape(4, "2024-01-01T00:59:59.999999Z", false);
    }

    @Test
    public void testBoundaryO3JustBeforeTopRowKeepsTop() throws Exception {
        // the O3 row lands after row 2 and before row 3: rows 1, 2 keep their position, so
        // top 2 fits within the prefix and both native and parquet keep it
        assertShape(4, "2024-01-01T01:59:59.999999Z", true);
    }

    @Test
    public void testDedupSkipAllDroppedKeepsTop() throws Exception {
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP SKIP KEYS(ts)");
            // a duplicate of row 6: the dedup drops it, the file stays as it is
            for (String t : tables()) {
                execute("INSERT INTO " + t + " (v, ts) VALUES (6, '2024-01-01T05:00:00.000000Z')");
            }
            drainWalQueue();
            assertReaders(topRows(8, 2, -1, null, true));
        });
    }

    @Test
    public void testDedupSkipDroppedAtMaxThenAppendKeepsTop() throws Exception {
        // top 7, the duplicate of row 8 (07:00) sits on the partition max: it still counts among the
        // O3 rows at or below the max, all dropped, and the row at 23:00 appends. A merge would keep
        // rows 1..7 in place, which ends the top with the prefix; the append keeps it
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP SKIP KEYS(ts)", 7);
            insertO3Rows(o3Row(8, "2024-01-01T07:00:00.000000Z"), o3Row(50, "2024-01-01T23:00:00.000000Z"));
            assertReaders(topRows(8, 7, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupSkipDroppedInLastRowGroupThenAppendKeepsTop() throws Exception {
        // 10 rows in row groups of 4, 4 and 2, top 9: one MERGE of the last row group takes the
        // duplicate of row 10 (09:00), which the dedup drops, and the row at 23:00, which it keeps.
        // The merge writes rows, and its own duplicate is the only O3 row at or below the max
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP SKIP KEYS(ts)", 9, 10, -1);
            insertO3Rows(o3Row(10, "2024-01-01T09:00:00.000000Z"), o3Row(50, "2024-01-01T23:00:00.000000Z"));
            assertReaders(topRows(10, 9, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupSkipDroppedThenAppendAbsentColumnKeepsTop() throws Exception {
        // c1..c3 are absent from the parquet file (top 8): the duplicate of row 4 is dropped, the row
        // at 23:00 rewrites the file with the new schema; every old row reads NULL
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createAbsentColumnTables("", " DEDUP SKIP KEYS(ts)");
            insertO3Rows(o3Row(4, "2024-01-01T03:00:00.000000Z"), o3Row(50, "2024-01-01T23:00:00.000000Z"));
            assertReaders(topRows(8, 8, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupSkipDroppedThenAppendIntoPartialRowGroupKeepsTop() throws Exception {
        // 10 rows in row groups of 4, 4 and 2, top 9: the duplicate of row 6 is dropped, the row at
        // 23:00 merges into the partial last row group, past its max
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP SKIP KEYS(ts)", 9, 10, -1);
            insertO3Rows(o3Row(6, "2024-01-01T05:00:00.000000Z"), o3Row(50, "2024-01-01T23:00:00.000000Z"));
            assertReaders(topRows(10, 9, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupSkipDroppedThenAppendKeepsTop() throws Exception {
        // top 6, the duplicate of row 4 (03:00) is dropped and the row at 23:00 lands after the partition:
        // native turns the commit into an append, which keeps the top, and so does the parquet update
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP SKIP KEYS(ts)", 6);
            insertO3Rows(o3Row(4, "2024-01-01T03:00:00.000000Z"), o3Row(50, "2024-01-01T23:00:00.000000Z"));
            assertReaders(topRows(8, 6, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupSkipDroppedThenAppendRewriteKeepsTop() throws Exception {
        // ci changed type: the rewrite opens at the row group of the row at 23:00 and first copies row
        // groups 0 and 1 through the materializer, which keeps the top rows
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP SKIP KEYS(ts)", 6);
            changeControlColumnType();
            insertO3Rows(o3Row(4, "2024-01-01T03:00:00.000000Z"), o3Row(50, "2024-01-01T23:00:00.000000Z"));
            assertReaders(topRows(8, 6, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupSkipDroppedThenAppendSurvivesReopen() throws Exception {
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP SKIP KEYS(ts)", 6);
            insertO3Rows(o3Row(4, "2024-01-01T03:00:00.000000Z"), o3Row(50, "2024-01-01T23:00:00.000000Z"));
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            insertO3("2024-01-01T23:30:00.000000Z");
            final List<Row> expected = topRows(8, 6, -1, "2024-01-01T23:00:00.000000Z", true);
            expected.add(new Row(50, "2024-01-01T23:30:00.000000Z", Kind.O3));
            assertReaders(expected);
        });
    }

    @Test
    public void testDedupSkipDroppedThenAppendTwoPartitionsKeepOwnTops() throws Exception {
        // 2024-01-01 and 2024-01-02 hold rows 1..8 with top 3 each. One commit drops a duplicate in
        // each: 2024-01-01 then appends at 23:00 and keeps its top, 2024-01-02 merges a row at 02:30
        // after the duplicate of row 2 and materializes its top, as native does
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            for (String t : tables()) {
                createBaseTable(t, " DEDUP SKIP KEYS(ts)");
                execute("INSERT INTO " + t + " (v, ts) VALUES " + rowsNoValue(1, 3) + ", "
                        + rowsNoValue(1, 3).replace(O3_DAY, "2024-01-02"));
                addColumns(t);
                final StringBuilder sql = new StringBuilder("INSERT INTO " + t + " (v, ts, c1, c2, c3) VALUES ");
                for (String day : new String[]{O3_DAY, "2024-01-02"}) {
                    for (int v = 4; v <= 8; v++) {
                        if (sql.charAt(sql.length() - 1) == ')') {
                            sql.append(", ");
                        }
                        final String literal = literalOf(v);
                        sql.append('(').append(v).append(", '").append(tsOf(v).replace(O3_DAY, day)).append("', ")
                                .append(literal).append(", ").append(literal).append(", ").append(literal).append(')');
                    }
                }
                execute(sql.toString());
                execute("INSERT INTO " + t + " (v, ts) VALUES (100, '2024-01-03T00:00:00.000000Z')");
            }
            drainWalQueue();
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            drainWalQueue();
            insertO3Rows(
                    o3Row(4, "2024-01-01T03:00:00.000000Z"),
                    o3Row(50, "2024-01-01T23:00:00.000000Z"),
                    o3Row(2, "2024-01-02T01:00:00.000000Z"),
                    o3Row(50, "2024-01-02T02:30:00.000000Z")
            );
            final List<Row> expectedDay2 = topRows(8, 3, -1, null, false);
            expectedDay2.add(3, new Row(50, "2024-01-02T02:30:00.000000Z", Kind.O3));
            assertReaders(
                    true,
                    new String[]{"2024-01-01", "2024-01-02"},
                    List.of(topRows(8, 3, -1, "2024-01-01T23:00:00.000000Z", true), expectedDay2)
            );
        });
    }

    @Test
    public void testDedupSkipDroppedThenMergeMaterializesTop() throws Exception {
        // top 3, the duplicate of row 2 (01:00) is dropped, but the row at 02:30 merges into row group 0:
        // native merges with the prefix of row 1 and materializes the top, the row at 23:00 does not
        // turn the commit into an append. The top stays inside the merged row group
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP SKIP KEYS(ts)", 3);
            insertO3Rows(
                    o3Row(2, "2024-01-01T01:00:00.000000Z"),
                    o3Row(50, "2024-01-01T02:30:00.000000Z"),
                    o3Row(50, "2024-01-01T23:00:00.000000Z")
            );
            final List<Row> expected = topRows(8, 3, -1, "2024-01-01T02:30:00.000000Z", false);
            expected.add(new Row(50, "2024-01-01T23:00:00.000000Z", Kind.O3));
            assertReaders(expected);
        });
    }

    @Test
    public void testDedupSkipNewKeyAtStoredTimestampMaterializesTop() throws Exception {
        // KEYS(ts, v): the O3 row at 01:00 has another v than row 2, so the dedup keeps it and native
        // merges with the prefix of row 1, which materializes the top (3), although the row at 23:00
        // lands after the partition
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP SKIP KEYS(ts, v)", 3);
            insertO3Rows(o3Row(50, "2024-01-01T01:00:00.000000Z"), o3Row(50, "2024-01-01T23:00:00.000000Z"));
            final List<Row> expected = topRows(8, 3, -1, "2024-01-01T01:00:00.000000Z", false);
            expected.add(new Row(50, "2024-01-01T23:00:00.000000Z", Kind.O3));
            assertReaders(expected);
        });
    }

    @Test
    public void testDedupSkipNewRowJustAfterMaxKeepsTop() throws Exception {
        // the duplicate of row 4 is dropped, the new row lands one microsecond after the partition max
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP SKIP KEYS(ts)", 6);
            insertO3Rows(o3Row(4, "2024-01-01T03:00:00.000000Z"), o3Row(50, "2024-01-01T07:00:00.000001Z"));
            assertReaders(topRows(8, 6, -1, "2024-01-01T07:00:00.000001Z", true));
        });
    }

    @Test
    public void testDedupSkipPartlyDroppedKeepsTop() throws Exception {
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP SKIP KEYS(ts)");
            // the duplicate of row 6 is dropped, the row at 23:00 is new: rows 1..5 keep their position
            for (String t : tables()) {
                execute("INSERT INTO " + t + " (v, ts, c1, c2, c3) VALUES (6, '2024-01-01T05:00:00.000000Z', "
                        + o3Literal() + ", " + o3Literal() + ", " + o3Literal() + "), "
                        + "(50, '2024-01-01T23:00:00.000000Z', " + o3Literal() + ", " + o3Literal() + ", " + o3Literal() + ")");
            }
            drainWalQueue();
            assertReaders(topRows(8, 2, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupSkipRewriteDroppedFirstMergeKeepsTop() throws Exception {
        // ci changed type: the commit rewrites the partition through the row group materializer. The
        // duplicate of row 4 (row group 0) is dropped, the row at 05:30 merges into row group 1: the
        // output opens at the second merge and first copies row group 0, which keeps its top rows
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP SKIP KEYS(ts)");
            changeControlColumnType();
            for (String t : tables()) {
                execute("INSERT INTO " + t + " (v, ts, c1, c2, c3) VALUES "
                        + "(4, '2024-01-01T03:00:00.000000Z', " + o3Literal() + ", " + o3Literal() + ", " + o3Literal() + "), "
                        + "(50, '2024-01-01T05:30:00.000000Z', " + o3Literal() + ", " + o3Literal() + ", " + o3Literal() + ")");
            }
            drainWalQueue();
            assertReaders(topRows(8, 2, -1, "2024-01-01T05:30:00.000000Z", true));
        });
    }

    @Test
    public void testDedupSkipRewriteDroppedLaterMergeKeepsTop() throws Exception {
        // the row at 02:30 merges into row group 0 after the top and opens the rewrite, the duplicate
        // of row 6 (row group 1) is dropped: the rewrite copies row group 1 as it is
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP SKIP KEYS(ts)");
            changeControlColumnType();
            for (String t : tables()) {
                execute("INSERT INTO " + t + " (v, ts, c1, c2, c3) VALUES "
                        + "(50, '2024-01-01T02:30:00.000000Z', " + o3Literal() + ", " + o3Literal() + ", " + o3Literal() + "), "
                        + "(6, '2024-01-01T05:00:00.000000Z', " + o3Literal() + ", " + o3Literal() + ", " + o3Literal() + ")");
            }
            drainWalQueue();
            assertReaders(topRows(8, 2, -1, "2024-01-01T02:30:00.000000Z", true));
        });
    }

    @Test
    public void testDedupSkipRewriteCopiesTwoRowGroupsKeepsTop() throws Exception {
        // 12 rows, top 6 runs from row group 0 into row group 1, ci changed type: the new row at 09:30
        // merges into row group 2 and opens the rewrite, which first copies row groups 0 and 1 through
        // the materializer. Row group 1 starts at row 5: rows 5, 6 keep the top, rows 7, 8 their values.
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP SKIP KEYS(ts)", 6, 12, -1);
            changeControlColumnType();
            insertO3("2024-01-01T09:30:00.000000Z");
            assertReaders(topRows(12, 6, -1, "2024-01-01T09:30:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertChangedCoalescedTieMaterializesTop() throws Exception {
        // KEYS(ts, v), top 4, row 5 shares the timestamp of row 4 (03:00) across the boundary of row groups 0 and
        // 1: the change of row 5 merges both row groups as one run, which forces a rewrite. The merge takes over
        // what the identity check decoded of the run, each column once, and materializes the top, as native does
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables("", 4, 8, 5);
            for (String t : tables()) {
                execute("ALTER TABLE " + t + " DEDUP ENABLE UPSERT KEYS(ts, v)");
            }
            drainWalQueue();
            assertMergeDecodedColumns(9, rowOf(5, tsOf(4), o3Literal(), "5", "'5'", "#s", "5.5m"));
            final List<Row> expected = topRows(8, 4, -1, null, false);
            expected.set(4, new Row(5, tsOf(4), Kind.O3));
            assertReaders(expected);
        });
    }

    @Test
    public void testDedupUpsertChangedColumnAtTopKeepsTop() throws Exception {
        // top 6, row 7 resent with one column changed and a row at 23:00: the prefix is rows 1..6,
        // so the top fits within the prefix and stays while row 7 takes the new value
        Assume.assumeTrue(isWal);
        setInPlaceProperties(8);
        final String[][] cases = {
                // the changed row 7, the row it reads as, expected ci, cv, cg, cd
                {rowOf(13, tsOf(7), literalOf(7), "7", "'7'", "#s", "7.5m"), "13", "VALUE", "7", "7", "s", "7.5"},
                {rowOf(7, tsOf(7), literalOf(7), "70", "'7'", "#s", "7.5m"), "7", "VALUE", "70", "7", "s", "7.5"},
                {rowOf(7, tsOf(7), literalOf(7), "7", "'70'", "#s", "7.5m"), "7", "VALUE", "7", "70", "s", "7.5"},
                {rowOf(7, tsOf(7), literalOf(7), "7", "'7'", "#u", "7.5m"), "7", "VALUE", "7", "7", "u", "7.5"},
                {rowOf(7, tsOf(7), literalOf(7), "7", "'7'", "#s", "8.5m"), "7", "VALUE", "7", "7", "s", "8.5"},
                {rowOf(7, tsOf(7), o3Literal(), "7", "'7'", "#s", "7.5m"), "7", "O3", "7", "7", "s", "7.5"},
        };
        assertMemoryLeak(() -> {
            for (String[] c : cases) {
                createShapeTables(" DEDUP UPSERT KEYS(ts)", 6);
                insertUpsertRows(c[0], newRow("2024-01-01T23:00:00.000000Z"));
                final List<Row> expected = topRows(8, 6, -1, "2024-01-01T23:00:00.000000Z", true);
                expected.set(6, new Row(Integer.parseInt(c[1]), tsOf(7), Kind.valueOf(c[2])));
                assertReaders(expected);
                assertKeptTopNullCount(6);
                assertQuery("SELECT ci, cv, cg, cd FROM pt WHERE ts = '" + tsOf(7) + "'")
                        .noLeakCheck()
                        .returns("ci\tcv\tcg\tcd\n" + c[3] + "\t" + c[4] + "\t" + c[5] + "\t" + c[6] + "\n");
                dropTables();
            }
        });
    }

    @Test
    public void testDedupUpsertChangedColumnMaterializesTop() throws Exception {
        // top 6, row 2 resent identically and row 7 resent with one column changed, plus a row at 23:00:
        // native compares the changed column on row 7, finds a difference and merges with the prefix of
        // row 1 (strictly below top 6), so the top rows read 0/false. The cases cover the comparer of
        // INT v, INT, VARCHAR, GEOHASH(1c), DECIMAL(2,1) and the tested type. Row 7 with v = 13 has the
        // same values as row 7, see literalOf(). The tests that materialize a top use a single row group
        // of 8 rows: the merge writes every row of the top
        Assume.assumeTrue(isWal);
        setInPlaceProperties(8);
        final String[][] cases = {
                // the changed row 7, the row it reads as
                {rowOf(13, tsOf(7), literalOf(7), "7", "'7'", "#s", "7.5m"), "13", "VALUE"},
                {rowOf(7, tsOf(7), literalOf(7), "70", "'7'", "#s", "7.5m"), "7", "VALUE"},
                {rowOf(7, tsOf(7), literalOf(7), "7", "'70'", "#s", "7.5m"), "7", "VALUE"},
                {rowOf(7, tsOf(7), literalOf(7), "7", "'7'", "#u", "7.5m"), "7", "VALUE"},
                {rowOf(7, tsOf(7), literalOf(7), "7", "'7'", "#s", "8.5m"), "7", "VALUE"},
                {rowOf(7, tsOf(7), o3Literal(), "7", "'7'", "#s", "7.5m"), "7", "O3"},
        };
        assertMemoryLeak(() -> {
            for (String[] c : cases) {
                createShapeTables(" DEDUP UPSERT KEYS(ts)", 6);
                insertUpsertRows(storedRow(2, 6), c[0], newRow("2024-01-01T23:00:00.000000Z"));
                final List<Row> expected = topRows(8, 6, -1, "2024-01-01T23:00:00.000000Z", false);
                expected.set(6, new Row(Integer.parseInt(c[1]), tsOf(7), Kind.valueOf(c[2])));
                assertReaders(expected);
                assertMaterializedTopColumnTopZero();
                dropTables();
            }
        });
    }

    @Test
    public void testDedupUpsertChangedEveryTypeInSecondRowGroupMatchesNative() throws Exception {
        // rows 1..8 hold a value in a column of every type, in row groups of 4, updated in place. Row 6 in row
        // group 1 changes: with KEYS(ts) every other column of the row turns NULL, the merge takes over every
        // column that the identity check decoded. With KEYS(ts, csym, cvarchar) every column but the keys turns
        // NULL, the same, or the VARCHAR key changes, which makes the row new: the merge takes over the keys that
        // the check decoded and decodes the other columns. The test does not depend on the parameters, it runs once
        assumeWalOnce();
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            assertEveryTypeRow6Upsert("ts", false);
            assertEveryTypeRow6Upsert("ts, csym, cvarchar", false);
            assertEveryTypeRow6Upsert("ts, csym, cvarchar", true);
        });
    }

    @Test
    public void testDedupUpsertChangedFailureThenRetryKeepsTop() throws Exception {
        // top 2, row 7 in row group 1 changes: the identity check leaves what it decoded of row group 1 to the
        // merge, then the commit fails before the merge: the in-place update or the rewrite (the parquet file lacks
        // the column added after the conversion) fails to open data.parquet, or its first write fails, the copy of
        // row group 0 in a rewrite. Nothing that the check decoded leaks. Once the table resumes, the commit applies.
        // The same with 12 rows, the replay of row 6 and the change of row 11: the check leaves what it decoded of
        // row group 2 to the merge, which leaves row group 1 as stored, a copy in a rewrite
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        final AtomicBoolean isFailing = new AtomicBoolean();
        final AtomicBoolean isWriteFailure = new AtomicBoolean();
        ff = newParquetOpenFailureFacade(isFailing, isWriteFailure);
        // the rows of the partition, the commit, the row it changes
        final Object[][] commits = {
                {8, new String[]{newRow(tsOf(7))}, 7},
                {12, new String[]{storedRow(6, 2), newRow(tsOf(11))}, 11},
        };
        assertMemoryLeak(ff, () -> {
            for (Object[] commit : commits) {
                final int rowCount = (int) commit[0];
                assertFailedCommitThenRetry(
                        isFailing,
                        isWriteFailure,
                        rowCount,
                        (String[]) commit[1],
                        topRows(rowCount, 2, (int) commit[2], null, true)
                );
            }
        });
    }

    @Test
    public void testDedupUpsertChangedInLastRowGroupThenAppendKeepsTop() throws Exception {
        // 10 rows in row groups of 4, 4 and 2, top 2: one merge of the last row group takes the change of row 10
        // and the row at 23:00, past the partition max. The merge takes over what the identity check decoded, each
        // column once
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 10, -1);
            assertMergeDecodedColumns(9, newRow(tsOf(10)), newRow("2024-01-01T23:00:00.000000Z"));
            assertReaders(topRows(10, 2, 10, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertChangedInSecondRowGroupAbsentColumnRewriteKeepsTop() throws Exception {
        // top 2, the parquet file lacks the column added after the conversion: the change of row 7 rewrites the
        // partition, which copies row group 0 with a null chunk for the column, then merges row group 1 from what
        // the identity check decoded, each column once
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)");
            for (String t : tables()) {
                execute("ALTER TABLE " + t + " ADD COLUMN extra INT");
            }
            drainWalQueue();
            assertMergeDecodedColumns(9, newRow(tsOf(7)));
            assertReaders(topRows(8, 2, 7, null, true));
        });
    }

    @Test
    public void testDedupUpsertChangedInSecondRowGroupMaterializedRewriteKeepsTop() throws Exception {
        // top 2, ci changed type: the change of row 7 rewrites the partition, which copies row group 0 through the
        // materializer. The materializer decodes into the buffers that hold the columns that the identity check
        // decoded past the keys, so the merge of row group 1 decodes it again
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)");
            changeControlColumnType();
            assertMergeDecodedColumns(18, newRow(tsOf(7)));
            assertReaders(topRows(8, 2, 7, null, true));
        });
    }

    @Test
    public void testDedupUpsertChangedInSecondRowGroupKeepsTop() throws Exception {
        // top 2, row 7 in row group 1 changes: the in-place merge of row group 1 takes over what the identity check
        // decoded, each column once
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)");
            assertMergeDecodedColumns(9, newRow(tsOf(7)));
            assertReaders(topRows(8, 2, 7, null, true));
        });
    }

    @Test
    public void testDedupUpsertChangedInTwoPartitionsKeepsTop() throws Exception {
        // 2024-01-01 (rows 1..8, top 2) and 2024-01-02 (row 99) are parquet partitions. One commit changes row 7
        // and row 99: the merge of each partition takes over what its own identity check decoded, each column once
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)");
            for (String t : tables()) {
                execute("INSERT INTO " + t + " (v, ts) VALUES (100, '2024-01-03T00:00:00.000000Z')");
            }
            drainWalQueue();
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
            drainWalQueue();
            assertMergeDecodedColumns(18, newRow(tsOf(7)), newRow("2024-01-02T00:00:00.000000Z"));
            assertReaders(
                    true,
                    new String[]{O3_DAY, "2024-01-02"},
                    List.of(topRows(8, 2, 7, null, true), List.of(new Row(50, "2024-01-02T00:00:00.000000Z", Kind.O3)))
            );
        });
    }

    @Test
    public void testDedupUpsertCommitDuplicatesLastChangedMaterializesTop() throws Exception {
        // KEYS(ts): the commit holds row 4 as stored, then row 4 with v = 44. The dedup of the commit keeps
        // the last copy, which changes row 4: native merges with the prefix of rows 1..3 and materializes
        // the top (6)
        Assume.assumeTrue(isWal);
        setInPlaceProperties(8);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 6);
            insertUpsertRows(
                    storedRow(4, 6),
                    rowOf(44, tsOf(4), "NULL", "NULL", "NULL", "NULL", "NULL"),
                    newRow("2024-01-01T23:00:00.000000Z")
            );
            final List<Row> expected = topRows(8, 6, -1, "2024-01-01T23:00:00.000000Z", false);
            expected.set(3, new Row(44, tsOf(4), Kind.ZERO));
            assertReaders(expected);
        });
    }

    @Test
    public void testDedupUpsertCommitDuplicatesLastIdenticalKeepsTop() throws Exception {
        // KEYS(ts): the commit holds row 4 with v = 44, then row 4 as stored. The dedup of the commit keeps
        // the last copy, which replays row 4 unchanged: native appends the row at 23:00 and keeps the top
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 6);
            insertUpsertRows(
                    rowOf(44, tsOf(4), "NULL", "NULL", "NULL", "NULL", "NULL"),
                    storedRow(4, 6),
                    newRow("2024-01-01T23:00:00.000000Z")
            );
            assertReaders(topRows(8, 6, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalAtMaxThenAppendKeepsTop() throws Exception {
        // top 7, row 8 (07:00) sits on the partition max: its replay still counts among the O3 rows at or
        // below the max
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 7);
            insertUpsertRows(storedRow(8, 7), newRow("2024-01-01T23:00:00.000000Z"));
            assertReaders(topRows(8, 7, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalBeforeSmallLastRowGroupThenAppendDecodesOnce() throws Exception {
        // row groups of 8, the last one small: the replays of a row of an earlier row group and of the last row, and
        // a row at 23:00 past the max, which the small last row group takes. Every replay passes the identity check,
        // so the commit runs in SKIP mode: the merge loop leaves the earlier row group as stored, without the
        // key-only merge prepare whose dedup would drop the replay, and merges the last one from what the check
        // decoded. The 9 columns of each decode once, and only the last row group is written. With top 2 the earlier
        // row group, rows 9..16, holds no NULL; with top 6 it is row group 0, which holds the top rows
        Assume.assumeTrue(isWal);
        setInPlaceProperties(8);
        // the top, the row count and the replayed row of the earlier row group
        final int[][] shapes = {{2, 17, 12}, {6, 9, 3}};
        assertMemoryLeak(() -> {
            for (int[] shape : shapes) {
                final int top = shape[0];
                final int rowCount = shape[1];
                createShapeTables(" DEDUP UPSERT KEYS(ts)", top, rowCount, -1);
                assertDecodedColumnsAndWrittenRows(
                        18,
                        2,
                        storedRow(shape[2], top),
                        storedRow(rowCount, top),
                        newRow("2024-01-01T23:00:00.000000Z")
                );
                assertReaders(topRows(rowCount, top, -1, "2024-01-01T23:00:00.000000Z", true));
                dropTables();
            }
        });
    }

    @Test
    public void testDedupUpsertIdenticalCoalescedTieInSmallLastRowGroupThenAppendKeepsTop() throws Exception {
        // KEYS(ts, v), top 2, 9 rows in row groups of 8 and 1, row 9 shares the timestamp of row 8 (07:00) across
        // their boundary: the replay of rows 8 and 9 merges both row groups as one run, which forces a rewrite, and
        // the small row group 1 also takes the row at 23:00 past the max. The replay passes the identity check, and
        // the run writes the new row: the merge loop merges the run from what the check decoded, its 9 columns decode
        // once. The dedup turns on after the rows exist, see testDedupUpsertIdenticalCoalescedTieThenAppendKeepsTop
        Assume.assumeTrue(isWal);
        setInPlaceProperties(8);
        assertMemoryLeak(() -> {
            createShapeTables("", 2, 9, 9);
            for (String t : tables()) {
                execute("ALTER TABLE " + t + " DEDUP ENABLE UPSERT KEYS(ts, v)");
            }
            drainWalQueue();
            assertDecodedColumnsAndWrittenRows(
                    9,
                    10,
                    storedRow(8, 2),
                    rowOf(9, tsOf(8), literalOf(9), "9", "'9'", "#s", "9.5m"),
                    newRow("2024-01-01T23:00:00.000000Z")
            );
            final List<Row> expected = topRows(9, 2, -1, "2024-01-01T23:00:00.000000Z", true);
            expected.set(8, new Row(9, tsOf(8), Kind.VALUE));
            assertReaders(expected);
        });
    }

    @Test
    public void testDedupUpsertIdenticalCoalescedTieThenAppendKeepsTop() throws Exception {
        // KEYS(ts, v), top 4, row 5 shares the timestamp of row 4 (03:00) across the boundary of row groups
        // 0 and 1: the replay of row 5 merges both row groups as one run, which forces a rewrite. The dedup
        // turns on after the rows exist: the row 5 insert would otherwise merge at 03:00 and materialize the top
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables("", 4, 8, 5);
            for (String t : tables()) {
                execute("ALTER TABLE " + t + " DEDUP ENABLE UPSERT KEYS(ts, v)");
            }
            drainWalQueue();
            insertUpsertRows(
                    rowOf(5, tsOf(4), literalOf(5), "5", "'5'", "#s", "5.5m"),
                    newRow("2024-01-01T23:00:00.000000Z")
            );
            assertReaders(topRows(8, 4, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalEveryTypeInSmallLastRowGroupThenAppendMatchesNative() throws Exception {
        // rows 1..9 hold a value in a column of every type, in row groups of 8 and 1: the replay of row 9 with every
        // value as stored passes the identity check of the small row group 1, which also takes the row at 23:00 past
        // the max, NULL in every column of every type. The merge loop merges row group 1 from what the check decoded:
        // each of the 28 columns decodes once. The test does not depend on the parameters, it runs once
        assumeWalOnce();
        setInPlaceProperties(8);
        assertMemoryLeak(() -> {
            createEveryTypeValueTables(" DEDUP UPSERT KEYS(ts)", 9);
            final StringBuilder columns = new StringBuilder("v, ts");
            final StringBuilder row9 = new StringBuilder("(9, '").append(tsOf(9)).append('\'');
            for (String[] column : EVERY_TYPE_COLUMNS) {
                columns.append(", ").append(column[0]);
                row9.append(", ").append(column[2]);
            }
            final String newRow = "(50, '2024-01-01T23:00:00.000000Z'" + ", NULL".repeat(EVERY_TYPE_COLUMNS.length) + ")";
            assertDecodedColumnsAndWrittenRows(columns.toString(), 28, 2, row9 + ")", newRow);
            assertPtMatchesTw();
        });
    }

    @Test
    public void testDedupUpsertIdenticalEveryTypeThenAppendKeepsTop() throws Exception {
        // rows 1..8 hold a value in a column of every type, BYTE w is added after the conversion (top 8). The
        // replay of row 6 with every value as stored is identical: native appends the row at 23:00 and keeps
        // the top of w. Then, per type, row 6 resent with NULL in place of the value of that column differs:
        // native merges and materializes the top of w. One row group holds the 8 rows, so that the merge writes
        // every row of the top. The test does not depend on the parameters, it runs once
        assumeWalOnce();
        setInPlaceProperties(8);
        assertMemoryLeak(() -> {
            createEveryTypeValueTables();
            insertEveryTypeRow6(null);
            assertByteColumnW(8);
            for (String[] column : EVERY_TYPE_COLUMNS) {
                dropTables();
                createEveryTypeValueTables();
                insertEveryTypeRow6(column[0]);
                assertByteColumnW(0);
            }
        });
    }

    @Test
    public void testDedupUpsertIdenticalInLastRowGroupThenAppendKeepsTop() throws Exception {
        // 10 rows in row groups of 4, 4 and 2, top 9: one MERGE of the last row group takes the replay of
        // row 10 and the row at 23:00, the compare covers the rows of the row group only
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 9, 10, -1);
            insertUpsertRows(storedRow(10, 9), newRow("2024-01-01T23:00:00.000000Z"));
            assertReaders(topRows(10, 9, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalInSmallLastRowGroupThenAppendFailureThenRetryKeepsTop() throws Exception {
        // the commit of testDedupUpsertIdenticalInSmallLastRowGroupThenAppendKeepsTop: the identity check leaves what
        // it decoded of row group 1 to the merge loop, which opens the output of the SKIP commit at the merge of row
        // group 1. The open fails, or the first write, the merge of row group 1 in place or the copy of row group 0 in
        // a rewrite. Nothing that the check decoded leaks. Once the table resumes, the commit applies
        Assume.assumeTrue(isWal);
        setInPlaceProperties(8);
        final AtomicBoolean isFailing = new AtomicBoolean();
        final AtomicBoolean isWriteFailure = new AtomicBoolean();
        ff = newParquetOpenFailureFacade(isFailing, isWriteFailure);
        assertMemoryLeak(ff, () -> assertFailedCommitThenRetry(
                isFailing,
                isWriteFailure,
                9,
                new String[]{storedRow(9, 2), newRow("2024-01-01T23:00:00.000000Z")},
                topRows(9, 2, -1, "2024-01-01T23:00:00.000000Z", true)
        ));
    }

    @Test
    public void testDedupUpsertIdenticalInSmallLastRowGroupThenAppendKeepsTop() throws Exception {
        // 9 rows in row groups of 8 and 1, top 2: one MERGE of the small last row group takes the replay of row 9
        // and the row at 23:00, past the partition max. The replay passes the identity check, but the MERGE writes
        // the row past the max, so the merge loop merges it: the commit appends and keeps the top. The merge loop
        // merges row group 1 from what the check decoded: its 9 columns decode once
        Assume.assumeTrue(isWal);
        setInPlaceProperties(8);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 9, -1);
            assertDecodedColumnsAndWrittenRows(
                    9,
                    2,
                    storedRow(9, 2),
                    newRow("2024-01-01T23:00:00.000000Z")
            );
            assertReaders(topRows(9, 2, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalInSmallLastRowGroupThenAppendMaterializedRewriteKeepsTop() throws Exception {
        // the commit of testDedupUpsertIdenticalInSmallLastRowGroupThenAppendKeepsTop after ci changed type: the
        // rewrite opens at the merge of row group 1 and first copies row group 0 through the materializer, which
        // decodes into the buffers of the columns past the keys, so the merge loop takes nothing that the check
        // decoded of row group 1 and decodes its 9 columns again
        Assume.assumeTrue(isWal);
        setInPlaceProperties(8);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 9, -1);
            changeControlColumnType();
            assertDecodedColumnsAndWrittenRows(
                    18,
                    10,
                    storedRow(9, 2),
                    newRow("2024-01-01T23:00:00.000000Z")
            );
            assertReaders(topRows(9, 2, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalInTwoRowGroupsThenAppendKeepsTop() throws Exception {
        // the replays of row 2 (row group 0) and row 6 (row group 1): two merges, both identical, and the row at
        // 23:00 in a row group of its own. Both row groups hold top rows, NULLs of c1..c3, which the SKIP commit
        // keeps: the merge loop leaves them as stored without the key-only merge prepare whose dedup would drop
        // every O3 row, so the 9 columns of each decode once, in the check, and only the new row is written
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 6);
            assertDecodedColumnsAndWrittenRows(
                    18,
                    1,
                    storedRow(2, 6),
                    storedRow(6, 6),
                    newRow("2024-01-01T23:00:00.000000Z")
            );
            assertReaders(topRows(8, 6, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalNullsEveryTypeThenAppendKeepsTop() throws Exception {
        // the columns of every type are absent from the parquet file (top 8): the replay of row 4 holds NULL
        // in each, as the null buffers of the absent columns do. Native appends the row at 23:00, every column
        // reads NULL in rows 1..8, also the types without NULL after a lazy change to INT. The test does not
        // depend on the parameters, it runs once
        assumeWalOnce();
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createEveryTypeTables(8, " DEDUP UPSERT KEYS(ts)");
            final StringBuilder columns = new StringBuilder("v, ts");
            final StringBuilder values = new StringBuilder("50, '2024-01-01T23:00:00.000000Z'");
            for (String[] column : EVERY_TYPE_COLUMNS) {
                columns.append(", ").append(column[0]);
                values.append(", ").append(column[2]);
            }
            for (String t : tables()) {
                execute("INSERT INTO " + t + " (" + columns + ") VALUES (4, '" + tsOf(4) + "'"
                        + ", NULL".repeat(EVERY_TYPE_COLUMNS.length) + "), (" + values + ")");
            }
            drainWalQueue();
            assertPtMatchesTw();
            assertEveryTypeNullCounts(8, 1);
            for (String t : tables()) {
                for (String column : new String[]{"cbool", "cbyte", "cshort"}) {
                    execute("ALTER TABLE " + t + " ALTER COLUMN " + column + " TYPE INT");
                }
            }
            drainWalQueue();
            assertPtMatchesTw();
            for (String column : new String[]{"cbool", "cbyte", "cshort"}) {
                assertNullCounts(column, 8, 1);
            }
        });
    }

    @Test
    public void testDedupUpsertIdenticalOnlyLeavesPartitionUnchanged() throws Exception {
        // the replay of row 4 into two row groups (update mode): native leaves the partition as it is
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 6);
            assertUpsertLeavesPartitionUnchanged(storedRow(4, 6));
            assertReaders(topRows(8, 6, -1, null, true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalOnlySchemaRewriteLeavesPartitionUnchanged() throws Exception {
        // ci changed type, so a commit that writes rows rewrites the partition: the replay of row 4 writes none
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 6);
            changeControlColumnType();
            assertUpsertLeavesPartitionUnchanged(storedRow(4, 6));
            assertReaders(topRows(8, 6, -1, null, true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalOnlySingleRowGroupLeavesPartitionUnchanged() throws Exception {
        // one row group of 8 rows: a commit that writes rows rewrites the file, the replay of row 4 writes none
        Assume.assumeTrue(isWal);
        setInPlaceProperties(8);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 6);
            assertUpsertLeavesPartitionUnchanged(storedRow(4, 6));
            assertReaders(topRows(8, 6, -1, null, true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalOnlyWithoutNullDecodesRowGroupOnce() throws Exception {
        // top 2, 12 rows in row groups of 4: the replay of row 6 alone passes the identity check of row group 1,
        // which holds no NULL in c1..c3, so the merge loop leaves row group 1 as stored without the key-only merge
        // prepare that a dedup that drops every O3 row takes: its 9 columns decode once, in the check, and the
        // partition stays as it is
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 12, -1);
            final TableToken tableToken = engine.verifyTableName("pt");
            final String partitions = readTxnToString(tableToken, false, true, true, true);
            final Set<String> partitionDirs = listPartitionDirs(tableToken);
            assertDecodedColumnsAndWrittenRows(9, 0, storedRow(6, 2));
            Assert.assertEquals(partitions, readTxnToString(tableToken, false, true, true, true));
            Assert.assertEquals(partitionDirs, listPartitionDirs(tableToken));
            assertChunkNullCounts("c2", "2,0,0");
            assertReaders(topRows(12, 2, -1, null, true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalPastTopThenAppendKeepsTop() throws Exception {
        // the replay of row 7, the first row after the top (6): a merge would keep rows 1..6 in place, which
        // ends the top with the prefix; the append keeps it
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 6);
            insertUpsertRows(storedRow(7, 6), newRow("2024-01-01T23:00:00.000000Z"));
            assertReaders(topRows(8, 6, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalReplayTwiceKeepsTop() throws Exception {
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 6);
            assertUpsertLeavesPartitionUnchanged(storedRow(4, 6));
            assertUpsertLeavesPartitionUnchanged(storedRow(4, 6), storedRow(7, 6));
            assertReaders(topRows(8, 6, -1, null, true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenAppendAbsentColumnKeepsTop() throws Exception {
        // c1..c3 are absent from the parquet file (top 8): the replay of row 4 holds NULL in them, the row at
        // 23:00 rewrites the file with the new schema
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createAbsentColumnTables("", " DEDUP UPSERT KEYS(ts)");
            insertUpsertRows(storedRow(4, 8), newRow("2024-01-01T23:00:00.000000Z"));
            assertReaders(topRows(8, 8, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenAppendIndexedSymbol() throws Exception {
        // indexed SYMBOL s holds 'a' and 'b' in rows 7, 8: the replay of row 7 and the row at 23:00 with s = 'x'
        // append, the index finds the rows of each value, JIT on and off
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            for (String t : tables()) {
                createBaseTable(t, " DEDUP UPSERT KEYS(ts)");
                execute("INSERT INTO " + t + " (v, ts) VALUES " + rowsNoValue(1, 6));
                addColumns(t);
                execute("ALTER TABLE " + t + " ADD COLUMN s SYMBOL INDEX");
                execute("INSERT INTO " + t + " (v, ts, c1, c2, c3, s) VALUES "
                        + "(7, '" + tsOf(7) + "', " + literalOf(7) + ", " + literalOf(7) + ", " + literalOf(7) + ", 'a'), "
                        + "(8, '" + tsOf(8) + "', " + literalOf(8) + ", " + literalOf(8) + ", " + literalOf(8) + ", 'b')");
                execute("INSERT INTO " + t + " (v, ts) VALUES (99, '2024-01-02T00:00:00.000000Z')");
            }
            drainWalQueue();
            convertToParquet();
            for (String t : tables()) {
                execute("INSERT INTO " + t + " (v, ts, c1, c2, c3, s) VALUES "
                        + "(7, '" + tsOf(7) + "', " + literalOf(7) + ", " + literalOf(7) + ", " + literalOf(7) + ", 'a'), "
                        + "(50, '2024-01-01T23:00:00.000000Z', " + o3Literal() + ", " + o3Literal() + ", " + o3Literal() + ", 'x')");
            }
            drainWalQueue();
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                for (String[] symbolRows : new String[][]{{"a", "7"}, {"b", "8"}, {"x", "50"}}) {
                    assertSqlCursors("tw WHERE s = '" + symbolRows[0] + "'", "pt WHERE s = '" + symbolRows[0] + "'");
                    assertQuery("SELECT v FROM pt WHERE s = '" + symbolRows[0] + "'")
                            .noLeakCheck()
                            .returns("v\n" + symbolRows[1] + "\n");
                }
            }
            assertReaders(topRows(8, 6, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenAppendKeepsTop() throws Exception {
        // top 6, the replay of row 4 (03:00) and a row at 23:00 after the partition: native finds the replayed
        // row identical and turns the commit into an append, which keeps the top, and so does the parquet update
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 6);
            insertUpsertRows(storedRow(4, 6), newRow("2024-01-01T23:00:00.000000Z"));
            assertReaders(topRows(8, 6, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenAppendRewriteKeepsTop() throws Exception {
        // ci changed type: the rewrite opens at the row group of the row at 23:00 and first copies row groups
        // 0 and 1 through the materializer, which keeps the top rows
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 6);
            changeControlColumnType();
            insertUpsertRows(storedRow(4, 6), newRow("2024-01-01T23:00:00.000000Z"));
            assertReaders(topRows(8, 6, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenAppendSurvivesReopen() throws Exception {
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 6);
            insertUpsertRows(storedRow(4, 6), newRow("2024-01-01T23:00:00.000000Z"));
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            insertO3("2024-01-01T23:30:00.000000Z");
            final List<Row> expected = topRows(8, 6, -1, "2024-01-01T23:00:00.000000Z", true);
            expected.add(new Row(50, "2024-01-01T23:30:00.000000Z", Kind.O3));
            assertReaders(expected);
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenAppendTwoPartitionsKeepOwnTops() throws Exception {
        // 2024-01-01 and 2024-01-02 hold rows 1..8 with top 3 each. One commit replays row 2 of each:
        // 2024-01-01 then appends at 23:00 and keeps its top, 2024-01-02 also changes row 5, merges with the
        // prefix of row 1 and materializes its top, as native does
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            for (String t : tables()) {
                createBaseTable(t, " DEDUP UPSERT KEYS(ts)");
                execute("INSERT INTO " + t + " (v, ts) VALUES " + rowsNoValue(1, 3) + ", "
                        + rowsNoValue(1, 3).replace(O3_DAY, "2024-01-02"));
                addColumns(t);
                final StringBuilder sql = new StringBuilder("INSERT INTO " + t + " (v, ts, c1, c2, c3) VALUES ");
                for (String day : new String[]{O3_DAY, "2024-01-02"}) {
                    for (int v = 4; v <= 8; v++) {
                        if (sql.charAt(sql.length() - 1) == ')') {
                            sql.append(", ");
                        }
                        final String literal = literalOf(v);
                        sql.append('(').append(v).append(", '").append(tsOf(v).replace(O3_DAY, day)).append("', ")
                                .append(literal).append(", ").append(literal).append(", ").append(literal).append(')');
                    }
                }
                execute(sql.toString());
                execute("INSERT INTO " + t + " (v, ts) VALUES (100, '2024-01-03T00:00:00.000000Z')");
            }
            drainWalQueue();
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            drainWalQueue();
            insertUpsertRows(
                    storedRow(2, 3),
                    newRow("2024-01-01T23:00:00.000000Z"),
                    storedRow(2, 3).replace(O3_DAY, "2024-01-02"),
                    rowOf(5, "2024-01-02T04:00:00.000000Z", o3Literal(), "NULL", "NULL", "NULL", "NULL")
            );
            final List<Row> expectedDay2 = topRows(8, 3, -1, null, false);
            expectedDay2.set(4, new Row(5, "2024-01-02T04:00:00.000000Z", Kind.O3));
            assertReaders(
                    true,
                    new String[]{"2024-01-01", "2024-01-02"},
                    List.of(topRows(8, 3, -1, "2024-01-01T23:00:00.000000Z", true), expectedDay2)
            );
        });
    }

    @Test
    public void testDedupUpsertIdenticalAroundLazyShortNullRewritesRowGroups() throws Exception {
        // top 2, 16 rows, ci changed lazily from INT to SHORT: the file holds INT, and the INT NULL of row 10 in row
        // group 2 reads 0 as SHORT. The replays of row 6 (row group 1) and row 10 (row group 2) pass the identity
        // check, the new row at 13:30 fails the key stage of row group 3. Row group 2 holds a NULL of a column
        // without NULL, which its merge turns into 0, so the merge writes it, and row group 1 before it as well;
        // the check then keeps nothing of row group 3, which the merge prepares after them: 9 + 9 + 1 columns in
        // the check, 27 in the merge
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 16, -1, -1, this::literalOf, this::lazyShortNullCiOf);
            for (String t : tables()) {
                execute("ALTER TABLE " + t + " ALTER COLUMN ci TYPE SHORT");
            }
            drainWalQueue();
            assertChunkNullCounts("ci", "2,0,1,0");
            assertDecodedColumnsAndWrittenRows(
                    46,
                    17,
                    storedRow(6, 2),
                    lazyShortNullRow10(),
                    newRow("2024-01-01T13:30:00.000000Z")
            );
            assertQuery("SELECT v, ci FROM pt WHERE ts IN '" + O3_DAY + "' AND v BETWEEN 9 AND 11")
                    .noLeakCheck()
                    .returns("""
                            v\tci
                            9\t9
                            10\t0
                            11\t11
                            """);
            assertMatchesTwin();
        });
    }

    @Test
    public void testDedupUpsertIdenticalCoalescedTieAroundLazyShortNullRewritesRun() throws Exception {
        // KEYS(ts, v), top 2, 16 rows, row 9 shares the timestamp of row 8 (07:00) across the boundary of row groups 1
        // and 2, ci changed lazily from INT to SHORT: the file holds INT, and the INT NULL of row 10 in row group 2,
        // the last row group of the run, reads 0 as SHORT. The replay of rows 8 and 9 merges both row groups as one
        // run and passes the identity check, the change of row 15 fails the check of row group 3. The run holds a
        // NULL of a column without NULL in its second row group, which its merge turns into 0, so the merge writes
        // the run; the check then keeps nothing of row group 3, which the merge prepares after it: 9 + 9 columns in
        // the check, 9 + 9 in the merge. The commit rewrites the partition, every row of it
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            final String row9 = rowOf(9, tsOf(8), literalOf(9), "9", "'9'", "#s", "9.5m");
            createShapeTables("", 2, 16, 9, 9, this::literalOf, this::lazyShortNullCiOf);
            for (String t : tables()) {
                execute("ALTER TABLE " + t + " DEDUP ENABLE UPSERT KEYS(ts, v)");
                execute("ALTER TABLE " + t + " ALTER COLUMN ci TYPE SHORT");
            }
            drainWalQueue();
            assertChunkNullCounts("ci", "2,0,1,0");
            assertDecodedColumnsAndWrittenRows(
                    36,
                    16,
                    storedRow(8, 2),
                    row9,
                    rowOf(15, tsOf(15), o3Literal(), "50", "'50'", "#s", "5.5m")
            );
            assertQuery("SELECT v, ci FROM pt WHERE ts IN '" + O3_DAY + "' AND v BETWEEN 8 AND 11 ORDER BY v")
                    .noLeakCheck()
                    .returns("""
                            v\tci
                            8\t8
                            9\t9
                            10\t0
                            11\t11
                            """);
            assertMatchesTwin();
        });
    }

    @Test
    public void testDedupUpsertIdenticalCoalescedTieThenChangedLeavesRunUnchanged() throws Exception {
        // KEYS(ts, v), top 2, 16 rows, row 9 shares the timestamp of row 8 (07:00) across the boundary of row groups 1
        // and 2: the replay of rows 8 and 9 merges both row groups as one run, which forces a rewrite, and passes the
        // identity check; the change of row 15 fails the check of row group 3. The rewrite copies the run as stored
        // and merges row group 3 from what the check decoded: 9 columns for the run, 9 for row group 3
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables("", 2, 16, 9, 9);
            for (String t : tables()) {
                execute("ALTER TABLE " + t + " DEDUP ENABLE UPSERT KEYS(ts, v)");
            }
            drainWalQueue();
            assertDecodedColumnsAndWrittenRows(
                    18,
                    16,
                    storedRow(8, 2),
                    rowOf(9, tsOf(8), literalOf(9), "9", "'9'", "#s", "9.5m"),
                    rowOf(15, tsOf(15), o3Literal(), "50", "'50'", "#s", "5.5m")
            );
            final List<Row> expected = topRows(16, 2, -1, null, true);
            expected.set(8, new Row(9, tsOf(8), Kind.VALUE));
            expected.set(14, new Row(15, tsOf(15), Kind.O3));
            assertReaders(expected);
        });
    }

    @Test
    public void testDedupUpsertIdenticalExtremesThenChangedLeavesRowGroupUnchanged() throws Exception {
        // top 2, 12 rows, c1..c3 of rows 5..8 hold the smallest and largest value of the type, then 0 and 1 (CHAR:
        // the smallest printable, the largest, 'a' and 'z'): their replay passes the identity check of row group 1,
        // which holds no NULL, and the update leaves it in place; the change of row 11 fails the check of row group
        // 2, which the merge takes over
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 12, -1, -1, v -> v >= 5 && v <= 8 ? extremeLiteral(v - 5) : literalOf(v), Integer::toString);
            final String[] rows = new String[5];
            for (int v = 5; v <= 8; v++) {
                rows[v - 5] = rowOf(v, tsOf(v), extremeLiteral(v - 5), Integer.toString(v), "'" + v + "'", "#s", v % 10 + ".5m");
            }
            rows[4] = newRow(tsOf(11));
            assertDecodedColumnsAndWrittenRows(18, 4, rows);
            final StringSink expected = new StringSink();
            expected.put("v\tc1\n");
            for (int v = 5; v <= 8; v++) {
                expected.put(v).put('\t').put(extremeText(v - 5)).put('\n');
            }
            assertQuery("SELECT v, c1 FROM pt WHERE ts IN '" + O3_DAY + "' AND v BETWEEN 5 AND 8")
                    .noLeakCheck()
                    .returns(expected.toString());
            assertMatchesTwin();
        });
    }

    @Test
    public void testDedupUpsertIdenticalKeptTopFailureThenRetryKeepsTop() throws Exception {
        // top 2 that the parquet file records, 12 rows: the replay of row 4 in row group 0, whose NULLs are the rows of
        // the kept top, and the change of row 11: the identity check keeps what it decoded of row group 2 while the job asks the partition
        // updater about row group 0, and the commit fails as the output opens or at its first write, the merge of
        // row group 2 in place or the copy of row group 0 in a rewrite. Nothing that the check decoded leaks. Once
        // the table resumes, the commit applies
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        final AtomicBoolean isFailing = new AtomicBoolean();
        final AtomicBoolean isWriteFailure = new AtomicBoolean();
        ff = newParquetOpenFailureFacade(isFailing, isWriteFailure);
        assertMemoryLeak(ff, () -> assertFailedCommitThenRetry(
                isFailing,
                isWriteFailure,
                12,
                new String[]{storedRow(4, 2), newRow(tsOf(11))},
                topRows(12, 2, 11, null, true),
                true
        ));
    }

    @Test
    public void testDedupUpsertIdenticalKeptTopFirstMergeLeavesRowGroupUnchanged() throws Exception {
        // top 2 that the parquet file records, 12 rows: the replays of row 4 (row group 0, which holds the top rows 1,
        // 2) and row 6 (row group 1) pass the identity check, the change of row 11 fails the check of row group 2. The
        // top ends inside the prefix of rows 1..3 and stays: the NULLs of c1..c3 in row group 0 are its rows, which a
        // merge writes as NULLs, so the update leaves row groups 0 and 1 in place, and merges row group 2 from what
        // the check decoded: 3 x 9 columns in the check, none in the merge. CHAR, whose NULL a merge keeps, leaves row
        // groups 0 and 1 in place without asking the partition updater. testDedupUpsertIdenticalKeptTopFirstMergeRewritesRowGroup
        // erases the top that the file records, as the O3 merge of QuestDB 10.0.1 and older did, and the merge rewrites
        // row group 0
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createFileTopShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 12);
            assertDecodedColumnsAndWrittenRows(
                    27,
                    4,
                    storedRow(4, 2),
                    storedRow(6, 2),
                    newRow(tsOf(11))
            );
            assertChunkNullCounts("c2", "2,0,0");
            assertReaders(topRows(12, 2, 11, null, true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalKeptTopFirstMergeRewritesRowGroup() throws Exception {
        // top 2, 12 rows, in a file that records no top, as the O3 merge of QuestDB 10.0.1 and older left it (see
        // eraseFileColumnTops()): the replays of row 4 (row group 0, which holds the top rows 1, 2) and row 6 (row
        // group 1) pass the identity check, the change of row 11 fails the check of row group 2. Row group 0 holds
        // NULL in c1..c3, the merge writes it; row group 1 holds none and stays in place. The merge prepares row
        // group 0 before row group 2, so the check keeps nothing of row group 2: 3 x 9 columns in the check, 2 x 9 in
        // the merge. The top ends inside the prefix of rows 1..3 and stays
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 12, -1);
            eraseFileColumnTops();
            // CHAR: a merge writes the NULLs of row group 0 as NULLs, so the merge loop leaves it in place too, and
            // takes over what the check decoded of row group 2
            final boolean isNullMerged = hasNoSentinelType();
            assertDecodedColumnsAndWrittenRows(
                    isNullMerged ? 45 : 27,
                    isNullMerged ? 8 : 4,
                    storedRow(4, 2),
                    storedRow(6, 2),
                    newRow(tsOf(11))
            );
            assertChunkNullCounts("c2", "2,0,0");
            assertReaders(topRows(12, 2, 11, null, true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalKeptTopFirstMergeTwiceLeavesRowGroupUnchanged() throws Exception {
        // top 2 that the parquet file records, 12 rows: two commits replay row 4 in row group 0, whose NULLs are the
        // rows of the kept top, and change row 11. The update leaves row group 0 in place, so the NULLs stay for the second commit, and merges
        // row group 2 from what the check decoded: 2 x 9 columns in the check of each commit, none in the merge
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createFileTopShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 12);
            final long writtenRows = 4;
            assertDecodedColumnsAndWrittenRows(18, writtenRows, storedRow(4, 2), newRow(tsOf(11)));
            assertChunkNullCounts("c2", "2,0,0");
            assertDecodedColumnsAndWrittenRows(
                    18,
                    writtenRows,
                    storedRow(4, 2),
                    rowOf(51, tsOf(11), o3Literal(), "51", "'51'", "#s", "5.5m")
            );
            assertChunkNullCounts("c2", "2,0,0");
            final List<Row> expected = topRows(12, 2, 11, null, true);
            expected.set(10, new Row(51, tsOf(11), Kind.O3));
            assertReaders(expected);
        });
    }

    @Test
    public void testDedupUpsertIdenticalKeptTopInSecondRowGroupLeavesRowGroupUnchanged() throws Exception {
        // top 6 that the parquet file records runs from row group 0 into row group 1: the replay of row 8 in row group 1
        // and the change of row 11. The
        // top ends inside the prefix of rows 1..7 and stays: the NULLs of rows 5, 6 in row group 1, the first MERGE,
        // which starts at row 5, are its rows. The update leaves row groups 0 and 1 in place and merges row group 2
        // from what the check decoded: 2 x 9 columns in the check, none in the merge
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createFileTopShapeTables(" DEDUP UPSERT KEYS(ts)", 6, 12);
            if (hasNoSentinelType()) {
                assertChunkNullCounts("c2", "4,2,0");
            }
            assertDecodedColumnsAndWrittenRows(18, 4, storedRow(8, 6), newRow(tsOf(11)));
            if (hasNoSentinelType()) {
                assertChunkNullCounts("c2", "4,2,0");
            }
            assertReaders(topRows(12, 6, 11, null, true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalKeptTopLargeRowGroupMergesRowGroup() throws Exception {
        // top 2 that the parquet file records, 16 rows in row groups of 8, then a row group size of 4: the replay of row
        // 4 and the change of row 15.
        // The merge of row group 0, 8 rows, writes two row groups of 4, which the partition updater does not answer
        // for, so the merge loop merges row group 0, and then row group 1 from the start: 2 x 9 columns in the check,
        // 2 x 9 in the merge
        Assume.assumeTrue(isWal);
        setInPlaceProperties(8);
        assertMemoryLeak(() -> {
            createFileTopShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 16);
            node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
            // CHAR: a merge writes the NULLs of row group 0 as NULLs, so the merge loop leaves it in place and merges
            // row group 1 from what the check decoded
            final boolean isNullMerged = hasNoSentinelType();
            assertDecodedColumnsAndWrittenRows(isNullMerged ? 36 : 18, isNullMerged ? 16 : 8, storedRow(4, 2), newRow(tsOf(15)));
            assertChunkNullCounts("c2", isNullMerged ? "2,0,0,0" : "2,0,0");
            assertReaders(topRows(16, 2, 15, null, true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalKeptTopMaterializedRewriteMergesRowGroup() throws Exception {
        // the commit of testDedupUpsertIdenticalKeptTopFirstMergeTwiceLeavesRowGroupUnchanged after ci changed type:
        // the rewrite would copy row group 0 through the materializer, which re-encodes it as a merge does, so the
        // merge loop merges it, and then row group 2 from the start: 2 x 9 columns in the check, 2 x 9 in the merge
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createFileTopShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 12);
            changeControlColumnType();
            // CHAR: a merge writes the NULLs of row group 0 as NULLs, so the rewrite copies it through the
            // materializer, and the merge loop decodes row group 2 again: 2 x 9 columns in the check, 9 in the merge
            assertDecodedColumnsAndWrittenRows(hasNoSentinelType() ? 36 : 27, 12, storedRow(4, 2), newRow(tsOf(11)));
            assertChunkNullCounts("c2", "2,0,0");
            assertReaders(topRows(12, 2, 11, null, true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalKeptTopNotCountedByRewriteGate() throws Exception {
        // the commit of testDedupUpsertIdenticalKeptTopFirstMergeLeavesRowGroupUnchanged under a dead-bytes gate that
        // row group 2, which the commit merges, stays under, and row groups 0 and 2 together pass. Row group 0 is the
        // first MERGE, whose NULLs the partition updater tells apart only once the output opens, see
        // isKeptTopMergeUnchanged(): the gate decides as the output opens and counts row group 2 alone, so the commit
        // updates the partition in place, as with the gate off
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createFileTopShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 12);
            setRewriteRatioUnderFirstRowGroup();
            final long nameTxn = partitionNameTxn(engine, "pt", 0);
            final O3ParquetPathCounts paths = new O3ParquetPathCounts();
            assertDecodedColumnsAndWrittenRows(
                    27,
                    4,
                    storedRow(4, 2),
                    storedRow(6, 2),
                    newRow(tsOf(11))
            );
            assertUpdatedInPlace(nameTxn, paths);
            assertChunkNullCounts("c2", "2,0,0");
            assertReaders(topRows(12, 2, 11, null, true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalKeptTopRewriteCopiesRowGroup() throws Exception {
        // the commit of testDedupUpsertIdenticalKeptTopFirstMergeTwiceLeavesRowGroupUnchanged in a full rewrite: the
        // rewrite copies row group 0 with its NULLs, and row group 1, and merges row group 2 from what the check
        // decoded: 2 x 9 columns in the check, none in the merge
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, -1);
        assertMemoryLeak(() -> {
            createFileTopShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 12);
            assertDecodedColumnsAndWrittenRows(18, 12, storedRow(4, 2), newRow(tsOf(11)));
            assertChunkNullCounts("c2", "2,0,0");
            assertReaders(topRows(12, 2, 11, null, true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalKeptTopSchemaRewriteCopiesRowGroup() throws Exception {
        // the commit of testDedupUpsertIdenticalKeptTopRewriteCopiesRowGroup after a column is added: the rewrite
        // copies row groups 0 and 1 with a null chunk for the column, which the parquet file lacks
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createFileTopShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 12);
            for (String t : tables()) {
                execute("ALTER TABLE " + t + " ADD COLUMN extra INT");
            }
            drainWalQueue();
            assertDecodedColumnsAndWrittenRows(18, 12, storedRow(4, 2), newRow(tsOf(11)));
            assertChunkNullCounts("c2", "2,0,0");
            assertReaders(topRows(12, 2, 11, null, true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalKeptTopStatisticsDisabledMergesRowGroupOnce() throws Exception {
        // no chunk carries a null count: the partition updater cannot tell that the NULLs of row group 0 are the
        // rows of the kept top, so the first commit merges row group 0, and then row group 2 from the start: 2 x 9
        // columns in the check, 2 x 9 in the merge. The merge writes null counts, as the designated timestamp keeps
        // its statistics: the second commit leaves row group 0 in place
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_STATISTICS_ENABLED, false);
        assertMemoryLeak(() -> {
            createFileTopShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 12);
            assertChunkNullCounts("c2", "?,?,?");
            // CHAR: a merge writes the NULLs of row group 0 as NULLs, so the merge loop leaves it in place in both
            // commits, and its chunks keep no null count
            final boolean isNullMerged = hasNoSentinelType();
            assertDecodedColumnsAndWrittenRows(isNullMerged ? 36 : 18, isNullMerged ? 8 : 4, storedRow(4, 2), newRow(tsOf(11)));
            assertChunkNullCounts("c2", isNullMerged ? "2,?,0" : "?,?,0");
            assertDecodedColumnsAndWrittenRows(
                    18,
                    4,
                    storedRow(4, 2),
                    rowOf(51, tsOf(11), o3Literal(), "51", "'51'", "#s", "5.5m")
            );
            final List<Row> expected = topRows(12, 2, 11, null, true);
            expected.set(10, new Row(51, tsOf(11), Kind.O3));
            assertReaders(expected);
        });
    }

    @Test
    public void testDedupUpsertIdenticalKeptTopThenGapRowLeavesRowGroupUnchanged() throws Exception {
        // top 2 that the parquet file records, 12 rows: the replay of row 4 in row group 0, whose NULLs are the rows of
        // the kept top, and the new row at 07:30, which goes into a row group of its own before row group 2 and stops the check. Row group 0 stays in
        // place, the merge decodes nothing
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createFileTopShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 12);
            assertDecodedColumnsAndWrittenRows(
                    9,
                    1,
                    storedRow(4, 2),
                    newRow("2024-01-01T07:30:00.000000Z")
            );
            assertChunkNullCounts("c2", "2,0,0,0");
            assertReaders(topRows(12, 2, -1, "2024-01-01T07:30:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalKeptTopThenNewRowKeepsKeyColumnsOfLaterMerge() throws Exception {
        // top 2 that the parquet file records, 12 rows: the replay of row 4 in row group 0, whose NULLs are the rows of
        // the kept top, and the new row at 09:30, which fails the key stage of row group 2. Row group 0 stays in place, and the merge of row
        // group 2 takes over the keys that the check decoded: 9 + 1 columns in the check, 8 in the merge
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createFileTopShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 12);
            assertDecodedColumnsAndWrittenRows(
                    18,
                    5,
                    storedRow(4, 2),
                    newRow("2024-01-01T09:30:00.000000Z")
            );
            assertChunkNullCounts("c2", "2,0,0");
            assertReaders(topRows(12, 2, -1, "2024-01-01T09:30:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalPastEndedTopLeavesRowGroupUnchanged() throws Exception {
        // top 4, 12 rows: the replays of row 2 and row 6 pass the identity check, the change of row 11 fails it.
        // The merge ends the top after row 1. Row group 0 holds the top rows 1..4, its merge writes 0/false over
        // them; row group 1 (rows 5..8) holds no NULL and stays in place
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 4, 12, -1);
            // CHAR: a merge writes the NULLs of row group 0 as NULLs, so the merge loop leaves it in place too, and
            // takes over what the check decoded of row group 2
            final boolean isNullMerged = hasNoSentinelType();
            if (isNullMerged) {
                assertChunkNullCounts("c2", "4,0,0");
            }
            assertDecodedColumnsAndWrittenRows(
                    isNullMerged ? 45 : 27,
                    isNullMerged ? 8 : 4,
                    storedRow(2, 4),
                    storedRow(6, 4),
                    newRow(tsOf(11))
            );
            if (isNullMerged) {
                assertChunkNullCounts("c2", "0,0,0");
            }
            assertReaders(topRows(12, 4, 11, null, false));
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenChangedAbsentColumnLeavesRowGroupUnchanged() throws Exception {
        // c1..c3 and the control columns are absent from the parquet file of 12 rows (top 12), so the commit
        // rewrites the partition. The replay of row 6 passes the identity check of row group 1, the change of row 11
        // fails the check of row group 2, and the merge ends the top after row 5. The rewrite copies row group 1 as
        // stored with a chunk of 0/false for the ended top of c1..c3, as native materializes it, and merges row
        // group 2 from what the check decoded: v and ts of each row group decode once
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createAbsentColumnTables("", " DEDUP UPSERT KEYS(ts)", 12);
            assertDecodedColumnsAndWrittenRows(4, 12, storedRow(6, 12), newRow(tsOf(11)));
            assertReaders(topRows(12, 12, 11, null, false));
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenChangedEveryTypeMatchesNative() throws Exception {
        // rows 1..12 hold a value in a column of every type, in row groups of 4: the replay of row 6 passes the
        // identity check of row group 1, which holds no NULL, and the update leaves it in place; row 10 changes,
        // every column but the keys turns NULL, which fails the check of row group 2. The merge takes it over: each
        // of the 28 columns decodes once per row group. The test does not depend on the parameters, it runs once
        assumeWalOnce();
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            for (String keys : new String[]{"ts", "ts, csym, cvarchar"}) {
                createEveryTypeValueTables(" DEDUP UPSERT KEYS(" + keys + ")", 12);
                final StringBuilder columns = new StringBuilder("v, ts");
                final StringBuilder row6 = new StringBuilder("(6, '").append(tsOf(6)).append('\'');
                final StringBuilder row10 = new StringBuilder("(10, '").append(tsOf(10)).append('\'');
                for (String[] column : EVERY_TYPE_COLUMNS) {
                    columns.append(", ").append(column[0]);
                    row6.append(", ").append(column[2]);
                    row10.append(", ").append(keys.contains(column[0]) ? column[2] : "NULL");
                }
                assertDecodedColumnsAndWrittenRows(columns.toString(), 56, 4, row6 + ")", row10 + ")");
                assertPtMatchesTw();
                assertQuery("SELECT count() FROM pt WHERE ts IN '" + O3_DAY + "' AND cint IS NULL")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n1\n");
                dropTables();
            }
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenChangedLeavesRowGroupUnchanged() throws Exception {
        // top 2, 12 rows in row groups of 4: the replay of row 6 passes the identity check of row group 1, which
        // holds no NULL in c1..c3, the change of row 11 fails the check of row group 2. The update leaves row group
        // 1 in place, as stored, and merges row group 2 from what the check decoded: each column of each row group
        // decodes once. The top ends inside the prefix of rows 1..5 and stays, as native keeps it
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 12, -1);
            assertChunkNullCounts("c2", "2,0,0");
            assertDecodedColumnsAndWrittenRows(18, 4, storedRow(6, 2), newRow(tsOf(11)));
            assertChunkNullCounts("c2", "2,0,0");
            assertReaders(topRows(12, 2, 11, null, true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenChangedMaterializedRewriteLeavesRowGroupUnchanged() throws Exception {
        // the commit of testDedupUpsertIdenticalThenChangedLeavesRowGroupUnchanged after ci changed type: the rewrite
        // copies row groups 0 and 1 through the materializer, which decodes into the buffers of the columns past the
        // keys, so the check keeps nothing of row group 2 after its value stage: 9 + 9 columns in the check, 9 in
        // the merge of row group 2
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 12, -1);
            changeControlColumnType();
            assertDecodedColumnsAndWrittenRows(27, 12, storedRow(6, 2), newRow(tsOf(11)));
            assertReaders(topRows(12, 2, 11, null, true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenChangedSchemaRewriteLeavesRowGroupUnchanged() throws Exception {
        // the commit of testDedupUpsertIdenticalThenChangedLeavesRowGroupUnchanged after a column is added: the
        // rewrite copies row groups 0 and 1 with a null chunk for the column and merges row group 2 from what the
        // identity check decoded
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 12, -1);
            for (String t : tables()) {
                execute("ALTER TABLE " + t + " ADD COLUMN extra INT");
            }
            drainWalQueue();
            assertDecodedColumnsAndWrittenRows(18, 12, storedRow(6, 2), newRow(tsOf(11)));
            assertReaders(topRows(12, 2, 11, null, true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenChangedStatisticsDisabledMaterializesTop() throws Exception {
        // no chunk carries a null count: the identity check cannot tell that row groups 0 and 1 hold no NULL in
        // c1..c3, and the merge writes both, with 0/false over the ended top (6). In fact both hold top rows
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_STATISTICS_ENABLED, false);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 6, 12, -1);
            assertChunkNullCounts("c2", "?,?,?");
            // CHAR: a merge writes the NULLs as NULLs, so the merge loop leaves row groups 0 and 1 in place, and takes
            // over what the check decoded of row group 2
            final boolean isNullMerged = hasNoSentinelType();
            assertDecodedColumnsAndWrittenRows(
                    isNullMerged ? 54 : 27,
                    isNullMerged ? 12 : 4,
                    storedRow(2, 6),
                    storedRow(6, 6),
                    newRow(tsOf(11))
            );
            assertReaders(topRows(12, 6, 11, null, false));
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenChangedSurvivesReopen() throws Exception {
        // the second commit runs on a fresh writer that reads the _pm and parquet file of the first from disk
        Assume.assumeTrue(isWal);
        assertIdenticalThenChangedTwice(true);
    }

    @Test
    public void testDedupUpsertIdenticalThenChangedTwice() throws Exception {
        // the second commit runs on the cached writer of the first, with its merge context
        Assume.assumeTrue(isWal);
        assertIdenticalThenChangedTwice(false);
    }

    @Test
    public void testDedupUpsertIdenticalThenChangedThreePartitionsResetsRange() throws Exception {
        // one commit into three parquet partitions, in row groups of 8. 2024-01-01 (top 2) and 2024-01-03 hold 24
        // rows each: the replay of the 09:00 row of 2024-01-01 and of the 10:00 row of 2024-01-03 passes the identity
        // check of row group 1, action 1, the change of a row in row group 2 fails it, so the merge leaves row group
        // 1 in place. 2024-01-02 holds 9 rows, in row groups of 8 and 1, and takes a row after its max, which merges
        // into the small row group 1, action 1 as well. That commit only appends, the identity check does not run for
        // 2024-01-02, and its merge must write the row, in whichever order the commit applies the partitions
        Assume.assumeTrue(isWal);
        setInPlaceProperties(8);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 24, -1);
            final StringBuilder rows = new StringBuilder();
            for (int hour = 1; hour <= 8; hour++) {
                rows.append(hour > 1 ? ", " : "").append(dayRow("2024-01-02", hour));
            }
            for (int hour = 0; hour <= 23; hour++) {
                rows.append(", ").append(dayRow("2024-01-03", hour));
            }
            for (String t : tables()) {
                execute("INSERT INTO " + t + " (" + UPSERT_COLUMNS + ") VALUES " + rows);
                execute("INSERT INTO " + t + " (v, ts) VALUES (300, '2024-01-04T00:00:00.000000Z')");
            }
            drainWalQueue();
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-02', '2024-01-03'");
            drainWalQueue();
            // 2024-01-01 and 2024-01-03: 9 + 9 columns in the check, the merge of row group 2 takes them over;
            // 2024-01-02: 9 columns in the merge of row group 1
            assertDecodedColumnsAndWrittenRows(
                    45,
                    18,
                    storedRow(10, 2),
                    newRow(tsOf(23)),
                    newRow("2024-01-02T23:00:00.000000Z"),
                    dayRow("2024-01-03", 10),
                    newRow("2024-01-03T20:00:00.000000Z")
            );
            assertQuery("SELECT v FROM pt WHERE ts IN '2024-01-02' AND v NOT BETWEEN 101 AND 108")
                    .noLeakCheck()
                    .returns("v\n99\n50\n");
            assertQuery("SELECT v FROM pt WHERE ts IN '2024-01-03' AND v NOT BETWEEN 101 AND 123")
                    .noLeakCheck()
                    .returns("v\n100\n50\n");
            assertReaders(topRows(24, 2, 23, null, true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenGapRowLeavesRowGroupUnchanged() throws Exception {
        // top 2, 12 rows: the replay of row 6 passes the identity check of row group 1, the new row at 07:30 goes
        // into a row group of its own before row group 2, which stops the check. Row group 1 stays in place, the
        // merge decodes nothing
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 12, -1);
            assertDecodedColumnsAndWrittenRows(
                    9,
                    1,
                    storedRow(6, 2),
                    newRow("2024-01-01T07:30:00.000000Z")
            );
            assertReaders(topRows(12, 2, -1, "2024-01-01T07:30:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenNewRowKeepsKeyColumnsOfLaterMerge() throws Exception {
        // top 2, 12 rows: the replay of row 6 passes the identity check of row group 1, the new row at 09:30 fails
        // the key stage of row group 2. Row group 1 stays in place, and the merge of row group 2 takes over the keys
        // that the check decoded: 9 + 1 columns in the check, 8 in the merge
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 12, -1);
            assertDecodedColumnsAndWrittenRows(
                    18,
                    5,
                    storedRow(6, 2),
                    newRow("2024-01-01T09:30:00.000000Z")
            );
            assertReaders(topRows(12, 2, -1, "2024-01-01T09:30:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalUnderEndedTopRewritesRowGroup() throws Exception {
        // top 5, 12 rows: the replays of row 2 and row 6 pass the identity check, the change of row 11 fails it,
        // and the merge ends the top after row 1. Row group 1 holds top row 5, its merge writes 0/false over it, so
        // the merge writes row groups 0, 1 and 2
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 5, 12, -1);
            // CHAR: a merge writes the NULLs as NULLs, so the merge loop leaves row groups 0 and 1 in place, and takes
            // over what the check decoded of row group 2
            final boolean isNullMerged = hasNoSentinelType();
            if (isNullMerged) {
                assertChunkNullCounts("c2", "4,1,0");
            }
            assertDecodedColumnsAndWrittenRows(
                    isNullMerged ? 54 : 27,
                    isNullMerged ? 12 : 4,
                    storedRow(2, 5),
                    storedRow(6, 5),
                    newRow(tsOf(11))
            );
            if (isNullMerged) {
                assertChunkNullCounts("c2", "0,0,0");
            }
            assertReaders(topRows(12, 5, 11, null, false));
        });
    }

    @Test
    public void testDedupUpsertIdenticalUnderSecondColumnTopRewritesRowGroup() throws Exception {
        // BOOLEAN c with top 2 and SHORT s with top 6, 12 rows: the replays of row 1 (row group 0) and row 5 (row
        // group 1) pass the identity check, the change of row 11 fails it, and the merge ends both tops. Row group
        // 1 holds rows 5, 6 of the top of s, not of c: its merge writes 0 over them. Every row group is written:
        // 4 columns of 3 row groups in the check and again in the merge. The test does not depend on the
        // parameters, it runs once
        assumeWalOnce();
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createTwoColumnTopTables(2, 6, 12);
            assertChunkNullCounts("c", "2,0,0");
            assertChunkNullCounts("s", "4,2,0");
            assertDecodedColumnsAndWrittenRows(
                    TWO_COLUMN_TOP_COLUMNS,
                    24,
                    12,
                    twoColumnRow(1, 2, 6),
                    twoColumnRow(5, 2, 6),
                    "(11, '" + tsOf(11) + "', true, -1)"
            );
            assertChunkNullCounts("c", "0,0,0");
            assertChunkNullCounts("s", "0,0,0");
            final StringSink expected = new StringSink();
            expected.put("v\tc\ts\n");
            for (int v = 1; v <= 12; v++) {
                if (v == 11) {
                    expected.put("11\ttrue\t-1\n");
                } else {
                    // both tops end: c reads false in rows 1, 2, s reads 0 in rows 1..6
                    expected.put(v).put('\t').put(v > 2 && v % 2 == 0).put('\t').put(v > 6 ? -v : 0).put('\n');
                }
            }
            assertTwoColumnTopRows(expected.toString());
        });
    }

    @Test
    public void testDedupUpsertKeptTopAndEndedTopInFirstMergeRewritesRowGroup() throws Exception {
        // BOOLEAN c with top 2 and SHORT s with top 4, which the parquet file records, 12 rows: the replay of row 4 (row group 0) passes the identity
        // check, the change of row 11 fails it. The top of c ends inside the prefix of rows 1..3 and stays, the top
        // of s ends after it: the merge of row group 0 writes 0 over the NULLs of s, so the merge loop merges it,
        // and then row group 2 from the start: 4 columns of 2 row groups in the check and again in the merge. The
        // test does not depend on the parameters, it runs once
        assumeWalOnce();
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createTwoColumnTopTables(2, 4, 12, true);
            assertChunkNullCounts("c", "2,0,0");
            assertChunkNullCounts("s", "4,0,0");
            assertDecodedColumnsAndWrittenRows(
                    TWO_COLUMN_TOP_COLUMNS,
                    16,
                    8,
                    twoColumnRow(4, 2, 4),
                    "(11, '" + tsOf(11) + "', false, -1)"
            );
            assertChunkNullCounts("c", "2,0,0");
            assertChunkNullCounts("s", "0,0,0");
            final StringSink expected = new StringSink();
            expected.put("v\tc\ts\n");
            for (int v = 1; v <= 12; v++) {
                // c keeps its top, rows 1, 2 read NULL; s reads 0 in rows 1..4
                expected.put(v).put('\t');
                if (v > 2) {
                    expected.put(v % 2 == 0);
                }
                expected.put('\t').put(v == 11 ? -1 : (v > 4 ? -v : 0)).put('\n');
            }
            assertTwoColumnTopRows(expected.toString());
        });
    }

    @Test
    public void testDedupUpsertKeptTopThenEndedRewritesReplayedRowGroup() throws Exception {
        // BOOLEAN c and SHORT s with top 6, 12 rows. The first commit changes row 12, which keeps both tops: the
        // NULLs of rows 1..6 stay in row groups 0 and 1. The second replays row 2 and changes row 7, which ends both
        // tops after row 1: row group 0 holds top rows, its merge writes 0/false over them. The test does not
        // depend on the parameters, it runs once
        assumeWalOnce();
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createTwoColumnTopTables(6, 6, 12);
            assertDecodedColumnsAndWrittenRows(TWO_COLUMN_TOP_COLUMNS, 4, 4, "(12, '" + tsOf(12) + "', false, -12)");
            assertChunkNullCounts("c", "4,2,0");
            assertChunkNullCounts("s", "4,2,0");
            assertDecodedColumnsAndWrittenRows(
                    TWO_COLUMN_TOP_COLUMNS,
                    16,
                    8,
                    twoColumnRow(2, 6, 6),
                    "(7, '" + tsOf(7) + "', true, -7)"
            );
            assertChunkNullCounts("c", "0,0,0");
            assertChunkNullCounts("s", "0,0,0");
            final StringSink expected = new StringSink();
            expected.put("v\tc\ts\n");
            for (int v = 1; v <= 12; v++) {
                if (v == 7) {
                    expected.put("7\ttrue\t-7\n");
                } else if (v == 12) {
                    expected.put("12\tfalse\t-12\n");
                } else {
                    // both tops end: c reads false and s reads 0 in rows 1..6
                    expected.put(v).put('\t').put(v > 6 && v % 2 == 0).put('\t').put(v > 6 ? -v : 0).put('\n');
                }
            }
            assertTwoColumnTopRows(expected.toString());
        });
    }

    @Test
    public void testDedupUpsertNanOverNullThenChangedLeavesRowGroupUnchanged() throws Exception {
        // top 2, 12 rows, DOUBLE d or FLOAT f is NULL in row 7: the replay of row 7 sends NaN, which is the same
        // NULL, and passes the identity check of row group 1; the change of row 11 fails the check of row group 2.
        // Row group 1 stays in place: 11 columns of row groups 1 and 2 decode once
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            assertFloatReplayThenChanged("NULL", "1.0", "NaN", "1.0", 4, "null\t1.0");
            assertFloatReplayThenChanged("1.0", "NULL", "1.0", "NaN", 4, "1.0\tnull");
        });
    }

    @Test
    public void testDedupUpsertNegativeZeroResentAsZeroThenChanged() throws Exception {
        // top 2, 12 rows, DOUBLE d or FLOAT f holds -0.0 in row 7: the replay of row 7 sends 0.0, which differs
        // in its bits and fails the identity check of row group 1. The merge takes row group 1 over from the check
        // and merges row group 2: 11 columns of each decode once
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            assertFloatReplayThenChanged("-0.0", "1.0", "0.0", "1.0", 8, "0.0\t1.0");
            assertFloatReplayThenChanged("1.0", "-0.0", "1.0", "0.0", 8, "1.0\t0.0");
        });
    }

    @Test
    public void testDedupUpsertIdenticalInTwoRowGroupsThenChangedLeavesThemUnchanged() throws Exception {
        // top 2, 16 rows: the replays of row 6 (row group 1) and row 10 (row group 2) pass the identity check, the
        // change of row 15 fails the check of row group 3. Row groups 1 and 2 stay in place, the merge of row group
        // 3 takes over what the check decoded
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 16, -1);
            assertDecodedColumnsAndWrittenRows(
                    27,
                    4,
                    storedRow(6, 2),
                    storedRow(10, 2),
                    newRow(tsOf(15))
            );
            assertChunkNullCounts("c2", "2,0,0,0");
            assertReaders(topRows(16, 2, 15, null, true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenChangedMaterializesTop() throws Exception {
        // the replay of row 2 passes the compare of row group 0, the change of row 7 fails the compare of row
        // group 1: native merges with the prefix of row 1
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 6);
            insertUpsertRows(storedRow(2, 6), newRow(tsOf(7)));
            assertReaders(topRows(8, 6, 7, null, false));
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenGapRowAtTopKeepsTop() throws Exception {
        // top 3, row 4 resent identically and a new row at 03:30 into a gap between row groups 0 and 1:
        // the prefix is rows 1..3, so top 3 fits within the prefix and stays on both native and parquet
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 3);
            insertUpsertRows(storedRow(4, 3), newRow("2024-01-01T03:30:00.000000Z"));
            assertReaders(topRows(8, 3, -1, "2024-01-01T03:30:00.000000Z", true));
            assertKeptTopNullCount(3);
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenGapRowMaterializesTop() throws Exception {
        // top 4, row 4 resent identically and a new row at 03:30 into a gap between row groups 0 and 1,
        // a row at or below the max that replaces nothing: native merges with the prefix of rows 1..3,
        // strictly below top 4, so the top materializes
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 4);
            insertUpsertRows(storedRow(4, 4), newRow("2024-01-01T03:30:00.000000Z"));
            assertReaders(topRows(8, 4, -1, "2024-01-01T03:30:00.000000Z", false));
            assertMaterializedTopColumnTopZero();
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenNewRowJustAfterMaxKeepsTop() throws Exception {
        // the new row lands one microsecond after the partition max
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 6);
            insertUpsertRows(storedRow(4, 6), newRow("2024-01-01T07:00:00.000001Z"));
            assertReaders(topRows(8, 6, -1, "2024-01-01T07:00:00.000001Z", true));
        });
    }

    @Test
    public void testDedupUpsertIdenticalThenNewRowMaterializesTop() throws Exception {
        // the new row at 05:30 merges into row group 1: not every O3 row at or below the max is a duplicate,
        // native merges with the prefix of rows 1..3
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 6);
            insertUpsertRows(storedRow(4, 6), newRow("2024-01-01T05:30:00.000000Z"));
            assertReaders(topRows(8, 6, -1, "2024-01-01T05:30:00.000000Z", false));
        });
    }

    @Test
    public void testDedupUpsertIdenticalWithKeyColumnThenAppendKeepsTop() throws Exception {
        // KEYS(ts, v): the dedup compares the INT key, the identity check skips it
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts, v)", 6);
            insertUpsertRows(storedRow(4, 6), newRow("2024-01-01T23:00:00.000000Z"));
            assertReaders(topRows(8, 6, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertIdentityCheckDecodedColumns() throws Exception {
        // the columns that the identity check of an UPSERT commit decodes, per commit, out of the 9 columns
        // of the parquet file
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 6);
            // a pure append: the check does not run
            assertIdentityCheckDecodedColumns(0, newRow("2024-01-01T23:00:00.000000Z"));
            // a new row in row group 1: the key stage decodes ts and finds no duplicate
            assertIdentityCheckDecodedColumns(1, newRow("2024-01-01T05:30:00.000000Z"));
            // a new row in a row group of its own: the check stops before it decodes
            assertIdentityCheckDecodedColumns(0, newRow("2024-01-01T03:30:00.000000Z"));
            // a value update of row 7: the key stage passes, the value stage decodes the other 8 columns
            assertIdentityCheckDecodedColumns(
                    9,
                    rowOf(7, tsOf(7), literalOf(7), "70", "'7'", "#s", "7.5m")
            );
            // the replay of row 2 in row group 0
            assertIdentityCheckDecodedColumns(9, storedRow(2, 6));
        });
    }

    @Test
    public void testDedupUpsertMergeDecodedColumns() throws Exception {
        // the columns that the row group merges of an UPSERT commit decode, the identity check included, out of
        // the 9 columns of the parquet file: each column of each merged row group once. The merge of the first row
        // group takes over what the check decoded when the check stops there. After an identical row group that
        // holds top rows of c1..c3 (top 6), which the merge writes over, the check stops at a later one, and the
        // merge decodes both row groups again, see testDedupUpsertIdenticalThenChangedLeavesRowGroupUnchanged
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        final String changedRow7 = rowOf(7, tsOf(7), literalOf(7), "70", "'7'", "#s", "7.5m");
        final Object[][] cases = {
                // a change in row group 1
                {9L, new String[]{changedRow7}},
                // a new row in row group 1: the check decodes ts, the merge the other 8 columns
                {9L, new String[]{newRow("2024-01-01T05:30:00.000000Z")}},
                // a change in row group 1 and a row after the partition
                {9L, new String[]{changedRow7, newRow("2024-01-01T23:00:00.000000Z")}},
                // changes in row groups 0 and 1
                {18L, new String[]{rowOf(30, tsOf(3), "NULL", "NULL", "NULL", "NULL", "NULL"), changedRow7}},
                // the replay of row 2 in row group 0, then a change in row group 1
                {hasNoSentinelType() ? 36L : 18L, new String[]{storedRow(2, 6), changedRow7}},
                // the replay of row 2 in row group 0, then a new row in row group 1: the check decodes row group 0 and
                // the keys of row group 1
                {hasNoSentinelType() ? 28L : 18L, new String[]{storedRow(2, 6), newRow("2024-01-01T05:30:00.000000Z")}},
                // a new row in a row group of its own, which the check stops at before it decodes
                {0L, new String[]{newRow("2024-01-01T03:30:00.000000Z")}},
        };
        assertMemoryLeak(() -> {
            for (Object[] c : cases) {
                createShapeTables(" DEDUP UPSERT KEYS(ts)", 6);
                assertMergeDecodedColumns((long) c[0], (String[]) c[1]);
                dropTables();
            }
        });
    }

    @Test
    public void testDedupUpsertMergedKeptTopNotCountedByRewriteGate() throws Exception {
        // the commit of testDedupUpsertIdenticalKeptTopFirstMergeRewritesRowGroup under the dead-bytes gate of
        // testDedupUpsertIdenticalKeptTopNotCountedByRewriteGate. The file records no top, so the partition updater
        // answers, once the output opens, that the merge of row group 0 writes its NULLs as 0/false, and the merge
        // loop merges row group 0 too. The gate decided before, on row group 2 alone: its count of the bytes that the
        // update leaves dead is a lower bound, and the commit updates the partition in place
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 12, -1);
            eraseFileColumnTops();
            setRewriteRatioUnderFirstRowGroup();
            final long nameTxn = partitionNameTxn(engine, "pt", 0);
            final O3ParquetPathCounts paths = new O3ParquetPathCounts();
            // CHAR: a merge writes the NULLs of row group 0 as NULLs, so the merge loop leaves it in place, and takes
            // over what the check decoded of row group 2
            final boolean isNullMerged = hasNoSentinelType();
            assertDecodedColumnsAndWrittenRows(
                    isNullMerged ? 45 : 27,
                    isNullMerged ? 8 : 4,
                    storedRow(4, 2),
                    storedRow(6, 2),
                    newRow(tsOf(11))
            );
            assertUpdatedInPlace(nameTxn, paths);
            assertChunkNullCounts("c2", "2,0,0");
            assertReaders(topRows(12, 2, 11, null, true));
        });
    }

    @Test
    public void testDedupUpsertNanResentOverNullKeepsTop() throws Exception {
        // DOUBLE d and FLOAT f are NULL in row 7, the replay sends NaN, which is the same NULL: native appends
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            assertFloatReplay("NULL", "1.0", "NaN", "1.0", true);
            dropTables();
            assertFloatReplay("1.0", "NULL", "1.0", "NaN", true);
        });
    }

    @Test
    public void testDedupUpsertNegativeZeroResentAsZeroAtTopKeepsTop() throws Exception {
        // DOUBLE d or FLOAT f holds -0.0 in row 7, the replay sends 0.0: native compares the bits, finds a
        // difference and merges with the prefix of rows 1..6, keeping top 6 while updating row 7 to +0.0
        Assume.assumeTrue(isWal);
        setInPlaceProperties(8);
        assertMemoryLeak(() -> {
            assertFloatReplay("-0.0", "1.0", "0.0", "1.0", true, false);
            assertKeptTopNullCount(6);
            assertQuery("SELECT d, f FROM pt WHERE v = 7")
                    .noLeakCheck()
                    .returns("d\tf\n0.0\t1.0\n");
            dropTables();
            assertFloatReplay("1.0", "-0.0", "1.0", "0.0", true, false);
            assertKeptTopNullCount(6);
            assertQuery("SELECT d, f FROM pt WHERE v = 7")
                    .noLeakCheck()
                    .returns("d\tf\n1.0\t0.0\n");
        });
    }

    @Test
    public void testDedupUpsertNegativeZeroResentAsZeroMaterializesTop() throws Exception {
        // DOUBLE d or FLOAT f holds -0.0 in row 7, and row 2 is resent identically while row 7 sends 0.0:
        // native compares the bits, finds a difference and merges with the prefix of row 1 (below top 6)
        Assume.assumeTrue(isWal);
        setInPlaceProperties(8);
        assertMemoryLeak(() -> {
            assertFloatReplay("-0.0", "1.0", "0.0", "1.0", false, true);
            assertMaterializedTopColumnTopZero();
            dropTables();
            assertFloatReplay("1.0", "-0.0", "1.0", "0.0", false, true);
            assertMaterializedTopColumnTopZero();
        });
    }

    @Test
    public void testDedupUpsertNewKeyAtStoredTimestampMaterializesTop() throws Exception {
        // KEYS(ts, v): the row at 03:00 has another v than row 4, so it is not a duplicate
        Assume.assumeTrue(isWal);
        setInPlaceProperties(8);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts, v)", 6);
            insertUpsertRows(newRow(tsOf(4)), newRow("2024-01-01T23:00:00.000000Z"));
            final List<Row> expected = topRows(8, 6, -1, tsOf(4), false);
            expected.add(new Row(50, "2024-01-01T23:00:00.000000Z", Kind.O3));
            assertReaders(expected);
        });
    }

    @Test
    public void testDedupUpsertNewRowInSecondRowGroupMaterializedRewriteKeepsTop() throws Exception {
        // top 2, ci changed type: the new row at 05:30 rewrites the partition, which copies row group 0 through the
        // materializer before the merge of row group 1. The merge takes over the keys that the identity check
        // decoded, which the materializer leaves alone, and decodes the other columns
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)");
            changeControlColumnType();
            assertMergeDecodedColumns(9, newRow("2024-01-01T05:30:00.000000Z"));
            assertReaders(topRows(8, 2, -1, "2024-01-01T05:30:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertNewRowInSecondRowGroupKeepsTop() throws Exception {
        // top 2, the new row at 05:30 merges into row group 1 in place: the merge takes over the keys that the
        // identity check decoded and decodes the other columns
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)");
            assertMergeDecodedColumns(9, newRow("2024-01-01T05:30:00.000000Z"));
            assertReaders(topRows(8, 2, -1, "2024-01-01T05:30:00.000000Z", true));
        });
    }

    @Test
    public void testDedupUpsertNonNullIntoTopRowMaterializesTop() throws Exception {
        // row 4 resent with a value in c1..c3, where its top reads NULL: native compares the value with NULL,
        // finds a difference and merges with the prefix of rows 1..3
        Assume.assumeTrue(isWal);
        setInPlaceProperties(8);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 6);
            insertUpsertRows(
                    rowOf(4, tsOf(4), o3Literal(), "NULL", "NULL", "NULL", "NULL"),
                    newRow("2024-01-01T23:00:00.000000Z")
            );
            final List<Row> expected = topRows(8, 6, -1, "2024-01-01T23:00:00.000000Z", false);
            expected.set(3, new Row(4, tsOf(4), Kind.O3));
            assertReaders(expected);
        });
    }

    @Test
    public void testDedupUpsertStoredDuplicatesChangedMaterializesTop() throws Exception {
        // rows 4 and 40 share 03:00, stored before the dedup is on. UPSERT maps both onto the resent row 40,
        // which changes row 4: native merges, both rows read v = 40 and the top (7) is materialized
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createStoredDuplicateTables(40);
            insertUpsertRows(
                    rowOf(40, tsOf(4), "NULL", "NULL", "NULL", "NULL", "NULL"),
                    newRow("2024-01-01T23:00:00.000000Z")
            );
            assertReaders(storedDuplicateRows(40, false));
        });
    }

    @Test
    public void testDedupUpsertStoredDuplicatesIdenticalKeepTop() throws Exception {
        // two copies of row 4 at 03:00, stored before the dedup is on, and the replay equals both: native
        // appends the row at 23:00 and keeps the top (7)
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createStoredDuplicateTables(4);
            insertUpsertRows(storedRow(4, 6), newRow("2024-01-01T23:00:00.000000Z"));
            assertReaders(storedDuplicateRows(4, true));
        });
    }

    @Test
    public void testDedupUpsertTieAfterTopKeepsTop() throws Exception {
        // UPSERT of row 4 (03:00): rows 1..3 keep their position, the top (2) is inside the prefix
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)");
            insertO3("2024-01-01T03:00:00.000000Z");
            assertReaders(topRows(8, 2, 4, null, true));
        });
    }

    @Test
    public void testDedupUpsertTieAtTopKeepsTop() throws Exception {
        // UPSERT of row 3 (02:00): the dedup merge takes the equal row in, the prefix is rows 1, 2
        // and top 2 fits within it, so both native and parquet keep the top
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)");
            insertO3("2024-01-01T02:00:00.000000Z");
            assertReaders(topRows(8, 2, 3, null, true));
            assertKeptTopNullCount(2);
        });
    }

    @Test
    public void testDedupUpsertTieInsideTopMaterializesTop() throws Exception {
        // UPSERT of row 2 (01:00): the dedup merge takes row 2 in, the prefix is row 1 alone,
        // strictly below top 2, so both native and parquet materialize the top
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)");
            insertO3("2024-01-01T01:00:00.000000Z");
            assertReaders(topRows(8, 2, 2, null, false));
            assertMaterializedTopColumnTopZero();
        });
    }

    @Test
    public void testDuplicateTimestampsAtPrefixLineKeepTop() throws Exception {
        // rows 3 and 4 both at 02:00, top 3, row groups of 6: the prefix line falls inside row group 0.
        // A non-dedup row at 02:00 goes after both equal rows: rows 1..4 keep their position, and the
        // top (3) ends inside that prefix
        setInPlaceProperties(6);
        assertMemoryLeak(() -> {
            createShapeTables("", 3, 8, 4);
            insertO3("2024-01-01T02:00:00.000000Z");
            final List<Row> expected = topRows(8, 3, -1, null, true);
            expected.add(4, new Row(50, "2024-01-01T02:00:00.000000Z", Kind.O3));
            assertReaders(expected);
        });
    }

    @Test
    public void testEndedTopOfAbsentColumnReadsZero() throws Exception {
        // c1..c3 are absent from the parquet file, a top of all 8 rows; the row at 00:30 merges into row group 0 and
        // ends the top: the rewrite writes row group 1 with 0/false in c1..c3, as native materializes the top
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createAbsentColumnTables("");
            insertO3("2024-01-01T00:30:00.000000Z");
            assertReaders(topRows(8, 8, -1, "2024-01-01T00:30:00.000000Z", false));
        });
    }

    @Test
    public void testEndedTopOfAbsentColumnStatisticsDisabledReadsZero() throws Exception {
        // the shape of testEndedTopOfAbsentColumnReadsZero without statistics: no chunk carries a null count
        setInPlaceProperties(4);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_STATISTICS_ENABLED, false);
        assertMemoryLeak(() -> {
            createAbsentColumnTables("");
            insertO3("2024-01-01T00:30:00.000000Z");
            assertReaders(topRows(8, 8, -1, "2024-01-01T00:30:00.000000Z", false));
        });
    }

    @Test
    public void testEndedTopOfAbsentColumnSurvivesReopen() throws Exception {
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createAbsentColumnTables("");
            insertO3("2024-01-01T00:30:00.000000Z");
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            assertReaders(topRows(8, 8, -1, "2024-01-01T00:30:00.000000Z", false));
        });
    }

    @Test
    public void testFailedCommitThenRetryKeepsTop() throws Exception {
        // the in-place update fails to open data.parquet for writing: the commit fails and leaves the
        // file as it was, the retry keeps the top
        setInPlaceProperties(4);
        final AtomicBoolean isFailing = new AtomicBoolean();
        ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (isFailing.get() && Utf8s.endsWithAscii(name, TableUtils.PARQUET_PARTITION_NAME)
                        && Utf8s.containsAscii(name, "pt")) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            createShapeTables("");
            isFailing.set(true);
            final String o3Values = "(50, '2024-01-01T23:00:00.000000Z', " + o3Literal() + ", " + o3Literal() + ", " + o3Literal() + ")";
            if (isWal) {
                execute("INSERT INTO pt (v, ts, c1, c2, c3) VALUES " + o3Values);
                drainWalQueue();
                Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("pt")));
                isFailing.set(false);
                execute("ALTER TABLE pt RESUME WAL");
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("pt")));
            } else {
                assertExceptionNoLeakCheck("INSERT INTO pt (v, ts, c1, c2, c3) VALUES " + o3Values, -1, "bulk update failed and will be rolled back");
                isFailing.set(false);
                assertReaders(topRows(8, 2, -1, null, true), false);
                execute("INSERT INTO pt (v, ts, c1, c2, c3) VALUES " + o3Values);
            }
            execute("INSERT INTO tw (v, ts, c1, c2, c3) VALUES " + o3Values);
            drainWalQueue();
            assertReaders(topRows(8, 2, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testFullTopAppendInPlaceKeepsTop() throws Exception {
        // c1..c3 were added while 2024-01-01 was the last partition: present in the parquet file with
        // a top of the whole partition. The commit updates in place; old rows read NULL, the O3 row
        // keeps its value.
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            for (String t : tables()) {
                createBaseTable(t, "");
                execute("INSERT INTO " + t + " (v, ts) VALUES " + rowsNoValue(1, 8));
                addColumns(t);
                execute("INSERT INTO " + t + " (v, ts) VALUES (99, '2024-01-02T00:00:00.000000Z')");
            }
            drainWalQueue();
            convertToParquet();
            insertO3("2024-01-01T23:00:00.000000Z");
            assertReaders(topRows(8, 8, -1, "2024-01-01T23:00:00.000000Z", true));
        });
    }

    @Test
    public void testLazyTextSourceAppendRewriteKeepsTop() throws Exception {
        // c1..c3 are VARCHAR with top 2 and a NULL in row 3, changed lazily to the tested type on the
        // parquet partition: the commit rewrites the partition through the row group materializer. The
        // top rows stay NULL; the real NULL of row 3 converts to 0/false, as the native conversion does.
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            for (String t : tables()) {
                createBaseTable(t, "");
                execute("INSERT INTO " + t + " (v, ts) VALUES " + rowsNoValue(1, 2));
                for (String c : new String[]{"c1", "c2", "c3"}) {
                    execute("ALTER TABLE " + t + " ADD COLUMN " + c + " VARCHAR");
                }
                execute("ALTER TABLE " + t + " ADD COLUMN ci INT");
                execute("ALTER TABLE " + t + " ADD COLUMN cv VARCHAR");
                final StringBuilder sql = new StringBuilder("INSERT INTO " + t + " (v, ts, c1, c2, c3) VALUES ");
                for (int v = 3; v <= 8; v++) {
                    if (v > 3) {
                        sql.append(", ");
                    }
                    final String text = v == 3 ? "NULL" : "'" + textOf(v) + "'";
                    sql.append('(').append(v).append(", '").append(tsOf(v)).append("', ")
                            .append(text).append(", ").append(text).append(", ").append(text).append(')');
                }
                execute(sql.toString());
                execute("INSERT INTO " + t + " (v, ts) VALUES (99, '2024-01-02T00:00:00.000000Z')");
            }
            drainWalQueue();
            convertToParquet();
            for (String t : tables()) {
                for (String c : new String[]{"c1", "c2", "c3"}) {
                    execute("ALTER TABLE " + t + " ALTER COLUMN " + c + " TYPE " + type);
                }
            }
            drainWalQueue();
            insertO3("2024-01-01T23:00:00.000000Z");
            final List<Row> expected = topRows(8, 2, -1, "2024-01-01T23:00:00.000000Z", true);
            // row 3 held a real NULL text: 0/false after the change
            expected.set(2, new Row(3, tsOf(3), Kind.ZERO));
            assertReaders(expected);
        });
    }

    @Test
    public void testMergeAfterTopInLaterRowGroupKeepsTop() throws Exception {
        assertShape(4, "2024-01-01T05:30:00.000000Z", true);
    }

    @Test
    public void testMergeAfterTopInTopRowGroupKeepsTop() throws Exception {
        // the O3 row lands in row group 0 after the top: rows 1..3 keep their position
        assertShape(4, "2024-01-01T02:30:00.000000Z", true);
    }

    @Test
    public void testMergeAtTopKeepsTop() throws Exception {
        assertShape(4, "2024-01-01T01:30:00.000000Z", true);
    }

    @Test
    public void testMergeBeforeTopMaterializesTop() throws Exception {
        assertShape(4, "2024-01-01T00:30:00.000000Z", false);
    }

    @Test
    public void testMergeSplitKeepsTopInSecondRowGroup() throws Exception {
        // converted with row groups of 6 rows, top 5; with row groups of 4 the merge of a row at the
        // timestamp of row 6 (05:00) into row group 0 writes 7 rows in two row groups, of 4 and 3 rows.
        // A non-dedup row goes after the equal row: rows 1..6 keep their place, the second row group
        // starts at row 5, the last top row.
        setInPlaceProperties(6);
        assertMemoryLeak(() -> {
            createShapeTables("", 5);
            node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
            insertO3("2024-01-01T05:00:00.000000Z");
            assertReaders(topRows(8, 5, -1, "2024-01-01T05:00:00.000000Z", true));
        });
    }

    @Test
    public void testNonDedupTieBeforeTopMaterializesTop() throws Exception {
        // rows 4..6 at 03:00 across row groups 0 and 1, top 4 inside row group 0; O3 rows at 02:00 and
        // 03:00: the prefix is rows 1..3, the top ends past it and materializes, as native. The row at
        // 03:00 goes after row 6, into row group 1
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables("", 4, 8, 5, 6);
            insertO3Rows(o3Row(50, "2024-01-01T02:00:00.000000Z"), o3Row(51, "2024-01-01T03:00:00.000000Z"));
            final List<Row> expected = topRows(8, 4, -1, null, false);
            expected.add(3, new Row(50, "2024-01-01T02:00:00.000000Z", Kind.O3));
            expected.add(7, new Row(51, "2024-01-01T03:00:00.000000Z", Kind.O3));
            assertReaders(expected);
        });
    }

    @Test
    public void testNonDedupTieInNextRowGroupKeepsTop() throws Exception {
        // rows 4..6 at 03:00 across row groups 0 and 1, top 5 ends inside row group 1; the O3 row at
        // 03:00 goes after row 6: rows 1..6 keep their position and the top stays, as native
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables("", 5, 8, 5, 6);
            insertO3("2024-01-01T03:00:00.000000Z");
            final List<Row> expected = topRows(8, 5, -1, null, true);
            expected.add(6, new Row(50, "2024-01-01T03:00:00.000000Z", Kind.O3));
            assertReaders(expected);
        });
    }

    @Test
    public void testNonDedupTieInNextRowGroupRewriteKeepsTop() throws Exception {
        // the shape of testNonDedupTieInNextRowGroupKeepsTop, with unused-max-bytes -1 forcing a full
        // rewrite: the rewrite copies row group 0 and merges the O3 row at 03:00 into row group 1 after
        // row 6, so rows 1..5 keep their NULL top, as native
        setInPlaceProperties(4);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, -1);
        assertMemoryLeak(() -> {
            createShapeTables("", 5, 8, 5, 6);
            insertO3("2024-01-01T03:00:00.000000Z");
            final List<Row> expected = topRows(8, 5, -1, null, true);
            expected.add(6, new Row(50, "2024-01-01T03:00:00.000000Z", Kind.O3));
            assertReaders(expected);
        });
    }

    @Test
    public void testO3BetweenRowGroupsKeepsTop() throws Exception {
        // the row at 03:30 goes into a row group of its own between row groups 0 and 1
        assertShape(4, "2024-01-01T03:30:00.000000Z", true);
    }

    @Test
    public void testRepeatedAppendsAndReopenKeepTop() throws Exception {
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables("");
            insertO3("2024-01-01T22:00:00.000000Z");
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            insertO3("2024-01-01T23:00:00.000000Z");
            final List<Row> expected = topRows(8, 2, -1, "2024-01-01T22:00:00.000000Z", true);
            expected.add(new Row(50, "2024-01-01T23:00:00.000000Z", Kind.O3));
            assertReaders(expected);
        });
    }

    @Test
    public void testTwoPartitionsInOneCommitKeepTops() throws Exception {
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables("");
            for (String t : tables()) {
                execute("INSERT INTO " + t + " (v, ts) VALUES (100, '2024-01-03T00:00:00.000000Z')");
            }
            drainWalQueue();
            // 2024-01-02 holds row 99 with values, convert it too; its single row group goes through
            // the rewrite while 2024-01-01 updates in place
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
            drainWalQueue();
            for (String t : tables()) {
                execute("INSERT INTO " + t + " (v, ts, c1, c2, c3) VALUES "
                        + "(50, '2024-01-01T23:00:00.000000Z', " + o3Literal() + ", " + o3Literal() + ", " + o3Literal() + "), "
                        + "(51, '2024-01-02T23:00:00.000000Z', " + o3Literal() + ", " + o3Literal() + ", " + o3Literal() + ")");
            }
            drainWalQueue();
            final List<Row> expected = topRows(8, 2, -1, "2024-01-01T23:00:00.000000Z", true);
            assertReaders(expected, true, "2024-01-01", "2024-01-02");
        });
    }

    @Test
    public void testTwoPartitionsInOneCommitKeepOwnTops() throws Exception {
        // 2024-01-01 holds rows 1..8 before the columns exist (a top of the whole partition),
        // 2024-01-02 rows 1, 2 before them and rows 3..8 after (top 2). One commit appends to
        // 2024-01-01, which keeps its top, and merges before the top of 2024-01-02, which
        // materializes it: each partition keeps the tops below its own limit
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            for (String t : tables()) {
                createBaseTable(t, "");
                execute("INSERT INTO " + t + " (v, ts) VALUES " + rowsNoValue(1, 8) + ", "
                        + "(1, '2024-01-02T00:00:00.000000Z'), (2, '2024-01-02T01:00:00.000000Z')");
                addColumns(t);
                final StringBuilder sql = new StringBuilder("INSERT INTO " + t + " (v, ts, c1, c2, c3) VALUES ");
                for (int v = 3; v <= 8; v++) {
                    if (v > 3) {
                        sql.append(", ");
                    }
                    final String literal = literalOf(v);
                    sql.append('(').append(v).append(", '").append(tsOf(v).replace(O3_DAY, "2024-01-02")).append("', ")
                            .append(literal).append(", ").append(literal).append(", ").append(literal).append(')');
                }
                execute(sql.toString());
                execute("INSERT INTO " + t + " (v, ts) VALUES (100, '2024-01-03T00:00:00.000000Z')");
            }
            drainWalQueue();
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            drainWalQueue();
            for (String t : tables()) {
                execute("INSERT INTO " + t + " (v, ts, c1, c2, c3) VALUES "
                        + "(50, '2024-01-01T23:00:00.000000Z', " + o3Literal() + ", " + o3Literal() + ", " + o3Literal() + "), "
                        + "(50, '2024-01-02T00:30:00.000000Z', " + o3Literal() + ", " + o3Literal() + ", " + o3Literal() + ")");
            }
            drainWalQueue();
            final List<Row> expectedDay2 = topRows(8, 2, -1, null, false);
            expectedDay2.add(1, new Row(50, "2024-01-02T00:30:00.000000Z", Kind.O3));
            assertReaders(
                    true,
                    new String[]{"2024-01-01", "2024-01-02"},
                    List.of(topRows(8, 8, -1, "2024-01-01T23:00:00.000000Z", true), expectedDay2)
            );
        });
    }

    @Test
    public void testReplaceRangeTailDeleteAtTopKeepsTop() throws Exception {
        // Empty-O3 tail replace-delete leaving K=2 surviving rows when top == 2: both native and
        // parquet keep top 2 (reading NULL after ALTER COLUMN TYPE).
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables("", 2);
            for (String t : tables()) {
                final TableToken token = engine.verifyTableName(t);
                try (WalWriter walWriter = engine.getWalWriter(token)) {
                    walWriter.commitWithParams(
                            MicrosTimestampDriver.floor("2024-01-01T02:00:00.000000Z"),
                            MicrosTimestampDriver.floor("2024-01-01T10:00:00.000000Z"),
                            WAL_DEDUP_MODE_REPLACE_RANGE
                    );
                }
            }
            drainWalQueue();
            final List<Row> expected = new ArrayList<>();
            expected.add(new Row(1, tsOf(1), Kind.NULL));
            expected.add(new Row(2, tsOf(2), Kind.NULL));
            assertReaders(expected);
            assertKeptTopNullCount(2);
        });
    }

    @Test
    public void testReplaceRangeTailReplaceInsideTopMaterializesTop() throws Exception {
        // Tail replace-range leaving 2 surviving rows when old column top was 3 (oldTop > prefixRowCount):
        // both native and parquet materialize the top to 0/false (columnTop = 0).
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables("", 3);
            for (String t : tables()) {
                final TableToken token = engine.verifyTableName(t);
                try (WalWriter walWriter = engine.getWalWriter(token)) {
                    final TableWriter.Row row = walWriter.newRow(MicrosTimestampDriver.floor("2024-01-01T02:30:00.000000Z"));
                    row.putInt(0, 50);
                    switch (type) {
                        case "BOOLEAN" -> {
                            row.putBool(2, true);
                            row.putBool(3, true);
                            row.putBool(4, true);
                        }
                        case "BYTE" -> {
                            row.putByte(2, (byte) 9);
                            row.putByte(3, (byte) 9);
                            row.putByte(4, (byte) 9);
                        }
                        case "SHORT" -> {
                            row.putShort(2, (short) 999);
                            row.putShort(3, (short) 999);
                            row.putShort(4, (short) 999);
                        }
                        case "CHAR" -> {
                            row.putChar(2, 'q');
                            row.putChar(3, 'q');
                            row.putChar(4, 'q');
                        }
                        default -> throw new IllegalStateException(type);
                    }
                    row.append();
                    walWriter.commitWithParams(
                            MicrosTimestampDriver.floor("2024-01-01T02:00:00.000000Z"),
                            MicrosTimestampDriver.floor("2024-01-01T10:00:00.000000Z"),
                            WAL_DEDUP_MODE_REPLACE_RANGE
                    );
                }
            }
            drainWalQueue();
            final List<Row> expected = new ArrayList<>();
            expected.add(new Row(1, tsOf(1), Kind.ZERO));
            expected.add(new Row(2, tsOf(2), Kind.ZERO));
            expected.add(new Row(50, "2024-01-01T02:30:00.000000Z", Kind.O3));
            assertReaders(expected);
            assertMaterializedTopColumnTopZero();
        });
    }

    @Test
    public void testWalLagAppendMatchesParquetO3MergeAtTop() throws Exception {
        // Regression for WAL lag coalescing on native vs no-lag immediate commits on Parquet:
        // rows 1..6 exist before c1..c3 are added (top 6). With single-txn WAL apply
        // (DEBUG_WAL_APPLY_MAX_TXN_BLOCK_SIZE = 1) and lag txn count 2:
        // - Txn 1 (20:00) is parked in WAL lag on native (tw) and committed immediately on Parquet (pt) with top 6.
        // - Txn 2 (17:00, 23:00) flushes WAL lag as one pure append on native (tw), while on Parquet (pt) it runs
        //   an O3 merge at prefixRowCount == 6 == top.
        // Both must keep top 6.
        Assume.assumeTrue(isWal);
        setInPlaceProperties(4);
        node1.setProperty(PropertyKey.DEBUG_WAL_APPLY_MAX_TXN_BLOCK_SIZE, 1);
        node1.setProperty(PropertyKey.CAIRO_WAL_MAX_LAG_SIZE, 100);
        node1.setProperty(PropertyKey.CAIRO_WAL_MAX_LAG_TXN_COUNT, 2);
        assertMemoryLeak(() -> {
            for (String t : tables()) {
                execute("CREATE TABLE " + t + " (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL"
                        + ("pt".equals(t) ? " FORMAT PARQUET" : "")
                        + " DEDUP UPSERT KEYS(ts)");
                execute("INSERT INTO " + t + " (v, ts) VALUES " + rowsNoValue(1, 6));
            }
            drainWalQueue();
            for (String t : tables()) {
                addColumns(t);
            }
            drainWalQueue();
            // Txn 1: row at 20:00 (held in WAL lag on native; committed immediately on Parquet)
            for (String t : tables()) {
                execute("INSERT INTO " + t + " (v, ts, c1, c2, c3) VALUES "
                        + "(20, '2024-01-01T20:00:00.000000Z', " + o3Literal() + ", " + o3Literal() + ", " + o3Literal() + ")");
            }
            // Txn 2: O3 rows spanning 17:00..23:00 (pure append on native after lag flush; O3 merge at top 6 on Parquet)
            for (String t : tables()) {
                execute("INSERT INTO " + t + " (v, ts, c1, c2, c3) VALUES "
                        + "(17, '2024-01-01T17:00:00.000000Z', " + o3Literal() + ", " + o3Literal() + ", " + o3Literal() + "), "
                        + "(23, '2024-01-01T23:00:00.000000Z', " + o3Literal() + ", " + o3Literal() + ", " + o3Literal() + ")");
            }
            drainWalQueue();
            final List<Row> expected = new ArrayList<>();
            for (int v = 1; v <= 6; v++) {
                expected.add(new Row(v, tsOf(v), Kind.NULL));
            }
            expected.add(new Row(17, "2024-01-01T17:00:00.000000Z", Kind.O3));
            expected.add(new Row(20, "2024-01-01T20:00:00.000000Z", Kind.O3));
            expected.add(new Row(23, "2024-01-01T23:00:00.000000Z", Kind.O3));
            assertReaders(expected);
            assertKeptTopNullCount(6);
        });
    }

    @Test
    public void testWideTopMergeAfterTopKeepsTop() throws Exception {
        // top 6 runs from row group 0 into row group 1; the O3 row lands in row group 1 after the top
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables("", 6);
            insertO3("2024-01-01T06:30:00.000000Z");
            assertReaders(topRows(8, 6, -1, "2024-01-01T06:30:00.000000Z", true));
        });
    }

    // asserts that the one commit into the parquet partitions of pt since the counts and the name txn of 2024-01-01 were
    // taken updated 2024-01-01 in place
    private static void assertUpdatedInPlace(long nameTxn, O3ParquetPathCounts paths) {
        Assert.assertEquals("in-place updates", 1, paths.getInPlace());
        Assert.assertEquals("rewrites", 0, paths.getRewrite());
        Assert.assertEquals("name txn", nameTxn, partitionNameTxn(engine, "pt", 0));
    }

    // the rows of the query, with NULL and 0 or false as one value in NO_SENTINEL_COLUMNS
    private static String normalizedRows(String sql) throws Exception {
        sink.clear();
        printSql(sql);
        return normalizeNoSentinelNulls(sink);
    }

    // replaces the NULL, 0 and false cells of NO_SENTINEL_COLUMNS in the tab-separated rows, under a header row,
    // with one text
    private static String normalizeNoSentinelNulls(CharSequence rows) {
        final String[] lines = rows.toString().split("\n", -1);
        final String[] header = lines[0].split("\t", -1);
        final StringBuilder normalized = new StringBuilder(lines[0]);
        for (int i = 1; i < lines.length; i++) {
            normalized.append('\n');
            final String[] cells = lines[i].split("\t", -1);
            for (int c = 0; c < cells.length; c++) {
                if (c > 0) {
                    normalized.append('\t');
                }
                final boolean isNullOrZero = c < header.length && NO_SENTINEL_COLUMNS.contains(header[c]) && NULL_OR_ZERO_TEXTS.contains(cells[c]);
                normalized.append(isNullOrZero ? "NULL or 0" : cells[c]);
            }
        }
        return normalized.toString();
    }

    // the shifts of TYPE_TARGET_SHIFTS: TestUtils prints the seeds, -Dfuzz.s0 and -Dfuzz.s1 set them
    private static int[] drawTypeTargetShifts() {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final int[] shifts = {rnd.nextInt(TYPE_TARGETS.length), rnd.nextInt(TYPE_TARGETS.length)};
        LOG.info().$("type and lazy target shifts [withWal=").$(shifts[0]).$(", noWal=").$(shifts[1]).I$();
        return shifts;
    }

    private static long getIdentityCheckDecodedColumnCount() {
        try (TableWriter writer = getWriter("pt")) {
            return writer.getUpsertIdentityCheckDecodedColumnCount();
        }
    }

    // Rewrites the non-zero column tops that the parquet file of 2024-01-01 of pt records to 0, in place: the file then
    // holds the NULLs of the tops and records no top, as the O3 merge of QuestDB 10.0.1 and older, which zeroed the
    // column tops of the file, left it. JSON whitespace pads each top to the width of its digits, so the footer keeps
    // its length and the _pm file its offsets.
    private static void eraseFileColumnTops() throws Exception {
        engine.releaseAllWriters();
        engine.releaseAllReaders();
        final String parquetFile;
        try (TableReader reader = engine.getReader("pt"); Path path = new Path()) {
            path.of(configuration.getDbRoot()).concat(reader.getTableToken());
            TableUtils.setPathForParquetPartition(
                    path,
                    reader.getMetadata().getTimestampType(),
                    reader.getPartitionedBy(),
                    reader.getPartitionTimestampByIndex(0),
                    reader.getTxFile().getPartitionNameTxn(0)
            );
            parquetFile = path.toString();
        }
        engine.releaseAllReaders();
        final java.nio.file.Path file = Paths.get(parquetFile);
        final byte[] bytes = Files.readAllBytes(file);
        // ISO-8859-1 maps each byte to one char, so a match offset is a byte offset
        final Matcher topMatcher = Pattern.compile("\"column_top\":([1-9][0-9]*)")
                .matcher(new String(bytes, StandardCharsets.ISO_8859_1));
        int erasedTopCount = 0;
        while (topMatcher.find()) {
            bytes[topMatcher.start(1)] = '0';
            for (int i = topMatcher.start(1) + 1; i < topMatcher.end(1); i++) {
                bytes[i] = ' ';
            }
            erasedTopCount++;
        }
        Assert.assertTrue("the parquet file records no column top to erase", erasedTopCount > 0);
        Files.write(file, bytes);
    }

    private static long getMergeDecodedColumnCount() {
        try (TableWriter writer = getWriter("pt")) {
            return writer.getParquetMergeDecodedColumnCount();
        }
    }

    // names of the directories of the 2024-01-01 partition of the table, of every version that is on disk
    private static Set<String> listPartitionDirs(TableToken tableToken) {
        final String[] dirs = new File(root, tableToken.getDirName()).list((dir, name) -> name.startsWith(O3_DAY));
        Assert.assertNotNull(dirs);
        return new HashSet<>(Arrays.asList(dirs));
    }

    // a facade that, while isFailing, fails to open data.parquet of pt for writing or, when isWriteFailure, hands out
    // a read-only descriptor, whose first write fails
    private static TestFilesFacadeImpl newParquetOpenFailureFacade(AtomicBoolean isFailing, AtomicBoolean isWriteFailure) {
        return new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (isFailing.get() && Utf8s.endsWithAscii(name, TableUtils.PARQUET_PARTITION_NAME)
                        && Utf8s.containsAscii(name, "pt~")) {
                    if (!isWriteFailure.get()) {
                        return -1;
                    }
                    // a read-only descriptor: the updater takes it, its first write fails
                    super.close(super.openRW(name, opts));
                    return super.openRONoCache(name);
                }
                return super.openRW(name, opts);
            }
        };
    }

    // Sets the ratio of the dead-bytes rewrite gate halfway between the share of the parquet file of 2024-01-01 of pt
    // that the bytes it holds unused and row group 2 make, and that share with row group 0 as well: by the formula of
    // the gate, a commit that re-encodes row group 2 updates the partition in place, one that also counts row group 0
    // rewrites it
    private static void setRewriteRatioUnderFirstRowGroup() {
        final long unusedBytes = parquetUnusedBytes(engine, "pt", 0);
        final long parquetFileSize = parquetFileSize(engine, "pt", 0);
        final long rowGroup0Size = parquetRowGroupCompressedSize(engine, "pt", 0, 0);
        final long rowGroup2Size = parquetRowGroupCompressedSize(engine, "pt", 0, 2);
        final double ratio = (unusedBytes + rowGroup2Size + rowGroup0Size / 2.0) / parquetFileSize;
        Assert.assertFalse(isDeadBytesRewriteExpected(unusedBytes, parquetFileSize, rowGroup2Size, ratio, Long.MAX_VALUE));
        Assert.assertTrue(isDeadBytesRewriteExpected(unusedBytes, parquetFileSize, rowGroup0Size + rowGroup2Size, ratio, Long.MAX_VALUE));
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, Double.toString(ratio));
    }

    private static String tsOf(int v) {
        return String.format("2024-01-01T%02d:00:00.000000Z", v - 1);
    }

    // the VALUES tuple of row v of createTwoColumnTopTables() in TWO_COLUMN_TOP_COLUMNS with the values it stores: c
    // is v % 2 == 0, NULL in the rows of its top, s is -v, NULL in the rows of its top
    private static String twoColumnRow(int v, int topC, int topS) {
        return "(" + v + ", '" + tsOf(v) + "', " + (v <= topC ? "NULL" : Boolean.toString(v % 2 == 0)) + ", "
                + (v <= topS ? "NULL" : Integer.toString(-v)) + ")";
    }

    private void addColumns(String table) throws Exception {
        for (String c : new String[]{"c1", "c2", "c3"}) {
            execute("ALTER TABLE " + table + " ADD COLUMN " + c + " " + type);
        }
        execute("ALTER TABLE " + table + " ADD COLUMN ci INT");
        execute("ALTER TABLE " + table + " ADD COLUMN cv VARCHAR");
        execute("ALTER TABLE " + table + " ADD COLUMN cg GEOHASH(1c)");
        execute("ALTER TABLE " + table + " ADD COLUMN cd DECIMAL(2,1)");
    }

    // the columns of every type are added after the conversion of rowCount rows (row groups of 4); an
    // append rewrites the file with a null chunk per column and row group. Old rows read NULL, the O3
    // row its values, before and after a lazy change of the no-sentinel column of the tested type and
    // of INT, VARCHAR, DOUBLE and SYMBOL columns
    private void assertAbsentColumnsOfEveryTypeReadNull(int rowCount) throws Exception {
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createEveryTypeTables(rowCount);
            insertEveryTypeO3("2024-01-01T23:00:00.000000Z");
            assertPtMatchesTw();
            assertEveryTypeNullCounts(rowCount, 1);

            final String noSentinelColumn = everyTypeColumnOf(type);
            final String[] lazyColumns = {noSentinelColumn, "cint", "cvarchar", "cdouble", "csym"};
            final String[] lazyTargets = {lazyTarget, "VARCHAR", "INT", "INT", "VARCHAR"};
            for (String t : tables()) {
                for (int i = 0; i < lazyColumns.length; i++) {
                    execute("ALTER TABLE " + t + " ALTER COLUMN " + lazyColumns[i] + " TYPE " + lazyTargets[i]);
                }
            }
            drainWalQueue();
            assertPtMatchesTw();
            final StringSink expected = new StringSink();
            expected.put("v\t").put(String.join("\t", lazyColumns)).put('\n');
            for (int v = 1; v <= rowCount; v++) {
                expected.put(v).put('\t').put(renderAs(null, lazyTarget)).put("\t\tnull\tnull\t\n");
            }
            expected.put("50\t").put(renderAs(o3Text(), lazyTarget)).put("\t7\t42\t3\tsym\n");
            assertQuery("SELECT v, " + String.join(", ", lazyColumns) + " FROM pt WHERE ts IN '" + O3_DAY + "' ORDER BY ts")
                    .noLeakCheck()
                    .returns(expected.toString());
            for (String column : lazyColumns) {
                assertNullCounts(column, rowCount, 1);
            }
        });
    }

    // changes BYTE w of the tables made by createEveryTypeValueTables() lazily to INT, then asserts that pt
    // matches tw and that w reads NULL in nullCount rows of 2024-01-01
    private void assertByteColumnW(long nullCount) throws Exception {
        for (String t : tables()) {
            execute("ALTER TABLE " + t + " ALTER COLUMN w TYPE INT");
        }
        drainWalQueue();
        assertPtMatchesTw();
        assertQuery("SELECT count() FROM pt WHERE ts IN '" + O3_DAY + "' AND w IS NULL")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\n" + nullCount + "\n");
    }

    // the filter on the lazily changed c2, JIT on and off, finds the rows that read NULL: at most maxCount,
    // the top rows, which read NULL or 0 or false, see NO_SENTINEL_COLUMNS
    private void assertC2NullCount(String day, long maxCount) throws Exception {
        sink.clear();
        printSql("SELECT c2 FROM pt WHERE ts IN '" + day + "'");
        final String nullText = renderAs(null, lazyTarget);
        long nullRowCount = 0;
        // the header row first, and an empty text after the last row
        final String[] lines = sink.toString().split("\n", -1);
        for (int i = 1; i < lines.length - 1; i++) {
            if (lines[i].equals(nullText)) {
                nullRowCount++;
            }
        }
        Assert.assertTrue(nullRowCount + " > " + maxCount, nullRowCount <= maxCount);
        final String nullCount = "count\n" + nullRowCount + "\n";
        for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
            sqlExecutionContext.setJitMode(jitMode);
            assertQuery("SELECT count() FROM pt WHERE ts IN '" + day + "' AND c2 IS NULL")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(nullCount);
        }
    }

    private void assertDayRows(
            String[] days,
            List<List<Row>> expectedByDay,
            boolean isC1Altered,
            boolean isC2Altered,
            boolean isC3Altered
    ) throws Exception {
        for (int i = 0, n = expectedByDay.size(); i < n; i++) {
            TestUtils.assertEquals(
                    normalizeNoSentinelNulls(render(expectedByDay.get(i), isC1Altered, isC2Altered, isC3Altered)),
                    normalizedRows("SELECT v, c1, c2, c3 FROM pt WHERE ts IN '" + days[i] + "' ORDER BY ts")
            );
        }
    }

    // DOUBLE d and FLOAT f exist from the start, rows 7, 8 hold values, d and f of row 7 as given; the commit
    // resends row 7 with the given d and f (plus an identical row 2 when isRow2Included is true) and adds a row at
    // 23:00. The top (6) stays when isTopKept
    private void assertFloatReplay(String storedD, String storedF, String resentD, String resentF, boolean isTopKept) throws Exception {
        assertFloatReplay(storedD, storedF, resentD, resentF, isTopKept, false);
    }

    private void assertFloatReplay(
            String storedD,
            String storedF,
            String resentD,
            String resentF,
            boolean isTopKept,
            boolean isRow2Included
    ) throws Exception {
        for (String t : tables()) {
            createBaseTable(t, " DEDUP UPSERT KEYS(ts)");
            execute("ALTER TABLE " + t + " ADD COLUMN d DOUBLE");
            execute("ALTER TABLE " + t + " ADD COLUMN f FLOAT");
            execute("INSERT INTO " + t + " (v, ts) VALUES " + rowsNoValue(1, 6));
            addColumns(t);
            execute("INSERT INTO " + t + " (v, ts, c1, c2, c3, d, f) VALUES "
                    + "(7, '" + tsOf(7) + "', " + literalOf(7) + ", " + literalOf(7) + ", " + literalOf(7) + ", " + storedD + ", " + storedF + "::FLOAT), "
                    + "(8, '" + tsOf(8) + "', " + literalOf(8) + ", " + literalOf(8) + ", " + literalOf(8) + ", 2.0, 2.0::FLOAT)");
            execute("INSERT INTO " + t + " (v, ts) VALUES (99, '2024-01-02T00:00:00.000000Z')");
        }
        drainWalQueue();
        convertToParquet();
        final String row2Prefix = isRow2Included
                ? "(2, '" + tsOf(2) + "', NULL, NULL, NULL, NULL, NULL), "
                : "";
        for (String t : tables()) {
            execute("INSERT INTO " + t + " (v, ts, c1, c2, c3, d, f) VALUES "
                    + row2Prefix
                    + "(7, '" + tsOf(7) + "', " + literalOf(7) + ", " + literalOf(7) + ", " + literalOf(7) + ", " + resentD + ", " + resentF + "::FLOAT), "
                    + "(50, '2024-01-01T23:00:00.000000Z', " + o3Literal() + ", " + o3Literal() + ", " + o3Literal() + ", 1.0, 1.0::FLOAT)");
        }
        drainWalQueue();
        assertReaders(topRows(8, 6, -1, "2024-01-01T23:00:00.000000Z", isTopKept));
    }

    // for an update in place and for a rewrite, which the column added after the conversion forces: the tables of
    // createShapeTables() with top 2 and rowCount rows, then a commit of the rows while data.parquet of pt fails to
    // open for writing, or its first write fails, see newParquetOpenFailureFacade(). The table suspends and keeps no
    // partition directory of the failed commit; once it resumes, the commit applies and the tables read the expected
    // rows
    private void assertFailedCommitThenRetry(
            AtomicBoolean isFailing,
            AtomicBoolean isWriteFailure,
            int rowCount,
            String[] rows,
            List<Row> expected
    ) throws Exception {
        assertFailedCommitThenRetry(isFailing, isWriteFailure, rowCount, rows, expected, false);
    }

    // assertFailedCommitThenRetry() over the tables of createShapeTables(), with the column tops recorded in the
    // parquet file when isFileTop, see createFileTopShapeTables()
    private void assertFailedCommitThenRetry(
            AtomicBoolean isFailing,
            AtomicBoolean isWriteFailure,
            int rowCount,
            String[] rows,
            List<Row> expected,
            boolean isFileTop
    ) throws Exception {
        for (boolean isRewrite : new boolean[]{false, true}) {
            for (boolean isWrite : new boolean[]{false, true}) {
                createShapeTables(" DEDUP UPSERT KEYS(ts)", 2, rowCount, -1, -1, this::literalOf, Integer::toString, isFileTop);
                if (isRewrite) {
                    for (String t : tables()) {
                        execute("ALTER TABLE " + t + " ADD COLUMN extra INT");
                    }
                    drainWalQueue();
                }
                final TableToken tableToken = engine.verifyTableName("pt");
                final Set<String> partitionDirs = listPartitionDirs(tableToken);
                isWriteFailure.set(isWrite);
                isFailing.set(true);
                insertUpsertRows(rows);
                Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tableToken));
                // a failed rewrite removes the directory it created
                Assert.assertTrue(partitionDirs.containsAll(listPartitionDirs(tableToken)));
                isFailing.set(false);
                execute("ALTER TABLE pt RESUME WAL");
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
                assertReaders(expected);
                dropTables();
            }
        }
    }

    // createFloatTables() with d and f of row 7 as stored, then a commit that resends row 7 with the given d and f
    // and changes row 11: asserts that the merges decode the 11 columns of row groups 1 and 2 once and write the
    // given number of rows, that d and f of row 7 read as expected and that pt matches tw; the top (2) stays
    private void assertFloatReplayThenChanged(
            String storedD,
            String storedF,
            String resentD,
            String resentF,
            long writtenRows,
            String expectedRow7
    ) throws Exception {
        createFloatTables(storedD, storedF);
        assertDecodedColumnsAndWrittenRows(
                FLOAT_COLUMNS,
                22,
                writtenRows,
                floatRow(7, resentD, resentF),
                "(50, '" + tsOf(11) + "', " + o3Literal() + ", " + o3Literal() + ", " + o3Literal() + ", 1.0, 1.0::FLOAT)"
        );
        assertQuery("SELECT d, f FROM pt WHERE ts = '" + tsOf(7) + "'")
                .noLeakCheck()
                .returns("d\tf\n" + expectedRow7 + "\n");
        assertReaders(topRows(12, 2, 11, null, true));
        dropTables();
    }

    // inserts the rows into pt and tw, then asserts that the identity check of the UPSERT commit into the parquet
    // partition of pt decoded the given number of columns
    private void assertIdentityCheckDecodedColumns(long expectedCount, String... rows) throws Exception {
        final long count = getIdentityCheckDecodedColumnCount();
        insertUpsertRows(rows);
        Assert.assertEquals(expectedCount, getIdentityCheckDecodedColumnCount() - count);
    }

    // the commit of testDedupUpsertIdenticalThenChangedLeavesRowGroupUnchanged, then, when isReopen, a check that pt
    // matches tw and a reopen of the writers and readers, then a second commit with another change of row 11: it
    // decodes and writes as much as the first and leaves row group 1 in place again
    private void assertIdenticalThenChangedTwice(boolean isReopen) throws Exception {
        setInPlaceProperties(4);
        assertMemoryLeak(() -> {
            createShapeTables(" DEDUP UPSERT KEYS(ts)", 2, 12, -1);
            final long writtenRows = 4;
            assertDecodedColumnsAndWrittenRows(18, writtenRows, storedRow(6, 2), newRow(tsOf(11)));
            if (isReopen) {
                assertPtMatchesTw();
                engine.releaseAllWriters();
                engine.releaseAllReaders();
                assertPtMatchesTw();
            }
            assertDecodedColumnsAndWrittenRows(
                    18,
                    writtenRows,
                    storedRow(6, 2),
                    rowOf(51, tsOf(11), o3Literal(), "51", "'51'", "#s", "5.5m")
            );
            final List<Row> expected = topRows(12, 2, 11, null, true);
            expected.set(10, new Row(51, tsOf(11), Kind.O3));
            assertReaders(expected);
        });
    }

    // the chunk null counts of the column in the row groups of the 2024-01-01 parquet partition of pt, comma
    // separated, '?' where the chunk carries no null count. A row group of a column of NO_SENTINEL_COLUMNS that a
    // commit stored holds 0 or false instead of the NULLs of its top rows, so its null count may be 0 as well
    private void assertChunkNullCounts(String column, String expected) {
        try (TableReader reader = engine.getReader("pt")) {
            // 2024-01-01 is the first partition
            reader.openPartition(0);
            final ParquetMetaFileReader meta = reader.getAndInitParquetPartitionDecoder(0).metadata();
            final int columnIndex = meta.getColumnIndex(column);
            final String[] expectedCounts = expected.split(",");
            final StringSink sink = new StringSink();
            for (int rg = 0, n = meta.getRowGroupCount(); rg < n; rg++) {
                if (rg > 0) {
                    sink.put(',');
                }
                if (meta.hasChunkNullCount(rg, columnIndex)) {
                    final long nullCount = meta.getChunkNullCount(rg, columnIndex);
                    final boolean isStoredTop = NO_SENTINEL_COLUMNS.contains(column) && nullCount == 0 && rg < expectedCounts.length;
                    sink.put(isStoredTop ? expectedCounts[rg] : Long.toString(nullCount));
                } else {
                    sink.put('?');
                }
            }
            TestUtils.assertEquals(expected, sink);
        }
    }

    // inserts the rows into pt, then asserts that the commit into the parquet partitions of pt decoded the given
    // number of columns in its row group merges, the UPSERT identity check included, and wrote the given number of
    // rows; then inserts the rows into tw
    private void assertDecodedColumnsAndWrittenRows(long expectedDecodedCount, long expectedWrittenRows, String... rows) throws Exception {
        assertDecodedColumnsAndWrittenRows(UPSERT_COLUMNS, expectedDecodedCount, expectedWrittenRows, rows);
    }

    // assertDecodedColumnsAndWrittenRows() of rows that hold the given columns
    private void assertDecodedColumnsAndWrittenRows(
            String columns,
            long expectedDecodedCount,
            long expectedWrittenRows,
            String... rows
    ) throws Exception {
        final long decodedCount = getMergeDecodedColumnCount();
        final long writtenRows = engine.getMetrics().tableWriterMetrics().getPhysicallyWrittenRows();
        execute("INSERT INTO pt (" + columns + ") VALUES " + String.join(", ", rows));
        drainWalQueue();
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("pt")));
        Assert.assertEquals(expectedDecodedCount, getMergeDecodedColumnCount() - decodedCount);
        Assert.assertEquals(expectedWrittenRows, engine.getMetrics().tableWriterMetrics().getPhysicallyWrittenRows() - writtenRows);
        execute("INSERT INTO tw (" + columns + ") VALUES " + String.join(", ", rows));
        drainWalQueue();
    }

    // pt matches tw now, after the lazy ALTER of c2, after ALTER c1 TYPE SYMBOL and after CONVERT TO NATIVE and
    // ALTER c3 TYPE SYMBOL, see assertReaders()
    private void assertMatchesTwin() throws Exception {
        assertReaders(true, new String[]{O3_DAY}, List.of());
    }

    // asserts that pt matches tw, then changes c of the tables of createTwoColumnTopTables() lazily to VARCHAR and s
    // to INT, and asserts that pt matches tw again and that the rows of 2024-01-01 of pt read the expected v, c, s
    private void assertTwoColumnTopRows(String expected) throws Exception {
        assertPtMatchesTw();
        for (String t : tables()) {
            execute("ALTER TABLE " + t + " ALTER COLUMN c TYPE VARCHAR");
            execute("ALTER TABLE " + t + " ALTER COLUMN s TYPE INT");
        }
        drainWalQueue();
        assertPtMatchesTw();
        assertQuery("SELECT v, c, s FROM pt WHERE ts IN '" + O3_DAY + "'")
                .noLeakCheck()
                .returns(expected);
    }

    // inserts the rows into pt and tw, then asserts that the row group merges of the commit into the parquet
    // partitions of pt decoded the given number of columns, the UPSERT identity check included
    private void assertMergeDecodedColumns(long expectedCount, String... rows) throws Exception {
        final long count = getMergeDecodedColumnCount();
        insertUpsertRows(rows);
        Assert.assertEquals(expectedCount, getMergeDecodedColumnCount() - count);
    }

    // makes the tables of createEveryTypeValueTables() with the given dedup keys and resends row 6 in one commit:
    // as stored with a new VARCHAR key when isNewKey, else with NULL in every column but v and the keys. Asserts
    // that the merge decoded each of the 28 columns of the parquet file once and that pt matches tw
    private void assertEveryTypeRow6Upsert(String keys, boolean isNewKey) throws Exception {
        createEveryTypeValueTables(" DEDUP UPSERT KEYS(" + keys + ")");
        final StringBuilder columns = new StringBuilder("v, ts");
        final StringBuilder row6 = new StringBuilder("(6, '").append(tsOf(6)).append('\'');
        for (String[] column : EVERY_TYPE_COLUMNS) {
            columns.append(", ").append(column[0]);
            if (isNewKey) {
                row6.append(", ").append("cvarchar".equals(column[0]) ? "'43'" : column[2]);
            } else {
                row6.append(", ").append(keys.contains(column[0]) ? column[2] : "NULL");
            }
        }
        final long count = getMergeDecodedColumnCount();
        for (String t : tables()) {
            execute("INSERT INTO " + t + " (" + columns + ") VALUES " + row6 + ")");
        }
        drainWalQueue();
        // v, ts and the 26 columns of every type
        Assert.assertEquals(28, getMergeDecodedColumnCount() - count);
        assertPtMatchesTw();
        assertQuery("SELECT count() FROM pt WHERE ts IN '" + O3_DAY + "'")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\n" + (isNewKey ? 9 : 8) + "\n");
        dropTables();
    }

    // inserts the rows into pt and tw, then asserts that the commit left the parquet partition of pt as it was,
    // as the native noop leaves tw: the row count, name txn, parquet size and column versions, the partition
    // directories, and no row written
    private void assertUpsertLeavesPartitionUnchanged(String... rows) throws Exception {
        final TableToken tableToken = engine.verifyTableName("pt");
        final String partitions = readTxnToString(tableToken, false, true, true, true);
        final Set<String> partitionDirs = listPartitionDirs(tableToken);
        final long writtenRows = engine.getMetrics().tableWriterMetrics().getPhysicallyWrittenRows();
        insertUpsertRows(rows);
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
        Assert.assertEquals(partitions, readTxnToString(tableToken, false, true, true, true));
        Assert.assertEquals(partitionDirs, listPartitionDirs(tableToken));
        Assert.assertEquals(writtenRows, engine.getMetrics().tableWriterMetrics().getPhysicallyWrittenRows());
    }

    private void assertEveryTypeNullCounts(long nullCount, long notNullCount) throws Exception {
        for (String[] column : EVERY_TYPE_COLUMNS) {
            if (Boolean.parseBoolean(column[3])) {
                assertNullCounts(column[0], nullCount, notNullCount);
            }
        }
    }

    // IS NULL and IS NOT NULL on a column of the parquet partition of pt
    private void assertNullCounts(String column, long nullCount, long notNullCount) throws Exception {
        assertQuery("SELECT count() FROM pt WHERE ts IN '" + O3_DAY + "' AND " + column + " IS NULL")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\n" + nullCount + "\n");
        assertQuery("SELECT count() FROM pt WHERE ts IN '" + O3_DAY + "' AND " + column + " IS NOT NULL")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\n" + notNullCount + "\n");
    }

    // pt matches its native twin tw, with NULL and 0 or false as one value in NO_SENTINEL_COLUMNS
    private void assertPtMatchesTw() throws Exception {
        final String expected = normalizedRows("tw ORDER BY ts");
        TestUtils.assertEquals(expected, normalizedRows("pt ORDER BY ts"));
    }

    // c2 lazily to the lazy target, read through the _pm decoder while the partition is parquet, then
    // c1 to SYMBOL (converts the partition to native), then (pt) CONVERT TO NATIVE and c3 to SYMBOL;
    // pt must match tw and the expected rows after each step
    private void assertReaders(List<Row> expected) throws Exception {
        assertReaders(expected, true);
    }

    private void assertReaders(List<Row> expected, boolean isAltering) throws Exception {
        assertReaders(expected, isAltering, O3_DAY);
    }

    private void assertReaders(List<Row> expected, boolean isAltering, String... parquetDays) throws Exception {
        assertReaders(isAltering, parquetDays, List.of(expected));
    }

    // checks the rows of parquetDays[i] against expectedByDay[i], for the days that have expected rows
    private void assertReaders(boolean isAltering, String[] parquetDays, List<List<Row>> expectedByDay) throws Exception {
        assertPtMatchesTw();
        assertDayRows(parquetDays, expectedByDay, false, false, false);
        if (!isAltering) {
            return;
        }
        for (String t : tables()) {
            execute("ALTER TABLE " + t + " ALTER COLUMN c2 TYPE " + lazyTarget);
        }
        drainWalQueue();
        assertPtMatchesTw();
        assertDayRows(parquetDays, expectedByDay, false, true, false);
        // the filter on the lazily changed column, JIT on and off
        for (int i = 0, n = expectedByDay.size(); i < n; i++) {
            assertC2NullCount(parquetDays[i], countTop(expectedByDay.get(i)));
        }
        for (String t : tables()) {
            execute("ALTER TABLE " + t + " ALTER COLUMN c1 TYPE SYMBOL");
        }
        drainWalQueue();
        assertPtMatchesTw();
        assertDayRows(parquetDays, expectedByDay, true, true, false);
        // the same filter once ALTER c1 TYPE SYMBOL has turned the partition native
        for (int i = 0, n = expectedByDay.size(); i < n; i++) {
            assertC2NullCount(parquetDays[i], countTop(expectedByDay.get(i)));
        }
        for (String day : parquetDays) {
            execute("ALTER TABLE pt CONVERT PARTITION TO NATIVE LIST '" + day + "'");
        }
        drainWalQueue();
        for (String t : tables()) {
            execute("ALTER TABLE " + t + " ALTER COLUMN c3 TYPE SYMBOL");
        }
        drainWalQueue();
        assertPtMatchesTw();
        assertDayRows(parquetDays, expectedByDay, true, true, true);
    }

    // Verifies after assertReaders() (when pt is converted to native and c1/c3 are SYMBOL, c2 is lazyTarget)
    // that both pt and tw preserved exact columnTop == expectedTop on c1 and c3 and exact NULL counts on c1..c3.
    private void assertKeptTopNullCount(long expectedTop) throws Exception {
        for (String t : tables()) {
            try (TableReader reader = engine.getReader(t)) {
                final long partitionTs = reader.getPartitionTimestampByIndex(0);
                for (String col : new String[]{"c1", "c3"}) {
                    final int writerIndex = reader.getMetadata().getWriterIndex(reader.getMetadata().getColumnIndex(col));
                    Assert.assertEquals(
                            t + "." + col + " columnTop",
                            expectedTop,
                            reader.getColumnVersionReader().getColumnTop(partitionTs, writerIndex)
                    );
                }
            }
            for (String col : new String[]{"c1", "c2", "c3"}) {
                assertQuery("SELECT count() FROM " + t + " WHERE ts IN '" + O3_DAY + "' AND " + col + " IS NULL")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n" + expectedTop + "\n");
            }
        }
    }

    private void assertMaterializedTopColumnTopZero() {
        for (String t : tables()) {
            try (TableReader reader = engine.getReader(t)) {
                final long partitionTs = reader.getPartitionTimestampByIndex(0);
                for (String col : new String[]{"c1", "c3"}) {
                    final int writerIndex = reader.getMetadata().getWriterIndex(reader.getMetadata().getColumnIndex(col));
                    Assert.assertEquals(
                            t + "." + col + " columnTop",
                            0L,
                            reader.getColumnVersionReader().getColumnTop(partitionTs, writerIndex)
                    );
                }
            }
        }
    }

    private void assertShape(int rowGroupSize, String o3Ts, boolean isTopKept) throws Exception {
        setInPlaceProperties(rowGroupSize);
        assertMemoryLeak(() -> {
            createShapeTables("");
            insertO3(o3Ts);
            assertReaders(topRows(8, 2, -1, o3Ts, isTopKept));
            if (isTopKept) {
                assertKeptTopNullCount(2);
            } else {
                assertMaterializedTopColumnTopZero();
            }
        });
    }

    // for the tests that depend on neither the type nor the lazy target: they run once, in WAL mode, under
    // BYTE and INT when every test method runs under every pair
    private void assumeWalOnce() {
        Assume.assumeTrue(isWal && (paramType == null || ("BYTE".equals(type) && "INT".equals(lazyTarget))));
    }

    // changes the type of control column ci on the parquet partition: the next O3 commit rewrites the
    // partition through the row group materializer
    private void changeControlColumnType() throws Exception {
        for (String t : tables()) {
            execute("ALTER TABLE " + t + " ALTER COLUMN ci TYPE LONG");
        }
        drainWalQueue();
    }

    private void convertToParquet() throws Exception {
        execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '" + O3_DAY + "'");
        drainWalQueue();
    }

    private long countTop(List<Row> rows) {
        long count = 0;
        for (Row row : rows) {
            // CHAR 0 converts to a NULL text, so a materialized CHAR top reads NULL as well
            if (row.kind == Kind.NULL || (row.kind == Kind.ZERO && "CHAR".equals(type))) {
                count++;
            }
        }
        return count;
    }

    private void createAbsentColumnTables(String extraColumn) throws Exception {
        createAbsentColumnTables(extraColumn, "");
    }

    // rows 1..8 of 2024-01-01 converted to parquet before c1..c3 exist: the columns are absent from the
    // parquet file; extraColumn (empty: none) is an INT column present in the file
    private void createAbsentColumnTables(String extraColumn, String dedup) throws Exception {
        createAbsentColumnTables(extraColumn, dedup, 8);
    }

    // the tables of createAbsentColumnTables() with rows 1..rowCount
    private void createAbsentColumnTables(String extraColumn, String dedup, int rowCount) throws Exception {
        for (String t : tables()) {
            createBaseTable(t, dedup);
            if (!extraColumn.isEmpty()) {
                execute("ALTER TABLE " + t + " ADD COLUMN " + extraColumn + " INT");
            }
            execute("INSERT INTO " + t + " (v, ts) VALUES " + rowsNoValue(1, rowCount));
            execute("INSERT INTO " + t + " (v, ts) VALUES (99, '2024-01-02T00:00:00.000000Z')");
        }
        drainWalQueue();
        convertToParquet();
        for (String t : tables()) {
            addColumns(t);
        }
        drainWalQueue();
    }

    private void createBaseTable(String table, String dedup) throws Exception {
        execute("CREATE TABLE " + table + " (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY "
                + (isWal ? "WAL" : "BYPASS WAL") + dedup);
    }

    private void createEveryTypeTables(int rowCount) throws Exception {
        createEveryTypeTables(rowCount, "");
    }

    // rows 1..rowCount of 2024-01-01 converted to parquet, then the columns of every type added
    private void createEveryTypeTables(int rowCount, String dedup) throws Exception {
        for (String t : tables()) {
            createBaseTable(t, dedup);
            execute("INSERT INTO " + t + " (v, ts) VALUES " + rowsNoValue(1, rowCount));
            execute("INSERT INTO " + t + " (v, ts) VALUES (99, '2024-01-02T00:00:00.000000Z')");
        }
        drainWalQueue();
        convertToParquet();
        for (String t : tables()) {
            for (String[] column : EVERY_TYPE_COLUMNS) {
                execute("ALTER TABLE " + t + " ADD COLUMN " + column[0] + " " + column[1]);
            }
        }
        drainWalQueue();
    }

    // DEDUP UPSERT KEYS(ts) tables with a column of every type, a value in each in rows 1..8 of 2024-01-01,
    // converted to parquet, then BYTE w added (top 8)
    private void createEveryTypeValueTables() throws Exception {
        createEveryTypeValueTables(" DEDUP UPSERT KEYS(ts)");
        for (String t : tables()) {
            execute("ALTER TABLE " + t + " ADD COLUMN w BYTE");
        }
        drainWalQueue();
    }

    // tables with the given dedup and a column of every type, a value in each in rows 1..8 of 2024-01-01,
    // converted to parquet
    private void createEveryTypeValueTables(String dedup) throws Exception {
        createEveryTypeValueTables(dedup, 8);
    }

    // the tables of createEveryTypeValueTables() with rows 1..rowCount
    private void createEveryTypeValueTables(String dedup, int rowCount) throws Exception {
        final StringBuilder columns = new StringBuilder("v INT, ts TIMESTAMP");
        final StringBuilder values = new StringBuilder();
        for (String[] column : EVERY_TYPE_COLUMNS) {
            columns.append(", ").append(column[0]).append(' ').append(column[1]);
            values.append(", ").append(column[2]);
        }
        for (String t : tables()) {
            execute("CREATE TABLE " + t + " (" + columns + ") TIMESTAMP(ts) PARTITION BY DAY WAL" + dedup);
            final StringBuilder sql = new StringBuilder("INSERT INTO " + t + " VALUES ");
            for (int v = 1; v <= rowCount; v++) {
                sql.append(v > 1 ? ", " : "").append('(').append(v).append(", '").append(tsOf(v)).append('\'').append(values).append(')');
            }
            execute(sql.toString());
            execute("INSERT INTO " + t + " (v, ts) VALUES (99, '2024-01-02T00:00:00.000000Z')");
        }
        drainWalQueue();
        convertToParquet();
    }

    private void createShapeTables(String dedup) throws Exception {
        createShapeTables(dedup, 2);
    }

    private void createShapeTables(String dedup, int top) throws Exception {
        createShapeTables(dedup, top, 8, -1);
    }

    // rows 1..rowCount, the columns added after `top` rows, 2024-01-01 converted to parquet; row
    // tiedRow (-1: none, else past the top) takes the timestamp of the row before it
    private void createShapeTables(String dedup, int top, int rowCount, int tiedRow) throws Exception {
        createShapeTables(dedup, top, rowCount, tiedRow, tiedRow);
    }

    // rows 1..rowCount, the columns added after `top` rows, 2024-01-01 converted to parquet; rows
    // tiedLo..tiedHi (-1: none) take the timestamp of row tiedLo - 1
    private void createShapeTables(String dedup, int top, int rowCount, int tiedLo, int tiedHi) throws Exception {
        createShapeTables(dedup, top, rowCount, tiedLo, tiedHi, this::literalOf, Integer::toString);
    }

    // the tables of createShapeTables() with c1..c3 of row v holding literalOfRow(v) and ci ciOfRow(v)
    private void createShapeTables(
            String dedup,
            int top,
            int rowCount,
            int tiedLo,
            int tiedHi,
            IntFunction<String> literalOfRow,
            IntFunction<String> ciOfRow
    ) throws Exception {
        createShapeTables(dedup, top, rowCount, tiedLo, tiedHi, literalOfRow, ciOfRow, false);
    }

    // the tables of createShapeTables(); isConvertedLast converts 2024-01-01 while it is the last partition and adds the
    // row of 2024-01-02 after. That conversion squashes the partition and encodes it whole; the conversion of a
    // partition before the last encodes its folders one after another and writes the rows of a top as NULLs. Both
    // record the leading column tops in the parquet file
    private void createShapeTables(
            String dedup,
            int top,
            int rowCount,
            int tiedLo,
            int tiedHi,
            IntFunction<String> literalOfRow,
            IntFunction<String> ciOfRow,
            boolean isConvertedLast
    ) throws Exception {
        for (String t : tables()) {
            createBaseTable(t, dedup);
            final StringBuilder topRows = new StringBuilder("INSERT INTO " + t + " (v, ts) VALUES ");
            for (int v = 1; v <= top; v++) {
                topRows.append(v > 1 ? ", " : "").append('(').append(v).append(", '")
                        .append(tsOf(v >= tiedLo && v <= tiedHi ? tiedLo - 1 : v)).append("')");
            }
            execute(topRows.toString());
            addColumns(t);
            final StringBuilder sql = new StringBuilder("INSERT INTO " + t + " (v, ts, c1, c2, c3, ci, cv, cg, cd) VALUES ");
            for (int v = top + 1; v <= rowCount; v++) {
                if (v > top + 1) {
                    sql.append(", ");
                }
                final String literal = literalOfRow.apply(v);
                sql.append('(').append(v).append(", '").append(tsOf(v >= tiedLo && v <= tiedHi ? tiedLo - 1 : v)).append("', ")
                        .append(literal).append(", ").append(literal).append(", ").append(literal)
                        .append(", ").append(ciOfRow.apply(v)).append(", '").append(v).append("', #s, ").append(v % 10).append(".5m)");
            }
            execute(sql.toString());
            if (!isConvertedLast) {
                insertNextDayRow(t);
            }
        }
        drainWalQueue();
        convertToParquet();
        if (isConvertedLast) {
            for (String t : tables()) {
                insertNextDayRow(t);
            }
            drainWalQueue();
        }
    }

    // createShapeTables() of rows 1..rowCount and top `top`, with the column tops recorded in the parquet file, see
    // isConvertedLast
    private void createFileTopShapeTables(String dedup, int top, int rowCount) throws Exception {
        createShapeTables(dedup, top, rowCount, -1, -1, this::literalOf, Integer::toString, true);
    }

    // rows 1..6 and a row with v = duplicateV at 03:00, the timestamp of row 4, before the columns exist (top 7),
    // rows 7, 8 with values, converted to parquet; the dedup UPSERT KEYS(ts) turns on after the conversion
    private void createStoredDuplicateTables(int duplicateV) throws Exception {
        for (String t : tables()) {
            createBaseTable(t, "");
            execute("INSERT INTO " + t + " (v, ts) VALUES " + rowsNoValue(1, 6) + ", (" + duplicateV + ", '" + tsOf(4) + "')");
            addColumns(t);
            execute("INSERT INTO " + t + " (" + UPSERT_COLUMNS + ") VALUES " + storedRow(7, 6) + ", " + storedRow(8, 6));
            execute("INSERT INTO " + t + " (v, ts) VALUES (99, '2024-01-02T00:00:00.000000Z')");
        }
        drainWalQueue();
        convertToParquet();
        for (String t : tables()) {
            execute("ALTER TABLE " + t + " DEDUP ENABLE UPSERT KEYS(ts)");
        }
        drainWalQueue();
    }

    // DEDUP UPSERT KEYS(ts) tables: DOUBLE d and FLOAT f exist from the start, the columns of addColumns() are added
    // after rows 1, 2 (top 2), rows 3..12 hold c1..c3, d and f, see floatRow(): d and f of row 7 as given, 2.0 in
    // the other rows. 2024-01-01 converted to parquet holds 11 columns
    private void createFloatTables(String storedD, String storedF) throws Exception {
        for (String t : tables()) {
            createBaseTable(t, " DEDUP UPSERT KEYS(ts)");
            execute("ALTER TABLE " + t + " ADD COLUMN d DOUBLE");
            execute("ALTER TABLE " + t + " ADD COLUMN f FLOAT");
            execute("INSERT INTO " + t + " (v, ts) VALUES " + rowsNoValue(1, 2));
            addColumns(t);
            final StringBuilder sql = new StringBuilder("INSERT INTO " + t + " (" + FLOAT_COLUMNS + ") VALUES ");
            for (int v = 3; v <= 12; v++) {
                sql.append(v > 3 ? ", " : "").append(floatRow(v, v == 7 ? storedD : "2.0", v == 7 ? storedF : "2.0"));
            }
            execute(sql.toString());
            execute("INSERT INTO " + t + " (v, ts) VALUES (99, '2024-01-02T00:00:00.000000Z')");
        }
        drainWalQueue();
        convertToParquet();
    }

    // DEDUP UPSERT KEYS(ts) tables with BOOLEAN c added after topC rows and SHORT s added after topS rows (topC <=
    // topS), rows 1..rowCount, see twoColumnRow(); 2024-01-01 converted to parquet, in row groups of 4
    private void createTwoColumnTopTables(int topC, int topS, int rowCount) throws Exception {
        createTwoColumnTopTables(topC, topS, rowCount, false);
    }

    // the tables of createTwoColumnTopTables(), converted while 2024-01-01 is the last partition when isConvertedLast,
    // see createShapeTables()
    private void createTwoColumnTopTables(int topC, int topS, int rowCount, boolean isConvertedLast) throws Exception {
        for (String t : tables()) {
            createBaseTable(t, " DEDUP UPSERT KEYS(ts)");
            execute("INSERT INTO " + t + " (v, ts) VALUES " + rowsNoValue(1, topC));
            execute("ALTER TABLE " + t + " ADD COLUMN c BOOLEAN");
            if (topS > topC) {
                final StringBuilder sql = new StringBuilder("INSERT INTO " + t + " (v, ts, c) VALUES ");
                for (int v = topC + 1; v <= topS; v++) {
                    sql.append(v > topC + 1 ? ", " : "").append('(').append(v).append(", '").append(tsOf(v)).append("', ")
                            .append(v % 2 == 0).append(')');
                }
                execute(sql.toString());
            }
            execute("ALTER TABLE " + t + " ADD COLUMN s SHORT");
            final StringBuilder sql = new StringBuilder("INSERT INTO " + t + " (" + TWO_COLUMN_TOP_COLUMNS + ") VALUES ");
            for (int v = topS + 1; v <= rowCount; v++) {
                sql.append(v > topS + 1 ? ", " : "").append(twoColumnRow(v, topC, topS));
            }
            execute(sql.toString());
            if (!isConvertedLast) {
                execute("INSERT INTO " + t + " (v, ts) VALUES (99, '2024-01-02T00:00:00.000000Z')");
            }
        }
        drainWalQueue();
        convertToParquet();
        if (isConvertedLast) {
            for (String t : tables()) {
                execute("INSERT INTO " + t + " (v, ts) VALUES (99, '2024-01-02T00:00:00.000000Z')");
            }
            drainWalQueue();
        }
    }

    private void dropTables() throws Exception {
        for (String t : tables()) {
            execute("DROP TABLE " + t);
        }
        drainWalQueue();
    }

    // the VALUES tuple of the row at the hour of the day of testDedupUpsertIdenticalThenChangedThreePartitionsResetsRange(),
    // in UPSERT_COLUMNS: v is 100 + hour, c1..c3 hold literalOf(hour + 3)
    private String dayRow(String day, int hour) {
        return rowOf(100 + hour, String.format("%sT%02d:00:00.000000Z", day, hour), literalOf(hour + 3), "NULL", "NULL", "NULL", "NULL");
    }

    private String everyTypeColumnOf(String columnType) {
        for (String[] column : EVERY_TYPE_COLUMNS) {
            if (column[1].equals(columnType)) {
                return column[0];
            }
        }
        throw new AssertionError("no column of type " + columnType);
    }

    // SQL literal of the extreme value i (0..3) of the tested type, see extremeText()
    private String extremeLiteral(int i) {
        return switch (type) {
            case "BOOLEAN" -> extremeText(i);
            case "BYTE" -> extremeText(i) + "::BYTE";
            case "SHORT" -> extremeText(i) + "::SHORT";
            default -> "'" + extremeText(i) + "'";
        };
    }

    // text of the extreme value i (0..3) of the tested type: the smallest, the largest, 0 and 1. BOOLEAN: false,
    // true, false, true; CHAR: the smallest printable, the largest, 'a' and 'z'
    private String extremeText(int i) {
        return switch (type) {
            case "BOOLEAN" -> i % 2 == 0 ? "false" : "true";
            case "BYTE" -> new String[]{"-128", "127", "0", "1"}[i];
            case "SHORT" -> new String[]{"-32768", "32767", "0", "1"}[i];
            default -> new String[]{"!", "\uFFFF", "a", "z"}[i];
        };
    }

    private void insertEveryTypeO3(String ts) throws Exception {
        final StringBuilder columns = new StringBuilder("v, ts");
        final StringBuilder values = new StringBuilder("50, '").append(ts).append('\'');
        for (String[] column : EVERY_TYPE_COLUMNS) {
            columns.append(", ").append(column[0]);
            values.append(", ").append(column[2]);
        }
        for (String t : tables()) {
            execute("INSERT INTO " + t + " (" + columns + ") VALUES (" + values + ")");
        }
        drainWalQueue();
    }

    // inserts row 6 as stored, or with NULL in nullColumn (null: none), and a row at 23:00 with w = 5 into the
    // tables made by createEveryTypeValueTables(), in one commit
    private void insertEveryTypeRow6(String nullColumn) throws Exception {
        final StringBuilder columns = new StringBuilder("v, ts, w");
        final StringBuilder row6 = new StringBuilder("(6, '").append(tsOf(6)).append("', NULL");
        final StringBuilder row50 = new StringBuilder("(50, '2024-01-01T23:00:00.000000Z', 5::BYTE");
        for (String[] column : EVERY_TYPE_COLUMNS) {
            columns.append(", ").append(column[0]);
            row6.append(", ").append(column[0].equals(nullColumn) ? "NULL" : column[2]);
            row50.append(", ").append(column[2]);
        }
        for (String t : tables()) {
            execute("INSERT INTO " + t + " (" + columns + ") VALUES " + row6 + "), " + row50 + ")");
        }
        drainWalQueue();
    }

    private void insertO3(String ts) throws Exception {
        for (String t : tables()) {
            execute("INSERT INTO " + t + " (v, ts, c1, c2, c3, ci, cv) VALUES (50, '" + ts + "', "
                    + o3Literal() + ", " + o3Literal() + ", " + o3Literal() + ", 50, '50')");
        }
        drainWalQueue();
    }

    // inserts the rows, each from rowOf(), into pt and tw in one commit
    // the row of 2024-01-02 of createShapeTables(), so that 2024-01-01 is not the last partition
    private void insertNextDayRow(String table) throws Exception {
        execute("INSERT INTO " + table + " (v, ts, c1, c2, c3) VALUES (99, '2024-01-02T00:00:00.000000Z', "
                + literalOf(4) + ", " + literalOf(4) + ", " + literalOf(4) + ")");
    }

    private void insertUpsertRows(String... rows) throws Exception {
        for (String t : tables()) {
            execute("INSERT INTO " + t + " (" + UPSERT_COLUMNS + ") VALUES " + String.join(", ", rows));
        }
        drainWalQueue();
    }

    // whether the tested type has no NULL value: BOOLEAN, BYTE and SHORT. CHAR 0 is NULL
    private boolean hasNoSentinelType() {
        return !"CHAR".equals(type);
    }

    // inserts the rows, each from o3Row(), into pt and tw in one commit
    private void insertO3Rows(String... rows) throws Exception {
        for (String t : tables()) {
            execute("INSERT INTO " + t + " (v, ts, c1, c2, c3) VALUES " + String.join(", ", rows));
        }
        drainWalQueue();
    }

    // ci of row v of the tables of the lazy SHORT NULL tests: NULL in row 10, see lazyShortNullRow10()
    private String lazyShortNullCiOf(int v) {
        return v == 10 ? "NULL" : Integer.toString(v);
    }

    // the VALUES tuple of row 10 of createShapeTables() with ci of lazyShortNullCiOf(): ci is NULL
    private String lazyShortNullRow10() {
        return rowOf(10, tsOf(10), literalOf(10), "NULL", "'10'", "#s", "0.5m");
    }

    // SQL literal of the value of row v (3..8, repeating from row 9), the same in every case: 0/false right after the top,
    // the type's MIN and MAX, a 2-byte and the largest CHAR
    private String literalOf(int v) {
        return switch (type) {
            case "BOOLEAN" -> v % 2 == 0 ? "true" : "false";
            case "BYTE" -> textOf(v) + "::BYTE";
            case "SHORT" -> textOf(v) + "::SHORT";
            default -> "'" + textOf(v) + "'";
        };
    }

    private String o3Literal() {
        return switch (type) {
            case "BOOLEAN" -> "true";
            case "BYTE" -> "9::BYTE";
            case "SHORT" -> "999::SHORT";
            default -> "'q'";
        };
    }

    // the VALUES tuple of a new row at ts with v = 50 and the O3 value in c1..c3, see insertUpsertRows()
    private String newRow(String ts) {
        return rowOf(50, ts, o3Literal(), "50", "'50'", "#s", "5.5m");
    }

    // the VALUES tuple of a row with v at ts and the O3 value in c1..c3, see insertO3Rows()
    private String o3Row(int v, String ts) {
        return "(" + v + ", '" + ts + "', " + o3Literal() + ", " + o3Literal() + ", " + o3Literal() + ")";
    }

    private String o3Text() {
        return switch (type) {
            case "BOOLEAN" -> "true";
            case "BYTE" -> "9";
            case "SHORT" -> "999";
            default -> "q";
        };
    }

    // renders the expected rows: c1, c2, c3 hold the tested type, or after its ALTER c2 the lazy target,
    // c1 SYMBOL and c3 SYMBOL
    private String render(List<Row> rows, boolean isC1Altered, boolean isC2Altered, boolean isC3Altered) {
        final StringSink sink = new StringSink();
        sink.put("v\tc1\tc2\tc3\n");
        for (Row row : rows) {
            final String text = switch (row.kind) {
                case NULL -> null;
                case ZERO -> zeroText();
                case O3 -> o3Text();
                case VALUE -> textOf(row.v);
            };
            sink.put(row.v).put('\t');
            sink.put(renderAs(text, isC1Altered ? "SYMBOL" : type)).put('\t');
            sink.put(renderAs(text, isC2Altered ? lazyTarget : type)).put('\t');
            sink.put(renderAs(text, isC3Altered ? "SYMBOL" : type)).put('\n');
        }
        return sink.toString();
    }

    private String renderAs(String text, String columnType) {
        if (text == null) {
            // a NULL of a type without a sentinel cannot exist in a column of that type: before the ALTERs
            // the column reads its stored value, which the top rows do not have, see topRows()
            return switch (columnType) {
                case "INT", "LONG", "DOUBLE" -> "null";
                case "BOOLEAN" -> "false";
                case "BYTE", "SHORT" -> "0";
                default -> "";
            };
        }
        if ("CHAR".equals(type) && text.isEmpty()) {
            // CHAR 0 converts to a NULL text
            return "";
        }
        if ("BOOLEAN".equals(type) && "INT".equals(columnType)) {
            return "true".equals(text) ? "1" : "0";
        }
        if ("DOUBLE".equals(columnType)) {
            return Double.toString(Double.parseDouble(text));
        }
        return text;
    }

    // the VALUES tuple of a row in UPSERT_COLUMNS, with the same value c in c1..c3
    private String rowOf(int v, String ts, String c, String ci, String cv, String cg, String cd) {
        return "(" + v + ", '" + ts + "', " + c + ", " + c + ", " + c + ", " + ci + ", " + cv + ", " + cg + ", " + cd + ")";
    }

    // the VALUES tuple of row v of createFloatTables() in FLOAT_COLUMNS, with the given d and f
    private String floatRow(int v, String d, String f) {
        final String literal = literalOf(v);
        return "(" + v + ", '" + tsOf(v) + "', " + literal + ", " + literal + ", " + literal + ", " + d + ", " + f + "::FLOAT)";
    }

    private String[] rowsNoValueArray(int lo, int hi) {
        final String[] rows = new String[hi - lo + 1];
        for (int v = lo; v <= hi; v++) {
            rows[v - lo] = "(" + v + ", '" + tsOf(v) + "')";
        }
        return rows;
    }

    private String rowsNoValue(int lo, int hi) {
        return String.join(", ", Arrays.asList(rowsNoValueArray(lo, hi)));
    }

    // the rows of createStoredDuplicateTables() after a commit that sets v of both rows at 03:00 to duplicateV
    // and adds a row at 23:00; the top rows read NULL when isTopKept, 0/false otherwise
    private List<Row> storedDuplicateRows(int duplicateV, boolean isTopKept) {
        final Kind topKind = isTopKept ? Kind.NULL : Kind.ZERO;
        final List<Row> rows = new ArrayList<>();
        for (int v = 1; v <= 6; v++) {
            rows.add(new Row(v == 4 ? duplicateV : v, tsOf(v), topKind));
            if (v == 4) {
                rows.add(new Row(duplicateV, tsOf(4), topKind));
            }
        }
        rows.add(new Row(7, tsOf(7), Kind.VALUE));
        rows.add(new Row(8, tsOf(8), Kind.VALUE));
        rows.add(new Row(50, "2024-01-01T23:00:00.000000Z", Kind.O3));
        return rows;
    }

    // the VALUES tuple of row v of createShapeTables() with the values it stores: the columns are NULL in the
    // top rows
    private String storedRow(int v, int top) {
        if (v <= top) {
            return rowOf(v, tsOf(v), "NULL", "NULL", "NULL", "NULL", "NULL");
        }
        return rowOf(v, tsOf(v), literalOf(v), Integer.toString(v), "'" + v + "'", "#s", v % 10 + ".5m");
    }

    private String[] tables() {
        return new String[]{"pt", "tw"};
    }

    private void setInPlaceProperties(int rowGroupSize) {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, rowGroupSize);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);
    }

    // text of the value of row v (3..8, repeating from row 9)
    private String textOf(int v) {
        final int i = (v - 3) % 6;
        return switch (type) {
            case "BOOLEAN" -> v % 2 == 0 ? "true" : "false";
            case "BYTE" -> new String[]{"0", "-128", "127", "1", "-1", "42"}[i];
            case "SHORT" -> new String[]{"0", "-32768", "32767", "1", "-1", "1234"}[i];
            default -> new String[]{"a", "\uFFFF", "\u042F", "z", "0", "b"}[i];
        };
    }

    // rows 1..rowCount of 2024-01-01 with the columns added after `top` rows, the O3 row (if any) at
    // o3Ts, merged at its timestamp, and the O3 row that replaces row upsertRow (-1: none); the top rows read
    // NULL when isTopKept, 0/false otherwise
    private List<Row> topRows(int rowCount, int top, int upsertRow, String o3Ts, boolean isTopKept) {
        final List<Row> rows = new ArrayList<>();
        for (int v = 1; v <= rowCount; v++) {
            final Kind kind = v <= top ? (isTopKept ? Kind.NULL : Kind.ZERO) : Kind.VALUE;
            if (v == upsertRow) {
                rows.add(new Row(50, tsOf(v), Kind.O3));
            } else {
                rows.add(new Row(v, tsOf(v), kind));
            }
        }
        if (o3Ts != null) {
            int pos = 0;
            while (pos < rows.size() && rows.get(pos).ts.compareTo(o3Ts) <= 0) {
                pos++;
            }
            rows.add(pos, new Row(50, o3Ts, Kind.O3));
        }
        return rows;
    }

    // the type and lazy target of this test method in this run: the hash of the method name, shifted by the
    // shift that the run drew for the WAL mode, picks one of TYPE_TARGETS. String.hashCode() is the same on
    // every JVM, so the shifts of a run fix the pair of every method
    private String[] typeTargetOfMethod() {
        final String name = testName.getMethodName();
        final int paramsAt = name.indexOf('[');
        final String method = paramsAt < 0 ? name : name.substring(0, paramsAt);
        final int shift = TYPE_TARGET_SHIFTS[isWal ? 0 : 1];
        return TYPE_TARGETS[Math.floorMod(method.hashCode() + shift, TYPE_TARGETS.length)];
    }

    private String zeroText() {
        return switch (type) {
            case "BOOLEAN" -> "false";
            case "BYTE", "SHORT" -> "0";
            default -> "";
        };
    }

    private enum Kind {
        NULL, ZERO, VALUE, O3
    }

    private record Row(int v, String ts, Kind kind) {
    }
}
