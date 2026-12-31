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

package io.questdb.test.griffin.batch;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.expr.NativeDictionary;
import io.questdb.griffin.batch.expr.NativeProgramWriter;
import io.questdb.griffin.batch.scan.DictionaryConjuncts;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * End-to-end and unit regression tests for M7 (Expr Engine) and M8 (Filter, Selection & Gather)
 * audit fixes: compact decimal overflow, mixed long division, multi-arm fused blend, Parquet
 * dictionary-coded direct predicates, 100%-selectivity passthrough, matched projection null/mixed
 * paths, program writer root bounds, and mapped non-file symbol table scans.
 */
public class ExprAuditRegressionTest extends AbstractCairoTest {

    @Test
    public void testBatchMatchedProjectionAllNullMixedAndAllMatched() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE left_t (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE right_t (k SYMBOL, v LONG, s VARCHAR, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            // Left has 3000 rows before any right row (0% matched batch -> zero-copy ofAbsent + constant NULL SYMBOL),
            // 1000 rows in the mixed region, and 1000 rows after all right rows (100% matched).
            execute("""
                    INSERT INTO left_t
                    SELECT
                        x::INT,
                        CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END::SYMBOL,
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L)
                    FROM long_sequence(5000)""");
            execute("""
                    INSERT INTO right_t
                    SELECT
                        CASE WHEN x % 3 = 0 THEN 'a' ELSE 'c' END::SYMBOL,
                        x * 10,
                        'str_' || (x % 7),
                        ('sym_' || (x % 5))::SYMBOL,
                        timestamp_sequence('2024-01-01T00:50:00.000000Z', 2_000_000L)
                    FROM long_sequence(500)""");

            final StringSink expected = new StringSink();
            expected.put("id\tv1\tv2\ts_up\tsym_pass\tsym_comp\n");
            for (int x = 1; x <= 5_000; x++) {
                expected.put(x).put('\t');
                int matchedY = -1;
                if (x % 2 == 0) {
                    final int leftSec = x - 1;
                    if (leftSec >= 3_004) {
                        final int maxY = Math.min(500, (leftSec - 3_000) / 2 + 1);
                        matchedY = (maxY / 3) * 3;
                    }
                }
                if (matchedY > 0) {
                    final long v = matchedY * 10L;
                    expected.put(v + 1).put('\t')
                            .put(v * 2).put('\t')
                            .put("STR_").put(matchedY % 7).put('\t')
                            .put("sym_").put(matchedY % 5).put('\t')
                            .put("sym_").put(matchedY % 5).put("_x\n");
                } else {
                    expected.put("null\tnull\t\t\t_x\n");
                }
            }

            assertBatch("""
                    SELECT
                        l.id,
                        r.v + 1 AS v1,
                        r.v * 2 AS v2,
                        upper(r.s) AS s_up,
                        r.sym AS sym_pass,
                        concat(r.sym, '_x')::SYMBOL AS sym_comp
                    FROM left_t l
                    ASOF JOIN right_t r ON (k)
                    ORDER BY l.id""", expected.toString());
        });
    }

    @Test
    public void testCompactDecimalSumOverflowDoesNotCorrupt() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dec_t (id INT, a DECIMAL(20, 0), b DECIMAL(20, 0), c DECIMAL(40, 0), d DECIMAL(40, 0))");
            execute("""
                    INSERT INTO dec_t VALUES
                        (1, 8000000000000000000m, 8000000000000000000m, 8000000000000000000m, 8000000000000000000m),
                        (2, -8000000000000000000m, -8000000000000000000m, -8000000000000000000m, -8000000000000000000m),
                        (3, 8000000000000000000m, -8000000000000000000m, 8000000000000000000m, -8000000000000000000m),
                        (4, -4611686018427387904m, -4611686018427387904m, -4611686018427387904m, -4611686018427387904m),
                        (5, 9223372036854775807m, 1m, 9223372036854775807m, 1m),
                        (6, -9223372036854775807m, -1m, -9223372036854775807m, -1m),
                        (7, NULL, 8000000000000000000m, 8000000000000000000m, NULL)""");

            assertBatch("""
                    SELECT
                        id,
                        a + b AS s128,
                        a - b AS d128,
                        c + d AS s256,
                        c - d AS d256
                    FROM dec_t
                    ORDER BY id""", """
                    id\ts128\td128\ts256\td256
                    1\t16000000000000000000\t0\t16000000000000000000\t0
                    2\t-16000000000000000000\t0\t-16000000000000000000\t0
                    3\t0\t16000000000000000000\t0\t16000000000000000000
                    4\t-9223372036854775808\t0\t-9223372036854775808\t0
                    5\t9223372036854775808\t9223372036854775806\t9223372036854775808\t9223372036854775806
                    6\t-9223372036854775808\t-9223372036854775806\t-9223372036854775808\t-9223372036854775806
                    7\t\t\t\t
                    """);
        });
    }

    @Test
    public void testFusedBlendCaseAndCoalesceMultiArm() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE blend_t (id INT, a LONG, b LONG, c LONG, d LONG, e LONG, f LONG)");
            execute("""
                    INSERT INTO blend_t
                    SELECT
                        x::INT,
                        CASE WHEN x % 2 = 0 THEN NULL ELSE x * 10 END,
                        CASE WHEN x % 3 = 0 THEN NULL ELSE x * 20 END,
                        CASE WHEN x % 5 = 0 THEN NULL ELSE x * 30 END,
                        CASE WHEN x % 7 = 0 THEN NULL ELSE x * 40 END,
                        CASE WHEN x % 11 = 0 THEN NULL ELSE x * 50 END,
                        x * 60
                    FROM long_sequence(137)""");

            final StringSink expected = new StringSink();
            expected.put("id\tc6_else\tc4_no_else\tcoal6\tcoal3\n");
            for (int x = 1; x <= 137; x++) {
                final long a = x % 2 == 0 ? Numbers.LONG_NULL : x * 10L;
                final long b = x % 3 == 0 ? Numbers.LONG_NULL : x * 20L;
                final long c = x % 5 == 0 ? Numbers.LONG_NULL : x * 30L;
                final long d = x % 7 == 0 ? Numbers.LONG_NULL : x * 40L;
                final long e = x % 11 == 0 ? Numbers.LONG_NULL : x * 50L;
                final long f = x * 60L;
                final long c6 = switch (x % 7) {
                    case 0 -> a;
                    case 1 -> b;
                    case 2 -> c;
                    case 3 -> d;
                    case 4 -> e;
                    case 5 -> f;
                    default -> -1L;
                };
                final long c4 = switch (x % 5) {
                    case 0 -> a;
                    case 1 -> b;
                    case 2 -> c;
                    case 3 -> d;
                    default -> Numbers.LONG_NULL;
                };
                final long coal3 = a != Numbers.LONG_NULL ? a : (b != Numbers.LONG_NULL ? b : c);
                final long coal6 = coal3 != Numbers.LONG_NULL ? coal3
                        : (d != Numbers.LONG_NULL ? d : (e != Numbers.LONG_NULL ? e : f));
                expected.put(x).put('\t')
                        .put(c6).put('\t')
                        .put(c4).put('\t')
                        .put(coal6).put('\t')
                        .put(coal3).put('\n');
            }

            assertBatch("""
                    SELECT
                        id,
                        CASE
                            WHEN id % 7 = 0 THEN a
                            WHEN id % 7 = 1 THEN b
                            WHEN id % 7 = 2 THEN c
                            WHEN id % 7 = 3 THEN d
                            WHEN id % 7 = 4 THEN e
                            WHEN id % 7 = 5 THEN f
                            ELSE -1L
                        END AS c6_else,
                        CASE
                            WHEN id % 5 = 0 THEN a
                            WHEN id % 5 = 1 THEN b
                            WHEN id % 5 = 2 THEN c
                            WHEN id % 5 = 3 THEN d
                        END AS c4_no_else,
                        coalesce(a, b, c, d, e, f) AS coal6,
                        coalesce(a, b, c) AS coal3
                    FROM blend_t
                    ORDER BY id""", expected.toString());
        });
    }

    @Test
    public void testMixedDivLongConstantAndColumnDivisors() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE div_t (id INT, i INT, s SHORT, b BYTE, l LONG)");
            execute("""
                    INSERT INTO div_t VALUES
                        (1, NULL, 0, 0, 2L),
                        (2, -2147483647, -32768, -128, -2L),
                        (3, 2147483647, 32767, 127, 10L),
                        (4, -1000, -100, -10, -10L),
                        (5, 0, 0, 0, 0L),
                        (6, -1, -1, -1, NULL),
                        (7, 1234567, 1234, 42, 7L)""");

            assertBatch("""
                    SELECT
                        id,
                        i / 2L AS d2,
                        i / -2L AS dm2,
                        i / 10L AS d10,
                        i / -10L AS dm10,
                        i / 1L AS d1,
                        i / -1L AS dm1,
                        i / 0L AS d0,
                        i / NULL::LONG AS dnull,
                        i / l AS dcol,
                        s / 3L AS s3,
                        b / 5L AS b5
                    FROM div_t
                    ORDER BY id""", """
                    id\td2\tdm2\td10\tdm10\td1\tdm1\td0\tdnull\tdcol\ts3\tb5
                    1\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\t0\t0
                    2\t-1073741823\t1073741823\t-214748364\t214748364\t-2147483647\t2147483647\tnull\tnull\t1073741823\t-10922\t-25
                    3\t1073741823\t-1073741823\t214748364\t-214748364\t2147483647\t-2147483647\tnull\tnull\t214748364\t10922\t25
                    4\t-500\t500\t-100\t100\t-1000\t1000\tnull\tnull\t100\t-33\t-2
                    5\t0\t0\t0\t0\t0\t0\tnull\tnull\tnull\t0\t0
                    6\t0\t0\t0\t0\t-1\t1\tnull\tnull\tnull\t0\t0
                    7\t617283\t-617283\t123456\t-123456\t1234567\t-1234567\tnull\tnull\t176366\t411\t8
                    """);
        });
    }

    @Test
    public void testNativeDictionaryRespectsBatchRowCountAndMapping() throws Exception {
        assertMemoryLeak(() -> {
            final int totalRows = 64;
            final long dataSize = (long) totalRows * Integer.BYTES;
            final long data = Unsafe.malloc(dataSize, MemoryTag.NATIVE_DEFAULT);
            try (
                    NativeDictionary dict = new NativeDictionary();
                    DirectIntList index = new DirectIntList(4, MemoryTag.NATIVE_DEFAULT)
            ) {
                for (int i = 0; i < totalRows; i++) {
                    Unsafe.putInt(data + ((long) i << 2), i);
                }
                final int[] maxKeyRead = {-1};
                final SymbolTable nonFileTable = new SymbolTable() {
                    @Override
                    public CharSequence valueBOf(int key) {
                        return valueOf(key);
                    }

                    @Override
                    public CharSequence valueOf(int key) {
                        if (key > maxKeyRead[0]) {
                            maxKeyRead[0] = key;
                        }
                        return "sym_" + key;
                    }
                };

                final ColumnView view = new ColumnView();
                view.of(ColumnView.LAYOUT_FIXED, data, dataSize, 0, 0, nonFileTable);

                // 1. Forward identity slice: rows [4, 7) -> keys {4, 5, 6}; must NOT scan key 63.
                view.mapIdentity(4, 1);
                Assert.assertNotEquals(0L, dict.describe(view, 3, null));
                Assert.assertEquals(6, maxKeyRead[0]);

                // 2. Constant mapping at row 10 -> key {10}; must NOT scan past key 10.
                view.mapIdentity(10, 0);
                Assert.assertNotEquals(0L, dict.describe(view, 50, null));
                Assert.assertEquals(10, maxKeyRead[0]);

                // 3. Backward identity slice: start=15, step=-1, rowCount=4 -> rows {15, 14, 13, 12}.
                view.mapIdentity(15, -1);
                Assert.assertNotEquals(0L, dict.describe(view, 4, null));
                Assert.assertEquals(15, maxKeyRead[0]);

                // 4. Indexed mapping: physical rows {20, 2} -> max key 20; must NOT scan key 63.
                index.add(20);
                index.add(2);
                view.mapIndexed(index, 2, totalRows);
                Assert.assertNotEquals(0L, dict.describe(view, 2, null));
                Assert.assertEquals(20, maxKeyRead[0]);
            } finally {
                Unsafe.free(data, dataSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testNativeProgramWriterRejectsExcessRoots() throws Exception {
        assertMemoryLeak(() -> {
            try (NativeProgramWriter writer = new NativeProgramWriter()) {
                final int c = writer.constant(ColumnType.INT, 1, 0);
                for (int i = 0; i < 0xFFFF; i++) {
                    writer.root(c);
                }
                try {
                    writer.root(c);
                    Assert.fail("Expected CairoException when roots.size() exceeds 0xFFFF");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "expression is too large");
                }
            }
        });
    }

    @Test
    public void testParquetDictDirectPredicatesAndFilters() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pq_dict (id INT, v VARCHAR, l LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO pq_dict
                    SELECT
                        x::INT,
                        CASE
                            WHEN x % 17 = 0 THEN NULL
                            WHEN x % 5 = 0 THEN 'alpha'
                            WHEN x % 5 = 1 THEN 'beta'
                            WHEN x % 5 = 2 THEN 'gamma_tail'
                            WHEN x % 5 = 3 THEN 'caf\u00e9'
                            ELSE 'DELTA'
                        END::VARCHAR,
                        CASE WHEN x % 13 = 0 THEN NULL ELSE (x % 7) * 20L END,
                        timestamp_sequence('2024-06-01T00:00:00.000000Z', 1_000_000L)
                    FROM long_sequence(5000)""");
            execute("ALTER TABLE pq_dict CONVERT PARTITION TO PARQUET WHERE ts >= '2024-06-01'");

            long sumL = 0;
            long nonNullV = 0;
            long nullV = 0;
            long inAlphaCafe = 0;
            long likeA = 0;
            long notLikeA = 0;
            long ilikeDelta = 0;
            long startsGam = 0;
            long regexGamTail = 0;
            long sumLen = 0;
            long sumLenBytes = 0;
            long ltGamma = 0;
            long upperBeta = 0;
            long lExpr = 0;
            // groups for WHERE l IS NOT NULL AND v LIKE '%a%': alpha, beta, café, gamma_tail
            final String[] groupNames = {"alpha", "beta", "caf\u00e9", "gamma_tail"};
            final long[] groupCounts = new long[4];
            final long[] groupSums = new long[4];
            for (int x = 1; x <= 5_000; x++) {
                final String v;
                if (x % 17 == 0) {
                    v = null;
                } else {
                    v = switch (x % 5) {
                        case 0 -> "alpha";
                        case 1 -> "beta";
                        case 2 -> "gamma_tail";
                        case 3 -> "caf\u00e9";
                        default -> "DELTA";
                    };
                }
                final boolean lNotNull = x % 13 != 0;
                final long l = lNotNull ? (x % 7) * 20L : Numbers.LONG_NULL;
                if (lNotNull) {
                    sumL += l;
                    if (l * 2 + 1 > 100) {
                        lExpr++;
                    }
                }
                if (v == null) {
                    nullV++;
                    notLikeA++;
                    // In QuestDB length(NULL) and length_bytes(NULL) return -1 (TableUtils.NULL_LEN).
                    sumLen--;
                    sumLenBytes--;
                } else {
                    nonNullV++;
                    if (v.equals("alpha") || v.equals("caf\u00e9")) {
                        inAlphaCafe++;
                    }
                    final boolean hasA = v.indexOf('a') >= 0;
                    if (hasA) {
                        likeA++;
                        if (lNotNull) {
                            final int gi = switch (v) {
                                case "alpha" -> 0;
                                case "beta" -> 1;
                                case "caf\u00e9" -> 2;
                                default -> 3;
                            };
                            groupCounts[gi]++;
                            groupSums[gi] += l;
                        }
                    } else {
                        notLikeA++;
                    }
                    if (v.equalsIgnoreCase("delta")) {
                        ilikeDelta++;
                    }
                    if (v.startsWith("gam")) {
                        startsGam++;
                    }
                    if (v.startsWith("gam") && v.endsWith("tail")) {
                        regexGamTail++;
                    }
                    sumLen += v.length();
                    sumLenBytes += v.equals("caf\u00e9") ? 5 : v.length();
                    if (v.compareTo("gamma") < 0) {
                        ltGamma++;
                    }
                    if (v.equalsIgnoreCase("beta")) {
                        upperBeta++;
                    }
                }
            }
            final StringSink groupExpected = new StringSink();
            groupExpected.put("v\tcount\tsum\n");
            for (int i = 0; i < groupNames.length; i++) {
                groupExpected.put(groupNames[i]).put('\t').put(groupCounts[i]).put('\t').put(groupSums[i]).put('\n');
            }

            // 100%-selectivity passthrough filter
            assertBatch("SELECT count(), sum(l) FROM pq_dict WHERE id >= 0", "count\tsum\n5000\t" + sumL + "\n");
            // 0%-selectivity conjunct + expensive conjunct (adaptive sample flush)
            assertBatch("SELECT count() FROM pq_dict WHERE id < 5000 AND id < 0 AND v LIKE '%tail%'", "count\n0\n");
            // Per-dict_id cached VARCHAR predicates and load_nulls (count(v))
            assertBatch("SELECT count(v) FROM pq_dict", "count\n" + nonNullV + "\n");
            assertBatch("SELECT count() FROM pq_dict WHERE v IS NULL", "count\n" + nullV + "\n");
            assertBatch("SELECT count() FROM pq_dict WHERE v IS NOT NULL", "count\n" + nonNullV + "\n");
            assertBatch("SELECT count() FROM pq_dict WHERE v IN ('alpha', 'caf\u00e9')", "count\n" + inAlphaCafe + "\n");
            assertBatch("SELECT count() FROM pq_dict WHERE v LIKE '%a%'", "count\n" + likeA + "\n");
            assertBatch("SELECT count() FROM pq_dict WHERE NOT (v LIKE '%a%')", "count\n" + notLikeA + "\n");
            assertBatch("SELECT count() FROM pq_dict WHERE v ILIKE 'delta'", "count\n" + ilikeDelta + "\n");
            assertBatch("SELECT count() FROM pq_dict WHERE starts_with(v, 'gam')", "count\n" + startsGam + "\n");
            assertBatch("SELECT count() FROM pq_dict WHERE v ~ '^gam.*tail$'", "count\n" + regexGamTail + "\n");
            assertBatch("SELECT sum(length(v)), sum(length_bytes(v)) FROM pq_dict", "sum\tsum1\n" + sumLen + "\t" + sumLenBytes + "\n");
            // DictKeyTable expressions over VARCHAR and fixed-width LONG dict columns
            assertBatch("SELECT count() FROM pq_dict WHERE v < 'gamma'", "count\n" + ltGamma + "\n");
            assertBatch("SELECT count() FROM pq_dict WHERE upper(v) = 'BETA'", "count\n" + upperBeta + "\n");
            assertBatch("SELECT count() FROM pq_dict WHERE l * 2 + 1 > 100", "count\n" + lExpr + "\n");
            // GROUP BY over LAYOUT_DICT with filter
            assertBatch("SELECT v, count(), sum(l) FROM pq_dict WHERE l IS NOT NULL AND v LIKE '%a%' GROUP BY v ORDER BY v", groupExpected.toString());
        });
    }

    @Test
    public void testDictionaryConjunctsCollectKeptBitsBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            final int totalWords = 8;
            final int totalBits = totalWords * 64;
            final long bitsSize = (long) totalWords * Long.BYTES;
            final long bitsAddr = Unsafe.malloc(bitsSize, MemoryTag.NATIVE_DEFAULT);
            try (DirectIntList actual = new DirectIntList(16, MemoryTag.NATIVE_DEFAULT)) {
                final IntList expected = new IntList();
                final Rnd rnd = new Rnd(0x5EED_CAFE_1234L, 0x9E37_79B9_7F4AL);
                final long[][] patterns = {
                        new long[totalWords], // all zeros
                        new long[]{-1L, -1L, -1L, -1L, -1L, -1L, -1L, -1L}, // all ones
                        new long[]{1L, Long.MIN_VALUE, 1L | Long.MIN_VALUE, 0xAAAA_5555_AAAA_5555L, 0L, 1L << 31, -1L, 0x8000_0000_0000_0001L},
                        new long[]{rnd.nextLong(), rnd.nextLong(), rnd.nextLong(), rnd.nextLong(), rnd.nextLong(), rnd.nextLong(), rnd.nextLong(), rnd.nextLong()}
                };
                final int[] counts = {0, 1, 2, 31, 63, 64, 65, 127, 128, 129, 191, 192, 193};
                final int[] offsets = {0, 1, 2, 31, 62, 63, 64, 65, 127, 128, 129};

                for (long[] words : patterns) {
                    for (int w = 0; w < totalWords; w++) {
                        Unsafe.putLong(bitsAddr + ((long) w << 3), words[w]);
                    }
                    for (int count : counts) {
                        // Forward scan: [start, start + count)
                        for (int start : offsets) {
                            if (start + count > totalBits) {
                                continue;
                            }
                            expected.clear();
                            for (int i = 0; i < count; i++) {
                                final int pos = start + i;
                                if ((words[pos >>> 6] & (1L << (pos & 63))) != 0) {
                                    expected.add(i);
                                }
                            }
                            final int kept = DictionaryConjuncts.collectKeptBits(bitsAddr, start, count, false, actual);
                            Assert.assertEquals("fwd start=" + start + " count=" + count, expected.size(), kept);
                            Assert.assertEquals("fwd size start=" + start + " count=" + count, expected.size(), actual.size());
                            for (int i = 0; i < kept; i++) {
                                Assert.assertEquals("fwd idx=" + i + " start=" + start + " count=" + count, expected.getQuick(i), actual.get(i));
                            }
                        }
                        // Backward scan: [hi - count + 1, hi]
                        for (int hi : offsets) {
                            if (count > hi + 1) {
                                continue;
                            }
                            expected.clear();
                            for (int i = 0; i < count; i++) {
                                final int pos = hi - i;
                                if ((words[pos >>> 6] & (1L << (pos & 63))) != 0) {
                                    expected.add(i);
                                }
                            }
                            final int kept = DictionaryConjuncts.collectKeptBits(bitsAddr, hi, count, true, actual);
                            Assert.assertEquals("bwd hi=" + hi + " count=" + count, expected.size(), kept);
                            Assert.assertEquals("bwd size hi=" + hi + " count=" + count, expected.size(), actual.size());
                            for (int i = 0; i < kept; i++) {
                                Assert.assertEquals("bwd idx=" + i + " hi=" + hi + " count=" + count, expected.getQuick(i), actual.get(i));
                            }
                        }
                    }
                }
            } finally {
                Unsafe.free(bitsAddr, bitsSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    private static void assertBatch(String sql, String expected) throws SqlException {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink actual = new StringSink();
            printSql(sql, actual);
            TestUtils.assertEquals(sql, expected, actual);
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }
}
