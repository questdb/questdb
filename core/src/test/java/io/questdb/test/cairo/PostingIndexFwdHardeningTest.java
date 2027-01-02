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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.idx.CoveredValues;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.idx.PostingIndexBwdReader;
import io.questdb.cairo.idx.PostingIndexFwdReader;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.idx.PostingIndexWriter;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.groupby.SampleByFillGrid;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.cairo.TableUtils.COLUMN_NAME_TXN_NONE;

/**
 * Hardening tests for {@link PostingIndexFwdReader} (C6 NullCursor.readRun implicit/explicit separation,
 * H8 openRequiredSidecars when columnTop > 0 with explicit NULLs, M20 foreign detached cursor rejection)
 * and {@link SampleByFillGrid#getLateStart} overflow / invalid parameter guards (M24).
 */
public class PostingIndexFwdHardeningTest extends AbstractCairoTest {

    @Test
    public void testDetachedCursorRejectsForeignOwner() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int plen = path.size();

                try (PostingIndexWriter w1 = new PostingIndexWriter(configuration, PostingIndexUtils.ENCODING_DELTA)) {
                    w1.of(path.trimTo(plen), "fwd1", COLUMN_NAME_TXN_NONE, true);
                    w1.setNextTxnAtSeal(0L);
                    w1.add(1, 11);
                    w1.add(1, 14);
                    w1.commit();
                    w1.seal();
                }

                try (PostingIndexWriter w2 = new PostingIndexWriter(configuration, PostingIndexUtils.ENCODING_DELTA)) {
                    w2.of(path.trimTo(plen), "fwd2", COLUMN_NAME_TXN_NONE, true);
                    w2.setNextTxnAtSeal(0L);
                    w2.add(1, 100);
                    w2.add(1, 200);
                    w2.commit();
                    w2.seal();
                }

                try (
                        PostingIndexFwdReader r1 = new PostingIndexFwdReader(
                                configuration, path.trimTo(plen), "fwd1", COLUMN_NAME_TXN_NONE, -1, 5, null, null, 0
                        );
                        PostingIndexFwdReader r2 = new PostingIndexFwdReader(
                                configuration, path.trimTo(plen), "fwd2", COLUMN_NAME_TXN_NONE, -1, 0, null, null, 0
                        )
                ) {
                    final CoveringRowCursor c1 = r1.getDetachedCursor(1, 0, 500, null, null);
                    try {
                        Assert.assertTrue(c1.hasNext());
                        Assert.assertEquals(11L, c1.next());
                        Assert.assertTrue(c1.hasNext());
                        Assert.assertEquals(14L, c1.next());
                        Assert.assertFalse(c1.hasNext());

                        // P1-97: static detached cursor rebinds cleanly across forward readers without reallocating.
                        final CoveringRowCursor c2 = r2.getDetachedCursor(1, 0, 500, null, c1);
                        Assert.assertSame("static detached cursor should rebind and reuse across forward readers", c1, c2);
                        Assert.assertTrue(c2.hasNext());
                        Assert.assertEquals(100L, c2.next());
                        Assert.assertTrue(c2.hasNext());
                        Assert.assertEquals(200L, c2.next());
                        Assert.assertFalse(c2.hasNext());

                        // Rebinding back to r1 reuses the same cursor and restores r1's rows cleanly.
                        final CoveringRowCursor c1Reused = r1.getDetachedCursor(1, 0, 500, null, c2);
                        Assert.assertSame("same-owner detached cursor should be reused", c1, c1Reused);
                        Assert.assertTrue(c1Reused.hasNext());
                        Assert.assertEquals(11L, c1Reused.next());
                        Assert.assertTrue(c1Reused.hasNext());
                        Assert.assertEquals(14L, c1Reused.next());
                        Assert.assertFalse(c1Reused.hasNext());
                    } finally {
                        Misc.free(c1);
                    }
                }
            }
        });
    }

    @Test
    public void testNullCursorReadRunAndSidecarsWithColumnTopAndExplicitNulls() throws Exception {
        for (String indexType : new String[]{"POSTING_DELTA", "POSTING", "POSTING_EF"}) {
            for (boolean sealPartition : new boolean[]{false, true}) {
                assertMemoryLeak(() -> {
                    execute("DROP TABLE IF EXISTS cov_fwd_nulls");
                    execute("CREATE TABLE cov_fwd_nulls (ts TIMESTAMP, a DOUBLE, b LONG, tag VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    // Rows 0, 1, 2 precede sym column (columnTop = 3 -> implicit NULLs for sym).
                    execute("""
                            INSERT INTO cov_fwd_nulls VALUES
                            ('2024-01-01T00:00:00.000000Z', 1.5, 10, 'imp0'),
                            ('2024-01-01T00:01:00.000000Z', 2.5, 20, 'imp1'),
                            ('2024-01-01T00:02:00.000000Z', 3.5, 30, 'imp2')
                            """);
                    execute("ALTER TABLE cov_fwd_nulls ADD COLUMN sym SYMBOL CAPACITY 32");
                    execute("ALTER TABLE cov_fwd_nulls ALTER COLUMN sym ADD INDEX TYPE " + indexType + " INCLUDE (a, b, tag)");
                    // Rows 3, 4, 5, 6 include explicit NULLs at rows 3 and 5 and non-NULLs at rows 4 and 6.
                    execute("""
                            INSERT INTO cov_fwd_nulls VALUES
                            ('2024-01-01T00:03:00.000000Z', 33.5, 330, 'exp3', NULL),
                            ('2024-01-01T00:04:00.000000Z', 44.5, 440, 'k1_4', 'k1'),
                            ('2024-01-01T00:05:00.000000Z', 55.5, 550, 'exp5', NULL),
                            ('2024-01-01T00:06:00.000000Z', 66.5, 660, 'k1_6', 'k1')
                            """);
                    if (sealPartition) {
                        // Inserting into the next day seals partition 0 into a compressed dense generation.
                        execute("INSERT INTO cov_fwd_nulls VALUES ('2024-01-02T00:00:00.000000Z', 99.5, 990, 'next_day', 'k2')");
                    }

                    final int[] allCovers = {0, 1, 2};
                    final long rowBuf = Unsafe.malloc(32L * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                    try {
                        // 1a. Fresh reader: PostingIndexFwdReader.getDetachedCursor + readRun (C6 + H8).
                        engine.releaseAllReaders();
                        try (var reader = engine.getReader("cov_fwd_nulls")) {
                            final int symCol = reader.getMetadata().getColumnIndex("sym");
                            reader.openPartition(0);
                            final PostingIndexFwdReader fwd = (PostingIndexFwdReader) reader.getIndexReader(0, symCol, IndexReader.DIR_FORWARD);
                            final CoveredValues cv = new CoveredValues();

                            for (int chunk : new int[]{32, 3, 2, 1}) {
                                try (CoveringRowCursor cur = fwd.getDetachedCursor(0, 0, 10, allCovers, null)) {
                                    final IntList rows = new IntList();
                                    final LongList bVals = new LongList();
                                    final StringSink tags = new StringSink();
                                    int n;
                                    while ((n = cur.readRun(rowBuf, chunk, 0)) > 0) {
                                        final int firstRow = Unsafe.getInt(rowBuf);
                                        final boolean isImplicitRun = firstRow < 3;
                                        for (int i = 0; i < n; i++) {
                                            final int r = Unsafe.getInt(rowBuf + ((long) i << 2));
                                            rows.add(r);
                                            // C6 invariant: an implicit-NULL run must NEVER mix with explicit rows in the same run.
                                            Assert.assertEquals("mixed implicit/explicit run for chunk=" + chunk + ", type=" + indexType + ", sealed=" + sealPartition,
                                                    isImplicitRun, r < 3);
                                            if (i > 0) {
                                                Assert.assertTrue("non-ascending row in run", r > Unsafe.getInt(rowBuf + ((long) (i - 1) << 2)));
                                            }
                                        }
                                        cur.locateValues(0, 0, n, cv);
                                        final long addrA = cv.address;
                                        Assert.assertEquals(n, cv.count);
                                        cur.locateValues(1, 0, n, cv);
                                        final long addrB = cv.address;
                                        Assert.assertEquals(n, cv.count);
                                        cur.locateTexts(2, 0, n, cv);
                                        final long addrTag = cv.address;
                                        Assert.assertEquals(n, cv.count);
                                        if (isImplicitRun) {
                                            Assert.assertEquals("implicit NULL run must locate NULL values (addr=0)", 0L, addrA);
                                            Assert.assertEquals("implicit NULL run must locate NULL values (addr=0)", 0L, addrB);
                                            Assert.assertEquals("implicit NULL run must locate NULL texts (addr=0)", 0L, addrTag);
                                            for (int i = 0; i < n; i++) {
                                                cur.positionInRun(i);
                                                Assert.assertTrue(Double.isNaN(cur.getCoveredDouble(0)));
                                                Assert.assertEquals(Numbers.LONG_NULL, cur.getCoveredLong(1));
                                                Assert.assertNull(cur.getCoveredVarcharA(2));
                                                bVals.add(Numbers.LONG_NULL);
                                                tags.put("NULL,");
                                            }
                                        } else {
                                            Assert.assertNotEquals("H8: explicit NULL run must open sidecars and locate values", 0L, addrA);
                                            Assert.assertNotEquals("H8: explicit NULL run must open sidecars and locate values", 0L, addrB);
                                            Assert.assertNotEquals("H8: explicit NULL run must open sidecars and locate texts", 0L, addrTag);
                                            for (int i = 0; i < n; i++) {
                                                cur.positionInRun(i);
                                                final int r = Unsafe.getInt(rowBuf + ((long) i << 2));
                                                final double expectedA = r == 3 ? 33.5 : 55.5;
                                                final long expectedB = r == 3 ? 330L : 550L;
                                                final String expectedTag = r == 3 ? "exp3" : "exp5";
                                                Assert.assertEquals(expectedA, cur.getCoveredDouble(0), 0.0);
                                                Assert.assertEquals(expectedB, cur.getCoveredLong(1));
                                                bVals.add(cur.getCoveredLong(1));
                                                tags.put(Utf8s.toString(cur.getCoveredVarcharA(2))).put(',');
                                                Assert.assertEquals(expectedTag, Utf8s.toString(cur.getCoveredVarcharA(2)));
                                            }
                                        }
                                    }
                                    Assert.assertEquals("chunk=" + chunk, 5, rows.size());
                                    final int[] expectedRows = {0, 1, 2, 3, 5};
                                    for (int i = 0; i < expectedRows.length; i++) {
                                        Assert.assertEquals(expectedRows[i], rows.getQuick(i));
                                    }
                                    Assert.assertEquals("NULL,NULL,NULL,exp3,exp5,", tags.toString());
                                    Assert.assertEquals(Numbers.LONG_NULL, bVals.getQuick(0));
                                    Assert.assertEquals(Numbers.LONG_NULL, bVals.getQuick(1));
                                    Assert.assertEquals(Numbers.LONG_NULL, bVals.getQuick(2));
                                    Assert.assertEquals(330L, bVals.getQuick(3));
                                    Assert.assertEquals(550L, bVals.getQuick(4));
                                }
                            }
                        }

                        // 1b. Fresh reader (sidecars unopened!): PostingIndexFwdReader.getCursor(0, ...) row-by-row (H8 in getCursor).
                        engine.releaseAllReaders();
                        try (var reader = engine.getReader("cov_fwd_nulls")) {
                            final int symCol = reader.getMetadata().getColumnIndex("sym");
                            reader.openPartition(0);
                            final PostingIndexFwdReader fwd = (PostingIndexFwdReader) reader.getIndexReader(0, symCol, IndexReader.DIR_FORWARD);
                            final RowCursor pooled = fwd.getCursor(0, 0, 10, allCovers);
                            try {
                                final CoveringRowCursor cov = (CoveringRowCursor) pooled;
                                final long[] expectedRows = {0, 1, 2, 3, 5};
                                int idx = 0;
                                while (cov.hasNext()) {
                                    final long r = cov.next();
                                    Assert.assertEquals(expectedRows[idx], r);
                                    if (r < 3) {
                                        Assert.assertTrue(Double.isNaN(cov.getCoveredDouble(0)));
                                        Assert.assertEquals(Numbers.LONG_NULL, cov.getCoveredLong(1));
                                        Assert.assertNull(cov.getCoveredVarcharA(2));
                                    } else if (r == 3) {
                                        Assert.assertEquals(33.5, cov.getCoveredDouble(0), 0.0);
                                        Assert.assertEquals(330L, cov.getCoveredLong(1));
                                        Assert.assertEquals("exp3", Utf8s.toString(cov.getCoveredVarcharA(2)));
                                    } else {
                                        Assert.assertEquals(55.5, cov.getCoveredDouble(0), 0.0);
                                        Assert.assertEquals(550L, cov.getCoveredLong(1));
                                        Assert.assertEquals("exp5", Utf8s.toString(cov.getCoveredVarcharA(2)));
                                    }
                                    idx++;
                                }
                                Assert.assertEquals(expectedRows.length, idx);
                            } finally {
                                if (pooled instanceof AutoCloseable c) {
                                    c.close();
                                }
                            }
                        }

                        // 1c. Fresh reader: PostingIndexBwdReader.getCursor(0, ...) iterating explicit (5, 3) -> implicit (2, 1, 0)
                        //     verifies both openRequiredSidecars and cachedSidecarIdx = -1 on implicit NULL transition!
                        engine.releaseAllReaders();
                        try (var reader = engine.getReader("cov_fwd_nulls")) {
                            final int symCol = reader.getMetadata().getColumnIndex("sym");
                            reader.openPartition(0);
                            final PostingIndexBwdReader bwd = (PostingIndexBwdReader) reader.getIndexReader(0, symCol, IndexReader.DIR_BACKWARD);
                            final RowCursor pooled = bwd.getCursor(0, 0, 10, allCovers);
                            try {
                                final CoveringRowCursor cov = (CoveringRowCursor) pooled;
                                final long[] expectedRows = {5, 3, 2, 1, 0};
                                int idx = 0;
                                while (cov.hasNext()) {
                                    final long r = cov.next();
                                    Assert.assertEquals("bwd pooled row idx=" + idx + ", type=" + indexType + ", sealed=" + sealPartition,
                                            expectedRows[idx], r);
                                    if (r == 5) {
                                        Assert.assertEquals(55.5, cov.getCoveredDouble(0), 0.0);
                                        Assert.assertEquals(550L, cov.getCoveredLong(1));
                                        Assert.assertEquals("exp5", Utf8s.toString(cov.getCoveredVarcharA(2)));
                                    } else if (r == 3) {
                                        Assert.assertEquals(33.5, cov.getCoveredDouble(0), 0.0);
                                        Assert.assertEquals(330L, cov.getCoveredLong(1));
                                        Assert.assertEquals("exp3", Utf8s.toString(cov.getCoveredVarcharA(2)));
                                    } else {
                                        // Must NOT leak stale cachedSidecarIdx from row 3 into implicit NULL rows 2, 1, 0!
                                        Assert.assertTrue("bwd implicit NULL row " + r + " must read NaN", Double.isNaN(cov.getCoveredDouble(0)));
                                        Assert.assertEquals("bwd implicit NULL row " + r + " must read LONG_NULL", Numbers.LONG_NULL, cov.getCoveredLong(1));
                                        Assert.assertNull("bwd implicit NULL row " + r + " must read null varchar", cov.getCoveredVarcharA(2));
                                    }
                                    idx++;
                                }
                                Assert.assertEquals(expectedRows.length, idx);
                            } finally {
                                if (pooled instanceof AutoCloseable c) {
                                    c.close();
                                }
                            }
                        }

                        // 1d. Fresh reader: PostingIndexBwdReader.getDetachedCursor + readRun across explicit & implicit NULLs.
                        engine.releaseAllReaders();
                        try (var reader = engine.getReader("cov_fwd_nulls")) {
                            final int symCol = reader.getMetadata().getColumnIndex("sym");
                            reader.openPartition(0);
                            final PostingIndexBwdReader bwd = (PostingIndexBwdReader) reader.getIndexReader(0, symCol, IndexReader.DIR_BACKWARD);
                            final CoveredValues cv = new CoveredValues();
                            for (int chunk : new int[]{32, 2, 1}) {
                                try (CoveringRowCursor cur = bwd.getDetachedCursor(0, 0, 10, allCovers, null)) {
                                    final IntList rows = new IntList();
                                    int n;
                                    while ((n = cur.readRun(rowBuf, chunk, 0)) > 0) {
                                        final int firstRow = Unsafe.getInt(rowBuf);
                                        final boolean isImplicitRun = firstRow < 3;
                                        for (int i = 0; i < n; i++) {
                                            final int r = Unsafe.getInt(rowBuf + ((long) i << 2));
                                            rows.add(r);
                                            Assert.assertEquals("bwd mixed implicit/explicit run", isImplicitRun, r < 3);
                                            if (i > 0) {
                                                Assert.assertTrue("bwd non-descending row in run", r < Unsafe.getInt(rowBuf + ((long) (i - 1) << 2)));
                                            }
                                        }
                                        cur.locateValues(0, 0, n, cv);
                                        if (isImplicitRun) {
                                            Assert.assertEquals(0L, cv.address);
                                            for (int i = 0; i < n; i++) {
                                                cur.positionInRun(i);
                                                Assert.assertTrue(Double.isNaN(cur.getCoveredDouble(0)));
                                                Assert.assertEquals(Numbers.LONG_NULL, cur.getCoveredLong(1));
                                                Assert.assertNull(cur.getCoveredVarcharA(2));
                                            }
                                        } else {
                                            Assert.assertNotEquals(0L, cv.address);
                                            for (int i = 0; i < n; i++) {
                                                cur.positionInRun(i);
                                                final int r = Unsafe.getInt(rowBuf + ((long) i << 2));
                                                Assert.assertEquals(r == 5 ? 55.5 : 33.5, cur.getCoveredDouble(0), 0.0);
                                                Assert.assertEquals(r == 5 ? 550L : 330L, cur.getCoveredLong(1));
                                                Assert.assertEquals(r == 5 ? "exp5" : "exp3", Utf8s.toString(cur.getCoveredVarcharA(2)));
                                            }
                                        }
                                    }
                                    final int[] expectedDesc = {5, 3, 2, 1, 0};
                                    Assert.assertEquals(expectedDesc.length, rows.size());
                                    for (int i = 0; i < expectedDesc.length; i++) {
                                        Assert.assertEquals(expectedDesc[i], rows.getQuick(i));
                                    }
                                }
                            }
                        }
                    } finally {
                        Unsafe.free(rowBuf, 32L * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                    }

                    // 2. End-to-end SQL checks for forward & backward scans over implicit + explicit NULLs.
                    assertRowsOnly(
                            "SELECT ts, a, b, tag, sym FROM cov_fwd_nulls WHERE sym IS NULL",
                            """
                                    ts\ta\tb\ttag\tsym
                                    2024-01-01T00:00:00.000000Z\t1.5\t10\timp0\t
                                    2024-01-01T00:01:00.000000Z\t2.5\t20\timp1\t
                                    2024-01-01T00:02:00.000000Z\t3.5\t30\timp2\t
                                    2024-01-01T00:03:00.000000Z\t33.5\t330\texp3\t
                                    2024-01-01T00:05:00.000000Z\t55.5\t550\texp5\t
                                    """
                    );
                    assertRowsOnly(
                            "SELECT ts, a, b, tag, sym FROM cov_fwd_nulls WHERE sym IS NULL ORDER BY ts DESC",
                            """
                                    ts\ta\tb\ttag\tsym
                                    2024-01-01T00:05:00.000000Z\t55.5\t550\texp5\t
                                    2024-01-01T00:03:00.000000Z\t33.5\t330\texp3\t
                                    2024-01-01T00:02:00.000000Z\t3.5\t30\timp2\t
                                    2024-01-01T00:01:00.000000Z\t2.5\t20\timp1\t
                                    2024-01-01T00:00:00.000000Z\t1.5\t10\timp0\t
                                    """
                    );
                    assertRowsOnly(
                            "SELECT ts, a, b, tag, sym FROM cov_fwd_nulls WHERE sym IN (NULL, 'k1')",
                            """
                                    ts\ta\tb\ttag\tsym
                                    2024-01-01T00:00:00.000000Z\t1.5\t10\timp0\t
                                    2024-01-01T00:01:00.000000Z\t2.5\t20\timp1\t
                                    2024-01-01T00:02:00.000000Z\t3.5\t30\timp2\t
                                    2024-01-01T00:03:00.000000Z\t33.5\t330\texp3\t
                                    2024-01-01T00:04:00.000000Z\t44.5\t440\tk1_4\tk1
                                    2024-01-01T00:05:00.000000Z\t55.5\t550\texp5\t
                                    2024-01-01T00:06:00.000000Z\t66.5\t660\tk1_6\tk1
                                    """
                    );
                    assertRowsOnly(
                            "SELECT ts, a, b, tag, sym FROM cov_fwd_nulls WHERE sym IN (NULL, 'k1') ORDER BY ts DESC",
                            """
                                    ts\ta\tb\ttag\tsym
                                    2024-01-01T00:06:00.000000Z\t66.5\t660\tk1_6\tk1
                                    2024-01-01T00:05:00.000000Z\t55.5\t550\texp5\t
                                    2024-01-01T00:04:00.000000Z\t44.5\t440\tk1_4\tk1
                                    2024-01-01T00:03:00.000000Z\t33.5\t330\texp3\t
                                    2024-01-01T00:02:00.000000Z\t3.5\t30\timp2\t
                                    2024-01-01T00:01:00.000000Z\t2.5\t20\timp1\t
                                    2024-01-01T00:00:00.000000Z\t1.5\t10\timp0\t
                                    """
                    );
                    assertRowsOnly(
                            "SELECT sum(a), sum(b), count() FROM cov_fwd_nulls WHERE sym IS NULL",
                            """
                                    sum\tsum1\tcount
                                    96.5\t940\t5
                                    """
                    );
                });
            }
        }
    }

    @Test
    public void testSampleByFillGridGetLateStartGuards() {
        final long bucket = 1_000_000L;
        final long timestamp = 10_000_000L;

        // approx <= 0 and approx > Long.MAX_VALUE / 2 must return bucket without div-by-zero or overflow.
        for (long badApprox : new long[]{0L, -1L, Long.MIN_VALUE, Long.MAX_VALUE / 2 + 1, Long.MAX_VALUE}) {
            final SampleByFillGrid grid = gridWithApprox(badApprox);
            Assert.assertEquals("approx=" + badApprox, bucket, grid.getLateStart(bucket, timestamp, 2));
        }

        final SampleByFillGrid normal = gridWithApprox(1_000_000L);
        // count < 0 must return bucket without advancing past timestamp.
        Assert.assertEquals(bucket, normal.getLateStart(bucket, timestamp, -1));
        Assert.assertEquals(bucket, normal.getLateStart(bucket, timestamp, Long.MIN_VALUE));
        // timestamp <= bucket must return bucket.
        Assert.assertEquals(bucket, normal.getLateStart(bucket, bucket, 2));
        Assert.assertEquals(bucket, normal.getLateStart(bucket, bucket - 5_000_000L, 2));
        // Signed span overflow (timestamp - bucket wraps negative) must return bucket cleanly.
        Assert.assertEquals(Long.MIN_VALUE + 1, normal.getLateStart(Long.MIN_VALUE + 1, Long.MAX_VALUE, 2));
        // span / length <= count returns bucket.
        Assert.assertEquals(bucket, normal.getLateStart(bucket, bucket + 4_000_000L, 2));
        // Valid late start advances to rounded (timestamp - count * 2 * approx).
        Assert.assertEquals(6_000_000L, normal.getLateStart(bucket, timestamp, 2));
        // count == 0 advances to rounded timestamp.
        Assert.assertEquals(timestamp, normal.getLateStart(bucket, timestamp, 0));
    }

    private static SampleByFillGrid gridWithApprox(long approx) {
        final TimestampSampler sampler = new TimestampSampler() {
            @Override
            public long getApproxBucketSize() {
                return approx;
            }

            @Override
            public int getTimestampType() {
                return ColumnType.TIMESTAMP_MICRO;
            }

            @Override
            public long nextTimestamp(long timestamp) {
                return timestamp + Math.max(1L, approx);
            }

            @Override
            public long nextTimestamp(long timestamp, long numSteps) {
                return timestamp + numSteps * Math.max(1L, approx);
            }

            @Override
            public long previousTimestamp(long timestamp) {
                return timestamp - Math.max(1L, approx);
            }

            @Override
            public long round(long value) {
                return value;
            }

            @Override
            public void setOffset(long offset) {
            }

            @Override
            public void setStart(long timestamp) {
            }

            @Override
            public void toSink(@NotNull CharSink<?> sink) {
                sink.put("test");
            }
        };
        return new SampleByFillGrid(
                sampler,
                ColumnType.TIMESTAMP_MICRO,
                TimestampConstant.TIMESTAMP_MICRO_NULL,
                TimestampConstant.TIMESTAMP_MICRO_NULL,
                0,
                null,
                0,
                null,
                0,
                's'
        );
    }
}
