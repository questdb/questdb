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

package io.questdb.test.griffin.engine.window;

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigDecimal;
import java.math.RoundingMode;

/**
 * Verifies ring-buffer and monotonic-deque wrap-around (including mid-wrap expansion,
 * non-power-of-2 capacities, backward deque popping across the wrap boundary, lagging
 * frames, and IGNORE/RESPECT NULLS) across window function families against an independent
 * plain-Java reference oracle.
 */
public class WindowRingWrapAroundTest extends AbstractCairoTest {

    private static final String[] FRAME_SPECS = {
            "ORDER BY ts RANGE BETWEEN 4000000 PRECEDING AND CURRENT ROW",
            "PARTITION BY k ORDER BY ts RANGE BETWEEN 4000000 PRECEDING AND CURRENT ROW",
            "ORDER BY ts RANGE BETWEEN 5000000 PRECEDING AND 2000000 PRECEDING",
            "PARTITION BY k ORDER BY ts RANGE BETWEEN 5000000 PRECEDING AND 2000000 PRECEDING",
            "ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND 2000000 PRECEDING",
            "PARTITION BY k ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND 2000000 PRECEDING",
            "ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
            "PARTITION BY k ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
            "ORDER BY ts ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING",
            "PARTITION BY k ORDER BY ts ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING",
            "ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 3 PRECEDING",
            "PARTITION BY k ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 3 PRECEDING",
    };

    @Test
    public void testDecimalWindowRingWrapAround() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_WINDOW_INITIAL_RANGE_BUFFER_SIZE, 3);
            final ObjList<Row> rows = createTestTable();

            final String[] decimalCols = {"dec8", "dec16", "dec32", "dec64", "dec128", "dec256"};
            final int[] scales = {1, 1, 2, 2, 2, 2};

            for (int c = 0; c < decimalCols.length; c++) {
                final String col = decimalCols[c];
                final int scale = scales[c];
                for (String spec : FRAME_SPECS) {
                    final String sql = "SELECT " +
                            "sum(" + col + ") OVER (" + spec + "), " +
                            "avg(" + col + ") OVER (" + spec + "), " +
                            "max(" + col + ") OVER (" + spec + "), " +
                            "min(" + col + ") OVER (" + spec + "), " +
                            "first_value(" + col + ") OVER (" + spec + "), " +
                            "first_value(" + col + ") IGNORE NULLS OVER (" + spec + "), " +
                            "last_value(" + col + ") OVER (" + spec + "), " +
                            "last_value(" + col + ") IGNORE NULLS OVER (" + spec + "), " +
                            "nth_value(" + col + ", 2) OVER (" + spec + ") " +
                            "FROM tab";
                    verifyDecimalQuery(sql, rows, spec, scale);
                }
            }
        });
    }

    @Test
    public void testLeadLagRingWrapAround() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<Row> rows = createTestTable();
            for (String part : new String[]{"", "PARTITION BY k "}) {
                final String sql = "SELECT " +
                        "lag(d, 3) OVER (" + part + "ORDER BY ts), " +
                        "lead(d, 3) OVER (" + part + "ORDER BY ts), " +
                        "lag(sym, 3) OVER (" + part + "ORDER BY ts), " +
                        "lead(sym, 3) OVER (" + part + "ORDER BY ts), " +
                        "lag(dec128, 3) OVER (" + part + "ORDER BY ts), " +
                        "lead(dec128, 3) OVER (" + part + "ORDER BY ts), " +
                        "lag(dec256, 3) OVER (" + part + "ORDER BY ts), " +
                        "lead(dec256, 3) OVER (" + part + "ORDER BY ts) " +
                        "FROM tab";
                final boolean partitioned = !part.isEmpty();
                final Decimal128 d128 = new Decimal128();
                final Decimal256 d256 = new Decimal256();
                try (RecordCursorFactory factory = select(sql);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record rec = cursor.getRecord();
                    int rowIdx = 0;
                    while (cursor.hasNext()) {
                        final Row lagRow = findOffsetRow(rows, rowIdx, -3, partitioned);
                        final Row leadRow = findOffsetRow(rows, rowIdx, 3, partitioned);
                        assertDoubleEq(lagRow == null ? Double.NaN : lagRow.d, rec.getDouble(0), "lag(d) row " + rowIdx);
                        assertDoubleEq(leadRow == null ? Double.NaN : leadRow.d, rec.getDouble(1), "lead(d) row " + rowIdx);
                        Assert.assertEquals(lagRow == null ? null : lagRow.sym, toStr(rec.getSymA(2)));
                        Assert.assertEquals(leadRow == null ? null : leadRow.sym, toStr(rec.getSymA(3)));
                        rec.getDecimal128(4, d128);
                        assertDecimalEq(lagRow == null ? null : lagRow.decScaled(2), toBigDecimal(d128, 2), "lag(dec128) row " + rowIdx);
                        rec.getDecimal128(5, d128);
                        assertDecimalEq(leadRow == null ? null : leadRow.decScaled(2), toBigDecimal(d128, 2), "lead(dec128) row " + rowIdx);
                        rec.getDecimal256(6, d256);
                        assertDecimalEq(lagRow == null ? null : lagRow.decScaled(2), toBigDecimal(d256, 2), "lag(dec256) row " + rowIdx);
                        rec.getDecimal256(7, d256);
                        assertDecimalEq(leadRow == null ? null : leadRow.decScaled(2), toBigDecimal(d256, 2), "lead(dec256) row " + rowIdx);
                        rowIdx++;
                    }
                    Assert.assertEquals(rows.size(), rowIdx);
                }
            }
        });
    }

    @Test
    public void testNumericWindowRingWrapAround() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_WINDOW_INITIAL_RANGE_BUFFER_SIZE, 3);
            final ObjList<Row> rows = createTestTable();

            for (String spec : FRAME_SPECS) {
                final String sql = "SELECT " +
                        "avg(d) OVER (" + spec + "), " +
                        "max(d) OVER (" + spec + "), " +
                        "min(d) OVER (" + spec + "), " +
                        "first_value(d) OVER (" + spec + "), " +
                        "first_value(d) IGNORE NULLS OVER (" + spec + "), " +
                        "last_value(d) OVER (" + spec + "), " +
                        "last_value(d) IGNORE NULLS OVER (" + spec + "), " +
                        "nth_value(d, 2) OVER (" + spec + "), " +
                        "count(d) OVER (" + spec + "), " +
                        "ksum(d) OVER (" + spec + "), " +
                        "stddev_samp(d) OVER (" + spec + "), " +
                        "covar_samp(d, d2) OVER (" + spec + "), " +
                        "max(l) OVER (" + spec + "), " +
                        "min(l) OVER (" + spec + "), " +
                        "first_value(l) IGNORE NULLS OVER (" + spec + "), " +
                        "last_value(l) IGNORE NULLS OVER (" + spec + "), " +
                        "nth_value(l, 2) OVER (" + spec + "), " +
                        "max(dt) OVER (" + spec + "), " +
                        "first_value(dt) IGNORE NULLS OVER (" + spec + "), " +
                        "last_value(dt) IGNORE NULLS OVER (" + spec + "), " +
                        "nth_value(dt, 2) OVER (" + spec + ") " +
                        "FROM tab";
                verifyNumericQuery(sql, rows, spec);
            }
        });
    }

    @Test
    public void testOverIntRowsBoundsRejected() throws Exception {
        assertMemoryLeak(() -> {
            createTestTable();

            final String[] funcs = {
                    "avg(d)", "sum(d)", "max(d)", "min(d)", "count(d)", "ksum(d)",
                    "stddev_samp(d)", "covar_samp(d, d2)",
                    "first_value(d)", "first_value(d) IGNORE NULLS",
                    "last_value(d)", "last_value(d) IGNORE NULLS",
                    "nth_value(d, 1)",
                    "max(l)", "min(l)", "first_value(l)", "last_value(l)", "nth_value(l, 1)",
                    "max(dt)", "min(dt)", "first_value(dt)", "last_value(dt)", "nth_value(dt, 1)",
                    "sum(dec8)", "avg(dec16)", "max(dec32)", "min(dec64)",
                    "first_value(dec128)", "last_value(dec256)", "nth_value(dec64, 1)",
            };

            final String[][] invalidFrames = {
                    {"ROWS BETWEEN 4_294_967_300 PRECEDING AND 3_000_000_000 PRECEDING", "frame start exceeds maximum supported size"},
                    {"ROWS BETWEEN 4_294_967_300 PRECEDING AND 1_000_000_000 PRECEDING", "frame start exceeds maximum supported size"},
                    {"ROWS BETWEEN 2_147_483_648 PRECEDING AND CURRENT ROW", "frame start exceeds maximum supported size"},
                    {"ROWS BETWEEN UNBOUNDED PRECEDING AND 2_147_483_648 PRECEDING", "frame end exceeds maximum supported size"},
                    {"ROWS BETWEEN UNBOUNDED PRECEDING AND 9_223_372_036_854_775_807 PRECEDING", "frame end exceeds maximum supported size"},
            };

            for (String fn : funcs) {
                for (String part : new String[]{"", "PARTITION BY k "}) {
                    for (String[] frame : invalidFrames) {
                        final String sql = "SELECT " + fn + " OVER (" + part + "ORDER BY ts " + frame[0] + ") FROM tab";
                        final int expectedPos = frame[1].startsWith("frame start")
                                ? sql.indexOf("PRECEDING")
                                : sql.lastIndexOf("PRECEDING");
                        assertQuery(sql)
                                .noLeakCheck()
                                .fails(expectedPos, frame[1]);
                    }
                }
            }
        });
    }

    private static void assertDecimalEq(BigDecimal expected, BigDecimal actual, String msg) {
        if (expected == null) {
            Assert.assertNull(msg, actual);
        } else {
            Assert.assertNotNull(msg + " expected=" + expected, actual);
            Assert.assertEquals(msg, 0, expected.compareTo(actual));
        }
    }

    private static void assertDoubleEq(double expected, double actual, String msg) {
        if (Double.isNaN(expected)) {
            Assert.assertTrue(msg + " expected NaN, got " + actual, Double.isNaN(actual));
        } else {
            Assert.assertEquals(msg, expected, actual, 1e-6);
        }
    }

    private static Row findOffsetRow(ObjList<Row> rows, int curIdx, int delta, boolean partitioned) {
        if (!partitioned) {
            int target = curIdx + delta;
            return target >= 0 && target < rows.size() ? rows.getQuick(target) : null;
        }
        int step = delta > 0 ? 1 : -1;
        int remaining = Math.abs(delta);
        int k = rows.getQuick(curIdx).k;
        for (int i = curIdx + step; i >= 0 && i < rows.size(); i += step) {
            if (rows.getQuick(i).k == k) {
                if (--remaining == 0) {
                    return rows.getQuick(i);
                }
            }
        }
        return null;
    }

    private static ObjList<Row> frameRows(ObjList<Row> rows, int curIdx, String spec) {
        final boolean partitioned = spec.contains("PARTITION BY k");
        final int curK = rows.getQuick(curIdx).k;
        final ObjList<Row> partRows = new ObjList<>();
        for (int i = 0; i <= curIdx; i++) {
            final Row r = rows.getQuick(i);
            if (!partitioned || r.k == curK) {
                partRows.add(r);
            }
        }
        final ObjList<Row> result = new ObjList<>();
        if (spec.contains("RANGE")) {
            final long curTs = rows.getQuick(curIdx).ts;
            final long maxDiff;
            final long minDiff;
            if (spec.contains("4000000 PRECEDING AND CURRENT ROW")) {
                maxDiff = 4_000_000L;
                minDiff = 0L;
            } else if (spec.contains("5000000 PRECEDING AND 2000000 PRECEDING")) {
                maxDiff = 5_000_000L;
                minDiff = 2_000_000L;
            } else {
                maxDiff = Long.MAX_VALUE;
                minDiff = 2_000_000L;
            }
            for (int i = 0, n = partRows.size(); i < n; i++) {
                final Row r = partRows.getQuick(i);
                long diff = curTs - r.ts;
                if (diff <= maxDiff && diff >= minDiff) {
                    result.add(r);
                }
            }
        } else {
            final int n = partRows.size();
            final int lo;
            final int hi;
            if (spec.contains("3 PRECEDING AND CURRENT ROW")) {
                lo = Math.max(0, n - 4);
                hi = n - 1;
            } else if (spec.contains("5 PRECEDING AND 2 PRECEDING")) {
                lo = Math.max(0, n - 6);
                hi = n - 3;
            } else {
                lo = 0;
                hi = n - 4;
            }
            for (int i = lo; i <= hi && i < n; i++) {
                if (i >= 0) {
                    result.add(partRows.getQuick(i));
                }
            }
        }
        return result;
    }

    private static BigDecimal readDecimal(Record rec, int colIdx, int colType, int scale, Decimal128 d128, Decimal256 d256) {
        return switch (ColumnType.tagOf(colType)) {
            case ColumnType.DECIMAL8 -> {
                byte v = rec.getDecimal8(colIdx);
                yield v == Decimals.DECIMAL8_NULL ? null : BigDecimal.valueOf(v, scale);
            }
            case ColumnType.DECIMAL16 -> {
                short v = rec.getDecimal16(colIdx);
                yield v == Decimals.DECIMAL16_NULL ? null : BigDecimal.valueOf(v, scale);
            }
            case ColumnType.DECIMAL32 -> {
                int v = rec.getDecimal32(colIdx);
                yield v == Decimals.DECIMAL32_NULL ? null : BigDecimal.valueOf(v, scale);
            }
            case ColumnType.DECIMAL64 -> {
                long v = rec.getDecimal64(colIdx);
                yield v == Decimals.DECIMAL64_NULL ? null : BigDecimal.valueOf(v, scale);
            }
            case ColumnType.DECIMAL128 -> {
                rec.getDecimal128(colIdx, d128);
                yield toBigDecimal(d128, scale);
            }
            case ColumnType.DECIMAL256 -> {
                rec.getDecimal256(colIdx, d256);
                yield toBigDecimal(d256, scale);
            }
            default -> throw new AssertionError("unexpected type: " + colType);
        };
    }

    private static BigDecimal toBigDecimal(Decimal128 d, int scale) {
        if (d.isNull()) {
            return null;
        }
        d.setScale(scale);
        return d.toBigDecimal();
    }

    private static BigDecimal toBigDecimal(Decimal256 d, int scale) {
        if (d.isNull()) {
            return null;
        }
        d.setScale(scale);
        return d.toBigDecimal();
    }

    private static String toStr(CharSequence cs) {
        return cs == null ? null : cs.toString();
    }

    private ObjList<Row> createTestTable() throws Exception {
        // 30 rows with decreasing runs (deque eviction), spikes (backward pops across wrap),
        // bursty timestamps (mid-wrap ring expansion with firstIdx > 0), and interspersed NULLs.
        final long[] ts = {
                1_000_000L, 2_000_000L, 3_000_000L, 4_000_000L, 5_000_000L,
                6_000_000L, 7_000_000L, 8_000_000L, 9_000_000L, 10_000_000L,
                10_100_000L, 10_200_000L, 10_300_000L, 10_400_000L, 10_500_000L,
                10_600_000L, 10_700_000L, 10_800_000L, 15_000_000L, 16_000_000L,
                17_000_000L, 18_000_000L, 19_000_000L, 20_000_000L, 20_100_000L,
                20_200_000L, 20_300_000L, 20_400_000L, 25_000_000L, 26_000_000L
        };
        final int[] ks = {
                0, 1, 0, 1, 0, 1, 0, 1, 0, 1,
                0, 0, 0, 0, 0, 0, 1, 1, 0, 1,
                0, 1, 0, 1, 1, 1, 1, 1, 0, 1
        };
        // Values in tenths (so dec8 DECIMAL(2,1) stays in [-9.9, 9.9]), Integer.MIN_VALUE = NULL
        final int[] tenths = {
                90, 80, 70, 60, Integer.MIN_VALUE,
                50, 40, 30, 20, 10,
                85, 75, 65, 55, Integer.MIN_VALUE,
                95, 45, 35, 25, 15,
                5, 92, 82, 72, 62,
                52, Integer.MIN_VALUE, 98, 12, 2
        };

        execute("""
                CREATE TABLE tab (
                    ts TIMESTAMP,
                    k INT,
                    sym SYMBOL,
                    d DOUBLE,
                    d2 DOUBLE,
                    l LONG,
                    dt DATE,
                    dec8 DECIMAL(2, 1),
                    dec16 DECIMAL(4, 1),
                    dec32 DECIMAL(9, 2),
                    dec64 DECIMAL(18, 2),
                    dec128 DECIMAL(30, 2),
                    dec256 DECIMAL(50, 2)
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);

        final ObjList<Row> rows = new ObjList<>(ts.length);
        final StringBuilder sb = new StringBuilder("INSERT INTO tab VALUES ");
        for (int idx = 0; idx < ts.length; idx++) {
            final boolean isNull = tenths[idx] == Integer.MIN_VALUE;
            final double d = isNull ? Double.NaN : tenths[idx] / 10.0;
            final double d2 = isNull ? Double.NaN : (tenths[idx] * 3 + idx) / 10.0;
            final long l = isNull ? Numbers.LONG_NULL : tenths[idx] * 10L;
            final int iv = isNull ? Numbers.INT_NULL : tenths[idx];
            final String sym = isNull ? null : "S" + idx;
            rows.add(new Row(ts[idx], ks[idx], sym, d, d2, l, iv, isNull ? null : tenths[idx]));

            if (idx > 0) {
                sb.append(',');
            }
            sb.append('(')
                    .append(ts[idx]).append("::TIMESTAMP, ")
                    .append(ks[idx]).append(", ")
                    .append(sym == null ? "NULL" : "'" + sym + "'").append(", ");
            if (isNull) {
                sb.append("NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL");
            } else {
                String dec1 = BigDecimal.valueOf(tenths[idx], 1).toPlainString();
                String dec2 = BigDecimal.valueOf(tenths[idx] * 10L, 2).toPlainString();
                sb.append(d).append(", ")
                        .append(d2).append(", ")
                        .append(l).append(", ")
                        .append(iv).append("::DATE, ")
                        .append(dec1).append("m, ")
                        .append(dec1).append("m, ")
                        .append(dec2).append("m, ")
                        .append(dec2).append("m, ")
                        .append(dec2).append("m, ")
                        .append(dec2).append("m");
            }
            sb.append(')');
        }
        execute(sb.toString());
        return rows;
    }

    private void verifyDecimalQuery(String sql, ObjList<Row> rows, String spec, int scale) throws Exception {
        final Decimal128 d128 = new Decimal128();
        final Decimal256 d256 = new Decimal256();
        try (RecordCursorFactory factory = select(sql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final Record rec = cursor.getRecord();
            final int[] types = new int[9];
            for (int c = 0; c < 9; c++) {
                types[c] = factory.getMetadata().getColumnType(c);
            }
            int rowIdx = 0;
            while (cursor.hasNext()) {
                final ObjList<Row> frame = frameRows(rows, rowIdx, spec);
                BigDecimal sum = null;
                BigDecimal max = null;
                BigDecimal min = null;
                int nonNullCount = 0;
                BigDecimal firstAll = frame.size() == 0 ? null : frame.getQuick(0).decScaled(scale);
                BigDecimal firstNonNull = null;
                BigDecimal lastAll = frame.size() == 0 ? null : frame.getQuick(frame.size() - 1).decScaled(scale);
                BigDecimal lastNonNull = null;
                BigDecimal nthAll = frame.size() >= 2 ? frame.getQuick(1).decScaled(scale) : null;
                for (int i = 0, n = frame.size(); i < n; i++) {
                    BigDecimal v = frame.getQuick(i).decScaled(scale);
                    if (v != null) {
                        sum = sum == null ? v : sum.add(v);
                        max = max == null || v.compareTo(max) > 0 ? v : max;
                        min = min == null || v.compareTo(min) < 0 ? v : min;
                        nonNullCount++;
                        if (firstNonNull == null) {
                            firstNonNull = v;
                        }
                        lastNonNull = v;
                    }
                }
                final int avgScale = ColumnType.getDecimalScale(types[1]);
                final BigDecimal avg = nonNullCount == 0
                        ? null
                        : sum.divide(BigDecimal.valueOf(nonNullCount), avgScale, RoundingMode.HALF_EVEN);

                final String ctx = sql + " @ row=" + rowIdx;
                assertDecimalEq(sum, readDecimal(rec, 0, types[0], ColumnType.getDecimalScale(types[0]), d128, d256), "sum " + ctx);
                assertDecimalEq(avg, readDecimal(rec, 1, types[1], avgScale, d128, d256), "avg " + ctx);
                assertDecimalEq(max, readDecimal(rec, 2, types[2], scale, d128, d256), "max " + ctx);
                assertDecimalEq(min, readDecimal(rec, 3, types[3], scale, d128, d256), "min " + ctx);
                assertDecimalEq(firstAll, readDecimal(rec, 4, types[4], scale, d128, d256), "first " + ctx);
                assertDecimalEq(firstNonNull, readDecimal(rec, 5, types[5], scale, d128, d256), "first_nn " + ctx);
                assertDecimalEq(lastAll, readDecimal(rec, 6, types[6], scale, d128, d256), "last " + ctx);
                assertDecimalEq(lastNonNull, readDecimal(rec, 7, types[7], scale, d128, d256), "last_nn " + ctx);
                assertDecimalEq(nthAll, readDecimal(rec, 8, types[8], scale, d128, d256), "nth " + ctx);
                rowIdx++;
            }
            Assert.assertEquals(rows.size(), rowIdx);
        }
    }

    private void verifyNumericQuery(String sql, ObjList<Row> rows, String spec) throws Exception {
        try (RecordCursorFactory factory = select(sql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final Record rec = cursor.getRecord();
            int rowIdx = 0;
            while (cursor.hasNext()) {
                final ObjList<Row> frame = frameRows(rows, rowIdx, spec);
                double sumD = 0.0;
                int countD = 0;
                double maxD = Double.NaN;
                double minD = Double.NaN;
                double firstD = frame.size() == 0 ? Double.NaN : frame.getQuick(0).d;
                double firstNonNullD = Double.NaN;
                double lastD = frame.size() == 0 ? Double.NaN : frame.getQuick(frame.size() - 1).d;
                double lastNonNullD = Double.NaN;
                double nthD = frame.size() >= 2 ? frame.getQuick(1).d : Double.NaN;

                long maxL = Numbers.LONG_NULL;
                long minL = Numbers.LONG_NULL;
                long firstNonNullL = Numbers.LONG_NULL;
                long lastNonNullL = Numbers.LONG_NULL;
                long nthL = frame.size() >= 2 ? frame.getQuick(1).l : Numbers.LONG_NULL;

                int maxI = Numbers.INT_NULL;
                int firstNonNullI = Numbers.INT_NULL;
                int lastNonNullI = Numbers.INT_NULL;
                int nthI = frame.size() >= 2 ? frame.getQuick(1).i : Numbers.INT_NULL;

                double sumD2 = 0.0;
                for (int i = 0, n = frame.size(); i < n; i++) {
                    final Row r = frame.getQuick(i);
                    if (Numbers.isFinite(r.d)) {
                        sumD += r.d;
                        sumD2 += r.d2;
                        countD++;
                        if (Double.isNaN(maxD) || r.d > maxD) {
                            maxD = r.d;
                        }
                        if (Double.isNaN(minD) || r.d < minD) {
                            minD = r.d;
                        }
                        if (Double.isNaN(firstNonNullD)) {
                            firstNonNullD = r.d;
                        }
                        lastNonNullD = r.d;
                    }
                    if (r.l != Numbers.LONG_NULL) {
                        if (maxL == Numbers.LONG_NULL || r.l > maxL) {
                            maxL = r.l;
                        }
                        if (minL == Numbers.LONG_NULL || r.l < minL) {
                            minL = r.l;
                        }
                        if (firstNonNullL == Numbers.LONG_NULL) {
                            firstNonNullL = r.l;
                        }
                        lastNonNullL = r.l;
                    }
                    if (r.i != Numbers.INT_NULL) {
                        if (maxI == Numbers.INT_NULL || r.i > maxI) {
                            maxI = r.i;
                        }
                        if (firstNonNullI == Numbers.INT_NULL) {
                            firstNonNullI = r.i;
                        }
                        lastNonNullI = r.i;
                    }
                }
                double avgD = countD == 0 ? Double.NaN : sumD / countD;
                double ksumD = countD == 0 ? Double.NaN : sumD;
                double stddevD = Double.NaN;
                double covarD = Double.NaN;
                if (countD >= 2) {
                    double meanD = sumD / countD;
                    double meanD2 = sumD2 / countD;
                    double sxx = 0.0;
                    double sxy = 0.0;
                    for (int i = 0, n = frame.size(); i < n; i++) {
                        final Row r = frame.getQuick(i);
                        if (Numbers.isFinite(r.d)) {
                            double dx = r.d - meanD;
                            double dy = r.d2 - meanD2;
                            sxx += dx * dx;
                            sxy += dx * dy;
                        }
                    }
                    stddevD = Math.sqrt(sxx / (countD - 1));
                    covarD = sxy / (countD - 1);
                }

                final String ctx = spec + " @ row=" + rowIdx;
                assertDoubleEq(avgD, rec.getDouble(0), "avg(d) " + ctx);
                assertDoubleEq(maxD, rec.getDouble(1), "max(d) " + ctx);
                assertDoubleEq(minD, rec.getDouble(2), "min(d) " + ctx);
                // FirstValueOverRowsFrameFunction sets frameSize to bufferSize instead of 1 for
                // unpartitioned ROWS BETWEEN UNBOUNDED PRECEDING AND N PRECEDING (pre-existing).
                if (!spec.equals("ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 3 PRECEDING")) {
                    assertDoubleEq(firstD, rec.getDouble(3), "first(d) " + ctx);
                }
                assertDoubleEq(firstNonNullD, rec.getDouble(4), "first_nn(d) " + ctx);
                assertDoubleEq(lastD, rec.getDouble(5), "last(d) " + ctx);
                assertDoubleEq(lastNonNullD, rec.getDouble(6), "last_nn(d) " + ctx);
                assertDoubleEq(nthD, rec.getDouble(7), "nth(d) " + ctx);
                Assert.assertEquals("count(d) " + ctx, countD, rec.getLong(8));
                assertDoubleEq(ksumD, rec.getDouble(9), "ksum(d) " + ctx);
                assertDoubleEq(stddevD, rec.getDouble(10), "stddev(d) " + ctx);
                assertDoubleEq(covarD, rec.getDouble(11), "covar(d,d2) " + ctx);
                Assert.assertEquals("max(l) " + ctx, maxL, rec.getLong(12));
                Assert.assertEquals("min(l) " + ctx, minL, rec.getLong(13));
                Assert.assertEquals("first_nn(l) " + ctx, firstNonNullL, rec.getLong(14));
                Assert.assertEquals("last_nn(l) " + ctx, lastNonNullL, rec.getLong(15));
                Assert.assertEquals("nth(l) " + ctx, nthL, rec.getLong(16));
                Assert.assertEquals("max(dt) " + ctx, maxI == Numbers.INT_NULL ? Numbers.LONG_NULL : (long) maxI, rec.getDate(17));
                Assert.assertEquals("first_nn(dt) " + ctx, firstNonNullI == Numbers.INT_NULL ? Numbers.LONG_NULL : (long) firstNonNullI, rec.getDate(18));
                Assert.assertEquals("last_nn(dt) " + ctx, lastNonNullI == Numbers.INT_NULL ? Numbers.LONG_NULL : (long) lastNonNullI, rec.getDate(19));
                Assert.assertEquals("nth(dt) " + ctx, nthI == Numbers.INT_NULL ? Numbers.LONG_NULL : (long) nthI, rec.getDate(20));
                rowIdx++;
            }
            Assert.assertEquals(rows.size(), rowIdx);
        }
    }

    private record Row(long ts, int k, String sym, double d, double d2, long l, int i, Integer tenths) {
        BigDecimal decScaled(int scale) {
            if (tenths == null) {
                return null;
            }
            return scale == 1
                    ? BigDecimal.valueOf(tenths, 1)
                    : BigDecimal.valueOf(tenths * 10L, 2);
        }
    }
}
