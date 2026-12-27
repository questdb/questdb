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

package io.questdb.test.griffin.fuzz;

import io.questdb.std.Hash;
import io.questdb.std.IntList;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Sinkable;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.NotNull;

import java.util.Arrays;

/**
 * One query result as {@link QueryRunner} compares it. Each row keeps a 128-bit hash of its cells
 * instead of its text, 16 bytes, and each FLOAT/DOUBLE cell its value for the floating-point
 * tolerance, 8 bytes more, where the text took two bytes a character. The text of the first rows,
 * up to {@link #DEFAULT_MAX_TEXT_CHARS}, stays for failure messages; {@link #FULL_TEXT_PROP} keeps
 * all of it when a failing seed is replayed.
 */
final class RowSetDigest implements Sinkable {
    static final int DEFAULT_MAX_TEXT_CHARS = 1 << 18;
    static final String FULL_TEXT_PROP = "questdb.fuzz.rows.full";
    // clear() drops arrays of more than this many rows, or FLOAT/DOUBLE cells, so a large result
    // does not keep its memory
    static final int MAX_RETAINED_ROWS = 1 << 16;
    private static final int[] EMPTY_INTS = new int[0];
    private static final long FINITE_MARKER = 0x632BE59BD9B4E019L;
    private static final int INITIAL_CAPACITY = 16;
    private static final int MAX_RENDERED_DIFF_ROWS = 50;
    private static final boolean[] NO_FP_COLUMNS = new boolean[0];
    private final StringSink fpCell = new StringSink();
    private final int maxTextChars;
    private int cellIndex;
    private int fpColumnCount;
    private int[] fpSlots = EMPTY_INTS;
    private double[] fpValues = new double[INITIAL_CAPACITY];
    private long[] hashesHi = new long[INITIAL_CAPACITY];
    private long[] hashesLo = new long[INITIAL_CAPACITY];
    private boolean[] isFloatSlot = NO_FP_COLUMNS;
    private int rowCount;
    private long rowHi;
    private long rowLo;
    private int[] sortedOrder;
    private StringSink text = new StringSink();
    private int textRowCount;
    private int[] textRowEnds = new int[INITIAL_CAPACITY];
    private long toleranceCheckCount;
    private long totalChars;

    RowSetDigest() {
        this(Boolean.getBoolean(FULL_TEXT_PROP) ? Integer.MAX_VALUE : DEFAULT_MAX_TEXT_CHARS);
    }

    RowSetDigest(int maxTextChars) {
        this.maxTextChars = maxTextChars;
    }

    /**
     * Puts the text of the rows kept, and how many rows past them were not.
     */
    @Override
    public void toSink(@NotNull CharSink<?> sink) {
        sink.put(text);
        if (textRowCount < rowCount) {
            sink.put("... ").put(rowCount - textRowCount).put(" more rows not kept, -D").put(FULL_TEXT_PROP).put("=true keeps them\n");
        }
    }

    @Override
    public String toString() {
        final StringSink sink = new StringSink();
        toSink(sink);
        return sink.toString();
    }

    private static int compare(long[] hiA, long[] loA, int i, long[] hiB, long[] loB, int j) {
        final int c = Long.compare(hiA[i], hiB[j]);
        return c != 0 ? c : Long.compare(loA[i], loB[j]);
    }

    private static int compare(long[] hi, long[] lo, double[] window, int i, int j) {
        final int c = compare(hi, lo, i, hi, lo, j);
        return c != 0 || window == null ? c : Double.compare(window[i], window[j]);
    }

    private static int escapedLength(CharSequence cell) {
        int len = cell.length();
        for (int i = 0, n = len; i < n; i++) {
            switch (cell.charAt(i)) {
                case '\t', '\n', '\r', '\\' -> len++;
                default -> {
                }
            }
        }
        return len;
    }

    private static int findUnmatched(int[] next, int p) {
        int root = p;
        while (next[root] != root) {
            root = next[root];
        }
        while (next[p] != root) {
            final int following = next[p];
            next[p] = root;
            p = following;
        }
        return root;
    }

    // Two 64-bit hashes of the cell text by different functions, so that two different rows
    // collide only if both halves of their 128-bit hashes do.
    private static long hashHi(CharSequence cell) {
        long h = 0xCBF29CE484222325L;
        for (int i = 0, n = cell.length(); i < n; i++) {
            h = (h ^ cell.charAt(i)) * 0x100000001B3L;
        }
        return Hash.hashLong64(h ^ cell.length());
    }

    private static long hashLo(CharSequence cell) {
        long h = 0x9E3779B97F4A7C15L;
        for (int i = 0, n = cell.length(); i < n; i++) {
            h = Long.rotateLeft(h + cell.charAt(i), 29) * 0xC2B2AE3D27D4EB4FL;
        }
        return Hash.hashLong64(h + cell.length());
    }

    private static int[] identity(int n) {
        final int[] a = new int[n];
        for (int i = 0; i < n; i++) {
            a[i] = i;
        }
        return a;
    }

    private static boolean isEachFpCellWithinTolerance(RowSetDigest a, int i, RowSetDigest b, int j, IntList columns) {
        for (int t = 0, n = columns.size(); t < n; t++) {
            final int column = columns.getQuick(t);
            final double va = a.fpValues[i * a.fpColumnCount + a.fpSlots[column]];
            final double vb = b.fpValues[j * b.fpColumnCount + b.fpSlots[column]];
            // the key already matched a cell that is not a finite number by its text
            if (!Double.isNaN(va) && !isWithinFpTolerance(va, vb)) {
                return false;
            }
        }
        return true;
    }

    // Pairs each row of a with a row of b: with isEqualFirst, first with a row equal to it in every
    // cell, so that the tolerance never pairs a row with a neighbour of its twin; then with
    // tolerance. Rows that can match with tolerance share a key, and their window values lie within
    // each other's reach, so each remaining row of a, from the lowest window value up, checks only
    // the rows of b within its reach and takes the first that matches. Returns whether every row of
    // a found a partner. With unmatchedA and unmatchedB it goes on past a row that finds none, and
    // collects the rows of each side left without a partner.
    private static boolean isEachRowMatched(
            RowSetDigest a,
            RowSetDigest b,
            boolean[] fpColumnMask,
            boolean isEqualFirst,
            IntList unmatchedA,
            IntList unmatchedB
    ) {
        a.toleranceCheckCount = 0;
        final IntList restA = new IntList();
        final IntList restB = new IntList();
        if (isEqualFirst) {
            a.sortRows();
            b.sortRows();
            for (int p = 0, q = 0; p < a.rowCount || q < b.rowCount; ) {
                final int c;
                if (p == a.rowCount) {
                    c = 1;
                } else if (q == b.rowCount) {
                    c = -1;
                } else {
                    c = compare(a.hashesHi, a.hashesLo, a.sortedOrder[p], b.hashesHi, b.hashesLo, b.sortedOrder[q]);
                }
                if (c < 0) {
                    restA.add(a.sortedOrder[p++]);
                } else if (c > 0) {
                    restB.add(b.sortedOrder[q++]);
                } else {
                    p++;
                    q++;
                }
            }
        } else {
            for (int i = 0; i < a.rowCount; i++) {
                restA.add(i);
            }
            for (int j = 0; j < b.rowCount; j++) {
                restB.add(j);
            }
        }

        final IntList toleratedColumns = new IntList();
        for (int c = 0; c < fpColumnMask.length; c++) {
            if (fpColumnMask[c] && a.isFpColumn(c) && b.isFpColumn(c)) {
                toleratedColumns.add(c);
            }
        }
        final int[] rowsA = restA.toArray();
        final int[] rowsB = restB.toArray();
        final int[] windowColumns = rankBySeparation(b, rowsB, toleratedColumns);
        final long[] keyHiA = new long[rowsA.length];
        final long[] keyLoA = new long[rowsA.length];
        final double[] windowA = new double[rowsA.length];
        a.computeKeys(rowsA, toleratedColumns, windowColumns, keyHiA, keyLoA, windowA);
        final int[] orderA = identity(rowsA.length);
        sortByKey(orderA, new int[rowsA.length], keyHiA, keyLoA, windowA, 0, rowsA.length);
        final int n = rowsB.length;
        final long[] keyHiB = new long[n];
        final long[] keyLoB = new long[n];
        final double[] windowB = new double[n];
        b.computeKeys(rowsB, toleratedColumns, windowColumns, keyHiB, keyLoB, windowB);
        final int[] orderB = identity(n);
        sortByKey(orderB, new int[n], keyHiB, keyLoB, windowB, 0, n);

        // next[p]: the first position at or after p whose row of b is still unmatched
        final int[] next = identity(n + 1);
        boolean isEachMatched = true;
        for (int k : orderA) {
            final double reach = maxFpDrift(windowA[k]);
            final int from = lowerBound(orderB, keyHiB, keyLoB, windowB, keyHiA[k], keyLoA[k], windowA[k] - reach);
            int p = findUnmatched(next, from);
            boolean isMatched = false;
            while (p < n) {
                final int q = orderB[p];
                if (keyHiB[q] != keyHiA[k] || keyLoB[q] != keyLoA[k] || windowB[q] > windowA[k] + reach) {
                    break;
                }
                a.toleranceCheckCount++;
                if (isEachFpCellWithinTolerance(a, rowsA[k], b, rowsB[q], toleratedColumns)) {
                    next[p] = p + 1;
                    isMatched = true;
                    break;
                }
                p = findUnmatched(next, p + 1);
            }
            if (!isMatched) {
                if (unmatchedA == null) {
                    return false;
                }
                unmatchedA.add(rowsA[k]);
                isEachMatched = false;
            }
        }
        if (unmatchedB != null) {
            for (int p = 0; p < n; p++) {
                if (next[p] == p) {
                    unmatchedB.add(rowsB[orderB[p]]);
                }
            }
        }
        return isEachMatched;
    }

    private static boolean isEqualInRowOrder(RowSetDigest a, RowSetDigest b) {
        for (int i = 0; i < a.rowCount; i++) {
            if (a.hashesHi[i] != b.hashesHi[i] || a.hashesLo[i] != b.hashesLo[i]) {
                return false;
            }
        }
        return true;
    }

    private static int lowerBound(
            int[] order,
            long[] hi,
            long[] lo,
            double[] window,
            long keyHi,
            long keyLo,
            double value
    ) {
        int low = 0;
        int high = order.length;
        while (low < high) {
            final int mid = (low + high) >>> 1;
            final int i = order[mid];
            int c = hi[i] != keyHi ? Long.compare(hi[i], keyHi) : Long.compare(lo[i], keyLo);
            if (c == 0) {
                c = Double.compare(window[i], value);
            }
            if (c < 0) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        return low;
    }

    // The farthest a value within isWithinFpTolerance of value lies from it, twice over: the
    // tolerance scales with the larger of the two values, and the bound must survive rounding.
    private static double maxFpDrift(double value) {
        return 2 * Math.max(1e-15, Math.abs(value) * (Math.ulp(1f) * 64.0));
    }

    // A row's hash adds one term per cell, so a cell's term does not depend on which side typed its
    // column as FLOAT/DOUBLE and kept the cell apart.
    private static long mixHi(int column, long cellHash) {
        return Hash.hashLong64(cellHash + (column + 1) * 0x9E3779B97F4A7C15L);
    }

    private static long mixLo(int column, long cellHash) {
        return Hash.hashLong64(cellHash ^ (column + 1) * 0xD6E8FEB86659FD93L);
    }

    // The tolerated columns, the one whose values tell the rows of b apart best first: the one
    // whose sorted values hold the most gaps wider than the tolerance, so that a row of a has the
    // fewest rows of b within its reach.
    private static int[] rankBySeparation(RowSetDigest b, int[] rows, IntList columns) {
        final int n = columns.size();
        final int[] separated = new int[n];
        final double[] values = new double[rows.length];
        for (int t = 0; t < n; t++) {
            final int slot = b.fpSlots[columns.getQuick(t)];
            for (int k = 0; k < rows.length; k++) {
                values[k] = b.fpValues[rows[k] * b.fpColumnCount + slot];
            }
            // NaN sorts last
            Arrays.sort(values);
            for (int k = 0; k < rows.length && !Double.isNaN(values[k]); k++) {
                if (k == 0 || values[k] - values[k - 1] > maxFpDrift(values[k - 1])) {
                    separated[t]++;
                }
            }
        }
        final int[] ranked = new int[n];
        for (int r = 0; r < n; r++) {
            int best = 0;
            for (int t = 1; t < n; t++) {
                if (separated[t] > separated[best]) {
                    best = t;
                }
            }
            ranked[r] = columns.getQuick(best);
            separated[best] = -1;
        }
        return ranked;
    }

    private static void sortByKey(int[] order, int[] scratch, long[] hi, long[] lo, double[] window, int from, int to) {
        if (to - from < 2) {
            return;
        }
        final int mid = (from + to) >>> 1;
        sortByKey(order, scratch, hi, lo, window, from, mid);
        sortByKey(order, scratch, hi, lo, window, mid, to);
        if (compare(hi, lo, window, order[mid - 1], order[mid]) <= 0) {
            return;
        }
        System.arraycopy(order, from, scratch, from, to - from);
        for (int k = from, l = from, r = mid; k < to; k++) {
            order[k] = r >= to || (l < mid && compare(hi, lo, window, scratch[l], scratch[r]) <= 0) ? scratch[l++] : scratch[r++];
        }
    }

    private void addFpCell(double value, boolean isFloat) {
        assert isFpColumn(cellIndex);
        final int slot = fpSlots[cellIndex];
        isFloatSlot[slot] = isFloat;
        final int i = rowCount * fpColumnCount + slot;
        if (i >= fpValues.length) {
            fpValues = Arrays.copyOf(fpValues, Math.max(i + 1, fpValues.length * 2));
        }
        // a cell that is not a finite number matches by its text alone
        fpValues[i] = Double.isFinite(value) ? value : Double.NaN;
        putCell(printFpCell(slot, fpValues[i]));
    }

    private void appendRows(StringSink sink, String label, IntList rows) {
        sink.put("  rows only in ").put(label).put(" (").put(rows.size()).put("):\n");
        final int[] inRowOrder = rows.toArray();
        Arrays.sort(inRowOrder);
        for (int k = 0, n = Math.min(inRowOrder.length, MAX_RENDERED_DIFF_ROWS); k < n; k++) {
            final int row = inRowOrder[k];
            sink.put("    ");
            if (row < textRowCount) {
                sink.put(text, row == 0 ? 0 : textRowEnds[row - 1], textRowEnds[row] - 1);
            } else {
                sink.put("row ").put(row).put(", text not kept");
            }
            sink.put('\n');
        }
        if (rows.size() > MAX_RENDERED_DIFF_ROWS) {
            sink.put("    ... ").put(rows.size() - MAX_RENDERED_DIFF_ROWS).put(" more\n");
        }
    }

    // For each of rows, its key, under which two rows can match with tolerance: the hash of its
    // cells, except that a tolerated cell holding a finite number counts only as a finite number.
    // And its window value: that of the first of windowColumns holding a finite number, the same
    // column for every row of a key.
    private void computeKeys(
            int[] rows,
            IntList toleratedColumns,
            int[] windowColumns,
            long[] keyHi,
            long[] keyLo,
            double[] window
    ) {
        for (int k = 0; k < rows.length; k++) {
            final int row = rows[k];
            long hi = hashesHi[row];
            long lo = hashesLo[row];
            for (int t = 0, n = toleratedColumns.size(); t < n; t++) {
                final int column = toleratedColumns.getQuick(t);
                final int slot = fpSlots[column];
                final double value = fpValues[row * fpColumnCount + slot];
                if (!Double.isNaN(value)) {
                    final CharSequence cell = printFpCell(slot, value);
                    hi += mixHi(column, FINITE_MARKER) - mixHi(column, hashHi(cell));
                    lo += mixLo(column, FINITE_MARKER) - mixLo(column, hashLo(cell));
                }
            }
            keyHi[k] = hi;
            keyLo[k] = lo;
            window[k] = Double.NaN;
            for (int column : windowColumns) {
                final double value = fpValues[row * fpColumnCount + fpSlots[column]];
                if (!Double.isNaN(value)) {
                    window[k] = value;
                    break;
                }
            }
        }
    }

    // The text of a FLOAT/DOUBLE cell, as CursorPrinter prints it.
    private CharSequence printFpCell(int slot, double value) {
        fpCell.clear();
        if (Double.isNaN(value)) {
            fpCell.put("null");
        } else if (isFloatSlot[slot]) {
            fpCell.put((float) value);
        } else {
            fpCell.put(value);
        }
        return fpCell;
    }

    private void putCell(CharSequence cell) {
        final int column = cellIndex++;
        rowHi += mixHi(column, hashHi(cell));
        rowLo += mixLo(column, hashLo(cell));
        // past the budget, the row's remaining cells would only be trimmed away
        if (textRowCount == rowCount && text.length() <= maxTextChars) {
            final int before = text.length();
            appendCell(text, cell);
            text.put('\t');
            totalChars += text.length() - before;
        } else {
            totalChars += escapedLength(cell) + 1;
        }
    }

    private void sortRows() {
        if (sortedOrder == null) {
            sortedOrder = identity(rowCount);
            sortByKey(sortedOrder, new int[rowCount], hashesHi, hashesLo, null, 0, rowCount);
        }
    }

    /**
     * Appends one cell with its own tabs, newlines, carriage returns and backslashes escaped, so
     * that the tab after each cell and the newline after each row stay unambiguous.
     */
    static void appendCell(StringSink sink, CharSequence cell) {
        for (int i = 0, n = cell.length(); i < n; i++) {
            final char c = cell.charAt(i);
            switch (c) {
                case '\t' -> sink.put("\\t");
                case '\n' -> sink.put("\\n");
                case '\r' -> sink.put("\\r");
                case '\\' -> sink.put("\\\\");
                default -> sink.put(c);
            }
        }
    }

    /**
     * Appends the rows that only one of {@code a} and {@code b} holds, compared exactly: the text of
     * those the digests kept, and the position of the others.
     */
    static void appendDiff(StringSink sink, RowSetDigest a, String labelA, RowSetDigest b, String labelB) {
        appendDiff(sink, a, labelA, b, labelB, NO_FP_COLUMNS);
    }

    /**
     * Appends the rows of each of {@code a} and {@code b} that no row of the other matches, as
     * {@link #rowsetEqualsWithFpTolerance} matches them: the text of those the digests kept, and the
     * position of the others.
     */
    static void appendDiff(StringSink sink, RowSetDigest a, String labelA, RowSetDigest b, String labelB, boolean[] fpColumnMask) {
        final IntList onlyA = new IntList();
        final IntList onlyB = new IntList();
        isEachRowMatched(a, b, fpColumnMask, true, onlyA, onlyB);
        a.appendRows(sink, labelA, onlyA);
        b.appendRows(sink, labelB, onlyB);
    }

    /**
     * Whether two FLOAT/DOUBLE values differ by no more than the drift of a different summation
     * order.
     */
    static boolean isWithinFpTolerance(double a, double b) {
        // 1e-12 relative is loose enough for DOUBLE reduction-order drift and tight enough to flag
        // a real arithmetic divergence; the 1e-15 floor handles values near zero where relative
        // error is ill-defined.
        final double scale = Math.max(Math.abs(a), Math.abs(b));
        final double diff = Math.abs(a - b);
        if (diff <= Math.max(1e-15, scale * 1e-12)) {
            return true;
        }
        // Parallel/storage-partitioned SUM/AVG over FLOAT (or DOUBLE columns whose values were
        // promoted from FLOAT) drifts at single-precision relative scale: per-frame partial sums
        // merge in an order set by the worker/frame partition, which legitimately differs between
        // an indexed scan and a full scan, between parquet and native partitions, and even run to
        // run under work stealing. A HORIZON JOIN sum over a FLOAT slave column drifted ~32x FLOAT
        // epsilon between a native and a parquet shadow, so allow 64x to cover the tail with
        // margin. This stays far below the shift a real row-set error produces (dropping or adding
        // even one FLOAT term moves the sum by thousands of FLOAT epsilons). scale * Math.ulp(1f)
        // is the relative ulp at the magnitude; unlike Math.ulp((float) scale) it does not quantize
        // to the bottom of the binade, where the bare ulp runs up to 2x tight.
        return diff <= Math.max(1e-15, scale * (Math.ulp(1f) * 64.0));
    }

    /**
     * Ordered comparison: the two row sets are equal iff they hold the same rows in the same order.
     */
    static boolean rowsetEqualsInOrder(RowSetDigest a, RowSetDigest b) {
        return a.rowCount == b.rowCount && isEqualInRowOrder(a, b);
    }

    /**
     * Multiset comparison: the two row sets are equal iff they hold the same rows, in any order.
     * Parallel operators (GROUP BY, etc.) do not guarantee a stable iteration order across runs.
     */
    static boolean rowsetEquals(RowSetDigest a, RowSetDigest b) {
        if (a.rowCount != b.rowCount) {
            return false;
        }
        if (isEqualInRowOrder(a, b)) {
            return true;
        }
        a.sortRows();
        b.sortRows();
        for (int p = 0; p < a.rowCount; p++) {
            if (compare(a.hashesHi, a.hashesLo, a.sortedOrder[p], b.hashesHi, b.hashesLo, b.sortedOrder[p]) != 0) {
                return false;
            }
        }
        return true;
    }

    /**
     * Multiset comparison with floating-point tolerance: the two row sets are equivalent iff each
     * row of {@code a} pairs with a distinct row of {@code b} whose cells are equal, except that a
     * FLOAT/DOUBLE cell in {@code fpColumnMask} may differ by {@link #isWithinFpTolerance} when both
     * cells are finite numbers. A row first pairs with a row equal to it in every cell; the
     * remaining rows of {@code a}, in the order of their values in the tolerated column that tells
     * rows apart best, then each take the first remaining row of {@code b} in that order that
     * matches. When that leaves a row without a partner, every row pairs that way, equal or not,
     * which in one tolerated column pairs every row that can pair. A column is tolerated only when
     * both projections type it as FLOAT/DOUBLE, so a divergence in a column either side types as an
     * integer is never absorbed.
     */
    static boolean rowsetEqualsWithFpTolerance(RowSetDigest a, RowSetDigest b, boolean[] fpColumnMask) {
        return a.rowCount == b.rowCount
                && (isEachRowMatched(a, b, fpColumnMask, true, null, null)
                || isEachRowMatched(a, b, fpColumnMask, false, null, null));
    }

    /**
     * Adds the next cell of the row, in a column not typed FLOAT/DOUBLE, as its text.
     */
    void addCell(CharSequence cell) {
        assert !isFpColumn(cellIndex);
        putCell(cell);
    }

    /**
     * Adds the next cell of the row, in a DOUBLE column.
     */
    void addDouble(double value) {
        addFpCell(value, false);
    }

    /**
     * Adds the next cell of the row, in a FLOAT column.
     */
    void addFloat(float value) {
        addFpCell(value, true);
    }

    /**
     * Forgets the rows and drops the arrays of a large result.
     */
    void clear() {
        // a trimmed text keeps the buffer of the row that outgrew the budget
        if (textRowCount < rowCount || text.length() > DEFAULT_MAX_TEXT_CHARS) {
            text = new StringSink();
        } else {
            text.clear();
        }
        fpColumnCount = 0;
        fpSlots = EMPTY_INTS;
        isFloatSlot = NO_FP_COLUMNS;
        rowCount = 0;
        cellIndex = 0;
        rowHi = 0;
        rowLo = 0;
        textRowCount = 0;
        totalChars = 0;
        sortedOrder = null;
        if (hashesHi.length > MAX_RETAINED_ROWS) {
            hashesHi = new long[INITIAL_CAPACITY];
            hashesLo = new long[INITIAL_CAPACITY];
        }
        if (fpValues.length > MAX_RETAINED_ROWS) {
            fpValues = new double[INITIAL_CAPACITY];
        }
        if (textRowEnds.length > MAX_RETAINED_ROWS) {
            textRowEnds = new int[INITIAL_CAPACITY];
        }
    }

    void endRow() {
        if (rowCount == hashesHi.length) {
            hashesHi = Arrays.copyOf(hashesHi, rowCount * 2);
            hashesLo = Arrays.copyOf(hashesLo, rowCount * 2);
        }
        hashesHi[rowCount] = rowHi;
        hashesLo[rowCount] = rowLo;
        if (textRowCount == rowCount) {
            text.put('\n');
            if (text.length() <= maxTextChars) {
                if (textRowCount == textRowEnds.length) {
                    textRowEnds = Arrays.copyOf(textRowEnds, textRowCount * 2);
                }
                textRowEnds[textRowCount++] = text.length();
            } else {
                text.trimTo(textRowCount == 0 ? 0 : textRowEnds[textRowCount - 1]);
            }
        }
        rowCount++;
        totalChars++;
        cellIndex = 0;
        rowHi = 0;
        rowLo = 0;
        sortedOrder = null;
    }

    int getFpCapacity() {
        return fpValues.length;
    }

    int getRowCapacity() {
        return hashesHi.length;
    }

    int getRowCount() {
        return rowCount;
    }

    CharSequence getText() {
        return text;
    }

    int getTextRowCapacity() {
        return textRowEnds.length;
    }

    int getTextRowCount() {
        return textRowCount;
    }

    /**
     * How many row pairs the last tolerant comparison or diff with this digest first checked
     * against the tolerance.
     */
    long getToleranceCheckCount() {
        return toleranceCheckCount;
    }

    long getTotalChars() {
        return totalChars;
    }

    boolean isFpColumn(int column) {
        return column < fpSlots.length && fpSlots[column] >= 0;
    }

    boolean isSorted() {
        return sortedOrder != null;
    }

    /**
     * Starts a result whose projection types the columns of {@code fpColumnMask} as FLOAT/DOUBLE.
     */
    void of(boolean[] fpColumnMask) {
        clear();
        fpSlots = new int[fpColumnMask.length];
        for (int c = 0; c < fpColumnMask.length; c++) {
            fpSlots[c] = fpColumnMask[c] ? fpColumnCount++ : -1;
        }
        isFloatSlot = new boolean[fpColumnCount];
    }
}
