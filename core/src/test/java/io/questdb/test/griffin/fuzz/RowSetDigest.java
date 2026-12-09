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
 * instead of its text, 16 bytes, and each FLOAT/DOUBLE cell the hash of its text and its value for
 * the floating-point tolerance, 24 bytes more, where the text took two bytes a character. The text
 * of the first rows, up to {@link #DEFAULT_MAX_TEXT_CHARS}, stays for failure messages;
 * {@link #FULL_TEXT_PROP} keeps all of it when a failing seed is replayed.
 */
final class RowSetDigest implements Sinkable {
    static final int DEFAULT_MAX_TEXT_CHARS = 1 << 18;
    static final String FULL_TEXT_PROP = "questdb.fuzz.rows.full";
    // clear() drops arrays sized above this many rows, so a large result does not keep its memory
    static final int MAX_RETAINED_ROWS = 1 << 16;
    private static final int[] EMPTY_INTS = new int[0];
    private static final long FINITE_MARKER = 0x632BE59BD9B4E019L;
    private static final int INITIAL_CAPACITY = 16;
    private static final int MAX_RENDERED_DIFF_ROWS = 50;
    private static final boolean[] NO_FP_COLUMNS = new boolean[0];
    private final int maxTextChars;
    private int cellIndex;
    private int fpColumnCount;
    private int[] fpColumns = EMPTY_INTS;
    private long[] fpHashesHi = new long[INITIAL_CAPACITY];
    private long[] fpHashesLo = new long[INITIAL_CAPACITY];
    private int[] fpSlots = EMPTY_INTS;
    private double[] fpValues = new double[INITIAL_CAPACITY];
    private long[] fullHi;
    private long[] fullLo;
    private long[] hashesHi = new long[INITIAL_CAPACITY];
    private long[] hashesLo = new long[INITIAL_CAPACITY];
    private int rowCount;
    private long rowHi;
    private long rowLo;
    private int[] sortedOrder;
    private StringSink text = new StringSink();
    private int textRowCount;
    private int[] textRowEnds = new int[INITIAL_CAPACITY];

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

    // Pairs each row of a with a row of b: first with a row equal to it in every cell, so that the
    // tolerance never pairs a row with a neighbour of its twin, then each remaining row of a, in
    // order, with the first remaining row of b that matches it with tolerance. Returns whether every
    // row of a found a partner. With unmatchedA and unmatchedB it goes on past a row that finds
    // none, and collects the rows of each side left without a partner.
    private static boolean isEachRowMatched(
            RowSetDigest a,
            RowSetDigest b,
            boolean[] fpColumnMask,
            IntList unmatchedA,
            IntList unmatchedB
    ) {
        a.sortRows();
        b.sortRows();
        final IntList restA = new IntList();
        final IntList restB = new IntList();
        for (int p = 0, q = 0; p < a.rowCount || q < b.rowCount; ) {
            final int c;
            if (p == a.rowCount) {
                c = 1;
            } else if (q == b.rowCount) {
                c = -1;
            } else {
                c = compare(a.fullHi, a.fullLo, a.sortedOrder[p], b.fullHi, b.fullLo, b.sortedOrder[q]);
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
        final int[] rowsA = restA.toArray();
        Arrays.sort(rowsA);
        final int[] order = restB.toArray();
        Arrays.sort(order);

        final IntList toleratedColumns = new IntList();
        final boolean[] isTolerated = new boolean[fpColumnMask.length];
        for (int c = 0; c < fpColumnMask.length; c++) {
            if (fpColumnMask[c] && a.isFpColumn(c) && b.isFpColumn(c)) {
                toleratedColumns.add(c);
                isTolerated[c] = true;
            }
        }
        final long[] keyHiA = new long[a.rowCount];
        final long[] keyLoA = new long[a.rowCount];
        final long[] keyHiB = new long[b.rowCount];
        final long[] keyLoB = new long[b.rowCount];
        a.computeKeys(rowsA, isTolerated, keyHiA, keyLoA);
        b.computeKeys(order, isTolerated, keyHiB, keyLoB);
        // b's remaining rows grouped by key, each group in b's order
        final int n = order.length;
        sortByKey(order, new int[n], keyHiB, keyLoB, 0, n);
        // next[p]: the first position at or after p whose row of b is still unmatched
        final int[] next = identity(n + 1);
        boolean isEachMatched = true;
        for (int i : rowsA) {
            int p = findUnmatched(next, lowerBound(order, keyHiB, keyLoB, keyHiA[i], keyLoA[i]));
            boolean isMatched = false;
            while (p < n && keyHiB[order[p]] == keyHiA[i] && keyLoB[order[p]] == keyLoA[i]) {
                if (isEachFpCellWithinTolerance(a, i, b, order[p], toleratedColumns)) {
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
                unmatchedA.add(i);
                isEachMatched = false;
            }
        }
        if (unmatchedB != null) {
            for (int p = 0; p < n; p++) {
                if (next[p] == p) {
                    unmatchedB.add(order[p]);
                }
            }
        }
        return isEachMatched;
    }

    private static boolean isEqualInRowOrder(RowSetDigest a, RowSetDigest b) {
        for (int i = 0; i < a.rowCount; i++) {
            if (a.fullHi[i] != b.fullHi[i] || a.fullLo[i] != b.fullLo[i]) {
                return false;
            }
        }
        return true;
    }

    private static int lowerBound(int[] order, long[] hi, long[] lo, long keyHi, long keyLo) {
        int low = 0;
        int high = order.length;
        while (low < high) {
            final int mid = (low + high) >>> 1;
            final int i = order[mid];
            final int c = hi[i] != keyHi ? Long.compare(hi[i], keyHi) : Long.compare(lo[i], keyLo);
            if (c < 0) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        return low;
    }

    // A row's hash adds one term per cell, so a cell's term does not depend on which side typed its
    // column as FLOAT/DOUBLE and kept the cell apart.
    private static long mixHi(int column, long cellHash) {
        return Hash.hashLong64(cellHash + (column + 1) * 0x9E3779B97F4A7C15L);
    }

    private static long mixLo(int column, long cellHash) {
        return Hash.hashLong64(cellHash ^ (column + 1) * 0xD6E8FEB86659FD93L);
    }

    // Stable: rows with equal keys keep their order.
    private static void sortByKey(int[] order, int[] scratch, long[] hi, long[] lo, int from, int to) {
        if (to - from < 2) {
            return;
        }
        final int mid = (from + to) >>> 1;
        sortByKey(order, scratch, hi, lo, from, mid);
        sortByKey(order, scratch, hi, lo, mid, to);
        if (compare(hi, lo, order[mid - 1], hi, lo, order[mid]) <= 0) {
            return;
        }
        System.arraycopy(order, from, scratch, from, to - from);
        for (int k = from, l = from, r = mid; k < to; k++) {
            order[k] = r >= to || (l < mid && compare(hi, lo, scratch[l], hi, lo, scratch[r]) <= 0) ? scratch[l++] : scratch[r++];
        }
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

    // The hash of every cell of each row, under which two rows are equal.
    private void computeFullHashes() {
        if (fullHi != null) {
            return;
        }
        if (fpColumnCount == 0) {
            fullHi = hashesHi;
            fullLo = hashesLo;
        } else {
            fullHi = new long[rowCount];
            fullLo = new long[rowCount];
            for (int i = 0; i < rowCount; i++) {
                long hi = hashesHi[i];
                long lo = hashesLo[i];
                for (int slot = 0; slot < fpColumnCount; slot++) {
                    hi += mixHi(fpColumns[slot], fpHashesHi[i * fpColumnCount + slot]);
                    lo += mixLo(fpColumns[slot], fpHashesLo[i * fpColumnCount + slot]);
                }
                fullHi[i] = hi;
                fullLo[i] = lo;
            }
        }
    }

    // The key under which two rows can match with tolerance: the hash of every cell, except that a
    // tolerated cell holding a finite number counts only as a finite number.
    private void computeKeys(int[] rows, boolean[] isTolerated, long[] keyHi, long[] keyLo) {
        for (int i : rows) {
            long hi = hashesHi[i];
            long lo = hashesLo[i];
            for (int slot = 0; slot < fpColumnCount; slot++) {
                final int column = fpColumns[slot];
                final int k = i * fpColumnCount + slot;
                if (!Double.isNaN(fpValues[k]) && column < isTolerated.length && isTolerated[column]) {
                    hi += mixHi(column, FINITE_MARKER);
                    lo += mixLo(column, FINITE_MARKER);
                } else {
                    hi += mixHi(column, fpHashesHi[k]);
                    lo += mixLo(column, fpHashesLo[k]);
                }
            }
            keyHi[i] = hi;
            keyLo[i] = lo;
        }
    }

    private boolean isFpColumn(int column) {
        return column < fpSlots.length && fpSlots[column] >= 0;
    }

    private void sortRows() {
        if (sortedOrder != null) {
            return;
        }
        computeFullHashes();
        sortedOrder = identity(rowCount);
        sortByKey(sortedOrder, new int[rowCount], fullHi, fullLo, 0, rowCount);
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
        isEachRowMatched(a, b, fpColumnMask, onlyA, onlyB);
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
     * Multiset comparison: the two row sets are equal iff they hold the same rows, in any order.
     * Parallel operators (GROUP BY, etc.) do not guarantee a stable iteration order across runs.
     */
    static boolean rowsetEquals(RowSetDigest a, RowSetDigest b) {
        if (a.rowCount != b.rowCount) {
            return false;
        }
        a.computeFullHashes();
        b.computeFullHashes();
        if (isEqualInRowOrder(a, b)) {
            return true;
        }
        a.sortRows();
        b.sortRows();
        for (int p = 0; p < a.rowCount; p++) {
            if (compare(a.fullHi, a.fullLo, a.sortedOrder[p], b.fullHi, b.fullLo, b.sortedOrder[p]) != 0) {
                return false;
            }
        }
        return true;
    }

    /**
     * Multiset comparison with floating-point tolerance: the two row sets are equivalent iff each
     * row of {@code a} pairs with a distinct row of {@code b} whose cells are equal, except that a
     * FLOAT/DOUBLE cell in {@code fpColumnMask} may differ by {@link #isWithinFpTolerance} when both
     * cells are finite numbers. A row first pairs with a row equal to it in every cell; each
     * remaining row of {@code a}, in order, then takes the first remaining row of {@code b} that
     * matches it. A column is tolerated only when both projections type it as FLOAT/DOUBLE, so a
     * divergence in a column either side types as an integer is never absorbed.
     */
    static boolean rowsetEqualsWithFpTolerance(RowSetDigest a, RowSetDigest b, boolean[] fpColumnMask) {
        return a.rowCount == b.rowCount && isEachRowMatched(a, b, fpColumnMask, null, null);
    }

    /**
     * Adds the next cell of the row: its text and, when its column is FLOAT/DOUBLE, its value.
     */
    void addCell(CharSequence cell, double value) {
        final int column = cellIndex++;
        final long hi = hashHi(cell);
        final long lo = hashLo(cell);
        final int slot = column < fpSlots.length ? fpSlots[column] : -1;
        if (slot < 0) {
            rowHi += mixHi(column, hi);
            rowLo += mixLo(column, lo);
        } else {
            final int i = rowCount * fpColumnCount + slot;
            if (i >= fpValues.length) {
                final int capacity = Math.max(i + 1, fpValues.length * 2);
                fpHashesHi = Arrays.copyOf(fpHashesHi, capacity);
                fpHashesLo = Arrays.copyOf(fpHashesLo, capacity);
                fpValues = Arrays.copyOf(fpValues, capacity);
            }
            fpHashesHi[i] = hi;
            fpHashesLo[i] = lo;
            // a cell that is not a finite number matches by its text alone
            fpValues[i] = Double.isFinite(value) ? value : Double.NaN;
        }
        // past the budget, the row's remaining cells would only be trimmed away
        if (textRowCount == rowCount && text.length() <= maxTextChars) {
            appendCell(text, cell);
            text.put('\t');
        }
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
        fpColumns = EMPTY_INTS;
        fpSlots = EMPTY_INTS;
        rowCount = 0;
        cellIndex = 0;
        rowHi = 0;
        rowLo = 0;
        textRowCount = 0;
        sortedOrder = null;
        fullHi = null;
        fullLo = null;
        if (hashesHi.length > MAX_RETAINED_ROWS) {
            hashesHi = new long[INITIAL_CAPACITY];
            hashesLo = new long[INITIAL_CAPACITY];
        }
        if (fpValues.length > MAX_RETAINED_ROWS) {
            fpHashesHi = new long[INITIAL_CAPACITY];
            fpHashesLo = new long[INITIAL_CAPACITY];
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
        cellIndex = 0;
        rowHi = 0;
        rowLo = 0;
        sortedOrder = null;
        fullHi = null;
        fullLo = null;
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

    boolean isSorted() {
        return sortedOrder != null;
    }

    /**
     * Starts a result whose projection types the columns of {@code fpColumnMask} as FLOAT/DOUBLE.
     */
    void of(boolean[] fpColumnMask) {
        clear();
        for (boolean isFp : fpColumnMask) {
            if (isFp) {
                fpColumnCount++;
            }
        }
        fpColumns = new int[fpColumnCount];
        fpSlots = new int[fpColumnMask.length];
        for (int c = 0, slot = 0; c < fpColumnMask.length; c++) {
            if (fpColumnMask[c]) {
                fpColumns[slot] = c;
                fpSlots[c] = slot++;
            } else {
                fpSlots[c] = -1;
            }
        }
    }
}
