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

package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.PlanLines;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.std.BoolList;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.AbstractCharSequence;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

/**
 * Renders a batch plan for EXPLAIN: a table of its operations, the details of each operation under its id, then
 * notes about the whole plan. BASIC renders the table only, ALL adds the output columns of every operation.
 * Columns no operation has a value for are left out. Lines divide the table into boxes, each of the operations that the
 * same threads run together, from its lowest row up; a plan that one thread runs is a single box. A plan that EXPLAIN
 * ANALYZE ran also shows the rows and the time of each operation, and the time of the run under the table, see
 * {@link PlanAnalysis}.
 */
public final class BatchExplain implements PlanLines {
    public static final int LEVEL_ALL = 2;
    public static final int LEVEL_BASIC = 0;
    public static final int LEVEL_TYPICAL = 1;
    private static final ObjList<String> EMPTY_NOTES = new ObjList<>(0);
    private static final int MAX_BYTE_UNIT_INDEX = 5;
    // the rows that start a box
    private final BoolList boxStarts = new BoolList();
    private final IntList cellEnds = new IntList();
    private final StringSink cells = new StringSink();
    private final IntList lastFlags = new IntList();
    private final int level;
    private final IntList lineEnds = new IntList();
    private final LineView lineView = new LineView();
    private final LineView lineViewB = new LineView();
    private final ObjList<ExplainNode> rows = new ObjList<>();
    // the segment id (0, 1, 2, ...) of each row in DFS order
    private final IntList segmentIds = new IntList();
    private final StringSink sink = new StringSink();
    private final ObjList<String> statementNotes;
    private int segmentCount;

    public BatchExplain(int level) {
        this(level, EMPTY_NOTES);
    }

    /**
     * Renders plans at {@code level} with {@code statementNotes} after the notes of each plan.
     */
    public BatchExplain(int level, ObjList<String> statementNotes) {
        this.level = level;
        this.statementNotes = statementNotes;
    }

    /**
     * Formats {@code bytes} using strictly ASCII binary units ({@code B}, {@code KiB}, {@code MiB}, {@code GiB}, ...).
     * Negative values write nothing.
     */
    public static void formatBytes(long bytes, CharSink<?> sink) {
        if (bytes < 0) {
            return;
        }
        if (bytes < 1024L) {
            sink.put(bytes).put(" B");
            return;
        }
        int unitIdx = 0;
        int shift = 10;
        while (unitIdx < MAX_BYTE_UNIT_INDEX && bytes >= (1L << (shift + 10))) {
            unitIdx++;
            shift += 10;
        }
        final long unit = 1L << shift;
        long whole = bytes >>> shift;
        final long rem = bytes & (unit - 1);
        long tenths;
        if (shift <= 50) {
            tenths = (rem * 10L + (unit >>> 1)) >>> shift;
        } else {
            final long scaledRem = rem >>> 10;
            final long scaledUnit = unit >>> 10;
            tenths = (scaledRem * 10L + (scaledUnit >>> 1)) / scaledUnit;
        }
        if (tenths >= 10) {
            whole++;
            tenths = 0;
        }
        if (whole >= 1024 && unitIdx < MAX_BYTE_UNIT_INDEX) {
            whole = 1;
            tenths = 0;
            unitIdx++;
        }
        putCount(whole, sink);
        sink.put('.').put(tenths).put(' ').put(byteUnit(unitIdx));
    }

    private static String byteUnit(int index) {
        return switch (index) {
            case 0 -> "KiB";
            case 1 -> "MiB";
            case 2 -> "GiB";
            case 3 -> "TiB";
            case 4 -> "PiB";
            default -> "EiB";
        };
    }

    /**
     * Formats {@code nanos} using strictly ASCII adaptive units: {@code us} below 1 ms, {@code ms} below 1 s, and
     * {@code s} from 1 s onward. Negative values write nothing.
     */
    public static void formatTime(long nanos, CharSink<?> sink) {
        if (nanos < 0) {
            return;
        }
        if (nanos < 999_950L) {
            final long tenthsUs = (nanos + 50L) / 100L;
            putCount(tenthsUs / 10, sink);
            sink.put('.').put(tenthsUs % 10).put(" us");
        } else if (nanos < 999_950_000L) {
            final long tenthsMs = (nanos + 50_000L) / 100_000L;
            putCount(tenthsMs / 10, sink);
            sink.put('.').put(tenthsMs % 10).put(" ms");
        } else {
            long seconds = nanos / 1_000_000_000L;
            final long rem = nanos % 1_000_000_000L;
            long hundredths = (rem + 5_000_000L) / 10_000_000L;
            if (hundredths >= 100) {
                seconds++;
                hundredths -= 100;
            }
            putCount(seconds, sink);
            sink.put('.').put((char) ('0' + hundredths / 10)).put((char) ('0' + hundredths % 10)).put(" s");
        }
    }

    /**
     * The characters {@link #formatTime} puts for {@code nanos}.
     */
    public static int timeWidth(long nanos) {
        if (nanos < 0) {
            return 0;
        }
        if (nanos < 999_950L) {
            final long tenthsUs = (nanos + 50L) / 100L;
            return countWidth(tenthsUs / 10) + ".0 us".length();
        }
        if (nanos < 999_950_000L) {
            final long tenthsMs = (nanos + 50_000L) / 100_000L;
            return countWidth(tenthsMs / 10) + ".0 ms".length();
        }
        long seconds = nanos / 1_000_000_000L;
        final long rem = nanos % 1_000_000_000L;
        final long hundredths = (rem + 5_000_000L) / 10_000_000L;
        if (hundredths >= 100) {
            seconds++;
        }
        return countWidth(seconds) + ".00 s".length();
    }

    /**
     * Whether {@code child} (at index {@code childIndex} of {@code parent}) starts a distinct execution segment.
     */
    static boolean isNewSegment(ExplainNode parent, ExplainNode child, int childIndex) {
        return child.isSegmentTop() || childIndex >= parent.getInputCount() || child.isParallel() != parent.isParallel();
    }

    /**
     * The operation EXPLAIN shows over a batch plan for the statement of {@code modelType}, other than a query, that
     * consumes the plan's rows.
     */
    public static String statement(int modelType) {
        return switch (modelType) {
            case ExecutionModel.INSERT -> "Insert";
            case ExecutionModel.CREATE_TABLE -> "Create Table";
            case ExecutionModel.CREATE_MAT_VIEW -> "Create Materialized View";
            case ExecutionModel.CREATE_VIEW -> "Create View";
            // UPDATE describes its sink in the plan, and a live view definition compiles no batch plan
            default -> throw new AssertionError(modelType);
        };
    }

    @Override
    public CharSequence getLine(int idx) {
        lineView.of(lineEnds.getQuick(idx - 1), lineEnds.getQuick(idx));
        return lineView;
    }

    @Override
    public CharSequence getLineB(int idx) {
        lineViewB.of(lineEnds.getQuick(idx - 1), lineEnds.getQuick(idx));
        return lineViewB;
    }

    @Override
    public int getLineCount() {
        return lineEnds.size() - 1;
    }

    @Override
    public int getLineLength(int idx) {
        return lineEnds.getQuick(idx) - lineEnds.getQuick(idx - 1);
    }

    @Override
    public void of(RecordCursorFactory factory, SqlExecutionContext executionContext) {
        final BatchRecordCursorFactory batch = (BatchRecordCursorFactory) factory;
        render(batch.getExplainRoot(), batch.getNotes());
    }

    public void render(ExplainNode root, ObjList<String> notes) {
        sink.clear();
        lineEnds.clear();
        lineEnds.add(0);
        rows.clear();
        cells.clear();
        cellEnds.clear();
        cellEnds.add(0);
        boxStarts.clear();
        segmentIds.clear();
        lastFlags.clear();
        segmentCount = 1;
        collect(root, true, false, 0);

        final int idWidth = Math.max(1, digits(rows.size() - 1));
        int operationWidth = "Operation".length();
        int tableWidth = 0;
        int workersWidth = "Workers".length();
        final boolean isMeasured = root.getTotalNanos() >= 0;
        int rowsWidth = "Rows".length();
        int timeWidth = "Time".length();
        boolean isParallel = false;
        for (int i = 0, n = rows.size(); i < n; i++) {
            final ExplainNode node = rows.getQuick(i);
            rowsWidth = Math.max(rowsWidth, countWidth(node.getRows()));
            timeWidth = Math.max(timeWidth, timeWidth(node.getNanos()));
            operationWidth = Math.max(operationWidth, escapedWidth(cells, cellEnds.getQuick(i), cellEnds.getQuick(i + 1)));
            tableWidth = Math.max(tableWidth, escapedWidth(node.getTable()));
            workersWidth = Math.max(workersWidth, digits(node.getWorkers()));
            isParallel |= node.isParallel();
        }
        if (tableWidth > 0) {
            tableWidth = Math.max(tableWidth, "Table".length());
        }
        final boolean hasSegments = isParallel && segmentCount > 1;
        final int segWidth = hasSegments ? Math.max("Seg".length(), 1 + digits(segmentCount - 1)) : 0;
        final int idCellWidth = Math.max(2, idWidth + 1);
        final int width = 1 + (idCellWidth + 3) + (hasSegments ? segWidth + 3 : 0) + (operationWidth + 3)
                + (tableWidth > 0 ? tableWidth + 3 : 0) + (workersWidth + 3)
                + (isMeasured ? rowsWidth + 3 + timeWidth + 3 : 0);

        border(width);
        sink.put('|');
        cell("Id", idCellWidth, true);
        if (hasSegments) {
            cell("Seg", segWidth, false);
        }
        cell("Operation", operationWidth, false);
        if (tableWidth > 0) {
            cell("Table", tableWidth, false);
        }
        cell("Workers", workersWidth, true);
        if (isMeasured) {
            cell("Rows", rowsWidth, true);
            cell("Time", timeWidth, true);
        }
        newLine();
        border(width);
        for (int i = 0, n = rows.size(); i < n; i++) {
            final ExplainNode node = rows.getQuick(i);
            if (isParallel && boxStarts.get(i)) {
                border(width);
            }
            sink.put('|');
            sink.put(node.hasPredicate() && level != LEVEL_BASIC ? '*' : ' ');
            pad(idCellWidth - digits(i));
            sink.put(i).put(" |");
            if (hasSegments) {
                final int segId = segmentIds.getQuick(i);
                sink.put(" S").put(segId);
                pad(segWidth - 1 - digits(segId));
                sink.put(" |");
            }
            cell(cells, cellEnds.getQuick(i), cellEnds.getQuick(i + 1), operationWidth, false);
            if (tableWidth > 0) {
                cell(node.getTable(), tableWidth, false);
            }
            sink.put(' ');
            pad(workersWidth - digits(node.getWorkers()));
            sink.put(node.getWorkers()).put(" |");
            if (isMeasured) {
                sink.put(' ');
                pad(rowsWidth - countWidth(node.getRows()));
                putCount(node.getRows(), sink);
                sink.put(" | ");
                pad(timeWidth - timeWidth(node.getNanos()));
                formatTime(node.getNanos(), sink);
                sink.put(" |");
            }
            newLine();
        }
        border(width);
        if (isMeasured) {
            sink.put("CPU Time: ");
            formatTime(root.getCpuNanos() >= 0 ? root.getCpuNanos() : root.getTotalNanos(), sink);
            sink.put(", Wall Time: ");
            formatTime(root.getTotalNanos(), sink);
            if (root.getPeakMemoryBytes() >= 0) {
                sink.put(", Peak Mem: ");
                formatBytes(root.getPeakMemoryBytes(), sink);
            }
            newLine();
        }
        if (level == LEVEL_BASIC) {
            return;
        }
        details(idWidth);
        boolean hasNotes = notes.size() > 0 || statementNotes.size() > 0;
        for (int i = 0, n = rows.size(); i < n && !hasNotes; i++) {
            hasNotes = rows.getQuick(i).getNote() != null;
        }
        if (hasNotes) {
            newLine();
            sink.put("Note");
            newLine();
            for (int i = 0, n = rows.size(); i < n; i++) {
                final String note = rows.getQuick(i).getNote();
                if (note != null) {
                    sink.put("  - operation ").put(i).put(' ');
                    putEscaped(note);
                    newLine();
                }
            }
            putNotes(notes);
            putNotes(statementNotes);
        }
    }

    /**
     * The characters {@link #putCount} puts for {@code count}.
     */
    private static int countWidth(long count) {
        if (count < 0) {
            return 0;
        }
        final int digits = digits(count);
        return digits + (digits - 1) / 3;
    }

    private static int digits(long value) {
        int digits = 1;
        while (value >= 10) {
            value /= 10;
            digits++;
        }
        return digits;
    }

    /**
     * Puts {@code count} with a comma between its thousands, or nothing where it is negative.
     */
    private static void putCount(long count, CharSink<?> sink) {
        if (count >= 1000) {
            putCount(count / 1000, sink);
            final int rest = (int) (count % 1000);
            sink.put(',').put((char) ('0' + rest / 100)).put((char) ('0' + rest / 10 % 10)).put((char) ('0' + rest % 10));
        } else if (count >= 0) {
            sink.put(count);
        }
    }

    private static int escapedWidth(@Nullable CharSequence value) {
        return value == null ? 0 : escapedWidth(value, 0, value.length());
    }

    private static int escapedWidth(CharSequence value, int start, int end) {
        int width = 0;
        for (int i = start; i < end; i++) {
            final char c = value.charAt(i);
            if (c < 32) {
                width += switch (c) {
                    case '\b', '\f', '\n', '\r', '\t' -> 2;
                    default -> 6;
                };
            } else {
                width++;
            }
        }
        return width;
    }

    private void border(int width) {
        for (int i = 0; i < width; i++) {
            sink.put('-');
        }
        newLine();
    }

    private void cell(@Nullable CharSequence value, int width, boolean isRight) {
        cell(value, 0, value != null ? value.length() : 0, width, isRight);
    }

    private void cell(@Nullable CharSequence value, int start, int end, int width, boolean isRight) {
        sink.put(' ');
        final int padding = width - (value != null ? escapedWidth(value, start, end) : 0);
        if (isRight) {
            pad(padding);
        }
        if (value != null) {
            putEscaped(value, start, end);
        }
        if (!isRight) {
            pad(padding);
        }
        sink.put(" |");
    }

    /**
     * Lists the rows of {@code node} and its children, and returns whether one of them starts a box. A child whose row
     * follows the box of another starts one too, as its threads run the row above that box.
     */
    private boolean collect(ExplainNode node, boolean isLast, boolean isBoxStart, int segmentId) {
        rows.add(node);
        boxStarts.add(isBoxStart);
        segmentIds.add(segmentId);
        final int depth = lastFlags.size();
        for (int i = 1; i < depth; i++) {
            cells.put(lastFlags.getQuick(i) == 1 ? "  " : "│ ");
        }
        if (depth > 0) {
            cells.put(isLast ? "└─" : "├─");
        }
        cells.put(node.getOperation());
        cellEnds.add(cells.length());
        lastFlags.add(isLast ? 1 : 0);
        boolean hasBox = false;
        for (int i = 0, n = node.getChildCount(); i < n; i++) {
            final ExplainNode child = node.getChild(i);
            final boolean isNewSeg = isNewSegment(node, child, i);
            final int childSegId = isNewSeg ? segmentCount++ : segmentId;
            hasBox = collect(child, i == n - 1, hasBox || isNewSeg, childSegId);
        }
        lastFlags.removeIndex(lastFlags.size() - 1);
        return isBoxStart || hasBox;
    }

    private void details(int idWidth) {
        boolean hasDetails = false;
        for (int i = 0, n = rows.size(); i < n; i++) {
            final ExplainNode node = rows.getQuick(i);
            final int detailCount = node.getDetailCount();
            final boolean hasScanStats = node.hasScanStats();
            final boolean hasOutput = level == LEVEL_ALL && node.getOutput() != null;
            if (detailCount == 0 && !hasScanStats && !hasOutput) {
                continue;
            }
            boolean isFirst = true;
            final String readMode = node.getReadMode();
            for (int j = 0; j < detailCount; j++) {
                final String name = node.getDetailName(j);
                // Under EXPLAIN ANALYZE, runtime "read mode" replaces the static "read: io" hint.
                if (readMode != null && "read".equals(name)) {
                    continue;
                }
                if (!hasDetails) {
                    newLine();
                    hasDetails = true;
                }
                detailPrefix(idWidth, isFirst ? i : -1);
                isFirst = false;
                sink.put(name).put(": ");
                putEscaped(node.getDetailValue(j));
                newLine();
            }
            if (readMode != null) {
                if (!hasDetails) {
                    newLine();
                    hasDetails = true;
                }
                detailPrefix(idWidth, isFirst ? i : -1);
                isFirst = false;
                sink.put("read mode: ").put(readMode);
                final String format = node.getStorageFormat();
                if (format != null) {
                    sink.put(" (").put(format).put(')');
                }
                newLine();
            }
            if (node.getBytesRead() >= 0) {
                if (!hasDetails) {
                    newLine();
                    hasDetails = true;
                }
                detailPrefix(idWidth, isFirst ? i : -1);
                isFirst = false;
                sink.put("bytes read: ");
                formatBytes(node.getBytesRead(), sink);
                newLine();
            }
            final long skippedPartitions = node.getSkippedPartitions();
            final long skippedRowGroups = node.getSkippedRowGroups();
            final long dictDropped = node.getDictionaryDroppedRows();
            if (skippedPartitions > 0 || skippedRowGroups > 0 || dictDropped > 0) {
                if (!hasDetails) {
                    newLine();
                    hasDetails = true;
                }
                detailPrefix(idWidth, isFirst ? i : -1);
                isFirst = false;
                sink.put("skipped: ");
                boolean hasPrecedingItem = false;
                if (skippedPartitions > 0) {
                    putCount(skippedPartitions, sink);
                    sink.put(skippedPartitions == 1 ? " partition" : " partitions");
                    hasPrecedingItem = true;
                }
                if (skippedRowGroups > 0) {
                    if (hasPrecedingItem) {
                        sink.put(", ");
                    }
                    putCount(skippedRowGroups, sink);
                    sink.put(skippedRowGroups == 1 ? " row group" : " row groups");
                    hasPrecedingItem = true;
                }
                if (dictDropped > 0) {
                    if (hasPrecedingItem) {
                        sink.put(", ");
                    }
                    putCount(dictDropped, sink);
                    sink.put(dictDropped == 1 ? " dictionary-filtered row" : " dictionary-filtered rows");
                }
                newLine();
            }
            if (hasOutput) {
                if (!hasDetails) {
                    newLine();
                    hasDetails = true;
                }
                detailPrefix(idWidth, isFirst ? i : -1);
                sink.put("output: ");
                putEscaped(node.getOutput());
                newLine();
            }
        }
    }

    private void detailPrefix(int idWidth, int id) {
        pad(2);
        if (id < 0) {
            pad(idWidth + 3);
            return;
        }
        pad(idWidth - digits(id));
        sink.put(id).put(" - ");
    }

    private void newLine() {
        lineEnds.add(sink.length());
    }

    private void pad(int count) {
        for (int i = 0; i < count; i++) {
            sink.put(' ');
        }
    }

    private void putEscaped(@Nullable CharSequence value) {
        if (value != null) {
            putEscaped(value, 0, value.length());
        }
    }

    private void putEscaped(CharSequence value, int start, int end) {
        for (int i = start; i < end; i++) {
            final char c = value.charAt(i);
            if (c < 32) {
                switch (c) {
                    case '\b' -> sink.put("\\b");
                    case '\f' -> sink.put("\\f");
                    case '\n' -> sink.put("\\n");
                    case '\r' -> sink.put("\\r");
                    case '\t' -> sink.put("\\t");
                    default -> {
                        sink.put("\\u00");
                        sink.put(Numbers.hexDigits[c >> 4]);
                        sink.put(Numbers.hexDigits[c & 15]);
                    }
                }
            } else {
                sink.put(c);
            }
        }
    }

    private void putNotes(ObjList<String> notes) {
        for (int i = 0, n = notes.size(); i < n; i++) {
            sink.put("  - ");
            putEscaped(notes.getQuick(i));
            newLine();
        }
    }

    private final class LineView extends AbstractCharSequence {
        private int hi;
        private int lo;

        @Override
        public char charAt(int index) {
            return sink.charAt(lo + index);
        }

        @Override
        public int length() {
            return hi - lo;
        }

        void of(int lo, int hi) {
            this.lo = lo;
            this.hi = hi;
        }
    }
}
