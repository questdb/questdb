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

package io.questdb.griffin.batch;

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.PlanLines;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;

/**
 * Renders a batch plan for EXPLAIN: a table of its operations, the details of each operation under its id, then
 * notes about the whole plan. BASIC renders the table only, ALL adds the output columns of every operation.
 * Columns no operation has a value for are left out.
 */
public final class BatchExplain implements PlanLines {
    public static final int LEVEL_ALL = 2;
    public static final int LEVEL_BASIC = 0;
    public static final int LEVEL_TYPICAL = 1;
    private final IntList cellEnds = new IntList();
    private final StringSink cells = new StringSink();
    private final IntList lastFlags = new IntList();
    private final int level;
    private final IntList lineEnds = new IntList();
    private final ObjList<ExplainNode> rows = new ObjList<>();
    private final StringSink sink = new StringSink();
    private final ObjList<String> statementNotes;

    public BatchExplain(int level) {
        this(level, new ObjList<>());
    }

    /**
     * Renders plans at {@code level} with {@code statementNotes} after the notes of each plan.
     */
    public BatchExplain(int level, ObjList<String> statementNotes) {
        this.level = level;
        this.statementNotes = statementNotes;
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
        return sink.subSequence(lineEnds.getQuick(idx - 1), lineEnds.getQuick(idx));
    }

    @Override
    public int getLineCount() {
        return lineEnds.size() - 1;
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
        collect(root, true);

        final int idWidth = Math.max(1, digits(rows.size() - 1));
        int operationWidth = "Operation".length();
        int tableWidth = 0;
        int workersWidth = "Workers".length();
        for (int i = 0, n = rows.size(); i < n; i++) {
            final ExplainNode node = rows.getQuick(i);
            operationWidth = Math.max(operationWidth, cellEnds.getQuick(i + 1) - cellEnds.getQuick(i));
            tableWidth = Math.max(tableWidth, width(node.getTable()));
            workersWidth = Math.max(workersWidth, digits(node.getWorkers()));
        }
        if (tableWidth > 0) {
            tableWidth = Math.max(tableWidth, "Table".length());
        }
        final int idCellWidth = Math.max(2, idWidth + 1);
        final int width = 1 + (idCellWidth + 3) + (operationWidth + 3) + (tableWidth > 0 ? tableWidth + 3 : 0) + (workersWidth + 3);

        border(width);
        sink.put('|');
        cell("Id", idCellWidth, true);
        cell("Operation", operationWidth, false);
        if (tableWidth > 0) {
            cell("Table", tableWidth, false);
        }
        cell("Workers", workersWidth, true);
        newLine();
        border(width);
        for (int i = 0, n = rows.size(); i < n; i++) {
            final ExplainNode node = rows.getQuick(i);
            sink.put('|');
            sink.put(node.hasPredicate() && level != LEVEL_BASIC ? '*' : ' ');
            pad(idCellWidth - digits(i));
            sink.put(i).put(" |");
            cell(cells.subSequence(cellEnds.getQuick(i), cellEnds.getQuick(i + 1)), operationWidth, false);
            if (tableWidth > 0) {
                cell(node.getTable(), tableWidth, false);
            }
            sink.put(' ');
            pad(workersWidth - digits(node.getWorkers()));
            sink.put(node.getWorkers()).put(" |");
            newLine();
        }
        border(width);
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
                    sink.put("  - operation ").put(i).put(' ').put(note);
                    newLine();
                }
            }
            putNotes(notes);
            putNotes(statementNotes);
        }
    }

    private static int digits(int value) {
        int digits = 1;
        while (value >= 10) {
            value /= 10;
            digits++;
        }
        return digits;
    }

    private static int width(CharSequence value) {
        return value != null ? value.length() : 0;
    }

    private void border(int width) {
        for (int i = 0; i < width; i++) {
            sink.put('-');
        }
        newLine();
    }

    private void cell(CharSequence value, int width, boolean isRight) {
        sink.put(' ');
        final int padding = width - width(value);
        if (isRight) {
            pad(padding);
        }
        if (value != null) {
            sink.put(value);
        }
        if (!isRight) {
            pad(padding);
        }
        sink.put(" |");
    }

    private void collect(ExplainNode node, boolean isLast) {
        rows.add(node);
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
        for (int i = 0, n = node.getChildCount(); i < n; i++) {
            collect(node.getChild(i), i == n - 1);
        }
        lastFlags.removeIndex(lastFlags.size() - 1);
    }

    private void details(int idWidth) {
        boolean hasDetails = false;
        for (int i = 0, n = rows.size(); i < n; i++) {
            final ExplainNode node = rows.getQuick(i);
            final int detailCount = node.getDetailCount();
            final boolean hasOutput = level == LEVEL_ALL && node.getOutput() != null;
            if (detailCount == 0 && !hasOutput) {
                continue;
            }
            if (!hasDetails) {
                newLine();
                hasDetails = true;
            }
            for (int j = 0; j < detailCount; j++) {
                detailPrefix(idWidth, j == 0 ? i : -1);
                sink.put(node.getDetailName(j)).put(": ").put(node.getDetailValue(j));
                newLine();
            }
            if (hasOutput) {
                detailPrefix(idWidth, detailCount == 0 ? i : -1);
                sink.put("output: ").put(node.getOutput());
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

    private void putNotes(ObjList<String> notes) {
        for (int i = 0, n = notes.size(); i < n; i++) {
            sink.put("  - ").put(notes.getQuick(i));
            newLine();
        }
    }
}
