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

package io.questdb.cairo;

import io.questdb.cairo.sql.TableDescriptor;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.cairo.view.ViewGraph;
import io.questdb.cairo.view.ViewRead;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.FiberLocal;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.ReadOnlyObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Checks that the principal of a read may read what a scan reads of its table. The frames of a scan check it as its
 * cursor opens, and the view statements and CREATE LIVE VIEW, which open no cursor of their SELECT, check it for each
 * scan of each query level of the SELECT, so the principal that records a view may read what the SELECT itself reads.
 */
public final class TableReadAuthorizer {
    private static final FiberLocal<FrameStack> tlFrames = new FiberLocal<>(FrameStack::new);

    private TableReadAuthorizer() {
    }

    /**
     * Checks the principal on the read of the columns of the table at {@code columnIndexes}, which {@code table} names.
     * A read through a view needs the permission on the view, and on the columns the view does not lend, see
     * {@link #removeLentColumns}; that includes every column of a table the dependency maps do not record, which a
     * dependency-collector gap or a rename of the table after the view was created can cause. A read of the table
     * itself needs the permission on the columns, or on any column of the table when it reads none, as a scan that
     * counts the rows does, but in an UPDATE, which checks the columns it writes itself.
     *
     * @param viewRead      the read's view, or null for a read of the table itself
     * @param columnIndexes the indexes of the columns of the table the read reads, in the table's column order
     * @param table         the table at the metadata version of the read, which names its columns
     */
    public static void authorizeSelect(
            SqlExecutionContext executionContext,
            TableToken tableToken,
            @Nullable ViewRead viewRead,
            IntList columnIndexes,
            TableDescriptor table,
            boolean isUpdate
    ) throws SqlException {
        final FrameStack stack = tlFrames.get();
        final Frame frame = stack.acquire();
        try {
            final ObjList<CharSequence> columnNames = frame.columnNames;
            for (int i = 0, n = columnIndexes.size(); i < n; i++) {
                columnNames.add(table.getColumnName(columnIndexes.getQuick(i)));
            }
            authorizeSelect(executionContext, tableToken, viewRead, columnNames, frame.lentColumns, isUpdate);
        } finally {
            stack.release(frame);
        }
    }

    // columnNames holds the names of the columns the read reads, as the table names them; the check removes the ones
    // the view lends from it
    private static void authorizeSelect(
            SqlExecutionContext executionContext,
            TableToken tableToken,
            @Nullable ViewRead viewRead,
            ObjList<CharSequence> columnNames,
            LowerCaseCharSequenceHashSet lentColumns,
            boolean isUpdate
    ) throws SqlException {
        final SecurityContext securityContext = executionContext.getSecurityContext();
        if (viewRead != null) {
            final CairoEngine engine = executionContext.getCairoEngine();
            final ViewDefinition view = engine.getViewGraph().getViewDefinition(engine.verifyTableName(viewRead.getName()));
            if (view == null) {
                throw SqlException.viewDoesNotExist(viewRead.getPosition(), viewRead.getName());
            }
            securityContext.authorizeSelect(view);
            removeLentColumns(engine, securityContext, view, viewRead, tableToken.getTableName(), columnNames, lentColumns);
            if (columnNames.size() > 0) {
                securityContext.authorizeSelect(tableToken, columnNames);
            }
        } else if (columnNames.size() > 0) {
            securityContext.authorizeSelect(tableToken, columnNames);
        } else if (!isUpdate) {
            securityContext.authorizeSelectOnAnyColumn(tableToken);
        }
    }

    private static boolean isAnyLent(LowerCaseCharSequenceHashSet lentColumns, ObjList<CharSequence> columnNames) {
        for (int i = 0, n = columnNames.size(); i < n; i++) {
            if (ViewGraph.isLent(lentColumns, columnNames.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    private static void removeLentColumns(LowerCaseCharSequenceHashSet lentColumns, ObjList<CharSequence> columnNames) {
        int keptCount = 0;
        for (int i = 0, n = columnNames.size(); i < n; i++) {
            final CharSequence columnName = columnNames.getQuick(i);
            if (!ViewGraph.isLent(lentColumns, columnName)) {
                columnNames.setQuick(keptCount++, columnName);
            }
        }
        columnNames.setPos(keptCount);
    }

    /**
     * Removes from the names of the columns of the table a read takes through the view those the view lends to the
     * read, see {@link ViewGraph#collectLentColumns}, and keeps the ones the read needs the principal's own permission
     * on. A read that sets an OVERRIDABLE variable of a view below the view, through the views
     * {@link ViewRead#getLenders()} lists, also takes the columns each of those lends every read as it is defined now,
     * when the principal may read it, see {@link SecurityContext#isSelectAuthorized}: the principal could set the
     * variable reading that view itself. A lender that lends none of the columns left is not asked about.
     */
    private static void removeLentColumns(
            CairoEngine engine,
            SecurityContext securityContext,
            ViewDefinition view,
            ViewRead viewRead,
            CharSequence tableName,
            ObjList<CharSequence> columnNames,
            LowerCaseCharSequenceHashSet lentColumns
    ) {
        if (columnNames.size() == 0) {
            return;
        }
        final ViewGraph viewGraph = engine.getViewGraph();
        lentColumns.clear();
        viewGraph.collectLentColumns(engine, view, tableName, viewRead.isReadOverridden(), columnNames, lentColumns);
        removeLentColumns(lentColumns, columnNames);
        final ReadOnlyObjList<String> lenders = viewRead.getLenders();
        for (int i = 0, n = lenders.size(); i < n && columnNames.size() > 0; i++) {
            final ViewDefinition lender = viewGraph.getViewDefinition(engine, lenders.getQuick(i));
            if (lender != null) {
                lentColumns.clear();
                viewGraph.collectLentColumns(engine, lender, tableName, true, lentColumns);
                if (isAnyLent(lentColumns, columnNames) && securityContext.isSelectAuthorized(lender)) {
                    removeLentColumns(lentColumns, columnNames);
                }
            }
        }
    }

    private static final class Frame {
        final ObjList<CharSequence> columnNames = new ObjList<>();
        final LowerCaseCharSequenceHashSet lentColumns = new LowerCaseCharSequenceHashSet();

        void clear() {
            columnNames.clear();
            lentColumns.clear();
        }
    }

    private static final class FrameStack {
        private final ObjList<Frame> frames = new ObjList<>();
        private int depth;

        Frame acquire() {
            if (depth == frames.size()) {
                frames.add(new Frame());
            }
            final Frame frame = frames.getQuick(depth++);
            frame.clear();
            return frame;
        }

        void release(Frame frame) {
            frame.clear();
            depth--;
            assert frames.getQuick(depth) == frame;
        }
    }
}
