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

package io.questdb.griffin.codegen;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.engine.table.SelectedRecordCursorFactory;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.std.BitSet;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Shared zero-allocation helpers used across the operator factory generators.
 */
final class CodegenSupport {

    private CodegenSupport() {
    }

    /**
     * Encodes a zero-based column index and sort direction into the signed 1-based format used by
     * {@link ListColumnFilter} and window order specs: {@code index + 1} for ascending, {@code -index - 1} for
     * descending.
     */
    static int encodedSortKey(int columnIndex, SortDirection direction) {
        return direction == SortDirection.DESCENDING ? -columnIndex - 1 : columnIndex + 1;
    }

    /**
     * Populates {@code target} with a single encoded sort key.
     */
    static ListColumnFilter fillSingleSortKey(ListColumnFilter target, int columnIndex, SortDirection direction) {
        target.clear();
        target.add(encodedSortKey(columnIndex, direction));
        return target;
    }

    /**
     * Populates {@code target} with the encoded sort keys resolved against {@code schema}.
     */
    static ListColumnFilter fillSortKeys(
            ListColumnFilter target,
            IntList columnIds,
            ObjList<SortDirection> directions,
            OutputSchema schema
    ) {
        target.clear();
        for (int i = 0, n = columnIds.size(); i < n; i++) {
            final int index = schema.getColumnIndexById(columnIds.getQuick(i));
            target.add(encodedSortKey(index, directions.getQuick(i)));
        }
        return target;
    }

    /**
     * Returns the base factory wrapped by a {@link SelectedRecordCursorFactory}, or {@code factory} itself.
     * Callers that adopt the returned base abandon the wrapper without closing it so the base remains open.
     */
    static RecordCursorFactory unwrapSelected(RecordCursorFactory factory) {
        return factory instanceof SelectedRecordCursorFactory selected ? selected.getBaseFactory() : factory;
    }

    /**
     * Unwraps a {@link SelectedRecordCursorFactory} and composes {@code mapping} through its column cross-index
     * in place; returns {@code factory} unchanged when it is not a selection.
     */
    static RecordCursorFactory unwrapSelected(RecordCursorFactory factory, IntList mapping) {
        if (factory instanceof SelectedRecordCursorFactory selected) {
            final IntList inner = selected.getColumnCrossIndex();
            for (int i = 0, n = mapping.size(); i < n; i++) {
                mapping.setQuick(i, inner.getQuick(mapping.getQuick(i)));
            }
            return selected.getBaseFactory();
        }
        return factory;
    }

    /**
     * Creates a {@link RecordSink} that copies every column of {@code columnTypes} in order.
     */
    static RecordSink wholeRowSink(
            CairoConfiguration configuration,
            BytecodeAssembler asm,
            EntityColumnFilter columnFilter,
            ColumnTypes columnTypes
    ) {
        return wholeRowSink(configuration, asm, columnFilter, columnTypes, null);
    }

    /**
     * Creates a {@link RecordSink} that copies every column of {@code columnTypes} in order, converting the
     * columns flagged in {@code writeSymbolAsString} from SYMBOL to STRING when non-null.
     */
    static RecordSink wholeRowSink(
            CairoConfiguration configuration,
            BytecodeAssembler asm,
            EntityColumnFilter columnFilter,
            ColumnTypes columnTypes,
            @Nullable BitSet writeSymbolAsString
    ) {
        columnFilter.of(columnTypes.getColumnCount());
        return RecordSinkFactory.getInstance(configuration, asm, columnTypes, columnFilter, writeSymbolAsString);
    }

    /**
     * Reusable scratch pair holding the projected metadata and column cross-index of a stolen-filter slave.
     */
    static final class ProjectedSelection implements Mutable {
        IntList crossIndex;
        RecordMetadata metadata;

        @Override
        public void clear() {
            crossIndex = null;
            metadata = null;
        }

        void of(@Nullable ProjectPlan projection, RecordMetadata baseMetadata) {
            if (projection == null) {
                metadata = baseMetadata;
                crossIndex = null;
                return;
            }
            final GenericRecordMetadata projected = new GenericRecordMetadata();
            final IntList mapping = new IntList(projection.getExpressions().size());
            ProjectionFactoryGenerator.selectColumns(projection, baseMetadata, projected, mapping);
            metadata = projected;
            crossIndex = mapping;
        }
    }
}
