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
import io.questdb.griffin.engine.orderby.SortColumn;
import io.questdb.griffin.engine.table.SelectedRecordCursorFactory;
import io.questdb.griffin.plan.logical.NullPlacement;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.std.BitSet;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import org.jetbrains.annotations.Nullable;

/**
 * Shared zero-allocation helpers used across the operator factory generators.
 */
final class CodegenSupport {

    private CodegenSupport() {
    }

    /**
     * Declares the column at {@code timestampIndex} the designated timestamp of the rows of the input. Consumes the
     * input on entry, including failure.
     */
    static RecordCursorFactory declareTimestamp(RecordCursorFactory base, int timestampIndex) {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final IntList mapping;
        try {
            final RecordMetadata baseMetadata = base.getMetadata();
            mapping = new IntList(baseMetadata.getColumnCount());
            for (int i = 0, n = baseMetadata.getColumnCount(); i < n; i++) {
                metadata.add(baseMetadata.getColumnMetadata(i));
                mapping.add(i);
            }
            metadata.setTimestampIndex(timestampIndex);
        } catch (Throwable th) {
            Misc.free(base, th);
            throw th;
        }
        return select(metadata, mapping, base, false);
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
     * Populates {@code target} with the keys of the sort resolved against {@code schema}, see {@link #sortKey}.
     */
    static ListColumnFilter fillSortKeys(ListColumnFilter target, SortPlan sort, OutputSchema schema) {
        target.clear();
        for (int i = 0, n = sort.getColumnIds().size(); i < n; i++) {
            target.add(sortKey(sort, i, schema.getColumnIndexById(sort.getColumnIds().getQuick(i))));
        }
        return target;
    }

    /**
     * Wraps {@code base} in a {@link SelectedRecordCursorFactory}, optionally composing {@code mapping} through an
     * inner {@link SelectedRecordCursorFactory}. Consumes {@code base} on entry, including failure.
     */
    static RecordCursorFactory select(RecordMetadata metadata, IntList mapping, RecordCursorFactory base, boolean unwrapBase) {
        return select(metadata, mapping, base, unwrapBase, false);
    }

    /**
     * Wraps {@code base} in a {@link SelectedRecordCursorFactory}, optionally composing {@code mapping} through an
     * inner {@link SelectedRecordCursorFactory} and recording whether an explicit {@code TIMESTAMP(...)} declaration
     * designated the output timestamp. Consumes {@code base} on entry, including failure.
     */
    static RecordCursorFactory select(
            RecordMetadata metadata,
            IntList mapping,
            RecordCursorFactory base,
            boolean unwrapBase,
            boolean hasTimestampDeclaration
    ) {
        final boolean isTimestampDeclared;
        if (hasTimestampDeclaration) {
            isTimestampDeclared = true;
        } else if (unwrapBase && base instanceof SelectedRecordCursorFactory selected && selected.hasTimestampDeclaration()) {
            final int tsIdx = metadata.getTimestampIndex();
            final int innerTsIdx = selected.getMetadata().getTimestampIndex();
            isTimestampDeclared = tsIdx >= 0 && innerTsIdx >= 0 && mapping.getQuick(tsIdx) == innerTsIdx;
        } else {
            isTimestampDeclared = false;
        }
        final RecordCursorFactory target;
        try {
            target = unwrapBase ? unwrapSelected(base, mapping) : base;
        } catch (Throwable th) {
            Misc.free(base, th);
            throw th;
        }
        return new SelectedRecordCursorFactory(metadata, mapping, target, isTimestampDeclared);
    }

    /**
     * Wraps {@code base} in a {@link SelectedRecordCursorFactory} only when {@code mapping} is non-null and reorders
     * or narrows {@code base}'s columns; otherwise returns {@code base} directly. Consumes {@code base} on entry.
     */
    static RecordCursorFactory selectIfNeeded(RecordMetadata metadata, @Nullable IntList mapping, RecordCursorFactory base) {
        if (mapping == null || !SelectedRecordCursorFactory.isCrossedIndex(mapping) && base.getMetadata().getColumnCount() == mapping.size()) {
            return base;
        }
        return select(metadata, mapping, base, false);
    }

    /**
     * Encodes key {@code key} of the sort, which reads column {@code columnIndex}, as {@link #encodedSortKey} does, with
     * the NULL placement of the key, see {@link SortColumn#encode(int, boolean, boolean)}.
     */
    static int sortKey(SortPlan sort, int key, int columnIndex) {
        final SortDirection direction = sort.getDirections().getQuick(key);
        final NullPlacement placement = sort.getNullPlacement(key);
        return placement == null ? encodedSortKey(columnIndex, direction)
                : SortColumn.encode(columnIndex, direction == SortDirection.DESCENDING, placement == NullPlacement.FIRST);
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
