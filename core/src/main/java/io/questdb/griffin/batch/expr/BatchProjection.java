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

package io.questdb.griffin.batch.expr;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.std.BitSet;
import io.questdb.std.IntList;
import org.jetbrains.annotations.Nullable;

/**
 * Selects columns of its input. A projection that computes columns is a {@link NativeProjection}.
 */
final class BatchProjection implements BatchOperator {
    private final IntList inputIndexes;
    private final BatchTraits traits;
    private SymbolTableSource input;

    BatchProjection(IntList inputIndexes, BatchTraits traits) {
        this.inputIndexes = inputIndexes;
        this.traits = traits;
    }

    /**
     * The traits of a projection of rows of {@code metadata} whose columns pass on the input columns at
     * {@code inputIndexes}, -1 for a computed column. {@code evaluation}: which rows of the computed columns it may evaluate
     * before others. {@code textColumns}: the computed SYMBOL columns whose text the projection writes instead of keys, or
     * null.
     */
    static BatchTraits traits(RecordMetadata metadata, IntList inputIndexes, BatchTraits.Evaluation evaluation, @Nullable BitSet textColumns) {
        final boolean isSelection = !inputIndexes.contains(-1);
        boolean isWritingArrays = false;
        for (int i = 0, n = inputIndexes.size(); i < n; i++) {
            isWritingArrays |= inputIndexes.getQuick(i) < 0 && ColumnType.isArray(metadata.getColumnType(i));
        }
        return BatchTraits.sameRows().selection(isSelection).inputColumns(inputIndexes).evaluation(evaluation).replay(isSelection)
                .rowBytes(ownedRowBytes(metadata, inputIndexes, textColumns)).writingArrays(isWritingArrays).demandTransparent();
    }

    @Override
    public void addTo(NativeRun run) {
        run.addProjection(inputIndexes, null);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen batchOpen) {
        this.input = input;
    }

    @Override
    public void close() {
        input = null;
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        for (int i = 0, n = inputIndexes.size(); i < n; i++) {
            output.getColumn(i).copyFrom(input.getColumn(inputIndexes.getQuick(i)));
        }
        output.passRows(input);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return inputIndexes.size();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return input.getSymbolTable(inputIndexes.getQuick(columnIndex));
    }

    @Override
    public boolean isNative() {
        return true;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return input.newSymbolTable(inputIndexes.getQuick(columnIndex));
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        input = null;
        return failure;
    }

    @Override
    public long reportedSize(long inputSize) {
        return inputSize;
    }

    @Override
    public BatchTraits traits() {
        return traits;
    }

    @Override
    public boolean isInlineSafe() {
        return !waitsAtOpen();
    }

    @Override
    public boolean isSingleFrameStage() {
        return !waitsAtOpen();
    }

    /**
     * The fixed-width bytes of the computed columns of a row, or -1 when one of them has a variable width: each column
     * of {@code textColumns} is a STRING.
     */
    private static long ownedRowBytes(RecordMetadata metadata, IntList inputIndexes, @Nullable BitSet textColumns) {
        long bytes = 0;
        for (int i = 0, n = inputIndexes.size(); i < n; i++) {
            if (inputIndexes.getQuick(i) < 0) {
                final int type = textColumns != null && textColumns.get(i) ? ColumnType.STRING : metadata.getColumnType(i);
                final int size = ColumnType.sizeOf(type);
                if (size <= 0 && type != ColumnType.NULL) {
                    return -1;
                }
                bytes += size;
            }
        }
        return bytes;
    }
}
