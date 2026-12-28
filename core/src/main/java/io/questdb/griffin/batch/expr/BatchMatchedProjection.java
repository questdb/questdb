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

import io.questdb.griffin.batch.BatchMapping;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Evaluates right-side computed expressions fused behind a frame-lookup ASOF join:
 * master columns and pass-through right scan columns forward zero-copy, while computed right
 * expressions evaluate only on rows that matched a right row (indicated by a non-NULL designated
 * timestamp at {@code matchTsColumnIndex}) and produce NULL on unmatched rows.
 */
final class BatchMatchedProjection implements BatchOperator {
    // expression index in `state` for each slave output column, or -1 for a pass-through column
    private final IntList computedExprIndex;
    private final IntList computedTypes;
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final LongList mappingKeys = new LongList();
    private final int masterColumnCount;
    private final BatchView matchedScanView;
    private final int matchTsColumnIndex;
    private final int scanColumnCount;
    private final SymbolTableSource scanSymbols = new ScanSymbols();
    private final BatchView scanView;
    // input column index for each slave output column, or -1 for a computed column
    private final IntList slavePassColumns;
    private final NativeExpressionState state;
    private final ColumnView tempComputedView = new ColumnView();
    private final BatchTraits traits;
    private SymbolTableSource input;

    BatchMatchedProjection(
            int masterColumnCount,
            int scanColumnCount,
            int matchTsColumnIndex,
            IntList slavePassColumns,
            IntList computedExprIndex,
            IntList computedTypes,
            NativeExpressionState state,
            BatchTraits traits
    ) {
        this.masterColumnCount = masterColumnCount;
        this.scanColumnCount = scanColumnCount;
        this.matchTsColumnIndex = matchTsColumnIndex;
        this.slavePassColumns = slavePassColumns;
        this.computedExprIndex = computedExprIndex;
        this.computedTypes = computedTypes;
        this.state = state;
        this.traits = traits;
        this.scanView = new BatchView(scanColumnCount);
        this.matchedScanView = new BatchView(scanColumnCount);
    }

    static BatchTraits traits(IntList inputIndexes, IntList computedTypes, BatchTraits.Evaluation evaluation) {
        boolean isWritingArrays = false;
        long bytes = 0;
        for (int i = 0, n = computedTypes.size(); i < n; i++) {
            final int type = computedTypes.getQuick(i);
            isWritingArrays |= ColumnType.isArray(type);
            if (bytes >= 0) {
                final int size = ColumnType.sizeOf(type);
                if (size <= 0 && type != ColumnType.NULL) {
                    bytes = -1;
                } else {
                    bytes += size;
                }
            }
        }
        if (bytes >= 0) {
            bytes += Integer.BYTES;
        }
        return BatchTraits.sameRows()
                .selection(false)
                .inputColumns(inputIndexes)
                .evaluation(evaluation)
                .replay(false)
                .rowBytes(bytes)
                .writingArrays(isWritingArrays)
                .demandTransparent();
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen batchOpen) throws SqlException {
        this.input = input;
        matchedScanView.open(batchOpen.getExecutionContext().getMemoryTracker());
        state.open(scanSymbols, batchOpen.getExecutionContext());
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, matchedScanView);
        failure = Misc.freeBestEffort(failure, scanView);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, state));
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (error.hasError()) {
            error.throwError();
        }
        final int rowCount = input.getRowCount();
        for (int i = 0; i < masterColumnCount; i++) {
            output.getColumn(i).copyFrom(input.getColumn(i));
        }
        final int slaveCount = slavePassColumns.size();
        for (int j = 0; j < slaveCount; j++) {
            final int srcCol = slavePassColumns.getQuick(j);
            if (srcCol >= 0) {
                output.getColumn(masterColumnCount + j).copyFrom(input.getColumn(srcCol));
            }
        }
        if (rowCount == 0) {
            publishEmpty(output);
            output.passRows(input, 0);
            return Progress.NEED_INPUT;
        }
        final ColumnView tsView = input.getColumn(matchTsColumnIndex);
        if (tsView.getLayout() == ColumnView.LAYOUT_ABSENT) {
            publishAllNull(output);
            output.passRows(input, rowCount);
            return Progress.NEED_INPUT;
        }
        final BatchMapping matchedSelection = matchedScanView.getIntList(0);
        matchedSelection.clear();
        if (matchedSelection.getCapacity() < rowCount) {
            matchedSelection.setCapacity(rowCount);
        }
        final long selAddr = matchedSelection.getAddress();
        int matchedCount = 0;
        final long tsAddr = tsView.contiguousAddress(3);
        if (tsAddr != 0) {
            for (int r = 0; r < rowCount; r++) {
                if (Unsafe.getLong(tsAddr + ((long) r << 3)) != Numbers.LONG_NULL) {
                    Unsafe.putInt(selAddr + ((long) matchedCount++ << 2), r);
                }
            }
        } else {
            for (int r = 0; r < rowCount; r++) {
                if (Unsafe.getLong(tsView.fixedAddress(r, 3)) != Numbers.LONG_NULL) {
                    Unsafe.putInt(selAddr + ((long) matchedCount++ << 2), r);
                }
            }
        }
        if (matchedCount == rowCount) {
            return executeAllMatched(input, output, rowCount);
        }
        if (matchedCount == 0) {
            publishAllNull(output);
            output.passRows(input, rowCount);
            return Progress.NEED_INPUT;
        }
        matchedSelection.setPos(matchedCount);
        return executeMixed(input, output, matchedSelection, rowCount, matchedCount);
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return masterColumnCount + slavePassColumns.size();
    }

    @Override
    public @Nullable SymbolTable getSymbolTable(int columnIndex) {
        if (columnIndex < masterColumnCount) {
            return input.getSymbolTable(columnIndex);
        }
        final int j = columnIndex - masterColumnCount;
        final int srcCol = slavePassColumns.getQuick(j);
        return srcCol >= 0 ? input.getSymbolTable(srcCol) : state.getSymbolTable(computedExprIndex.getQuick(j));
    }

    @Override
    public boolean hasCostlyRows() {
        return state.hasCostlyRows();
    }

    @Override
    public @Nullable SymbolTable newSymbolTable(int columnIndex) {
        if (columnIndex < masterColumnCount) {
            return input.newSymbolTable(columnIndex);
        }
        final int j = columnIndex - masterColumnCount;
        final int srcCol = slavePassColumns.getQuick(j);
        if (srcCol >= 0) {
            return input.newSymbolTable(srcCol);
        }
        final NativeSymbolTable symbols = state.getSymbolTable(computedExprIndex.getQuick(j));
        return symbols != null ? symbols.newView() : null;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        error.clear();
        input = null;
        failure = matchedScanView.release(failure);
        return state.release(failure);
    }

    @Override
    public long reportedSize(long inputSize) {
        return inputSize;
    }

    @Override
    public BatchTraits traits() {
        return traits;
    }

    private Progress executeAllMatched(BatchView input, BatchView output, int rowCount) {
        for (int c = 0; c < scanColumnCount; c++) {
            scanView.getColumn(c).copyFrom(input.getColumn(masterColumnCount + c));
        }
        scanView.setRowCount(rowCount);
        final int completed = state.evaluate(scanView, output.getNativeOutputs(NativeOutputs.Kind.VALUES), rowCount, error);
        for (int j = 0, n = slavePassColumns.size(); j < n; j++) {
            final int exprIdx = computedExprIndex.getQuick(j);
            if (exprIdx >= 0) {
                state.publish(exprIdx, completed, output.getColumn(masterColumnCount + j));
            }
        }
        output.passRows(input, completed);
        return error.hasError() ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
    }

    private Progress executeMixed(BatchView input, BatchView output, BatchMapping matchedSelection, int rowCount, int matchedCount) {
        mappingKeys.clear();
        for (int c = 0; c < scanColumnCount; c++) {
            final ColumnView dst = matchedScanView.getColumn(c);
            dst.copyFrom(input.getColumn(masterColumnCount + c));
            dst.selectMapping(matchedSelection, matchedScanView, mappingKeys, 1);
        }
        matchedScanView.setRowCount(matchedCount);
        final int completed = state.evaluate(matchedScanView, matchedCount, error);
        final int emitRows = completed < matchedCount ? matchedSelection.get(completed) : rowCount;
        for (int j = 0, n = slavePassColumns.size(); j < n; j++) {
            final int exprIdx = computedExprIndex.getQuick(j);
            if (exprIdx >= 0) {
                final int type = computedTypes.getQuick(exprIdx);
                final ColumnView outCol = output.getColumn(masterColumnCount + j);
                final int layout = ColumnView.layoutOf(type, false);
                if (layout == ColumnView.LAYOUT_ABSENT) {
                    outCol.ofAbsent();
                } else {
                    state.publish(exprIdx, completed, tempComputedView);
                    final ColumnBuffer buf = output.getBuffer(exprIdx, type, emitRows);
                    buf.clear();
                    if (layout == ColumnView.LAYOUT_FIXED && ColumnType.tagOf(type) != ColumnType.RECORD) {
                        scatterFixed(buf, type, tempComputedView, matchedSelection, completed, emitRows);
                    } else {
                        scatterVariable(buf, tempComputedView, matchedSelection, completed, emitRows);
                    }
                    buf.publish(outCol, state.getSymbolTable(exprIdx));
                }
            }
        }
        output.passRows(input, emitRows);
        return error.hasError() ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
    }

    private static void scatterFixed(
            ColumnBuffer buf,
            int type,
            ColumnView src,
            BatchMapping matchedSelection,
            int completed,
            int emitRows
    ) {
        final long dst = buf.appendFixedRows(emitRows);
        TableUtils.setNull(type, dst, emitRows);
        if (completed == 0 || src.getLayout() == ColumnView.LAYOUT_ABSENT) {
            return;
        }
        assert src.getLayout() != ColumnView.LAYOUT_COMPACT;
        final int shift = ColumnType.pow2SizeOf(type);
        final long srcData = src.getDataAddress();
        if (src.hasRowErrors()) {
            for (int m = 0; m < completed; m++) {
                final int outRow = matchedSelection.get(m);
                final long err = src.errorAddress(m);
                if (err != 0) {
                    buf.copyError(outRow, err);
                } else {
                    ColumnBuffer.copyValue(srcData + (src.mappedRow(m) << shift), dst + ((long) outRow << shift), shift);
                }
            }
            return;
        }
        if (src.isConstant()) {
            final long valAddr = srcData + (src.mappedRow(0) << shift);
            switch (shift) {
                case 0 -> {
                    final byte v = Unsafe.getByte(valAddr);
                    for (int m = 0; m < completed; m++) {
                        Unsafe.putByte(dst + matchedSelection.get(m), v);
                    }
                }
                case 1 -> {
                    final short v = Unsafe.getShort(valAddr);
                    for (int m = 0; m < completed; m++) {
                        Unsafe.putShort(dst + ((long) matchedSelection.get(m) << 1), v);
                    }
                }
                case 2 -> {
                    final int v = Unsafe.getInt(valAddr);
                    for (int m = 0; m < completed; m++) {
                        Unsafe.putInt(dst + ((long) matchedSelection.get(m) << 2), v);
                    }
                }
                case 3 -> {
                    final long v = Unsafe.getLong(valAddr);
                    for (int m = 0; m < completed; m++) {
                        Unsafe.putLong(dst + ((long) matchedSelection.get(m) << 3), v);
                    }
                }
                case 4 -> {
                    final long v0 = Unsafe.getLong(valAddr);
                    final long v1 = Unsafe.getLong(valAddr + Long.BYTES);
                    for (int m = 0; m < completed; m++) {
                        final long outAddr = dst + ((long) matchedSelection.get(m) << 4);
                        Unsafe.putLong(outAddr, v0);
                        Unsafe.putLong(outAddr + Long.BYTES, v1);
                    }
                }
                case 5 -> {
                    final long v0 = Unsafe.getLong(valAddr);
                    final long v1 = Unsafe.getLong(valAddr + Long.BYTES);
                    final long v2 = Unsafe.getLong(valAddr + 2L * Long.BYTES);
                    final long v3 = Unsafe.getLong(valAddr + 3L * Long.BYTES);
                    for (int m = 0; m < completed; m++) {
                        final long outAddr = dst + ((long) matchedSelection.get(m) << 5);
                        Unsafe.putLong(outAddr, v0);
                        Unsafe.putLong(outAddr + Long.BYTES, v1);
                        Unsafe.putLong(outAddr + 2L * Long.BYTES, v2);
                        Unsafe.putLong(outAddr + 3L * Long.BYTES, v3);
                    }
                }
                default -> throw new AssertionError(shift);
            }
        } else {
            assert src.isIdentity() && src.getIdentityStep() == 1;
            final long base = srcData + (src.mappedRow(0) << shift);
            switch (shift) {
                case 0 -> {
                    for (int m = 0; m < completed; m++) {
                        Unsafe.putByte(dst + matchedSelection.get(m), Unsafe.getByte(base + m));
                    }
                }
                case 1 -> {
                    for (int m = 0; m < completed; m++) {
                        Unsafe.putShort(dst + ((long) matchedSelection.get(m) << 1), Unsafe.getShort(base + ((long) m << 1)));
                    }
                }
                case 2 -> {
                    for (int m = 0; m < completed; m++) {
                        Unsafe.putInt(dst + ((long) matchedSelection.get(m) << 2), Unsafe.getInt(base + ((long) m << 2)));
                    }
                }
                case 3 -> {
                    for (int m = 0; m < completed; m++) {
                        Unsafe.putLong(dst + ((long) matchedSelection.get(m) << 3), Unsafe.getLong(base + ((long) m << 3)));
                    }
                }
                case 4 -> {
                    for (int m = 0; m < completed; m++) {
                        final long inAddr = base + ((long) m << 4);
                        final long outAddr = dst + ((long) matchedSelection.get(m) << 4);
                        Unsafe.putLong(outAddr, Unsafe.getLong(inAddr));
                        Unsafe.putLong(outAddr + Long.BYTES, Unsafe.getLong(inAddr + Long.BYTES));
                    }
                }
                case 5 -> {
                    for (int m = 0; m < completed; m++) {
                        final long inAddr = base + ((long) m << 5);
                        final long outAddr = dst + ((long) matchedSelection.get(m) << 5);
                        Unsafe.putLong(outAddr, Unsafe.getLong(inAddr));
                        Unsafe.putLong(outAddr + Long.BYTES, Unsafe.getLong(inAddr + Long.BYTES));
                        Unsafe.putLong(outAddr + 2L * Long.BYTES, Unsafe.getLong(inAddr + 2L * Long.BYTES));
                        Unsafe.putLong(outAddr + 3L * Long.BYTES, Unsafe.getLong(inAddr + 3L * Long.BYTES));
                    }
                }
                default -> throw new AssertionError(shift);
            }
        }
    }

    private static void scatterVariable(
            ColumnBuffer buf,
            ColumnView src,
            BatchMapping matchedSelection,
            int completed,
            int emitRows
    ) {
        int outRow = 0;
        int m = 0;
        while (m < completed) {
            final int target = matchedSelection.get(m);
            while (outRow < target) {
                buf.appendNull();
                outRow++;
            }
            final int runStart = m;
            m++;
            outRow++;
            while (m < completed && matchedSelection.get(m) == outRow) {
                m++;
                outRow++;
            }
            buf.appendColumnKeepingErrors(src, runStart, m, outRow - (m - runStart), false);
        }
        while (outRow < emitRows) {
            buf.appendNull();
            outRow++;
        }
    }

    private void publishAllNull(BatchView output) {
        for (int j = 0, n = slavePassColumns.size(); j < n; j++) {
            final int exprIdx = computedExprIndex.getQuick(j);
            if (exprIdx >= 0) {
                final int type = computedTypes.getQuick(exprIdx);
                final ColumnView outCol = output.getColumn(masterColumnCount + j);
                if (ColumnType.isSymbol(type)) {
                    // SYMBOL NULL is -1 rather than INT_NULL; emit a single constant row instead of materializing rowCount rows.
                    final ColumnBuffer buf = output.getBuffer(exprIdx, type, 1);
                    buf.clear();
                    TableUtils.setNull(type, buf.appendFixedRows(1), 1);
                    buf.publish(outCol, state.getSymbolTable(exprIdx));
                    outCol.mapConstant();
                } else {
                    outCol.ofAbsent();
                }
            }
        }
    }

    private void publishEmpty(BatchView output) {
        for (int j = 0, n = slavePassColumns.size(); j < n; j++) {
            if (computedExprIndex.getQuick(j) >= 0) {
                output.getColumn(masterColumnCount + j).ofAbsent();
            }
        }
    }

    private final class ScanSymbols implements SymbolTableSource {
        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return input.getSymbolTable(masterColumnCount + columnIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return input.newSymbolTable(masterColumnCount + columnIndex);
        }
    }
}
