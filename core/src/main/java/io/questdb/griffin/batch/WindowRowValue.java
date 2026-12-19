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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * A typed expression read at the current row only when its window needs it. LAG and LEAD read an offset default.
 * Running FIRST and NTH read an observable or fallible argument on capture. A streamed offset call defers nonconstant defaults
 * until the kernels have completed the batch so a failure can publish the preceding rows.
 */
final class WindowRowValue implements QuietCloseable {
    private final boolean isCapture;
    private final boolean isFallibleDefault;
    private final @Nullable Decimal256 decimal256;
    private final @Nullable BatchExpression expression;
    private final boolean isConstant;
    // for each deferred row, the row and the address of its value
    private final DirectLongList pending = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT, true);
    private final int sourceTimestampType;
    private final int tag;
    private final int timestampType;
    private final int width;
    private @Nullable BatchView rows;
    private RuntimeException failure;
    private int failureRow;
    private long hh;
    private long hl;
    private boolean isDeferred;
    private long lh;
    private long ll;

    private WindowRowValue(int type, int sourceType, @Nullable BatchExpression expression, boolean isCapture, boolean isFallibleDefault, boolean isConstant) {
        this.isCapture = isCapture;
        this.isFallibleDefault = isFallibleDefault;
        this.isConstant = isConstant;
        this.tag = ColumnType.tagOf(type);
        this.width = WindowValues.widthOf(type);
        this.timestampType = type;
        this.sourceTimestampType = ColumnType.getTimestampType(sourceType);
        this.expression = expression;
        this.decimal256 = expression != null && (tag == ColumnType.DECIMAL128 || tag == ColumnType.DECIMAL256) ? new Decimal256() : null;
    }

    static @Nullable WindowRowValue of(FunctionExpression call, WindowKernel kernel, WindowPlan plan, RecordMetadata base, ExecutionScope scope)
            throws SqlException {
        final boolean isCapture = kernel instanceof WindowValueKernels.RunningValue capture
                && (!capture.readsEveryInput || SqlExecutionRequirements.requiresLiveWalProgress(call.argumentAt(0)));
        if (!isCapture && !BatchWindowCompiler.hasDefault(call)) {
            return null;
        }
        final int position = isCapture ? 0 : 2;
        final BoundExpression value = call.getArgumentCount() > position ? call.argumentAt(position) : null;
        final int type = call.getDataType();
        final int sourceType = value == null ? ColumnType.NULL : value.getDataType();
        final boolean canFailConversion = sourceType != type && sourceType != ColumnType.NULL && !BatchConversions.convertsWithoutFailure(sourceType);
        final boolean canFail = value != null && (canFailConversion || BatchAggregatePlanner.canFail(plan.getChild(), value));
        // A captured value must defer both observable operands and conversions that can fail on a skipped row.
        if (isCapture && !canFail && (value == null || !value.isVolatile() && !SqlExecutionRequirements.requiresLiveWalProgress(value))) {
            return null;
        }
        final boolean isFallibleDefault = !isCapture && canFail;
        // A capture or a fallible default can stay unread for the entire execution, including after restore.
        final boolean isConstant = !isCapture && !isFallibleDefault && (value == null || ColumnType.isSymbol(type)
                || (value.getFunctionFlags() & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0);
        return compile(value, type, sourceType, plan, base, scope, isCapture, isFallibleDefault, isConstant);
    }

    static WindowRowValue decimalInput(BoundExpression value, WindowPlan plan, RecordMetadata base, ExecutionScope scope) throws SqlException {
        final int type = value.getDataType();
        return compile(value, type, type, plan, base, scope, true, false, false);
    }

    private static WindowRowValue compile(@Nullable BoundExpression value, int type, int sourceType, WindowPlan plan,
                                          RecordMetadata base, ExecutionScope scope, boolean isCapture, boolean isFallibleDefault,
                                          boolean isConstant) throws SqlException {
        BatchExpression expression = null;
        try {
            // The binder admits only a NULL default for SYMBOL. The other offsets and captures use the overload's getter.
            if (value != null && sourceType != ColumnType.NULL && !ColumnType.isSymbol(type)) {
                if (sourceType != type) {
                    expression = BatchExpressionCompiler.compileConvertedColumn(value, type, plan.getChild().getOutput(), base, scope.getFunctionInstantiator(), scope.getExecutionContext());
                } else if (SqlExecutionRequirements.requiresLiveWalProgress(value)) {
                    expression = BatchExpressionCompiler.compileResumableColumn(value, plan.getChild().getOutput(), base, scope.getFunctionInstantiator(), scope.getExecutionContext());
                } else {
                    expression = BatchExpression.compileColumn(value, plan.getChild().getOutput(), base, scope.getFunctionInstantiator(), scope.getExecutionContext());
                }
            }
            return new WindowRowValue(type, sourceType, expression, isCapture, isFallibleDefault, isConstant);
        } catch (Throwable th) {
            Misc.free(expression, th);
            throw th;
        }
    }

    boolean isCapture() {
        return isCapture;
    }

    boolean isFallibleDefault() {
        return isFallibleDefault;
    }

    @Override
    public void close() {
        Misc.free(expression);
        Misc.free(pending);
    }

    /**
     * Selects the batch whose rows the expression reads by index.
     */
    void of(BatchView rows) {
        this.rows = isConstant ? null : rows;
    }

    /**
     * Opens the expression for an execution. A streamed offset call may defer its defaults until
     * {@link #resolve}.
     */
    void open(SymbolTableSource symbols, SqlExecutionContext context, boolean isDeferred) throws SqlException {
        this.isDeferred = isDeferred && !isCapture;
        if (this.isDeferred) {
            pending.setMemoryTracker(context.getMemoryTracker());
            pending.reopen();
        }
        failure = null;
        if (expression != null) {
            expression.open(symbols, context);
        }
        if (isConstant) {
            read(0);
        }
    }

    /**
     * Raises the error of the default that {@link #resolve} found at {@code row}, when it found one there.
     */
    void raise(int row) {
        if (row == failureRow) {
            raise();
        }
    }

    void raise() {
        if (failure != null) {
            final RuntimeException e = failure;
            failure = null;
            throw e;
        }
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        pending.close();
        rows = null;
        this.failure = null;
        if (expression != null) {
            expression.clearSavedArguments();
            return expression.release(failure);
        }
        return failure;
    }

    /**
     * Writes the deferred offset defaults of the batch in row order and returns the row of the first that fails, whose error
     * {@link #raise} raises, or {@link Integer#MAX_VALUE}.
     */
    int resolve() {
        if (!isDeferred) {
            return Integer.MAX_VALUE;
        }
        int stop = Integer.MAX_VALUE;
        for (long i = 0, n = pending.size(); i < n; i += 2) {
            final int row = (int) pending.get(i);
            try {
                read(row);
            } catch (RuntimeException e) {
                BatchOperator.checkRowError(e);
                failure = e;
                failureRow = row;
                stop = row;
                break;
            }
            put(pending.get(i + 1));
        }
        pending.clear();
        return stop;
    }

    /**
     * Writes the expression for row {@code row} at {@code address}.
     */
    void write(int row, long address) {
        if (isConstant) {
            put(address);
        } else if (isDeferred) {
            pending.add(row);
            pending.add(address);
        } else {
            read(row);
            put(address);
        }
    }

    private void put(long address) {
        if (expression == null) {
            WindowValues.putNull(tag, address);
            return;
        }
        switch (width) {
            case 1 -> Unsafe.putByte(address, (byte) hh);
            case 2 -> Unsafe.putShort(address, (short) hh);
            case 4 -> Unsafe.putInt(address, (int) hh);
            case 8 -> Unsafe.putLong(address, hh);
            case 16 -> {
                Unsafe.putLong(address, hh);
                Unsafe.putLong(address + 8, hl);
            }
            default -> {
                Unsafe.putLong(address, hh);
                Unsafe.putLong(address + 8, hl);
                Unsafe.putLong(address + 16, lh);
                Unsafe.putLong(address + 24, ll);
            }
        }
    }

    /**
     * Reads the expression at {@code row} through the getter of the call's type into the value {@link #put} writes.
     * A timestamp converts to the call's timestamp units.
     */
    void read(int row) {
        if (expression == null) {
            return;
        }
        if (rows != null) {
            expression.bind(rows);
            rows = null;
        }
        if (decimal256 != null) {
            ((DecimalKernel) expression.wideResult()).load(row, decimal256);
            if (tag == ColumnType.DECIMAL128) {
                hh = decimal256.isNull() ? Decimals.DECIMAL128_HI_NULL : decimal256.getLh();
                hl = decimal256.isNull() ? Decimals.DECIMAL128_LO_NULL : decimal256.getLl();
            } else {
                hh = decimal256.getHh();
                hl = decimal256.getHl();
                lh = decimal256.getLh();
                ll = decimal256.getLl();
            }
        } else {
            hh = expression.get(row);
            if (tag == ColumnType.TIMESTAMP) {
                hh = ColumnType.getTimestampDriver(timestampType).from(hh, sourceTimestampType);
            }
        }
        expression.clearSavedArguments();
    }
}
