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
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.std.BinarySequence;
import io.questdb.std.DirectByteSequenceView;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;

/**
 * The text readers of the operands an expression reads, one per {@link OperandSource}: a {@link Column} reader of each
 * SQL type, which picks once per batch how the batch holds the column; a row-independent {@link Value}; and a function
 * reader. An operand of source
 * {@link OperandSource#KERNEL} is the text kernel the compiler lowers for its call.
 */
final class TextOperands {
    /** The NULL value, of every type. */
    static final TextKernel NULL = new Value(ColumnType.STRING);

    private TextOperands() {
    }

    /** The reader of column {@code index} of the input, of SQL type {@code type}. */
    static Column column(int index, int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.STRING -> new StringColumn(index);
            case ColumnType.VARCHAR -> new VarcharColumn(index);
            case ColumnType.BINARY -> new BinaryColumn(index);
            case ColumnType.SYMBOL -> new SymbolColumn(index);
            default -> throw new AssertionError(ColumnType.nameOf(type));
        };
    }

    /**
     * The reader of the function of an operand of source {@link OperandSource#FUNCTION}, of a value no row changes, or
     * of an extension's own function, see {@link BatchExpressionCompiler#functionValue()}.
     */
    static TextKernel function(int type, BatchOperands.FunctionInput function) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.VARCHAR -> new FunctionVarchar(function);
            case ColumnType.BINARY -> new FunctionBinary(function);
            case ColumnType.SYMBOL -> new FunctionSymbols(function);
            default -> new FunctionString(function);
        };
    }

    /**
     * The reader of the first column of a sub-query's result, whose STRING, SYMBOL or VARCHAR values are keys of the
     * consumer, see {@link ResultBatch#nextText}: a result that computes its rows as they are read defers its projection,
     * which the reader reads through.
     */
    static Column keyColumn(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR -> column(0, type);
            default -> throw new IllegalArgumentException(ColumnType.nameOf(type));
        };
    }

    /** The constant text {@code value}. */
    static TextKernel string(CharSequence value) {
        final Value text = new Value(ColumnType.STRING);
        text.ofString(value);
        return text;
    }

    /** The row-independent value of an operand of {@code type}, which the compiler reads, see {@link Value#read}. */
    static Value value(int type) {
        return new Value(type);
    }

    /** The text of a SYMBOL kernel that computes its keys alone, an extension's: its dictionary resolves each key. */
    static TextKernel symbolKeys(BatchSymbolKeys keys) {
        return new SymbolKeysText(keys);
    }

    /** The column {@code index} of a batch that holds its values, or null for a deferred or an absent column. */
    private static @Nullable ColumnView present(BatchView input, int index, @Nullable BatchView deferred) {
        final ColumnView view = input.getColumn(index);
        return deferred == null && view.getLayout() != ColumnView.LAYOUT_ABSENT ? view : null;
    }

    /**
     * Reads a text column of the input from each batch: as NULL for an absent column, in the layout of the batch, which
     * {@link #bind} picks for the batch, or, for a {@link #keyColumn} of a sub-query's result, through the batch's
     * deferred projection. No expression binds a deferred batch, see {@link BatchExpression#bind}.
     */
    interface Column extends TextKernel, BatchKernel.Bound {
    }

    /**
     * A row-independent text value, a constant the compile reads or a bind variable the expression reads as it opens,
     * which holds both encodings.
     */
    static final class Value implements TextKernel, RowIndependentValue {
        private final StringSink decoded = new StringSink();
        private final Utf8StringSink encoded = new Utf8StringSink();
        private final int type;
        private CharSequence ascii;
        private BinarySequence binary;
        private CharSequence string;
        private Utf8Sequence varchar;

        private Value(int type) {
            this.type = type;
        }

        @Override
        public @Nullable CharSequence ascii(int row) {
            return ascii;
        }

        @Override
        public @Nullable BinarySequence binary(int row) {
            return binary;
        }

        @Override
        public long byteLength(int row) {
            if (binary != null) {
                return binary.length();
            }
            return varchar == null ? TableUtils.NULL_LEN : varchar.size();
        }

        @Override
        public int length(int row) {
            return TableUtils.lengthOf(string);
        }

        @Override
        public void read(Function value) {
            switch (ColumnType.tagOf(type)) {
                case ColumnType.BINARY -> binary = value.getBin(null);
                case ColumnType.VARCHAR -> ofVarchar(value.getVarcharA(null));
                case ColumnType.SYMBOL -> ofString(value.getSymbol(null));
                default -> ofString(value.getStrA(null));
            }
        }

        @Override
        public @Nullable CharSequence string(int row, boolean secondary) {
            return string;
        }

        @Override
        public @Nullable Utf8Sequence varchar(int row, boolean secondary) {
            return varchar;
        }

        private void ofString(@Nullable CharSequence value) {
            string = value;
            ascii = value;
            if (value == null) {
                varchar = null;
            } else {
                encoded.clear();
                encoded.put(value);
                varchar = encoded;
            }
        }

        private void ofVarchar(@Nullable Utf8Sequence value) {
            varchar = value;
            string = value == null ? null : value.isAscii() ? value.asAsciiCharSequence() : Utf8s.utf8ToUtf16OrView(value, decoded);
            ascii = value == null ? null : value.asAsciiCharSequence();
        }
    }

    private static final class BinaryColumn extends BinaryResult implements Column {
        private final DirectByteSequenceView bytes = new DirectByteSequenceView();
        private final int index;
        private @Nullable ColumnView view;

        private BinaryColumn(int index) {
            this.index = index;
        }

        @Override
        public @Nullable BinarySequence binary(int row) {
            if (view != null) {
                final long address = view.variableAddress(row);
                final long length = Unsafe.getLong(address);
                return length == TableUtils.NULL_LEN ? null : bytes.of(address + Long.BYTES, length);
            }
            return null;
        }

        @Override
        public void bind(BatchView input) {
            // a sub-query's keys are text, see keyColumn, and no expression binds a deferred batch
            assert input.deferredProjection == null;
            view = present(input, index, null);
        }

        @Override
        public long byteLength(int row) {
            return view != null ? Unsafe.getLong(view.variableAddress(row)) : TableUtils.NULL_LEN;
        }

        @Override
        public void release() {
            view = null;
        }
    }

    private static final class FunctionBinary extends BinaryResult {
        private final BatchOperands.FunctionInput function;

        private FunctionBinary(BatchOperands.FunctionInput function) {
            this.function = function;
        }

        @Override
        public @Nullable BinarySequence binary(int row) {
            return function.function.getBin(function.record(row));
        }

        @Override
        public long byteLength(int row) {
            return function.function.getBinLen(function.record(row));
        }
    }

    private static final class FunctionString extends Utf16Result {
        private final BatchOperands.FunctionInput function;

        private FunctionString(BatchOperands.FunctionInput function) {
            this.function = function;
        }

        @Override
        public int length(int row) {
            return function.function.getStrLen(function.record(row));
        }

        @Override
        public @Nullable CharSequence string(int row, boolean secondary) {
            final Record record = function.record(row);
            return secondary ? function.function.getStrB(record) : function.function.getStrA(record);
        }
    }

    /** The keys of a SYMBOL function and their text, which the function resolves as their dictionary. */
    private static final class FunctionSymbols extends Utf16Result implements BatchSymbolKeys {
        private final BatchOperands.FunctionInput function;

        private FunctionSymbols(BatchOperands.FunctionInput function) {
            this.function = function;
        }

        @Override
        public void append(int row, ColumnBuffer output) {
            output.appendSymbolKey(keyAt(row));
        }

        @Override
        public SymbolFunction dictionary() {
            return (SymbolFunction) function.function;
        }

        @Override
        public int keyAt(int row) {
            return function.function.getInt(function.record(row));
        }

        @Override
        public @Nullable CharSequence string(int row, boolean secondary) {
            final Record record = function.record(row);
            return secondary ? function.function.getSymbolB(record) : function.function.getSymbol(record);
        }
    }

    private static final class FunctionVarchar extends Utf8Result {
        private final BatchOperands.FunctionInput function;

        private FunctionVarchar(BatchOperands.FunctionInput function) {
            this.function = function;
        }

        @Override
        public long byteLength(int row) {
            return function.function.getVarcharSize(function.record(row));
        }

        @Override
        public @Nullable Utf8Sequence varchar(int row, boolean secondary) {
            final Record record = function.record(row);
            return secondary ? function.function.getVarcharB(record) : function.function.getVarcharA(record);
        }
    }

    private static final class StringColumn extends Utf16Result implements Column {
        private final int index;
        private final DirectString viewA = new DirectString();
        private final DirectString viewB = new DirectString();
        private @Nullable BatchView deferred;
        private @Nullable ColumnView view;

        private StringColumn(int index) {
            this.index = index;
        }

        @Override
        public void bind(BatchView input) {
            deferred = input.deferredProjection != null ? input : null;
            view = present(input, index, deferred);
        }

        @Override
        public int length(int row) {
            if (view != null) {
                return Unsafe.getInt(view.variableAddress(row));
            }
            return deferred != null ? deferred.deferredRecordAt(row).getStrLen(index) : TableUtils.NULL_LEN;
        }

        @Override
        public void release() {
            deferred = null;
            view = null;
        }

        @Override
        public @Nullable CharSequence string(int row, boolean secondary) {
            if (view != null) {
                final long address = view.variableAddress(row);
                final int length = Unsafe.getInt(address);
                return length == TableUtils.NULL_LEN ? null : (secondary ? viewB : viewA).of(address + Integer.BYTES, length);
            }
            if (deferred != null) {
                final Record record = deferred.deferredRecordAt(row);
                return secondary ? record.getStrB(index) : record.getStrA(index);
            }
            return null;
        }
    }

    /**
     * Reads the keys of a SYMBOL column, and their text through the batch's dictionary. {@link #dictionary} is the
     * static dictionary of a batch that holds the keys, which a kernel that caches keys binds them to.
     */
    static final class SymbolColumn extends Utf16Result implements Column {
        private final int index;
        private long data;
        private @Nullable BatchView deferred;
        private @Nullable StaticSymbolTable dictionary;
        private @Nullable SymbolTable symbols;
        private @Nullable ColumnView view;

        private SymbolColumn(int index) {
            this.index = index;
        }

        @Override
        public void bind(BatchView input) {
            deferred = input.deferredProjection != null ? input : null;
            view = present(input, index, deferred);
            data = view != null ? view.getDataAddress() : 0;
            symbols = input.getColumn(index).getSymbolTable();
            dictionary = deferred == null && symbols instanceof StaticSymbolTable table ? table : null;
        }

        @Override
        public void release() {
            data = 0;
            deferred = null;
            dictionary = null;
            symbols = null;
            view = null;
        }

        @Override
        public @Nullable CharSequence string(int row, boolean secondary) {
            if (view != null) {
                final int key = key(row);
                return key == SymbolTable.VALUE_IS_NULL || symbols == null ? null : secondary ? symbols.valueBOf(key) : symbols.valueOf(key);
            }
            if (deferred != null) {
                final Record record = deferred.deferredRecordAt(row);
                return secondary ? record.getSymB(index) : record.getSymA(index);
            }
            return null;
        }

        /** The static dictionary of the bound batch's keys, or null when its keys have no such dictionary. */
        @Nullable StaticSymbolTable dictionary() {
            return dictionary;
        }

        int key(int row) {
            if (view != null) {
                return Unsafe.getInt(data + (view.physicalRow(row) << 2));
            }
            return deferred != null ? deferred.deferredRecordAt(row).getInt(index) : SymbolTable.VALUE_IS_NULL;
        }
    }

    private static final class SymbolKeysText extends Utf16Result implements BatchSymbolKeys {
        private final BatchSymbolKeys keys;

        private SymbolKeysText(BatchSymbolKeys keys) {
            this.keys = keys;
        }

        @Override
        public void append(int row, ColumnBuffer output) {
            keys.append(row, output);
        }

        @Override
        public SymbolFunction dictionary() {
            return keys.dictionary();
        }

        @Override
        public int keyAt(int row) {
            return keys.keyAt(row);
        }

        @Override
        public @Nullable CharSequence string(int row, boolean secondary) {
            final int key = keys.keyAt(row);
            return secondary ? keys.dictionary().valueBOf(key) : keys.dictionary().valueOf(key);
        }

        @Override
        public int write(int count, ColumnBuffer output, @Nullable AsyncQueryErrorState error) {
            return keys.write(count, output, error);
        }
    }

    private static final class VarcharColumn extends Utf8Result implements Column {
        private final int index;
        private final Utf8SplitString viewA = new Utf8SplitString();
        private final Utf8SplitString viewB = new Utf8SplitString();
        private @Nullable BatchView deferred;
        private boolean isSlice;
        private @Nullable ColumnView view;

        private VarcharColumn(int index) {
            this.index = index;
        }

        @Override
        public void bind(BatchView input) {
            deferred = input.deferredProjection != null ? input : null;
            view = present(input, index, deferred);
            isSlice = view != null && view.getLayout() == ColumnView.LAYOUT_VARCHAR_SLICE;
        }

        @Override
        public long byteLength(int row) {
            if (view != null) {
                return isSlice ? VarcharTypeDriver.getSliceValueSize(view.getAuxAddress(), view.physicalRow(row))
                        : VarcharTypeDriver.getValueSize(view.getAuxAddress(), view.physicalRow(row));
            }
            return deferred != null ? deferred.deferredRecordAt(row).getVarcharSize(index) : TableUtils.NULL_LEN;
        }

        @Override
        public void release() {
            deferred = null;
            view = null;
        }

        @Override
        public @Nullable Utf8Sequence varchar(int row, boolean secondary) {
            if (view != null) {
                return view.varchar(row, secondary ? viewB : viewA);
            }
            if (deferred != null) {
                final Record record = deferred.deferredRecordAt(row);
                return secondary ? record.getVarcharB(index) : record.getVarcharA(index);
            }
            return null;
        }
    }
}
