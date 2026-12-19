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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.ArrayFunction;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.AbstractGeoHashFunction;
import io.questdb.griffin.engine.functions.BinFunction;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.ByteFunction;
import io.questdb.griffin.engine.functions.CharFunction;
import io.questdb.griffin.engine.functions.DateFunction;
import io.questdb.griffin.engine.functions.DecimalFunction;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.griffin.engine.functions.FloatFunction;
import io.questdb.griffin.engine.functions.IPv4Function;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.IntervalFunction;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.Long128Function;
import io.questdb.griffin.engine.functions.Long256Function;
import io.questdb.griffin.engine.functions.ShortFunction;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.UuidFunction;
import io.questdb.griffin.engine.functions.VarcharFunction;
import io.questdb.griffin.engine.functions.array.DoubleArrayAccessFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.Numbers;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.function.ToIntFunction;

final class BatchFunctionArgument {
    private final BatchExpression expression;
    private final ToIntFunction<Record> rowIndex;
    private final int type;

    BatchFunctionArgument(BatchExpression expression, int type, @Nullable ToIntFunction<Record> rowIndex) {
        this.type = type;
        this.rowIndex = rowIndex;
        this.expression = expression;
    }

    /**
     * Whether an argument of {@code type} reads an expression's value: a fixed-width, text or wide value.
     */
    static boolean accepts(int type) {
        return switch (ValueFamily.of(type)) {
            case NULL, FUNCTION -> false;
            case PRIMITIVE, GEOHASH, FIXED_DECIMAL, DECIMAL, TEXT, SYMBOL, BINARY, VALUE128, LONG256, INTERVAL, ARRAY -> true;
        };
    }

    Function get() {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.ARRAY -> new ArrayArg();
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64, ColumnType.DECIMAL128,
                 ColumnType.DECIMAL256 -> new DecimalArg();
            case ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG -> new GeoArg();
            case ColumnType.INTERVAL -> new IntervalArg();
            case ColumnType.LONG128 -> new Long128Arg();
            case ColumnType.LONG256 -> new Long256Arg();
            case ColumnType.UUID -> new UuidArg();
            case ColumnType.BINARY -> new BinArg();
            case ColumnType.BOOLEAN -> new BoolArg();
            case ColumnType.BYTE -> new ByteArg();
            case ColumnType.CHAR -> new CharArg();
            case ColumnType.IPv4 -> new IPv4Arg();
            case ColumnType.SHORT -> new ShortArg();
            case ColumnType.INT -> new IntArg();
            case ColumnType.LONG -> new LongArg();
            case ColumnType.FLOAT -> new FloatArg();
            case ColumnType.DOUBLE -> new DoubleArg();
            case ColumnType.DATE -> new DateArg();
            case ColumnType.TIMESTAMP -> new TimestampArg(type);
            case ColumnType.SYMBOL -> new SymbolArg();
            case ColumnType.STRING -> new StrArg();
            case ColumnType.VARCHAR -> new VarcharArg();
            default -> throw new IllegalArgumentException("unexpected numeric argument type " + type);
        };
    }

    private int row(Record record) {
        if (rowIndex == null) {
            expression.setScope(record);
            return 0;
        }
        return rowIndex.applyAsInt(record);
    }

    private long value(Record record) {
        return expression.get(row(record));
    }

    interface Typed extends Function {
        BatchExpression expression();

        @Override
        default void close() {
            expression().close();
        }

        @Override
        default void cursorClosed() {
            CairoException.rethrowCleanupFailure(expression().release(null));
        }

        @Override
        default boolean isConstant() {
            return (expression().flags & BoundExpression.CONSTANT) != 0;
        }

        @Override
        default boolean isRuntimeConstant() {
            return (expression().flags & BoundExpression.RUNTIME_CONSTANT) != 0;
        }

        @Override
        default boolean isNonDeterministic() {
            return (expression().flags & BoundExpression.NON_DETERMINISTIC) != 0;
        }

        @Override
        default boolean isRandom() {
            return (expression().flags & BoundExpression.RANDOM) != 0;
        }

        @Override
        default boolean isStableWithinExecution() {
            return (expression().flags & BoundExpression.STABLE_WITHIN_EXECUTION) != 0;
        }

        @Override
        default boolean supportsParallelism() {
            return (expression().flags & BoundExpression.NO_PARALLELISM) == 0;
        }

        @Override
        default boolean supportsRandomAccess() {
            return (expression().flags & BoundExpression.NO_RANDOM_ACCESS) == 0;
        }

        @Override
        default void init(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
            expression().open(input, context);
        }

        @Override
        default void toTop() {
            expression().toTop();
        }
    }

    private final class ArrayArg extends ArrayFunction implements Typed, DoubleArrayAccessFunctionFactory.IndexedSlice {
        private final ArrayKernel value = (ArrayKernel) expression.wideResult();

        private ArrayArg() {
            this.type = BatchFunctionArgument.this.type;
        }

        @Override
        public void assignType(int type, BindVariableService bindVariables) throws SqlException {
            if (value instanceof BatchArrayTransform array) {
                array.assignType(type);
            } else {
                super.assignType(type, bindVariables);
            }
        }

        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public ArrayView getArray(Record record) {
            return value.array(row(record));
        }

        @Override
        public int getType() {
            return value instanceof BatchArrayTransform array ? array.type() : type;
        }

        @Override
        public int indexPrefix() {
            return value instanceof BatchArrayTransform array ? array.indexPrefix : 0;
        }
    }

    private final class DecimalArg extends DecimalFunction implements Typed {
        private final Decimal256 scratch = new Decimal256();
        // a DECIMAL of up to 64 bits is fixed-width, see value
        private final DecimalKernel value = (DecimalKernel) expression.wideResult();

        private DecimalArg() {
            super(BatchFunctionArgument.this.type);
        }

        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public void getDecimal128(Record record, Decimal128 sink) {
            value.load(row(record), scratch);
            if (scratch.isNull()) {
                sink.ofRawNull();
            } else {
                sink.ofRaw(scratch.getLh(), scratch.getLl());
            }
        }

        @Override
        public short getDecimal16(Record record) {
            return (short) value(record);
        }

        @Override
        public void getDecimal256(Record record, Decimal256 sink) {
            value.load(row(record), scratch);
            sink.copyRaw(scratch);
        }

        @Override
        public int getDecimal32(Record record) {
            return (int) value(record);
        }

        @Override
        public long getDecimal64(Record record) {
            return value(record);
        }

        @Override
        public byte getDecimal8(Record record) {
            return (byte) value(record);
        }
    }

    private final class GeoArg extends AbstractGeoHashFunction implements Typed {
        private GeoArg() {
            super(BatchFunctionArgument.this.type);
        }

        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public byte getGeoByte(Record record) {
            return (byte) value(record);
        }

        @Override
        public int getGeoInt(Record record) {
            return (int) value(record);
        }

        @Override
        public long getGeoLong(Record record) {
            return value(record);
        }

        @Override
        public short getGeoShort(Record record) {
            return (short) value(record);
        }
    }

    private final class IntervalArg extends IntervalFunction implements Typed {
        private final IntervalKernel value = (IntervalKernel) expression.wideResult();

        private IntervalArg() {
            super(BatchFunctionArgument.this.type);
        }

        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public @NotNull Interval getInterval(Record record) {
            return value.interval(row(record));
        }

        @Override
        public int getType() {
            return value instanceof BatchInterval interval ? interval.type() : type;
        }
    }

    private final class Long128Arg extends Long128Function implements Typed {
        private final Value128Kernel value = (Value128Kernel) expression.wideResult();

        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public long getLong128Hi(Record record) {
            return value.hi(row(record));
        }

        @Override
        public long getLong128Lo(Record record) {
            return value.lo(row(record));
        }
    }

    private final class Long256Arg extends Long256Function implements Typed {
        private final Long256Kernel value = (Long256Kernel) expression.wideResult();

        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public void getLong256(Record record, CharSink<?> sink) {
            Numbers.appendLong256(getLong256A(record), sink);
        }

        @Override
        public Long256 getLong256A(Record record) {
            return value.long256(row(record), false);
        }

        @Override
        public Long256 getLong256B(Record record) {
            return value.long256(row(record), true);
        }
    }

    private final class UuidArg extends UuidFunction implements Typed {
        private final Value128Kernel value = (Value128Kernel) expression.wideResult();

        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public long getLong128Hi(Record record) {
            return value.hi(row(record));
        }

        @Override
        public long getLong128Lo(Record record) {
            return value.lo(row(record));
        }
    }

    private final class BinArg extends BinFunction implements Typed {
        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public BinarySequence getBin(Record record) {
            return expression.textResult().binary(row(record));
        }

        @Override
        public long getBinLen(Record record) {
            return expression.textResult().byteLength(row(record));
        }
    }

    private final class BoolArg extends BooleanFunction implements Typed {
        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public boolean getBool(Record record) {
            return value(record) != 0;
        }
    }

    private final class ByteArg extends ByteFunction implements Typed {
        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public byte getByte(Record record) {
            return (byte) value(record);
        }
    }

    private final class IPv4Arg extends IPv4Function implements Typed {
        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public int getIPv4(Record record) {
            return (int) value(record);
        }
    }

    private final class CharArg extends CharFunction implements Typed {
        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public char getChar(Record record) {
            return (char) value(record);
        }
    }

    private final class DateArg extends DateFunction implements Typed {
        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public long getDate(Record record) {
            return value(record);
        }
    }

    private final class SymbolArg extends SymbolFunction implements Typed {
        private final BatchSymbolKeys symbol = expression.symbol();

        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public int getInt(Record record) {
            return symbol.keyAt(row(record));
        }

        @Override
        public @Nullable StaticSymbolTable getStaticSymbolTable() {
            return symbol.dictionary().getStaticSymbolTable();
        }

        @Override
        public CharSequence getSymbol(Record record) {
            return expression.textResult().string(row(record), false);
        }

        @Override
        public CharSequence getSymbolB(Record record) {
            return expression.textResult().string(row(record), true);
        }

        @Override
        public boolean isSymbolTableStatic() {
            return symbol.dictionary().isSymbolTableStatic();
        }

        @Override
        public SymbolTable newSymbolTable() {
            return symbol.dictionary().newSymbolTable();
        }

        @Override
        public boolean supportsKeyValueAccess() {
            return symbol.dictionary().supportsKeyValueAccess();
        }

        @Override
        public CharSequence valueBOf(int key) {
            return symbol.dictionary().valueBOf(key);
        }

        @Override
        public CharSequence valueOf(int key) {
            return symbol.dictionary().valueOf(key);
        }
    }

    private final class StrArg extends StrFunction implements Typed {
        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public CharSequence getStrA(Record record) {
            return expression.textResult().string(row(record), false);
        }

        @Override
        public CharSequence getStrB(Record record) {
            return expression.textResult().string(row(record), true);
        }

        @Override
        public int getStrLen(Record record) {
            return expression.textResult().length(row(record));
        }
    }

    private final class VarcharArg extends VarcharFunction implements Typed {
        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public Utf8Sequence getVarcharA(Record record) {
            return expression.textResult().varchar(row(record), false);
        }

        @Override
        public Utf8Sequence getVarcharB(Record record) {
            return expression.textResult().varchar(row(record), true);
        }
    }

    final class TimestampArg extends TimestampFunction implements Typed {
        private TimestampArg(int type) {
            super(type);
        }

        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public long getTimestamp(Record record) {
            return value(record);
        }

        @Nullable BatchExpression inScope(Record record) {
            if (rowIndex != null) {
                return null;
            }
            expression.setScope(record);
            return expression;
        }
    }

    private final class DoubleArg extends DoubleFunction implements Typed {
        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public double getDouble(Record record) {
            return Double.longBitsToDouble(value(record));
        }
    }

    private final class FloatArg extends FloatFunction implements Typed {
        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public float getFloat(Record record) {
            return Float.intBitsToFloat((int) value(record));
        }
    }

    private final class IntArg extends IntFunction implements Typed {
        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public int getInt(Record record) {
            return (int) value(record);
        }
    }

    private final class LongArg extends LongFunction implements Typed {
        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public long getLong(Record record) {
            return value(record);
        }
    }

    private final class ShortArg extends ShortFunction implements Typed {
        @Override
        public BatchExpression expression() {
            return expression;
        }

        @Override
        public short getShort(Record record) {
            return (short) value(record);
        }
    }
}
