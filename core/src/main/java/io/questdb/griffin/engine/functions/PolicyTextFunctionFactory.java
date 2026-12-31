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

package io.questdb.griffin.engine.functions;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MillisTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;

/**
 * The conversion of the text an EXPIRE ROWS policy passes to a parameter of another type, which
 * {@link io.questdb.griffin.FunctionResolver#convertPolicyTextBound} performs and the bound tree records as a call of the
 * descriptor {@link #of} gives over the text and the type the parameter receives it as. Each descriptor declares the
 * type of the text it converts: STRING, VARCHAR or SYMBOL. The cache does not register the factory, so SQL cannot call
 * it.
 * <p>
 * Outside a policy the parameter reads the text through the getter of the text function, such as
 * {@link StrFunction#getTimestamp}, which fails on text that spells no value. A conversion runs the parse that getter
 * runs, the one {@link SqlUtil} and {@link io.questdb.cairo.TimestampDriver#parseImplicitCast(CharSequence)} share
 * with it, so it reads every value the getter reads, as the same value, and reads the text the getter rejects as the
 * value the getter reads NULL text as: NULL, or 0 for a BYTE, SHORT or CHAR. A rejected parse throws only the
 * flyweight {@link NumericException}, so a conversion allocates nothing per row. A conversion is transparent in
 * plans, as the getter is.
 */
public final class PolicyTextFunctionFactory implements FunctionFactory {
    private static final FunctionFactoryDescriptor STRING_TEXT = descriptor("policy_text(Sv)");
    private static final FunctionFactoryDescriptor SYMBOL_TEXT = descriptor("policy_text(Kv)");
    private static final FunctionFactoryDescriptor VARCHAR_TEXT = descriptor("policy_text(Øv)");
    private final String signature;

    private PolicyTextFunctionFactory(String signature) {
        this.signature = signature;
    }

    /**
     * Builds the function of the conversion of the text to {@code type}, the type of a parameter as
     * {@link io.questdb.griffin.FunctionResolver#policyTextType} gives it.
     */
    public static Function convert(Function text, int type) {
        final int textType = ColumnType.tagOf(text.getType());
        assert ColumnType.isVarcharOrString(textType) || ColumnType.isSymbol(textType) : "text expected";
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.TIMESTAMP -> {
                assert type == ColumnType.TIMESTAMP_NANO : "text converts to TIMESTAMP_NS";
                yield new TimestampTextFunction(text, textType);
            }
            case ColumnType.LONG -> new LongTextFunction(text, textType);
            case ColumnType.DOUBLE -> new DoubleTextFunction(text, textType);
            default -> {
                assert !ColumnType.isSymbol(textType) : "a SYMBOL function implements no such getter";
                yield switch (ColumnType.tagOf(type)) {
                    case ColumnType.DATE -> new DateTextFunction(text, textType);
                    case ColumnType.BYTE -> new ByteTextFunction(text, textType);
                    case ColumnType.SHORT -> new ShortTextFunction(text, textType);
                    case ColumnType.CHAR -> new CharTextFunction(text, textType);
                    case ColumnType.INT -> new IntTextFunction(text, textType);
                    case ColumnType.FLOAT -> new FloatTextFunction(text, textType);
                    default -> throw new AssertionError("text does not convert to " + ColumnType.nameOf(type));
                };
            }
        };
    }

    /**
     * The conversion of text of {@code textType}, STRING, VARCHAR or SYMBOL.
     */
    public static FunctionFactoryDescriptor of(int textType) {
        return switch (ColumnType.tagOf(textType)) {
            case ColumnType.STRING -> STRING_TEXT;
            case ColumnType.VARCHAR -> VARCHAR_TEXT;
            case ColumnType.SYMBOL -> SYMBOL_TEXT;
            default -> throw new AssertionError("text expected: " + ColumnType.nameOf(textType));
        };
    }

    @Override
    public int getResultType(@Transient IntList argTypes) {
        return argTypes.getQuick(1);
    }

    @Override
    public String getSignature() {
        return signature;
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        return convert(args.getQuick(0), args.getQuick(1).getType());
    }

    private static FunctionFactoryDescriptor descriptor(String signature) {
        try {
            return new FunctionFactoryDescriptor(new PolicyTextFunctionFactory(signature));
        } catch (SqlException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private static final class ByteTextFunction extends ByteFunction implements UnaryFunction {
        private final Function arg;
        private final boolean isVarchar;

        private ByteTextFunction(Function arg, int textType) {
            this.arg = arg;
            this.isVarchar = textType == ColumnType.VARCHAR;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public byte getByte(Record rec) {
            try {
                return isVarchar ? SqlUtil.parseVarcharAsByte(arg.getVarcharA(rec)) : SqlUtil.parseStrAsByte(arg.getStrA(rec));
            } catch (NumericException e) {
                return 0;
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg);
        }
    }

    private static final class CharTextFunction extends CharFunction implements UnaryFunction {
        private final Function arg;
        private final boolean isVarchar;

        private CharTextFunction(Function arg, int textType) {
            this.arg = arg;
            this.isVarchar = textType == ColumnType.VARCHAR;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public char getChar(Record rec) {
            try {
                return isVarchar ? SqlUtil.parseVarcharAsChar(arg.getVarcharA(rec)) : SqlUtil.parseStrAsChar(arg.getStrA(rec));
            } catch (NumericException e) {
                return 0;
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg);
        }
    }

    private static final class DateTextFunction extends DateFunction implements UnaryFunction {
        private final Function arg;
        private final boolean isVarchar;

        private DateTextFunction(Function arg, int textType) {
            this.arg = arg;
            this.isVarchar = textType == ColumnType.VARCHAR;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public long getDate(Record rec) {
            try {
                return isVarchar ? MillisTimestampDriver.INSTANCE.parseImplicitCast(arg.getVarcharA(rec))
                        : MillisTimestampDriver.INSTANCE.parseImplicitCast(arg.getStrA(rec));
            } catch (NumericException e) {
                return Numbers.LONG_NULL;
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg);
        }
    }

    private static final class DoubleTextFunction extends DoubleFunction implements UnaryFunction {
        private final Function arg;
        private final boolean isVarchar;

        private DoubleTextFunction(Function arg, int textType) {
            this.arg = arg;
            this.isVarchar = textType == ColumnType.VARCHAR;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public double getDouble(Record rec) {
            try {
                return isVarchar ? SqlUtil.parseVarcharAsDouble(arg.getVarcharA(rec)) : SqlUtil.parseStrAsDouble(arg.getStrA(rec));
            } catch (NumericException e) {
                return Double.NaN;
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg);
        }
    }

    private static final class FloatTextFunction extends FloatFunction implements UnaryFunction {
        private final Function arg;
        private final boolean isVarchar;

        private FloatTextFunction(Function arg, int textType) {
            this.arg = arg;
            this.isVarchar = textType == ColumnType.VARCHAR;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public float getFloat(Record rec) {
            try {
                return isVarchar ? SqlUtil.parseVarcharAsFloat(arg.getVarcharA(rec)) : SqlUtil.parseStrAsFloat(arg.getStrA(rec));
            } catch (NumericException e) {
                return Float.NaN;
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg);
        }
    }

    private static final class IntTextFunction extends IntFunction implements UnaryFunction {
        private final Function arg;
        private final boolean isVarchar;

        private IntTextFunction(Function arg, int textType) {
            this.arg = arg;
            this.isVarchar = textType == ColumnType.VARCHAR;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public int getInt(Record rec) {
            try {
                return isVarchar ? SqlUtil.parseVarcharAsInt(arg.getVarcharA(rec)) : SqlUtil.parseStrAsInt(arg.getStrA(rec));
            } catch (NumericException e) {
                return Numbers.INT_NULL;
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg);
        }
    }

    private static final class LongTextFunction extends LongFunction implements UnaryFunction {
        private final Function arg;
        private final boolean isVarchar;

        private LongTextFunction(Function arg, int textType) {
            this.arg = arg;
            this.isVarchar = textType == ColumnType.VARCHAR;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public long getLong(Record rec) {
            try {
                return isVarchar ? SqlUtil.parseVarcharAsLong(arg.getVarcharA(rec)) : SqlUtil.parseStrAsLong(arg.getStrA(rec));
            } catch (NumericException e) {
                return Numbers.LONG_NULL;
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg);
        }
    }

    private static final class ShortTextFunction extends ShortFunction implements UnaryFunction {
        private final Function arg;
        private final boolean isVarchar;

        private ShortTextFunction(Function arg, int textType) {
            this.arg = arg;
            this.isVarchar = textType == ColumnType.VARCHAR;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public short getShort(Record rec) {
            try {
                return isVarchar ? SqlUtil.parseVarcharAsShort(arg.getVarcharA(rec)) : SqlUtil.parseStrAsShort(arg.getStrA(rec));
            } catch (NumericException e) {
                return 0;
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg);
        }
    }

    private static final class TimestampTextFunction extends TimestampFunction implements UnaryFunction {
        private final Function arg;
        private final int textType;

        private TimestampTextFunction(Function arg, int textType) {
            super(ColumnType.TIMESTAMP_NANO);
            this.arg = arg;
            this.textType = textType;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public long getTimestamp(Record rec) {
            try {
                return switch (textType) {
                    case ColumnType.VARCHAR -> NanosTimestampDriver.INSTANCE.parseImplicitCast(arg.getVarcharA(rec));
                    case ColumnType.SYMBOL -> NanosTimestampDriver.INSTANCE.parseImplicitCast(arg.getSymbol(rec));
                    default -> NanosTimestampDriver.INSTANCE.parseImplicitCast(arg.getStrA(rec));
                };
            } catch (NumericException e) {
                return Numbers.LONG_NULL;
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg);
        }
    }
}
