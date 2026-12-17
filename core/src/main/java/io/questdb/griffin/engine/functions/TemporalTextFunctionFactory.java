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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TemporalReading;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

import java.util.Locale;

/**
 * The conversion of text that a TIMESTAMP or DATE parameter receives, which
 * {@link io.questdb.griffin.FunctionResolver#conversionOf} decides and the bound tree records as a call of one of the
 * descriptors {@link #of} gives over the text and the type the parameter receives the text as, see
 * {@link io.questdb.griffin.plan.logical.FunctionExpression#ofConversion}. The cache does not register the factory, so
 * SQL cannot call it. Each descriptor declares the type of the text it converts, STRING, VARCHAR or SYMBOL, whether it
 * converts to DATE or to a TIMESTAMP, and how a comparison reads it, if one does.
 * <p>
 * Text that a comparison compares with a TIMESTAMP or DATE operand converts at the operand's type and reads as the
 * comparison declares, see {@link TemporalReading}, by the one rule a comparison reads text by, see
 * {@link ComparedInstant#ofText}, at the precision the text spells, which may be finer than the operand's: a literal, a
 * bind variable, a constant a rewrite substitutes, a projected constant and the text of a column read alike. The
 * conversion reads constant text once, when it is built, runtime-constant text once per cursor, and any other text on
 * every row, allocating nothing; that is the only difference between them. A {@link TemporalReading#CEIL} conversion
 * reads the first operand value not before the instant, any other the last one not after it, and every conversion reads
 * the first one as its ceiling, see {@link Function#getTimestampCeil}, which only the latter has, see
 * {@link Function#hasCeil}. A value of the operand's type therefore never
 * fails for lying outside another precision's range. NULL text reads as NULL, which the comparison then compares as it
 * compares NULL. Text that spells no instant the operand can hold fails at the text's position: constant text where the
 * conversion is built, as {@code Invalid date}, and any other text where it is read, as {@code inconvertible value}
 * naming the operand's type.
 * <p>
 * Runtime-constant STRING or VARCHAR text that a parameter no comparison reads receives converts to the type its
 * parameter says, once per cursor; constant text there converts where the call resolves, and other text through the
 * getter of the text function on every row.
 * <p>
 * The function of a conversion is neither the text itself nor keeps its order, so its call declares no order facts, and
 * it is transparent in plans. Each conversion has a policy variant, see {@link FunctionFactory#getPolicyVariant}, which
 * an EXPIRE ROWS policy records in its place, see {@link io.questdb.griffin.FunctionResolver#convertPolicyTextBound}: it
 * reads the text as the conversion does, and text the conversion rejects as NULL text. The variant of a conversion that
 * no comparison reads converts through {@link PolicyTextFunctionFactory}, whose parse is the one the text's getter
 * runs, as the conversion's own is.
 */
public final class TemporalTextFunctionFactory implements FunctionFactory {
    private static final int READING_COUNT = TemporalReading.values().length + 1;
    // by conversionIndex(): text STRING, VARCHAR, SYMBOL; target DATE, TIMESTAMP; reading none, then by ordinal
    private static final ObjList<FunctionFactoryDescriptor> CONVERSIONS = new ObjList<>();
    private final boolean isDate;
    private final boolean isLenient;
    private final @Nullable TemporalReading reading;
    private final String signature;

    private TemporalTextFunctionFactory(String signature, boolean isDate, @Nullable TemporalReading reading, boolean isLenient) {
        this.signature = signature;
        this.isDate = isDate;
        this.reading = reading;
        this.isLenient = isLenient;
    }

    /**
     * Builds the function of the conversion over the text: it reads the text as a value of {@code type}, the type its
     * descriptor converts to, and fails at {@code position} for text that spells none, or, as a policy variant, reads
     * such text as NULL text.
     *
     * @throws SqlException for constant text that spells no value, unless the conversion is a policy variant
     */
    public static Function convert(FunctionFactoryDescriptor conversion, Function text, int type, int position) throws SqlException {
        return ((TemporalTextFunctionFactory) conversion.getFactory()).convert(text, type, position);
    }

    /**
     * The conversion of text of {@code textType}, STRING, VARCHAR or SYMBOL, that a parameter receives as
     * {@code type}, DATE or a TIMESTAMP, and a comparison reads as {@code reading} says, or null when no comparison
     * reads it, which only STRING or VARCHAR text is.
     */
    public static FunctionFactoryDescriptor of(int textType, int type, @Nullable TemporalReading reading) {
        assert (ColumnType.isVarcharOrString(textType) || ColumnType.isSymbol(textType) && reading != null)
                && (type == ColumnType.DATE || ColumnType.isTimestamp(type)) : "temporal text expected";
        return CONVERSIONS.getQuick(conversionIndex(textIndex(textType), type == ColumnType.DATE ? 0 : 1, reading == null ? 0 : reading.ordinal() + 1));
    }

    /**
     * The type the conversion converts text to: the type of the operand {@code comparedType} for text a comparison
     * reads, otherwise DATE, or TIMESTAMP_NS, the precision text reads at, see {@link ColumnType#getTimestampType}.
     */
    public static int typeOf(FunctionFactoryDescriptor conversion, int comparedType) {
        final TemporalTextFunctionFactory factory = (TemporalTextFunctionFactory) conversion.getFactory();
        if (factory.reading != null) {
            return comparedType;
        }
        return factory.isDate ? ColumnType.DATE : ColumnType.TIMESTAMP_NANO;
    }

    /**
     * NULL text reads as NULL, and text of a row that spells no instant fails the conversion, see {@link #isFallible}.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        if (argValues.getQuick(0) == NullValue.NULL) {
            return NullValue.NULL;
        }
        return isFallible(args) ? NullValue.MAY_FAIL : NullValue.UNKNOWN;
    }

    @Override
    public FunctionFactory getPolicyVariant() {
        return isLenient ? this : new TemporalTextFunctionFactory(signature, isDate, reading, true);
    }

    @Override
    public int getResultType(@Transient IntList argTypes) {
        return argTypes.getQuick(1);
    }

    @Override
    public String getSignature() {
        return signature;
    }

    /**
     * Text that varies by row may spell no instant, which fails the conversion, unless it is a policy variant, see
     * {@link #getNullArgumentValue}. The conversion reads constant and runtime-constant text when the cursor opens, see
     * {@link FunctionFactory#isFallible}. The conversion receives the text as the type it has, so only the factory knows
     * that it parses it.
     */
    @Override
    public boolean isFallible(@Transient ObjList<BoundExpression> args) {
        return !isLenient && !args.getQuick(0).isConstantOrRuntimeConstant();
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        return convert(args.getQuick(0), args.getQuick(1).getType(), argPositions.getQuick(0));
    }

    private static int conversionIndex(int textIndex, int targetIndex, int readingIndex) {
        return (textIndex * 2 + targetIndex) * READING_COUNT + readingIndex;
    }

    private static FunctionFactoryDescriptor descriptor(String signature, boolean isDate, @Nullable TemporalReading reading) {
        try {
            return new FunctionFactoryDescriptor(new TemporalTextFunctionFactory(signature, isDate, reading, false));
        } catch (SqlException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private static int textIndex(int textType) {
        return switch (ColumnType.tagOf(textType)) {
            case ColumnType.STRING -> 0;
            case ColumnType.VARCHAR -> 1;
            default -> 2;
        };
    }

    private Function convert(Function text, int type, int position) throws SqlException {
        assert (type == ColumnType.DATE) == isDate : "conversion to another type";
        if (reading == null) {
            assert ColumnType.isVarcharOrString(text.getType()) && text.isRuntimeConstant() : "runtime-constant text expected";
            return isLenient ? PolicyTextFunctionFactory.convert(text, type) : RuntimeConstFunction.wrapTemporalText(text, type, position);
        }
        final TextInstant instant = new TextInstant(text, ComparedInstant.getDriver(type), type, position, reading, isLenient);
        if (text.isConstant()) {
            instant.readConstant();
        }
        if (text.isConstant() || text.isRuntimeConstant()) {
            return type == ColumnType.DATE ? new DateTextFunction(text, instant) : new TimestampTextFunction(text, type, instant);
        }
        return type == ColumnType.DATE ? new DateRowTextFunction(text, instant) : new TimestampRowTextFunction(text, type, instant);
    }

    /**
     * Constant or runtime-constant text a comparison reads as a DATE, read once, see {@link TextInstant}.
     */
    private static final class DateTextFunction extends DateFunction implements RuntimeConstFunction {
        private final Function arg;
        private final TextInstant instant;

        private DateTextFunction(Function arg, TextInstant instant) {
            this.arg = arg;
            this.instant = instant;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public long getDate(Record rec) {
            return instant.getValue();
        }

        @Override
        public long getDateCeil(long date) {
            return instant.ceil;
        }

        @Override
        public long getTimestampCeil(long timestamp) {
            return MicrosTimestampDriver.INSTANCE.fromDate(instant.ceil);
        }

        @Override
        public boolean hasCeil() {
            return !instant.isCeil;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            arg.init(symbolTableSource, executionContext);
            if (arg.isRuntimeConstant()) {
                instant.read(null);
            }
        }

        @Override
        public boolean isConstant() {
            return arg.isConstant();
        }

        @Override
        public boolean isRuntimeConstant() {
            return arg.isRuntimeConstant();
        }
    }

    /**
     * The text of a column a comparison reads as a DATE, read on every row, see {@link TextInstant}.
     */
    private static final class DateRowTextFunction extends DateFunction implements UnaryFunction {
        private final Function arg;
        private final TextInstant instant;

        private DateRowTextFunction(Function arg, TextInstant instant) {
            this.arg = arg;
            this.instant = instant;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public long getDate(Record rec) {
            instant.read(rec);
            return instant.getValue();
        }

        @Override
        public long getDateCeil(long date) {
            return instant.ceil;
        }

        @Override
        public long getTimestampCeil(long timestamp) {
            return MicrosTimestampDriver.INSTANCE.fromDate(instant.ceil);
        }

        @Override
        public boolean hasCeil() {
            return !instant.isCeil;
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg);
        }
    }

    /**
     * The instant text a comparison compares with a TIMESTAMP or DATE operand spells, at the operand's precision, read
     * by the rule a comparison reads text by, see {@link ComparedInstant}. Text that spells no instant the operand can
     * hold fails at the text's position, or, as a policy variant reads it, reads as NULL text.
     */
    private static final class TextInstant {
        private final ComparedInstant instant = new ComparedInstant();
        private final boolean isCeil;
        private final boolean isLenient;
        private final boolean isVarchar;
        private final TimestampDriver operandDriver;
        private final int operandType;
        private final int position;
        private final Function text;
        private long ceil;
        private long floor;

        private TextInstant(Function text, TimestampDriver operandDriver, int operandType, int position, TemporalReading reading, boolean isLenient) {
            this.text = text;
            this.operandDriver = operandDriver;
            this.operandType = operandType;
            this.position = position;
            this.isCeil = reading == TemporalReading.CEIL;
            this.isLenient = isLenient;
            this.isVarchar = ColumnType.isVarchar(text.getType());
        }

        /**
         * The value the comparison reads: the first operand value not before the instant for a CEIL reading, otherwise
         * the last one not after it.
         */
        private long getValue() {
            return isCeil ? ceil : floor;
        }

        /**
         * Reads the text of the record, failing with {@code inconvertible value} for text that spells no instant the
         * operand can hold.
         */
        private void read(Record rec) {
            try {
                readInstant(rec);
            } catch (NumericException | ImplicitCastException e) {
                if (!isLenient) {
                    throw isVarchar ? ImplicitCastException.inconvertibleValue(text.getVarcharA(rec), ColumnType.VARCHAR, operandType).position(position)
                            : ImplicitCastException.inconvertibleValue(text.getStrA(rec), text.getType(), operandType).position(position);
                }
                ceil = floor = Numbers.LONG_NULL;
            }
        }

        /**
         * Reads constant text, failing with {@code Invalid date} for text that spells no instant, and with the error of
         * the operand's range for an instant outside it.
         */
        private void readConstant() throws SqlException {
            try {
                readInstant(null);
            } catch (NumericException e) {
                if (!isLenient) {
                    throw SqlException.invalidDate(text.getStrA(null), position);
                }
                ceil = floor = Numbers.LONG_NULL;
            } catch (ImplicitCastException e) {
                if (!isLenient) {
                    throw SqlException.$(position, e.getFlyweightMessage());
                }
                ceil = floor = Numbers.LONG_NULL;
            }
        }

        private void readInstant(Record rec) throws NumericException {
            if (isVarchar) {
                instant.ofText(operandDriver, text.getVarcharA(rec));
            } else {
                instant.ofText(operandDriver, text.getStrA(rec));
            }
            ceil = instant.getCeil(operandDriver);
            floor = instant.getFloor(operandDriver);
        }
    }

    /**
     * Constant or runtime-constant text a comparison reads as a TIMESTAMP of its operand's type, read once, see
     * {@link TextInstant}.
     */
    private static final class TimestampTextFunction extends TimestampFunction implements RuntimeConstFunction {
        private final Function arg;
        private final TextInstant instant;

        private TimestampTextFunction(Function arg, int type, TextInstant instant) {
            super(type);
            this.arg = arg;
            this.instant = instant;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public long getTimestamp(Record rec) {
            return instant.getValue();
        }

        @Override
        public long getTimestampCeil(long timestamp) {
            return instant.ceil;
        }

        @Override
        public boolean hasCeil() {
            return !instant.isCeil;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            arg.init(symbolTableSource, executionContext);
            if (arg.isRuntimeConstant()) {
                instant.read(null);
            }
        }

        @Override
        public boolean isConstant() {
            return arg.isConstant();
        }

        @Override
        public boolean isRuntimeConstant() {
            return arg.isRuntimeConstant();
        }
    }

    /**
     * The text of a column a comparison reads as a TIMESTAMP of its operand's type, read on every row, see
     * {@link TextInstant}.
     */
    private static final class TimestampRowTextFunction extends TimestampFunction implements UnaryFunction {
        private final Function arg;
        private final TextInstant instant;

        private TimestampRowTextFunction(Function arg, int type, TextInstant instant) {
            super(type);
            this.arg = arg;
            this.instant = instant;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public long getTimestamp(Record rec) {
            instant.read(rec);
            return instant.getValue();
        }

        @Override
        public long getTimestampCeil(long timestamp) {
            return instant.ceil;
        }

        @Override
        public boolean hasCeil() {
            return !instant.isCeil;
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg);
        }
    }

    static {
        final String textLetters = "SØK";
        for (int text = 0; text < textLetters.length(); text++) {
            for (int target = 0; target < 2; target++) {
                final boolean isDate = target == 0;
                final String name = isDate ? "date_text" : "timestamp_text";
                final String arguments = "(" + textLetters.charAt(text) + (isDate ? 'm' : 'n') + ')';
                if (text < 2) {
                    CONVERSIONS.extendAndSet(conversionIndex(text, target, 0), descriptor(name + arguments, isDate, null));
                }
                for (TemporalReading reading : TemporalReading.values()) {
                    CONVERSIONS.extendAndSet(conversionIndex(text, target, reading.ordinal() + 1),
                            descriptor(name + '_' + reading.name().toLowerCase(Locale.ROOT) + arguments, isDate, reading));
                }
            }
        }
    }
}
