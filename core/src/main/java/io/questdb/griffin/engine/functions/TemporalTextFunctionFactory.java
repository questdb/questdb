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
import io.questdb.cairo.MillisTimestampDriver;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TemporalReading;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

import java.util.Locale;

/**
 * The conversion of runtime-constant text that a TIMESTAMP or DATE parameter receives, so the text parses once per
 * cursor rather than on every row, and of constant text a rewrite substitutes into a comparison with a TIMESTAMP or
 * DATE operand, which the binder did not bring to the operand's precision as it brings a literal.
 * {@link io.questdb.griffin.FunctionResolver#conversionOf} decides it, and the bound tree records it as a call of one of
 * the descriptors {@link #of} gives over the text and the type the parameter receives the text as, see
 * {@link io.questdb.griffin.plan.logical.FunctionExpression#ofConversion}. The cache does not register the factory, so
 * SQL cannot call it. Each descriptor declares the type of the text it converts, STRING or VARCHAR, and whether it
 * converts to DATE or to a TIMESTAMP.
 * <p>
 * Text that a comparison compares with a TIMESTAMP or DATE operand converts at the operand's type and reads as the
 * comparison declares, see {@link TemporalReading}: it parses by the rule a text literal in the comparison parses by, at
 * the precision it spells, which may be finer than the operand's, see {@link ComparedInstant#ofText}, so a bare number
 * reads as a year, as the literal does, never as an epoch number. A {@link TemporalReading#CEIL} conversion reads the
 * first operand value not before it, any other the last one not after it, and an {@link TemporalReading#EXACT} or
 * {@link TemporalReading#SYMMETRIC} conversion reads the first one as its ceiling, see
 * {@link Function#getTimestampCeil}. A value of the operand's type therefore never fails
 * for lying outside another precision's range. Any other text converts to the type its parameter says. The function of
 * a conversion is neither the text itself nor keeps its order, so its call declares no order facts.
 * <p>
 * Each conversion has a policy variant, see {@link FunctionFactory#getPolicyVariant}, which an EXPIRE ROWS policy
 * records in its place, see {@link io.questdb.griffin.FunctionResolver#convertPolicyText}: it reads the text as the
 * conversion does, and text the conversion rejects as NULL text. The variant of a conversion that no comparison reads
 * converts through {@link PolicyTextFunctionFactory}, whose parse is the one the text's getter runs, as the
 * conversion's own is.
 */
public final class TemporalTextFunctionFactory implements FunctionFactory {
    // [text: STRING, VARCHAR][target: DATE, TIMESTAMP][reading: none, then by ordinal]
    private static final FunctionFactoryDescriptor[][][] CONVERSIONS = new FunctionFactoryDescriptor[2][2][TemporalReading.values().length + 1];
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
     */
    public static Function convert(FunctionFactoryDescriptor conversion, Function text, int type, int position) {
        return ((TemporalTextFunctionFactory) conversion.getFactory()).convert(text, type, position);
    }

    /**
     * The conversion of text of {@code textType}, STRING or VARCHAR, that a parameter receives as {@code type}, DATE or
     * a TIMESTAMP, and a comparison reads as {@code reading} says, or null when no comparison reads it.
     */
    public static FunctionFactoryDescriptor of(int textType, int type, @Nullable TemporalReading reading) {
        assert ColumnType.isVarcharOrString(textType) && (type == ColumnType.DATE || ColumnType.isTimestamp(type)) : "temporal text expected";
        return CONVERSIONS[textType == ColumnType.STRING ? 0 : 1][type == ColumnType.DATE ? 0 : 1][reading == null ? 0 : reading.ordinal() + 1];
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
     * The conversion of runtime-constant text is itself runtime constant.
     */
    @Override
    public boolean isRuntimeConstant() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        return convert(args.getQuick(0), args.getQuick(1).getType(), argPositions.getQuick(0));
    }

    private static FunctionFactoryDescriptor descriptor(String signature, boolean isDate, @Nullable TemporalReading reading) {
        try {
            return new FunctionFactoryDescriptor(new TemporalTextFunctionFactory(signature, isDate, reading, false));
        } catch (SqlException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private Function convert(Function text, int type, int position) {
        assert ColumnType.isVarcharOrString(text.getType()) && (text.isRuntimeConstant() || reading != null && text.isConstant())
                : "runtime-constant text, or constant text a comparison reads, expected";
        assert (type == ColumnType.DATE) == isDate : "conversion to another type";
        if (reading == null) {
            return isLenient ? PolicyTextFunctionFactory.convert(text, type) : RuntimeConstFunction.wrapTemporalText(text, type, position);
        }
        return type == ColumnType.DATE ? new DateTextFunction(text, position, reading, isLenient)
                : new TimestampTextFunction(text, type, position, reading, isLenient);
    }

    /**
     * Text a comparison reads as a DATE, see {@link TextInstant}.
     */
    private static final class DateTextFunction extends DateFunction implements RuntimeConstFunction {
        private final Function arg;
        private final TextInstant instant;

        private DateTextFunction(Function arg, int position, TemporalReading reading, boolean isLenient) {
            this.arg = arg;
            this.instant = new TextInstant(MillisTimestampDriver.INSTANCE, ColumnType.DATE, position, reading, isLenient);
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
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            arg.init(symbolTableSource, executionContext);
            instant.read(arg);
        }
    }

    /**
     * The instant runtime-constant text a comparison compares with a TIMESTAMP or DATE operand spells, at the
     * operand's precision, read once per cursor by the rule a text literal in the comparison reads by, see
     * {@link ComparedInstant}. Text that spells no instant the operand can hold fails with {@code inconvertible value} at
     * the text's position, naming the operand's type, or, as a policy variant reads it, reads as NULL text.
     */
    private static final class TextInstant {
        private final ComparedInstant instant = new ComparedInstant();
        private final boolean isCeil;
        private final boolean isLenient;
        private final TimestampDriver operandDriver;
        private final int operandType;
        private final int position;
        private long ceil;
        private long floor;

        private TextInstant(TimestampDriver operandDriver, int operandType, int position, TemporalReading reading, boolean isLenient) {
            this.operandDriver = operandDriver;
            this.operandType = operandType;
            this.position = position;
            this.isCeil = reading == TemporalReading.CEIL;
            this.isLenient = isLenient;
        }

        /**
         * The value the comparison reads: the first operand value not before the instant for a CEIL reading, otherwise
         * the last one not after it.
         */
        private long getValue() {
            return isCeil ? ceil : floor;
        }

        private void read(Function text) {
            final CharSequence value = text.getStrA(null);
            try {
                instant.ofText(operandDriver, value);
                ceil = instant.getCeil(operandDriver);
                floor = instant.getFloor(operandDriver);
            } catch (NumericException | ImplicitCastException e) {
                if (!isLenient) {
                    throw ImplicitCastException.inconvertibleValue(value, text.getType(), operandType).position(position);
                }
                ceil = floor = Numbers.LONG_NULL;
            }
        }
    }

    /**
     * Text a comparison reads as a TIMESTAMP of its operand's type, see {@link TextInstant}.
     */
    private static final class TimestampTextFunction extends TimestampFunction implements RuntimeConstFunction {
        private final Function arg;
        private final TextInstant instant;

        private TimestampTextFunction(Function arg, int type, int position, TemporalReading reading, boolean isLenient) {
            super(type);
            this.arg = arg;
            this.instant = new TextInstant(timestampDriver, type, position, reading, isLenient);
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
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            arg.init(symbolTableSource, executionContext);
            instant.read(arg);
        }
    }

    static {
        final String[] texts = {"S", "Ø"};
        final String[] targets = {"date_text", "timestamp_text"};
        final String[] typeLetters = {"m", "n"};
        final TemporalReading[] readings = TemporalReading.values();
        for (int text = 0; text < 2; text++) {
            for (int target = 0; target < 2; target++) {
                final String arguments = '(' + texts[text] + typeLetters[target] + ')';
                CONVERSIONS[text][target][0] = descriptor(targets[target] + arguments, target == 0, null);
                for (TemporalReading reading : readings) {
                    CONVERSIONS[text][target][reading.ordinal() + 1] = descriptor(targets[target] + '_' + reading.name().toLowerCase(Locale.ROOT) + arguments, target == 0, reading);
                }
            }
        }
    }
}
