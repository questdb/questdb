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
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;

/**
 * The conversion of runtime-constant text that a TIMESTAMP or DATE parameter receives, so the text parses once per
 * cursor rather than on every row. {@link io.questdb.griffin.FunctionResolver#convertTemporalText} decides and
 * performs it, and the bound tree records it as a call of one of these descriptors over the text and the type the
 * parameter receives the text as. The cache does not register the factory, so SQL cannot call it.
 * <p>
 * {@link #TIMESTAMP_TEXT_CEIL} and {@link #TIMESTAMP_TEXT_FLOOR} convert text that a comparison reads at the precision
 * of its TIMESTAMP operand, rounded up or down, see {@link RuntimeConstFunction.TimestampTextRuntimeConstFunction};
 * {@link #DATE_TEXT} and {@link #TIMESTAMP_TEXT} convert any other such text. The function of a conversion is neither
 * the text itself nor keeps its order, so its call declares no order facts.
 * <p>
 * Each conversion has a policy variant, see {@link FunctionFactory#getPolicyVariant}, which an EXPIRE ROWS policy
 * records in its place, see {@link io.questdb.griffin.FunctionResolver#convertPolicyText}: it reads the text as the
 * conversion does, and text the conversion rejects as NULL text. The variant of {@link #DATE_TEXT} and
 * {@link #TIMESTAMP_TEXT} converts through {@link PolicyTextFunctionFactory}, whose parse is the one the text's getter
 * runs, as the conversion's own is.
 */
public final class TemporalTextFunctionFactory implements FunctionFactory {
    public static final FunctionFactoryDescriptor DATE_TEXT = descriptor("date_text(Sm)", false, false);
    public static final FunctionFactoryDescriptor TIMESTAMP_TEXT = descriptor("timestamp_text(Sn)", false, false);
    public static final FunctionFactoryDescriptor TIMESTAMP_TEXT_CEIL = descriptor("timestamp_text_ceil(Sn)", true, true);
    public static final FunctionFactoryDescriptor TIMESTAMP_TEXT_FLOOR = descriptor("timestamp_text_floor(Sn)", true, false);
    private final boolean isCompared;
    private final boolean isLenient;
    private final boolean isRoundedUp;
    private final String signature;

    private TemporalTextFunctionFactory(String signature, boolean isCompared, boolean isRoundedUp, boolean isLenient) {
        this.signature = signature;
        this.isCompared = isCompared;
        this.isRoundedUp = isRoundedUp;
        this.isLenient = isLenient;
    }

    /**
     * Builds the function of the conversion over the text: it reads the text as a value of {@code type} and fails at
     * {@code position} for text that spells none, or, as a policy variant, reads such text as NULL text.
     */
    public static Function convert(FunctionFactoryDescriptor conversion, Function text, int type, int position) {
        return ((TemporalTextFunctionFactory) conversion.getFactory()).convert(text, type, position);
    }

    /**
     * The conversion of text that a parameter receives as {@code type}, which a comparison with a TIMESTAMP operand of
     * {@code comparedType} rounds as {@code isRoundedUp} says, see {@link FunctionFactory#isTimestampRoundedUp}.
     */
    public static FunctionFactoryDescriptor of(int type, int comparedType, boolean isRoundedUp) {
        if (ColumnType.isTimestamp(type) && type == comparedType) {
            return isRoundedUp ? TIMESTAMP_TEXT_CEIL : TIMESTAMP_TEXT_FLOOR;
        }
        return type == ColumnType.DATE ? DATE_TEXT : TIMESTAMP_TEXT;
    }

    /**
     * The text a bound conversion converts, null for any other expression.
     */
    public static BoundExpression textOf(BoundExpression expression) {
        return expression instanceof FunctionExpression call && call.getOverload().getFactory() instanceof TemporalTextFunctionFactory
                ? call.argumentAt(0) : null;
    }

    @Override
    public FunctionFactory getPolicyVariant() {
        return isLenient ? this : new TemporalTextFunctionFactory(signature, isCompared, isRoundedUp, true);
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

    private static FunctionFactoryDescriptor descriptor(String signature, boolean isCompared, boolean isRoundedUp) {
        try {
            return new FunctionFactoryDescriptor(new TemporalTextFunctionFactory(signature, isCompared, isRoundedUp, false));
        } catch (SqlException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private Function convert(Function text, int type, int position) {
        if (isCompared) {
            return RuntimeConstFunction.wrapTimestampText(text, type, position, isRoundedUp, isLenient);
        }
        return isLenient ? PolicyTextFunctionFactory.convert(text, type) : RuntimeConstFunction.wrapTemporalText(text, type, position);
    }
}
