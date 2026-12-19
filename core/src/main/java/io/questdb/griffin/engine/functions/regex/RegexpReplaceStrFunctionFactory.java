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

package io.questdb.griffin.engine.functions.regex;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FallibleFunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.regex.Matcher;

public class RegexpReplaceStrFunctionFactory implements FallibleFunctionFactory {
    private static final String SIGNATURE = "regexp_replace(SSS)";

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        validateBoundInputs(args.getQuick(1), argPositions.getQuick(1), args.getQuick(2), argPositions.getQuick(2));
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.STRING;
    }

    @Override
    public Constness getConstness() {
        return Constness.ROW;
    }

    @Override
    public String getSignature() {
        return SIGNATURE;
    }

    @Override
    public boolean isNullPropagating() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final Function pattern = args.getQuick(1);
        final int patternPos = argPositions.getQuick(1);
        final Function replacement = args.getQuick(2);
        final int replacementPos = argPositions.getQuick(2);
        validateInputs(pattern, patternPos, replacement, replacementPos);

        final Function value = args.getQuick(0);
        final int maxLength = configuration.getStrFunctionMaxBufferLength();
        return new RegexpReplaceStrFunction(value, pattern, patternPos, replacement, maxLength, position);
    }

    protected void validateBoundInputs(BoundExpression pattern, int patternPos, BoundExpression replacement, int replacementPos) throws SqlException {
        if (!pattern.isConstantOrRuntimeConstant()) {
            throw SqlException.$(patternPos, "not implemented: dynamic pattern would be very slow to execute");
        }
        if (!replacement.isConstantOrRuntimeConstant()) {
            throw SqlException.$(replacementPos, "not implemented: dynamic replacement would be very slow to execute");
        }
    }

    protected void validateInputs(Function pattern, int patternPos, Function replacement, int replacementPos) throws SqlException {
        if (!pattern.isConstant() && !pattern.isRuntimeConstant()) {
            throw SqlException.$(patternPos, "not implemented: dynamic pattern would be very slow to execute");
        }
        if (!replacement.isConstant() && !replacement.isRuntimeConstant()) {
            throw SqlException.$(replacementPos, "not implemented: dynamic replacement would be slow to execute");
        }
    }

    public static final class Replacement {
        private final int functionPos;
        private final int maxLength;
        private final StringBuilderSink sinkA = new StringBuilderSink();
        private final StringBuilderSink sinkB = new StringBuilderSink();
        private Matcher matcher;
        private String replacementStr;

        public Replacement(int maxLength, int functionPos) {
            this.functionPos = functionPos;
            this.maxLength = maxLength;
        }

        public boolean isActive() {
            return matcher != null && replacementStr != null;
        }

        public void of(Matcher matcher, CharSequence replacement) {
            this.matcher = matcher;
            this.replacementStr = replacement == null ? null : replacement.toString();
        }

        public CharSequence replace(CharSequence cs, boolean secondary) {
            if (cs == null) {
                return null;
            }

            final StringBuilderSink sink = secondary ? sinkB : sinkA;
            matcher.reset(cs);
            sink.clear();

            try {
                boolean result = matcher.find();
                if (!result) {
                    sink.buffer.append(cs);
                } else {
                    do {
                        if (sink.length() > maxLength) {
                            throw CairoException.nonCritical()
                                    .put("breached memory limit set for ").put(SIGNATURE)
                                    .put(" [maxLength=").put(maxLength).put(']');
                        }
                        matcher.appendReplacement(sink.buffer, replacementStr);
                        result = matcher.find();
                    } while (result);
                    matcher.appendTail(sink.buffer);
                }
                return sink;
            } catch (CairoException e) {
                throw e;
            } catch (Throwable e) {
                throw CairoException.nonCritical()
                        .put("regexp_replace failed [position=").put(functionPos)
                        .put(", ex=").put(e.getMessage())
                        .put(']');
            }
        }
    }

    protected static class RegexpReplaceStrFunction extends StrFunction implements TernaryFunction {
        private final Replacement output;
        private final Function pattern;
        private final int patternPos;
        private final Function replacement;
        private final Function value;

        public RegexpReplaceStrFunction(
                Function value,
                Function pattern,
                int patternPos,
                Function replacement,
                int maxLength,
                int functionPos
        ) {
            this.value = value;
            this.pattern = pattern;
            this.patternPos = patternPos;
            this.replacement = replacement;
            this.output = new Replacement(maxLength, functionPos);
        }

        @Override
        public Function getCenter() {
            return pattern;
        }

        @Override
        public Function getLeft() {
            return value;
        }

        @Override
        public Function getRight() {
            return replacement;
        }

        @Override
        public int getOwnComplexity() {
            return COMPLEXITY_REGEX;
        }

        @Override
        public CharSequence getStrA(Record rec) {
            return output.isActive() ? output.replace(value.getStrA(rec), false) : null;
        }

        @Override
        public CharSequence getStrB(Record rec) {
            return output.isActive() ? output.replace(value.getStrA(rec), true) : null;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            TernaryFunction.super.init(symbolTableSource, executionContext);
            output.of(RegexUtils.createMatcher(pattern, patternPos), replacement.getStrA(null));
        }

        @Override
        public boolean isConstant() {
            return false;
        }

        @Override
        public boolean isRuntimeConstant() {
            return false;
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("regexp_replace(").val(value).val(',').val(pattern).val(',').val(replacement).val(')');
        }
    }

    private static class StringBuilderSink implements CharSequence {
        private final StringBuilder buffer = new StringBuilder();

        @Override
        public char charAt(int index) {
            return buffer.charAt(index);
        }

        public void clear() {
            buffer.setLength(0);
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof CharSequence && Chars.equals(buffer, (CharSequence) obj);
        }

        @Override
        public int hashCode() {
            return Chars.hashCode(buffer);
        }

        @Override
        public int length() {
            return buffer.length();
        }

        @Override
        public @NotNull CharSequence subSequence(int lo, int hi) {
            return buffer.subSequence(lo, hi);
        }

        @Override
        public @NotNull String toString() {
            return buffer.toString();
        }
    }
}
