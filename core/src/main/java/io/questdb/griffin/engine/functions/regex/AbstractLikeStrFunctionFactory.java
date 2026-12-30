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
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.NegatableBooleanFunction;
import io.questdb.griffin.engine.functions.NullRejectingFunctionFactory;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.eq.EqStrFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

public abstract class AbstractLikeStrFunctionFactory implements NullRejectingFunctionFactory {

    public static String escapeSpecialChars(CharSequence pattern, CharSequence prev) throws SqlException {
        int len = pattern.length();

        StringSink sink = Misc.getThreadLocalSink();
        for (int i = 0; i < len; i++) {
            char c = pattern.charAt(i);
            if (c == '_') {
                sink.put('.');
            } else if (c == '%') {
                sink.put(".*?");
            } else if ("[](){}.*+?$^|#".indexOf(c) != -1) {
                sink.put("\\");
                sink.put(c);
            } else if (c == '\\') {
                i++;
                if (i >= len) {
                    throw SqlException.parserErr(i - 1, pattern, "LIKE pattern must not end with escape character");
                }
                c = pattern.charAt(i);
                if ("[](){}.*+?$^|#\\".indexOf(c) != -1) {
                    sink.put("\\");
                    sink.put(c);
                } else {
                    sink.put(c);
                }
            } else {
                sink.put(c);
            }
        }

        if (Chars.equalsNc(sink, prev)) {
            return null;
        }
        return Chars.toString(sink);
    }

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        return bindLikeCall(position, args, argPositions, bindContext);
    }

    @Override
    public PatternMatch getPatternMatch() {
        return PatternMatch.LIKE;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.BOOLEAN;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final Function value = args.getQuick(0);
        final Function pattern = args.getQuick(1);

        if (!isMatchingPattern(pattern, argPositions)) {
            CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, args));
            return BooleanConstant.FALSE;
        }

        if (pattern.isConstant()) {
            final CharSequence likeSeq = pattern.getStrA(null);
            final LikeShape shape = likeShape(likeSeq);
            switch (shape) {
                case NOT_NULL -> {
                    final NegatableBooleanFunction notNullFunc = new EqStrFunctionFactory.NullCheckFunc(value);
                    notNullFunc.setNegated();
                    Misc.free(pattern);
                    return notNullFunc;
                }
                case SUFFIX -> {
                    final String patternStr = likeLiteral(likeSeq, shape);
                    Misc.free(pattern);
                    if (isCaseInsensitive()) {
                        return new ConstIEndsWithStrFunction(value, patternStr);
                    } else {
                        return new ConstEndsWithStrFunction(value, patternStr);
                    }
                }
                case PREFIX -> {
                    final String patternStr = likeLiteral(likeSeq, shape);
                    Misc.free(pattern);
                    if (isCaseInsensitive()) {
                        return new ConstIStartsWithStrFunction(value, patternStr);
                    } else {
                        return new ConstStartsWithStrFunction(value, patternStr);
                    }
                }
                case CONTAINS -> {
                    final String patternStr = likeLiteral(likeSeq, shape);
                    Misc.free(pattern);
                    if (isCaseInsensitive()) {
                        return new ConstIContainsStrFunction(value, patternStr);
                    } else {
                        return new ConstContainsStrFunction(value, patternStr);
                    }
                }
                // a NULL or empty pattern matches no row, see isMatchingPattern
                default -> {
                    assert shape == LikeShape.REGEX : shape;
                }
            }

            String p = escapeSpecialChars(likeSeq, null);
            assert p != null;
            final Function result = new ConstLikeStrFunction(
                    value,
                    RegexUtils.likeMatcher(p, isCaseInsensitive())
            );
            Misc.free(pattern);
            return result;
        }

        // bind variable
        return new BindLikeStrFunction(value, pattern, isCaseInsensitive());
    }

    /**
     * The literal that a {@link LikeShape#PREFIX}, {@link LikeShape#SUFFIX} or {@link LikeShape#CONTAINS} pattern
     * matches: the pattern without its wildcards.
     */
    public static String likeLiteral(CharSequence pattern, LikeShape shape) {
        final int len = pattern.length();
        return switch (shape) {
            case PREFIX -> pattern.subSequence(0, len - 1).toString();
            case SUFFIX -> pattern.subSequence(1, len).toString();
            case CONTAINS -> pattern.subSequence(1, len - 1).toString();
            default -> throw new IllegalArgumentException(shape.name());
        };
    }

    /**
     * The shape of a constant LIKE pattern, which picks how a LIKE over it matches, see {@link LikeShape}.
     */
    public static LikeShape likeShape(@Nullable CharSequence pattern) {
        if (pattern == null || pattern.isEmpty()) {
            return LikeShape.NONE;
        }
        if (countChar(pattern, '_') == 0 && countChar(pattern, '\\') == 0) {
            final int len = pattern.length();
            final int anyCount = countChar(pattern, '%');
            if (anyCount == 1) {
                if (len == 1) {
                    return LikeShape.NOT_NULL;
                }
                if (pattern.charAt(0) == '%') {
                    return LikeShape.SUFFIX;
                }
                if (pattern.charAt(len - 1) == '%') {
                    return LikeShape.PREFIX;
                }
            } else if (anyCount == 2) {
                if (len == 2) {
                    return LikeShape.NOT_NULL;
                }
                if (pattern.charAt(0) == '%' && pattern.charAt(len - 1) == '%') {
                    return LikeShape.CONTAINS;
                }
            }
        }
        return LikeShape.REGEX;
    }

    static @Nullable BoundExpression bindLikeCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            BindCallContext bindContext
    ) throws SqlException {
        final BoundExpression pattern = args.getQuick(1);
        if (pattern instanceof ConstantExpression constant) {
            final CharSequence likeSeq = constant.getStr();
            if (likeSeq == null || likeSeq.isEmpty()) {
                return bindContext.nextConstant().ofBoolean(false, position);
            }
            if (countChar(likeSeq, '\\') > 0) {
                escapeSpecialChars(likeSeq, null);
            }
            return null;
        }
        if (pattern.isRuntimeConstant()) {
            return null;
        }
        throw SqlException.$(argPositions.getQuick(1), "use constant or bind variable");
    }

    public static int countChar(@NotNull CharSequence seq, char c) {
        int count = 0;
        for (int i = 0, n = seq.length(); i < n; i++) {
            if (seq.charAt(i) == c) {
                count++;
            }
        }
        return count;
    }

    /**
     * Whether a LIKE over this pattern needs a matcher: false for a constant NULL or empty pattern, which matches
     * nothing. Raises the error for a pattern that is neither constant nor a bind variable.
     */
    static boolean isMatchingPattern(Function pattern, IntList argPositions) throws SqlException {
        if (pattern.isConstant()) {
            final CharSequence likeSeq = pattern.getStrA(null);
            return likeSeq != null && !likeSeq.isEmpty();
        }
        if (pattern.isRuntimeConstant()) {
            return true;
        }
        throw SqlException.$(argPositions.getQuick(1), "use constant or bind variable");
    }

    protected abstract boolean isCaseInsensitive();

    /**
     * How a LIKE over a constant pattern matches, see {@link #likeShape}.
     */
    public enum LikeShape {
        /**
         * A NULL or empty pattern, which matches no row.
         */
        NONE,
        /**
         * '%' or '%%', which matches every value that is not NULL.
         */
        NOT_NULL,
        /**
         * A literal followed by '%'.
         */
        PREFIX,
        /**
         * '%' followed by a literal.
         */
        SUFFIX,
        /**
         * A literal between two '%'.
         */
        CONTAINS,
        /**
         * Any other pattern, which matches through its regular expression, see {@link #escapeSpecialChars}.
         */
        REGEX
    }

    static class BindLikeStrFunction extends BooleanFunction implements BinaryFunction {
        private final boolean caseInsensitive;
        private final Function pattern;
        private final Function value;
        private String lastPattern = null;
        private Matcher matcher;

        public BindLikeStrFunction(Function value, Function pattern, boolean caseInsensitive) {
            this.value = value;
            this.pattern = pattern;
            this.caseInsensitive = caseInsensitive;
        }

        @Override
        public boolean getBool(Record rec) {
            if (matcher != null) {
                CharSequence cs = value.getStrA(rec);
                return cs != null && matcher.reset(cs).matches();
            }
            return false;
        }

        @Override
        public int getOwnComplexity() {
            return COMPLEXITY_REGEX;
        }

        @Override
        public Function getLeft() {
            return value;
        }

        @Override
        public Function getRight() {
            return pattern;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            BinaryFunction.super.init(symbolTableSource, executionContext);
            // this is bind variable, we can use it as constant
            final CharSequence patternValue = pattern.getStrA(null);
            if (patternValue != null && patternValue.length() > 0) {
                String p = escapeSpecialChars(patternValue, lastPattern);
                if (p != null) {
                    int flags = Pattern.DOTALL;
                    if (caseInsensitive) {
                        flags |= Pattern.CASE_INSENSITIVE;
                        p = p.toLowerCase();
                    }
                    matcher = Pattern.compile(p, flags).matcher("");
                    lastPattern = p;
                }
            } else {
                lastPattern = null;
                matcher = null;
            }
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(value);
            // impl is regex
            sink.val(" ~ ");
            sink.val(pattern);
            if (!caseInsensitive) {
                sink.val(" [case-sensitive]");
            }
        }
    }

    private static class ConstContainsStrFunction extends BooleanFunction implements UnaryFunction {
        private final String pattern;
        private final Function value;

        public ConstContainsStrFunction(Function value, String pattern) {
            this.value = value;
            this.pattern = pattern;
        }

        @Override
        public Function getArg() {
            return value;
        }

        @Override
        public boolean getBool(Record rec) {
            CharSequence cs = value.getStrA(rec);
            if (cs == null) {
                return false;
            }
            return Chars.contains(cs, pattern);
        }

        @Override
        public int getOwnComplexity() {
            return COMPLEXITY_STRING_OP;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(value);
            sink.val(" like ");
            sink.val('%');
            sink.val(pattern);
            sink.val('%');
        }
    }

    private static class ConstEndsWithStrFunction extends BooleanFunction implements UnaryFunction {
        private final String pattern;
        private final Function value;

        public ConstEndsWithStrFunction(Function value, String pattern) {
            this.value = value;
            this.pattern = pattern;
        }

        @Override
        public Function getArg() {
            return value;
        }

        @Override
        public boolean getBool(Record rec) {
            CharSequence cs = value.getStrA(rec);
            return Chars.endsWith(cs, pattern);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(value);
            sink.val(" like ");
            sink.val('%');
            sink.val(pattern);
        }
    }

    static class ConstIContainsStrFunction extends BooleanFunction implements UnaryFunction {
        private final String pattern;
        private final Function value;

        public ConstIContainsStrFunction(Function value, String pattern) {
            this.value = value;
            this.pattern = pattern.toLowerCase();
        }

        @Override
        public Function getArg() {
            return value;
        }

        @Override
        public boolean getBool(Record rec) {
            CharSequence cs = value.getStrA(rec);
            if (cs == null) {
                return false;
            }
            return Chars.containsLowerCase(cs, pattern);
        }

        @Override
        public int getOwnComplexity() {
            return COMPLEXITY_STRING_OP;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(value);
            sink.val(" ilike ");
            sink.val('%');
            sink.val(pattern);
            sink.val('%');
        }
    }

    static class ConstIEndsWithStrFunction extends BooleanFunction implements UnaryFunction {
        private final String pattern;
        private final Function value;

        public ConstIEndsWithStrFunction(Function value, String pattern) {
            this.value = value;
            this.pattern = pattern.toLowerCase();
        }

        @Override
        public Function getArg() {
            return value;
        }

        @Override
        public boolean getBool(Record rec) {
            CharSequence cs = value.getStrA(rec);
            return Chars.endsWithLowerCase(cs, pattern);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(value);
            sink.val(" ilike ");
            sink.val('%');
            sink.val(pattern);
        }
    }

    static class ConstIStartsWithStrFunction extends BooleanFunction implements UnaryFunction {
        private final String pattern;
        private final Function value;

        public ConstIStartsWithStrFunction(Function value, String pattern) {
            this.value = value;
            this.pattern = pattern.toLowerCase();
        }

        @Override
        public Function getArg() {
            return value;
        }

        @Override
        public boolean getBool(Record rec) {
            CharSequence cs = value.getStrA(rec);
            return Chars.startsWithLowerCase(cs, pattern);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(value);
            sink.val(" ilike ");
            sink.val(pattern);
            sink.val('%');
        }
    }

    static class ConstLikeStrFunction extends BooleanFunction implements UnaryFunction {
        private final Matcher matcher;
        private final Function value;

        public ConstLikeStrFunction(Function value, Matcher matcher) {
            this.value = value;
            this.matcher = matcher;
        }

        @Override
        public Function getArg() {
            return value;
        }

        @Override
        public int getOwnComplexity() {
            return COMPLEXITY_REGEX;
        }

        @Override
        public boolean getBool(Record rec) {
            CharSequence cs = value.getStrA(rec);
            return cs != null && matcher.reset(cs).matches();
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(value);
            // impl is regex
            sink.val(" ~ ");
            sink.val(matcher.pattern().toString());
            if ((matcher.pattern().flags() & Pattern.CASE_INSENSITIVE) != 0) {
                sink.val(" [case-sensitive]");
            }
        }
    }

    private static class ConstStartsWithStrFunction extends BooleanFunction implements UnaryFunction {
        private final String pattern;
        private final Function value;

        public ConstStartsWithStrFunction(Function value, String pattern) {
            this.value = value;
            this.pattern = pattern;
        }

        @Override
        public Function getArg() {
            return value;
        }

        @Override
        public boolean getBool(Record rec) {
            CharSequence cs = value.getStrA(rec);
            return Chars.startsWith(cs, pattern);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(value);
            sink.val(" like ");
            sink.val(pattern);
            sink.val('%');
        }
    }
}
