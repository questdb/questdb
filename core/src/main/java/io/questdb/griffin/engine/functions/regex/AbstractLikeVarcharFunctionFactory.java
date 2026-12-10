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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.NegatableBooleanFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.eq.EqVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.str.StartsWithVarcharFunctionFactory;
import io.questdb.std.*;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;

import java.util.Arrays;
import java.util.regex.Pattern;

import static io.questdb.griffin.engine.functions.regex.AbstractLikeStrFunctionFactory.countChar;
import static io.questdb.griffin.engine.functions.regex.AbstractLikeStrFunctionFactory.escapeSpecialChars;

public abstract class AbstractLikeVarcharFunctionFactory implements FunctionFactory {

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

        if (pattern.isConstant()) {
            final CharSequence likeSeq = pattern.getStrA(null);
            int len;
            if (likeSeq != null && (len = likeSeq.length()) > 0) {
                if (countChar(likeSeq, '_') == 0 && countChar(likeSeq, '\\') == 0) {
                    final int anyCount = countChar(likeSeq, '%');
                    if (anyCount == 1) {
                        if (len == 1) {
                            // LIKE '%' case
                            final NegatableBooleanFunction notNullFunc = new EqVarcharFunctionFactory.NullCheckFunc(value);
                            notNullFunc.setNegated();
                            Misc.free(pattern);
                            return notNullFunc;
                        } else if (likeSeq.charAt(0) == '%') {
                            // LIKE/ILIKE '%abc' case
                            final CharSequence subPattern = likeSeq.subSequence(1, len);
                            Misc.free(pattern);
                            if (isCaseInsensitive()) {
                                if (Chars.isAscii(subPattern)) {
                                    return new ConstIEndsWithAsciiFunction(value, subPattern);
                                } else {
                                    return new AbstractLikeStrFunctionFactory.ConstIEndsWithStrFunction(value, subPattern.toString());
                                }
                            } else {
                                return new ConstEndsWithVarcharFunction(value, subPattern);
                            }
                        } else if (likeSeq.charAt(len - 1) == '%') {
                            // LIKE/ILIKE 'abc%' case
                            final CharSequence subPattern = likeSeq.subSequence(0, len - 1);
                            Misc.free(pattern);
                            if (isCaseInsensitive()) {
                                if (Chars.isAscii(subPattern)) {
                                    return new ConstIStartsWithAsciiFunction(value, subPattern);
                                } else {
                                    return new AbstractLikeStrFunctionFactory.ConstIStartsWithStrFunction(value, subPattern.toString());
                                }
                            } else {
                                return new ConstStartsWithVarcharFunction(value, subPattern);
                            }
                        }
                    } else if (anyCount == 2) {
                        if (len == 2) {
                            // LIKE '%%' case
                            final NegatableBooleanFunction notNullFunc = new EqVarcharFunctionFactory.NullCheckFunc(value);
                            notNullFunc.setNegated();
                            Misc.free(pattern);
                            return notNullFunc;
                        } else if (likeSeq.charAt(0) == '%' && likeSeq.charAt(len - 1) == '%') {
                            // LIKE/ILIKE '%abc%' case
                            final CharSequence subPattern = likeSeq.subSequence(1, len - 1);
                            Misc.free(pattern);
                            if (isCaseInsensitive()) {
                                if (Chars.isAscii(subPattern)) {
                                    return new ConstIContainsAsciiFunction(value, subPattern);
                                } else {
                                    return new AbstractLikeStrFunctionFactory.ConstIContainsStrFunction(value, subPattern.toString());
                                }
                            } else {
                                Utf8String u8subPattern = new Utf8String(subPattern);
                                if (u8subPattern.size() == 1) {
                                    return new ConstContainsByteVarcharFunction(value, u8subPattern);
                                }
                                if (u8subPattern.size() <= ConstContainsSwarVarcharFunction.MAX_SIZE) {
                                    return new ConstContainsSwarVarcharFunction(value, u8subPattern);
                                }
                                return new ConstContainsVarcharFunction(value, u8subPattern);
                            }
                        }
                    }
                }

                String p = escapeSpecialChars(likeSeq, null);
                assert p != null;
                int flags = Pattern.DOTALL;
                if (isCaseInsensitive()) {
                    flags |= Pattern.CASE_INSENSITIVE;
                    p = p.toLowerCase();
                }
                final Function result = new AbstractLikeStrFunctionFactory.ConstLikeStrFunction(
                        value,
                        Pattern.compile(p, flags).matcher("")
                );
                Misc.free(pattern);
                return result;
            }
            Misc.freeObjList(args);
            return BooleanConstant.FALSE;
        }

        if (pattern.isRuntimeConstant()) {
            // bind variable
            return new AbstractLikeStrFunctionFactory.BindLikeStrFunction(value, pattern, isCaseInsensitive());
        }

        throw SqlException.$(argPositions.getQuick(1), "use constant or bind variable");
    }

    protected abstract boolean isCaseInsensitive();

    /**
     * Specialized SWAR contains function for single-byte patterns.
     */
    private static class ConstContainsByteVarcharFunction extends BooleanFunction implements UnaryFunction {
        private final Utf8Sequence pattern; // only used in toPlan
        private final byte searchByte;
        private final long searchWord;
        private final Function value;

        public ConstContainsByteVarcharFunction(Function value, Utf8Sequence pattern) {
            assert pattern.size() == 1;
            this.value = value;
            this.pattern = pattern;
            this.searchByte = pattern.byteAt(0);
            this.searchWord = SwarUtils.broadcast(searchByte);
        }

        @Override
        public Function getArg() {
            return value;
        }

        @Override
        public boolean getBool(Record rec) {
            final Utf8Sequence us = value.getVarcharA(rec);
            if (us == null) {
                return false;
            }
            final int size = us.size();
            if (size == 0) {
                return false;
            }
            if (size < 8) {
                return containsShort(us, size);
            }
            final int lastStart = size - 8;
            for (int i = 0; i < lastStart; i += 8) {
                if (SwarUtils.markZeroBytes(us.longAt(i) ^ searchWord) != 0) {
                    return true;
                }
            }
            return SwarUtils.markZeroBytes(us.longAt(lastStart) ^ searchWord) != 0;
        }

        @Override
        public int getComplexity() {
            return Function.addComplexity(COMPLEXITY_STRING_OP, UnaryFunction.super.getComplexity());
        }

        @Override
        public boolean isInfallible() {
            return Function.isInfallibleTextArg(value);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(value);
            sink.val(" like ");
            sink.val('%');
            sink.val(pattern);
            sink.val('%');
        }

        private boolean containsShort(Utf8Sequence us, int size) {
            for (int i = 0; i < size; i++) {
                if (us.byteAt(i) == searchByte) {
                    return true;
                }
            }
            return false;
        }
    }

    /**
     * Optimized variant of {@link ConstContainsVarcharFunction} with SWAR-based contains implementation.
     * Works only for patterns between 2 and 8 bytes in size.
     */
    private static class ConstContainsSwarVarcharFunction extends BooleanFunction implements UnaryFunction {
        // Approximate byte frequency weights (0 = rarest, 255 = most common) for choosing
        // the anchor byte searched by the SWAR scan. Cyrillic UTF-8 lead bytes (0xD0, 0xD1)
        // carry high weights so non-ASCII text still anchors on rarer ASCII or continuation bytes.
        private static final int[] BYTE_FREQ = new int[256];
        private static final int MAX_SIZE = Long.BYTES;
        private final byte anchorByte;
        private final int anchorIdx;
        private final Utf8Sequence pattern; // only used in toPlan
        private final long patternMask;
        private final int patternSize;
        private final long patternWord;
        private final long searchWord;
        private final Function value;

        static {
            Arrays.fill(BYTE_FREQ, 15);
            for (int b = 0x80; b <= 0xBF; b++) {
                BYTE_FREQ[b] = 90;
            }
            BYTE_FREQ[0xD0] = 220;
            BYTE_FREQ[0xD1] = 220;
            for (int b = '0'; b <= '9'; b++) {
                BYTE_FREQ[b] = 100;
            }
            for (int b = 'A'; b <= 'Z'; b++) {
                BYTE_FREQ[b] = 35;
            }
            BYTE_FREQ['A'] = 50;
            BYTE_FREQ['C'] = 45;
            BYTE_FREQ['E'] = 50;
            BYTE_FREQ['I'] = 45;
            BYTE_FREQ['M'] = 40;
            BYTE_FREQ['P'] = 40;
            BYTE_FREQ['R'] = 45;
            BYTE_FREQ['S'] = 50;
            BYTE_FREQ['T'] = 50;
            BYTE_FREQ['G'] = 25;
            BYTE_FREQ['J'] = 15;
            BYTE_FREQ['Q'] = 10;
            BYTE_FREQ['X'] = 15;
            BYTE_FREQ['Z'] = 12;
            BYTE_FREQ['e'] = 250;
            BYTE_FREQ['t'] = 235;
            BYTE_FREQ['a'] = 230;
            BYTE_FREQ['o'] = 225;
            BYTE_FREQ['i'] = 220;
            BYTE_FREQ['n'] = 215;
            BYTE_FREQ['s'] = 210;
            BYTE_FREQ['r'] = 205;
            BYTE_FREQ['h'] = 190;
            BYTE_FREQ['l'] = 175;
            BYTE_FREQ['c'] = 165;
            BYTE_FREQ['d'] = 160;
            BYTE_FREQ['p'] = 155;
            BYTE_FREQ['m'] = 150;
            BYTE_FREQ['u'] = 145;
            BYTE_FREQ['w'] = 135;
            BYTE_FREQ['f'] = 120;
            BYTE_FREQ['g'] = 110;
            BYTE_FREQ['y'] = 110;
            BYTE_FREQ['b'] = 105;
            BYTE_FREQ['v'] = 95;
            BYTE_FREQ['k'] = 85;
            BYTE_FREQ['x'] = 55;
            BYTE_FREQ['j'] = 45;
            BYTE_FREQ['q'] = 35;
            BYTE_FREQ['z'] = 35;
            BYTE_FREQ[' '] = 255;
            BYTE_FREQ['/'] = 240;
            BYTE_FREQ['.'] = 230;
            BYTE_FREQ['-'] = 210;
            BYTE_FREQ['_'] = 195;
            BYTE_FREQ[':'] = 185;
            BYTE_FREQ['='] = 180;
            BYTE_FREQ['&'] = 170;
            BYTE_FREQ['?'] = 165;
            BYTE_FREQ['%'] = 160;
            BYTE_FREQ[','] = 150;
        }

        public ConstContainsSwarVarcharFunction(Function value, Utf8Sequence pattern) {
            assert pattern.size() > 1 && pattern.size() <= MAX_SIZE;
            this.value = value;
            this.patternSize = pattern.size();
            this.patternMask = patternSize == MAX_SIZE ? -1L : (1L << 8 * pattern.size()) - 1L;
            long patternWord = 0;
            int bestAnchorIdx = 0;
            int bestFreq = Integer.MAX_VALUE;
            for (int i = 0, n = pattern.size(); i < n; i++) {
                final byte b = pattern.byteAt(i);
                patternWord |= (long) (b & 0xff) << (8 * i);
                final int freq = BYTE_FREQ[b & 0xff];
                if (freq < bestFreq) {
                    bestFreq = freq;
                    bestAnchorIdx = i;
                }
            }
            this.patternWord = patternWord;
            this.anchorIdx = bestAnchorIdx;
            this.anchorByte = pattern.byteAt(bestAnchorIdx);
            this.searchWord = SwarUtils.broadcast(anchorByte);
            this.pattern = pattern;
        }

        @Override
        public Function getArg() {
            return value;
        }

        @Override
        public boolean getBool(Record rec) {
            final Utf8Sequence us = value.getVarcharA(rec);
            if (us == null) {
                return false;
            }
            final int size = us.size();
            if (size < patternSize) {
                return false;
            }
            if (size < 8) {
                return containsShort(us, size);
            }
            final int lastStart = size - 8;
            final int maxAnchorPos = size - patternSize + anchorIdx;
            int i = anchorIdx;
            for (final int mainLimit = maxAnchorPos - 7; i <= mainLimit; i += 8) {
                long zeroBytesWord = SwarUtils.markZeroBytes(us.longAt(i) ^ searchWord);
                while (zeroBytesWord != 0) {
                    final int start = i + SwarUtils.indexOfFirstMarkedByte(zeroBytesWord) - anchorIdx;
                    final long word = start <= lastStart
                            ? us.longAt(start)
                            : us.longAt(lastStart) >>> ((start - lastStart) << 3);
                    if ((word & patternMask) == patternWord) {
                        return true;
                    }
                    zeroBytesWord &= zeroBytesWord - 1;
                }
            }
            return i <= maxAnchorPos && containsTail(us, i, maxAnchorPos, lastStart);
        }

        @Override
        public int getComplexity() {
            return Function.addComplexity(COMPLEXITY_STRING_OP, UnaryFunction.super.getComplexity());
        }

        @Override
        public boolean isInfallible() {
            return Function.isInfallibleTextArg(value);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(value);
            sink.val(" like ");
            sink.val('%');
            sink.val(pattern);
            sink.val('%');
        }

        private boolean containsShort(Utf8Sequence us, int size) {
            for (int anchorPos = anchorIdx, limit = size - patternSize + anchorIdx; anchorPos <= limit; anchorPos++) {
                if (us.byteAt(anchorPos) == anchorByte) {
                    long word = 0;
                    final int start = anchorPos - anchorIdx;
                    for (int j = 0; j < patternSize; j++) {
                        word |= (us.byteAt(start + j) & 0xffL) << (j << 3);
                    }
                    if (word == patternWord) {
                        return true;
                    }
                }
            }
            return false;
        }

        private boolean containsTail(Utf8Sequence us, int i, int maxAnchorPos, int lastStart) {
            final int base = Math.min(i, lastStart);
            final long laneMask = (-1L << ((i - base) << 3)) & (-1L >>> ((7 - (maxAnchorPos - base)) << 3));
            long zeroBytesWord = SwarUtils.markZeroBytes(us.longAt(base) ^ searchWord) & laneMask;
            while (zeroBytesWord != 0) {
                final int start = base + SwarUtils.indexOfFirstMarkedByte(zeroBytesWord) - anchorIdx;
                final long word = start <= lastStart
                        ? us.longAt(start)
                        : us.longAt(lastStart) >>> ((start - lastStart) << 3);
                if ((word & patternMask) == patternWord) {
                    return true;
                }
                zeroBytesWord &= zeroBytesWord - 1;
            }
            return false;
        }
    }

    private static class ConstContainsVarcharFunction extends BooleanFunction implements UnaryFunction {
        private final Utf8String pattern;
        private final Function value;

        public ConstContainsVarcharFunction(Function value, Utf8String pattern) {
            this.value = value;
            this.pattern = pattern;
        }

        @Override
        public Function getArg() {
            return value;
        }

        @Override
        public boolean getBool(Record rec) {
            Utf8Sequence us = value.getVarcharA(rec);
            return us != null && Utf8s.contains(us, pattern);
        }

        @Override
        public int getComplexity() {
            return Function.addComplexity(COMPLEXITY_STRING_OP, UnaryFunction.super.getComplexity());
        }

        @Override
        public boolean isInfallible() {
            return Function.isInfallibleTextArg(value);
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

    private static class ConstEndsWithVarcharFunction extends BooleanFunction implements UnaryFunction {
        private final Utf8String pattern;
        private final Function value;

        public ConstEndsWithVarcharFunction(Function value, @Transient CharSequence pattern) {
            this.value = value;
            this.pattern = new Utf8String(pattern);
        }

        @Override
        public Function getArg() {
            return value;
        }

        @Override
        public boolean getBool(Record rec) {
            Utf8Sequence us = value.getVarcharA(rec);
            return us != null && Utf8s.endsWith(us, pattern);
        }

        @Override
        public int getComplexity() {
            return Function.addComplexity(COMPLEXITY_STRING_AFFIX, UnaryFunction.super.getComplexity());
        }

        @Override
        public boolean isInfallible() {
            return Function.isInfallibleTextArg(value);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(value);
            sink.val(" like ");
            sink.val('%');
            sink.val(pattern);
        }
    }

    private static class ConstIContainsAsciiFunction extends BooleanFunction implements UnaryFunction {
        private final Utf8String pattern;
        private final Function value;

        public ConstIContainsAsciiFunction(Function value, @Transient CharSequence pattern) {
            this.value = value;
            this.pattern = new Utf8String(pattern.toString().toLowerCase());
        }

        @Override
        public Function getArg() {
            return value;
        }

        @Override
        public boolean getBool(Record rec) {
            Utf8Sequence us = value.getVarcharA(rec);
            return us != null && Utf8s.containsLowerCaseAscii(us, pattern);
        }

        @Override
        public int getComplexity() {
            return Function.addComplexity(COMPLEXITY_STRING_OP, UnaryFunction.super.getComplexity());
        }

        @Override
        public boolean isInfallible() {
            return Function.isInfallibleTextArg(value);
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

    private static class ConstIEndsWithAsciiFunction extends BooleanFunction implements UnaryFunction {
        private final Utf8String pattern;
        private final Function value;

        public ConstIEndsWithAsciiFunction(Function value, @Transient CharSequence pattern) {
            this.value = value;
            this.pattern = new Utf8String(pattern.toString().toLowerCase());
        }

        @Override
        public Function getArg() {
            return value;
        }

        @Override
        public boolean getBool(Record rec) {
            Utf8Sequence us = value.getVarcharA(rec);
            return us != null && Utf8s.endsWithLowerCaseAscii(us, pattern);
        }

        @Override
        public int getComplexity() {
            return Function.addComplexity(COMPLEXITY_STRING_AFFIX, UnaryFunction.super.getComplexity());
        }

        @Override
        public boolean isInfallible() {
            return Function.isInfallibleTextArg(value);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(value);
            sink.val(" ilike ");
            sink.val('%');
            sink.val(pattern);
        }
    }

    private static class ConstIStartsWithAsciiFunction extends BooleanFunction implements UnaryFunction {
        private final Utf8String pattern;
        private final Function value;

        public ConstIStartsWithAsciiFunction(Function value, @Transient CharSequence pattern) {
            this.value = value;
            this.pattern = new Utf8String(pattern.toString().toLowerCase());
        }

        @Override
        public Function getArg() {
            return value;
        }

        @Override
        public boolean getBool(Record rec) {
            Utf8Sequence us = value.getVarcharA(rec);
            return us != null && Utf8s.startsWithLowerCaseAscii(us, pattern);
        }

        @Override
        public int getComplexity() {
            return Function.addComplexity(COMPLEXITY_STRING_AFFIX, UnaryFunction.super.getComplexity());
        }

        @Override
        public boolean isInfallible() {
            return Function.isInfallibleTextArg(value);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(value);
            sink.val(" ilike ");
            sink.val(pattern);
            sink.val('%');
        }
    }

    private static class ConstStartsWithVarcharFunction extends StartsWithVarcharFunctionFactory.ConstFunc {
        ConstStartsWithVarcharFunction(Function value, CharSequence startsWith) {
            super(value, startsWith);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(value);
            sink.val(" like ");
            sink.val(startsWith);
            sink.val('%');
        }
    }
}
