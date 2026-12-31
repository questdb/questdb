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

package io.questdb.griffin.engine.functions.str;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

public class SubStringFunctionFactory implements FunctionFactory {
    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final BoundExpression strArg = args.getQuick(0);
        final BoundExpression startArg = args.getQuick(1);
        final BoundExpression lenArg = args.getQuick(2);
        final boolean isNullStr = strArg instanceof ConstantExpression s && s.isNull();
        final boolean isNullStart = startArg instanceof ConstantExpression st && st.getInt() == Numbers.INT_NULL;
        final boolean isNullLen = lenArg instanceof ConstantExpression l && l.getInt() == Numbers.INT_NULL;
        if (isNullStr || isNullStart || isNullLen) {
            final boolean isPlainNull = isNullStr && !((ConstantExpression) strArg).isInAllFolded()
                    || isNullStart && !((ConstantExpression) startArg).isInAllFolded()
                    || isNullLen && !((ConstantExpression) lenArg).isInAllFolded();
            final ConstantExpression result = bindContext.nullConstant(ColumnType.STRING, position);
            if (isPlainNull) {
                return result;
            }
            if (lenArg instanceof ConstantExpression l && l.getInt() == 0 && !l.isInAllFolded()) {
                // Plain len == 0 short-circuits to "" whenever an IN ALL-folded NULL stops being NULL, so
                // strArg and startArg stay dead under every override while enclosing predicates still observe
                // the NULL-vs-"" value change.
                bindContext.markInAllFoldedValueOnly();
            }
            return result.markInAllFolded();
        }
        if (lenArg instanceof ConstantExpression l) {
            final int len = l.getInt();
            if (len < 0) {
                throw SqlException.$(position, "negative substring length is not allowed");
            }
            if (len == 0) {
                final ConstantExpression empty = bindContext.nextConstant().ofString("", position);
                if (l.isInAllFolded()) {
                    return empty.markInAllFolded();
                }
                if (strArg instanceof ConstantExpression s && s.isInAllFolded()
                        || startArg instanceof ConstantExpression st && st.isInAllFolded()) {
                    bindContext.markInAllFoldedValueOnly();
                    return empty.markInAllFolded();
                }
                return empty;
            }
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.STRING;
    }

    @Override
    public String getSignature() {
        return "substring(SII)";
    }

    /**
     * A length that is not constant fails when it is negative; binding rejects a negative constant.
     */
    @Override
    public boolean isFallible(@Transient ObjList<BoundExpression> args) {
        return !(args.getQuick(2) instanceof ConstantExpression);
    }

    @Override
    public boolean isInAllFoldedManaged() {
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
        final StrConstant folded = foldedConstant(args, position);
        if (folded != null) {
            CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, args));
            return folded;
        }
        return new SubStringFunc(args.getQuick(0), args.getQuick(1), args.getQuick(2));
    }

    /**
     * The constant the call folds to for its constant arguments, null when it builds a substring function; raises
     * the error for a negative constant length. {@link #newInstance} frees the arguments when the call folds.
     */
    private static StrConstant foldedConstant(ObjList<Function> args, int position) throws SqlException {
        final Function startFunc = args.getQuick(1);
        final Function lenFunc = args.getQuick(2);
        if (args.getQuick(0).isNullConstant()
                || startFunc.isConstant() && startFunc.getInt(null) == Numbers.INT_NULL
                || lenFunc.isConstant() && lenFunc.getInt(null) == Numbers.INT_NULL) {
            return StrConstant.NULL;
        }
        if (lenFunc.isConstant()) {
            int len = lenFunc.getInt(null);
            if (len < 0) {
                throw SqlException.$(position, "negative substring length is not allowed");
            } else if (len == 0) {
                return StrConstant.EMPTY;
            }
        }
        return null;
    }

    private static class SubStringFunc extends StrFunction implements TernaryFunction {
        private final boolean isSimplifiable;
        private final Function lenFunc;
        private final StringSink sinkA = new StringSink();
        private final StringSink sinkB = new StringSink();
        private final Function startFunc;
        private final Function strFunc;

        public SubStringFunc(Function strFunc, Function startFunc, Function lenFunc) {
            this.strFunc = strFunc;
            this.startFunc = startFunc;
            this.lenFunc = lenFunc;

            this.isSimplifiable = startFunc.isConstant() && lenFunc.isConstant()
                    && startFunc.getInt(null) + lenFunc.getInt(null) < 1;
        }

        @Override
        public int getOwnComplexity() {
            return COMPLEXITY_STRING_OP;
        }

        @Override
        public Function getCenter() {
            return startFunc;
        }

        @Override
        public Function getLeft() {
            return strFunc;
        }

        @Override
        public String getName() {
            return "substring";
        }

        @Override
        public Function getRight() {
            return lenFunc;
        }

        @Override
        public CharSequence getStrA(Record rec) {
            return getStr0(rec, sinkA);
        }

        @Override
        public CharSequence getStrB(final Record rec) {
            return getStr0(rec, sinkB);
        }

        @Override
        public int getStrLen(final Record rec) {
            int strLen = strFunc.getStrLen(rec);
            int rawStart = startFunc.getInt(rec);
            int len = lenFunc.getInt(rec);
            if (strLen == TableUtils.NULL_LEN
                    || rawStart == Numbers.INT_NULL
                    || len == Numbers.INT_NULL) {
                return TableUtils.NULL_LEN;
            }

            int start = Math.max(0, rawStart - 1);
            if (len == 0
                    || start > strLen
                    || rawStart + len < 1) {
                return 0;
            }
            int end = Math.min(strLen, rawStart + len - 1);
            return Math.max(0, end - start);
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Nullable
        private StringSink getStr0(Record rec, StringSink sink) {
            CharSequence str = strFunc.getStrA(rec);
            if (str == null || isSimplifiable) {
                return null;
            }
            int rawStart = startFunc.getInt(rec);
            int len = lenFunc.getInt(rec);
            if (rawStart == Numbers.INT_NULL || len == Numbers.INT_NULL) {
                return null;
            }
            if (len < 0) {
                throw CairoException.nonCritical().put("negative substring length is not allowed");
            }

            sink.clear();
            int start = Math.max(0, rawStart - 1);
            int end = Math.min(str.length(), rawStart + len - 1);
            if (len == 0 || start >= end) {
                return sink;
            }

            sink.put(str, start, end);
            return sink;
        }
    }
}
