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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FallibleFunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf16Sink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class ReplaceStrFunctionFactory implements FallibleFunctionFactory {

    private static final String SIGNATURE = "replace(SSS)";

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) {
        final BoundExpression arg0 = args.getQuick(0);
        final BoundExpression arg1 = args.getQuick(1);
        final BoundExpression arg2 = args.getQuick(2);
        final boolean isNull2 = arg2 instanceof ConstantExpression c && c.getStr() == null;
        final boolean isNull1 = arg1 instanceof ConstantExpression c && c.getStr() == null;
        final boolean isNull0 = arg0 instanceof ConstantExpression c && c.getStr() == null;
        final boolean isEmpty0 = arg0 instanceof ConstantExpression c && c.getStr() != null && c.getStr().isEmpty();
        final boolean isPlainEmpty0 = isEmpty0 && !((ConstantExpression) arg0).isInAllFolded();
        final boolean isPlainEmpty1 = arg1 instanceof ConstantExpression c && c.getStr() != null && c.getStr().isEmpty() && !c.isInAllFolded();
        if (isNull2 || isNull1 || isNull0) {
            final boolean isPlainNull = isNull2 && !((ConstantExpression) arg2).isInAllFolded()
                    || isNull1 && !((ConstantExpression) arg1).isInAllFolded()
                    || isNull0 && !((ConstantExpression) arg0).isInAllFolded();
            final ConstantExpression result = bindContext.nullConstant(ColumnType.STRING, position);
            if (isPlainNull) {
                return result;
            }
            if (isPlainEmpty0) {
                // Plain '' short-circuits to '' whenever an IN ALL-folded NULL stops being NULL, so
                // arg1 and arg2 stay dead under every override while enclosing predicates still observe
                // the NULL-vs-'' value change.
                bindContext.markInAllFoldedValueOnly();
            } else if (isPlainEmpty1) {
                // Plain empty search term short-circuits to arg0 whenever an IN ALL-folded NULL stops
                // being NULL, so arg0 remains live while arg2 stays dead under every override.
                bindContext.collectInAllFoldedColumns(result, arg0);
                bindContext.markInAllFoldedValueOnly();
            }
            return result.markInAllFolded();
        }
        if (isPlainEmpty0) {
            if (arg1 instanceof ConstantExpression c1 && c1.isInAllFolded()
                    || arg2 instanceof ConstantExpression c2 && c2.isInAllFolded()) {
                bindContext.markInAllFoldedValueOnly();
                return bindContext.nextConstant().ofString("", position).markInAllFolded();
            }
            return ColumnType.tagOf(arg0.getDataType()) == ColumnType.STRING
                    ? arg0
                    : bindContext.nextConstant().ofString("", position);
        }
        if (arg1 instanceof ConstantExpression term && term.getStr().isEmpty()) {
            if (term.isInAllFolded() || term.hasInAllFoldedColumns()) {
                bindContext.markInAllFoldedDecision();
                return arg0;
            }
            if (arg0 instanceof ConstantExpression c0 && !c0.isInAllFolded()
                    && arg2 instanceof ConstantExpression c2 && c2.isInAllFolded()) {
                final ConstantExpression result = bindContext.nextConstant()
                        .of(c0, c0.getSource())
                        .withAdministrativeFact(c0.getAdministrativeFact())
                        .markInAllFolded();
                bindContext.collectInAllFoldedColumns(result, c0);
                bindContext.markInAllFoldedValueOnly();
                return result;
            }
            return arg0;
        }
        if (isEmpty0) {
            final ConstantExpression value = (ConstantExpression) arg0;
            if (ColumnType.tagOf(value.getDataType()) == ColumnType.STRING) {
                if (value.isInAllFolded() || value.hasInAllFoldedColumns()) {
                    bindContext.markInAllFoldedDecision();
                }
                return value;
            }
            final ConstantExpression empty = bindContext.nextConstant().ofString("", position);
            return value.isInAllFolded() ? empty.markInAllFolded() : empty;
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return argTypes.getQuick(0) == ColumnType.STRING ? ColumnType.STRING : ColumnType.UNDEFINED;
    }

    @Override
    public int resolveResultType(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) {
        return ColumnType.STRING;
    }

    @Override
    public String getSignature() {
        return SIGNATURE;
    }

    @Override
    public boolean isInAllFoldedManaged() {
        return true;
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
        final Function withWhat = args.getQuick(2);
        if (withWhat.isConstant() &&
                withWhat.getStrLen(null) < 0) {
            CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, args));
            return StrConstant.NULL;
        }

        final Function term = args.getQuick(1);
        final Function value = args.getQuick(0);
        if (term.isConstant()) {
            if (term.getStrLen(null) < 0) {
                CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, args));
                return StrConstant.NULL;
            } else if (term.getStrLen(null) == 0) {
                args.setQuick(1, null);
                Misc.free(term);
                args.setQuick(2, null);
                Misc.free(withWhat);
                return args.getQuick(0);
            }
        }

        if (value.isConstant()) {
            int len = value.getStrLen(null);
            if (len < 0) {
                CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, args));
                return StrConstant.NULL;
            }
            if (len == 0) {
                if (ColumnType.tagOf(value.getType()) != ColumnType.STRING) {
                    CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, args));
                    return StrConstant.EMPTY;
                }
                args.setQuick(1, null);
                Misc.free(term);
                args.setQuick(2, null);
                Misc.free(withWhat);
                return value;
            }
        }

        final int maxLength = configuration.getStrFunctionMaxBufferLength();
        return new Func(value, term, withWhat, maxLength);
    }

    private static class Func extends StrFunction implements TernaryFunction {
        private final int maxLength;
        private final Function newSubStr;
        private final Function oldSubStr;
        private final StringSink sinkA = new StringSink();
        private final StringSink sinkB = new StringSink();
        private final Function value;

        public Func(Function value, Function oldSubStr, Function newSubStr, int maxLength) {
            this.value = value;
            this.oldSubStr = oldSubStr;
            this.newSubStr = newSubStr;
            this.maxLength = maxLength;
        }

        @Override
        public int getOwnComplexity() {
            return COMPLEXITY_GEO;
        }

        @Override
        public Function getCenter() {
            return oldSubStr;
        }

        @Override
        public Function getLeft() {
            return value;
        }

        @Override
        public Function getRight() {
            return newSubStr;
        }

        @Override
        public CharSequence getStrA(Record rec) {
            final CharSequence value = this.value.getStrA(rec);
            if (value != null) {
                sinkA.clear();
                return (CharSequence) replace(value, oldSubStr.getStrA(rec), newSubStr.getStrA(rec), sinkA);
            }
            return null;
        }

        @Override
        public CharSequence getStrB(Record rec) {
            final CharSequence value = this.value.getStrB(rec);
            if (value != null) {
                sinkB.clear();
                return (CharSequence) replace(value, oldSubStr.getStrB(rec), newSubStr.getStrB(rec), sinkB);
            }
            return null;
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("replace(").val(value).val(',').val(oldSubStr).val(',').val(newSubStr).val(')');
        }

        private void checkLengthLimit(int length) {
            if (length > maxLength) {
                throw CairoException.nonCritical()
                        .put("breached memory limit set for ").put(SIGNATURE)
                        .put(" [maxLength=").put(maxLength)
                        .put(", requiredLength=").put(length).put(']');
            }
        }

        // if result is null then return null; otherwise return sink
        private Utf16Sink replace(@NotNull CharSequence value, CharSequence term, CharSequence withWhat, Utf16Sink sink) throws CairoException {
            int valueLen = value.length();
            if (valueLen < 1) {
                return sink;
            }
            if (term == null || withWhat == null) {
                return null;
            }

            checkLengthLimit(valueLen);

            final int termLen = term.length();
            if (termLen < 1) {
                sink.put(value);
                return sink;
            }

            final int replLen = withWhat.length();

            OUTER:
            for (int i = 0, curLen = 0; i < valueLen; i++) {
                final char c = value.charAt(i);
                if (c == term.charAt(0)) {
                    if (valueLen - i < termLen) {
                        curLen++;
                        checkLengthLimit(curLen);
                        sink.put(value, i, valueLen);
                        break;
                    }

                    for (int k = 1; k < termLen; k++) {
                        if (value.charAt(i + k) != term.charAt(k)) {
                            curLen++;
                            checkLengthLimit(curLen);
                            sink.put(c);
                            continue OUTER;
                        }
                    }

                    curLen += replLen;
                    checkLengthLimit(curLen);
                    sink.put(withWhat);
                    i += termLen - 1;
                } else {
                    curLen++;
                    checkLengthLimit(curLen);
                    sink.put(c);
                }
            }

            return sink;
        }
    }
}
