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
import io.questdb.griffin.FallibleFunctionFactory;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

public class RPadStrFunctionFactory implements FallibleFunctionFactory {

    private static final String SIGNATURE = "rpad(SIS)";

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.STRING;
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
    ) {
        final Function strFunc = args.getQuick(0);
        final Function lenFunc = args.getQuick(1);
        final Function fillTextFunc = args.getQuick(2);
        final int maxLength = configuration.getStrFunctionMaxBufferLength();
        return new RPadStrFunc(strFunc, lenFunc, fillTextFunc, maxLength);
    }

    @Nullable
    public static StringSink pad(CharSequence str, int len, CharSequence fillText, StringSink sink, int maxLength) {
        if (str != null && len >= 0 && fillText != null && fillText.length() > 0) {
            if (len > maxLength) {
                throw CairoException.nonCritical()
                        .put("breached memory limit set for ").put(SIGNATURE)
                        .put(" [maxLength=").put(maxLength)
                        .put(", requiredLength=").put(len).put(']');
            }
            sink.clear();
            if (len > str.length()) {
                sink.put(str);
                final int fillTextLen = fillText.length();
                for (int i = 0, n = (len - str.length()) / fillTextLen; i < n; i++) {
                    sink.put(fillText);
                }
                for (int i = 0, n = (len - str.length()) % fillTextLen; i < n; i++) {
                    sink.put(fillText.charAt(i));
                }
            } else {
                sink.put(str, str.length() - len, str.length());
            }
            return sink;
        }
        return null;
    }

    public static class RPadStrFunc extends StrFunction implements TernaryFunction {
        private final Function fillTextFunc;
        private final Function lenFunc;
        private final int maxLength;
        private final StringSink sinkA = new StringSink();
        private final StringSink sinkB = new StringSink();
        private final Function strFunc;

        public RPadStrFunc(Function strFunc, Function lenFunc, Function fillTexFunc, int maxLength) {
            this.strFunc = strFunc;
            this.lenFunc = lenFunc;
            this.fillTextFunc = fillTexFunc;
            this.maxLength = maxLength;
        }

        @Override
        public Function getCenter() {
            return lenFunc;
        }

        @Override
        public int getOwnComplexity() {
            return COMPLEXITY_GEO;
        }

        @Override
        public Function getLeft() {
            return strFunc;
        }

        @Override
        public String getName() {
            return "rpad";
        }

        @Override
        public Function getRight() {
            return fillTextFunc;
        }

        @Override
        public CharSequence getStrA(final Record rec) {
            return pad(strFunc.getStrA(rec), lenFunc.getInt(rec), fillTextFunc.getStrA(rec), sinkA, maxLength);
        }

        @Override
        public CharSequence getStrB(final Record rec) {
            return pad(strFunc.getStrB(rec), lenFunc.getInt(rec), fillTextFunc.getStrB(rec), sinkB, maxLength);
        }

        @Override
        public int getStrLen(Record rec) {
            final CharSequence str = strFunc.getStrA(rec);
            final int len = lenFunc.getInt(rec);
            final CharSequence fillText = fillTextFunc.getStrA(rec);
            if (str != null && len >= 0 && fillText != null && fillText.length() > 0) {
                return len;
            } else {
                return TableUtils.NULL_LEN;
            }
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }
    }
}
