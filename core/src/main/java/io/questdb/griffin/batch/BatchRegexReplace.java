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

package io.questdb.griffin.batch;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.regex.RegexUtils;
import io.questdb.griffin.engine.functions.regex.RegexpReplaceStrFunctionFactory;
import io.questdb.griffin.engine.functions.regex.RegexpReplaceVarcharFunctionFactory;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.str.AsciiCharSequence;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;

import java.util.regex.Matcher;

/**
 * regexp_replace() of text. Its matcher compiles when the expression opens, as the function's does when it
 * initializes: an invalid pattern fails the execution, not the compile.
 */
final class BatchRegexReplace {
    private BatchRegexReplace() {
    }

    static TextKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final TextKernel text = owner.text(call.argumentAt(0), input);
        final TextKernel pattern = owner.text(call.argumentAt(1), input);
        final TextKernel replacement = owner.text(call.argumentAt(2), input);
        final int position = call.getArgumentPosition(1);
        if (call.getOverload().getArgType(0) == ColumnType.VARCHAR && call.argumentAt(1) instanceof ConstantExpression
                && call.argumentAt(2) instanceof ConstantExpression) {
            final CharSequence regex = pattern.string(0, false);
            final CharSequence with = replacement.string(0, false);
            if (regex == null || with == null) {
                return TextOperands.NULL;
            }
            final int group = RegexpReplaceVarcharFunctionFactory.replacementGroup(regex, with);
            if (group >= 0) {
                final Matcher matcher = RegexUtils.createMatcher(regex, position);
                if (group > matcher.groupCount()) {
                    throw SqlException.$(call.getArgumentPosition(2), "no group ").put(group);
                }
                if (call.getDataType() == ColumnType.VARCHAR) {
                    return new Utf8Result() {
                        private final AsciiCharSequence bytes = new AsciiCharSequence();

                        @Override
                        public Utf8Sequence varchar(int row, boolean secondary) {
                            final Utf8Sequence value = text.varchar(row, false);
                            if (value == null || !matcher.reset(bytes.of(value)).find()) {
                                return value;
                            }
                            final Utf8StringSink sink = sink(secondary);
                            sink.clear();
                            sink.putAny(value, Math.max(0, matcher.start(group)), Math.max(0, matcher.end(group)));
                            return sink;
                        }
                    };
                }
                return new Utf16Result() {
                    @Override
                    public CharSequence string(int row, boolean secondary) {
                        final CharSequence value = text.string(row, false);
                        if (value == null) {
                            return null;
                        }
                        final StringSink sink = sink(secondary);
                        sink.clear();
                        if (matcher.reset(value).find()) {
                            sink.put(value, Math.max(0, matcher.start(group)), Math.max(0, matcher.end(group)));
                        } else {
                            sink.put(value);
                        }
                        return sink;
                    }
                };
            }
        }
        final RegexpReplaceStrFunctionFactory.Replacement output = new RegexpReplaceStrFunctionFactory.Replacement(
                owner.getConfiguration().getStrFunctionMaxBufferLength(), call.getPosition());
        owner.onOpen((symbols, context) -> output.of(RegexUtils.createMatcher(pattern.string(0, false), position), replacement.string(0, false)));
        return new Utf16Result() {
            @Override
            public CharSequence string(int row, boolean secondary) {
                return output.isActive() ? output.replace(text.string(row, false), secondary) : null;
            }
        };
    }
}
