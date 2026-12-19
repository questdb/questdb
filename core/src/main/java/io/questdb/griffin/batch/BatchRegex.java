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
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.catalogue.GlobFilesFunctionFactory;
import io.questdb.griffin.engine.functions.regex.RegexUtils;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Chars;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;

import java.util.regex.Matcher;

/** The matches of text: LIKE, ILIKE, GLOB, a regular expression, and a CHAR's occurrence. */
final class BatchRegex implements FixedWidthKernel {
    private final boolean negative;
    private final TextKernel value;
    private Matcher matcher;

    private BatchRegex(TextKernel value, boolean negative) {
        this.value = value;
        this.negative = negative;
    }

    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final TextKernel value = owner.text(call.argumentAt(0), input);
        if (value instanceof TextOperands.SymbolColumn symbol && call.getOverload().getFactory().isSymbolKeySetProvider(call.getArguments(),
                input.isSymbolTableStatic(input.getColumnIndexById(((ColumnExpression) call.argumentAt(0)).getColumnId())))) {
            return owner.symbolPattern(call, symbol, input);
        }
        final BoundExpression expression = call.argumentAt(1);
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        final boolean negative = operation == ScalarLowering.Operation.NOT_MATCH;
        if (call.getOverload().getArgType(1) == ColumnType.CHAR) {
            final FixedWidthKernel character = owner.argument(expression, ColumnType.CHAR, input);
            return row -> {
                final CharSequence text = value.string(row, false);
                return text != null && negative != (Chars.indexOf(text, (char) character.get(row)) >= 0) ? 1 : 0;
            };
        }
        if (operation == ScalarLowering.Operation.LIKE || operation == ScalarLowering.Operation.ILIKE) {
            return BatchLike.compile(call, value, owner);
        }
        if (operation == ScalarLowering.Operation.GLOB) {
            // the pattern is a constant, see GlobStrFunctionFactory
            final Utf8Sequence bytes = owner.text(expression, input).varchar(0, false);
            if (bytes == null || bytes.size() == 0) {
                throw SqlException.$(call.getArgumentPosition(1), "glob pattern must not be null or empty");
            }
            final Utf8String glob = Utf8String.newInstance(bytes);
            return row -> {
                final Utf8Sequence name = value.varchar(row, false);
                return name != null && GlobFilesFunctionFactory.globMatch(name, glob, 0, glob.size()) ? 1 : 0;
            };
        }
        final BatchRegex regex = new BatchRegex(value, negative);
        owner.prepare(call, 1, 2, (values, positions) -> regex.matcher = RegexUtils.createMatcher(values.getQuick(1).getStrA(null), positions.getQuick(1)));
        return regex;
    }

    @Override
    public long get(int row) {
        if (matcher == null) {
            return 0;
        }
        final CharSequence text = value.string(row, false);
        return negative != (text != null && matcher.reset(text).find()) ? 1 : 0;
    }
}
