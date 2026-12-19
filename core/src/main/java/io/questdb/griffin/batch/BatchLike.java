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
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.regex.AbstractLikeStrFunctionFactory;
import io.questdb.griffin.engine.functions.regex.RegexUtils;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.Chars;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;

import java.util.function.BiPredicate;
import java.util.regex.Matcher;

/** LIKE and ILIKE: a test of a literal for the patterns of one, see {@link AbstractLikeStrFunctionFactory#likeShape}, otherwise a regular expression. */
final class BatchLike implements FixedWidthKernel {
    private final TextKernel value;
    private Matcher matcher;
    private String previous;

    private BatchLike(TextKernel value) {
        this.value = value;
    }

    static FixedWidthKernel compile(FunctionExpression call, TextKernel value, BatchExpressionCompiler owner) throws SqlException {
        final boolean insensitive = call.getOverload().getScalarLowering() == ScalarLowering.Operation.ILIKE;
        final BatchLike like = new BatchLike(value);
        if (!(call.argumentAt(1) instanceof ConstantExpression pattern)) {
            owner.prepare(call, 1, 2, (values, positions) -> like.prepare(values.getQuick(1).getStrA(null), insensitive));
            return like;
        }
        final CharSequence glob = FunctionInstantiator.constantFunction(pattern).getStrA(null);
        final AbstractLikeStrFunctionFactory.LikeShape shape = AbstractLikeStrFunctionFactory.likeShape(glob);
        switch (shape) {
            case NONE -> {
                return row -> 0;
            }
            case NOT_NULL -> {
                return row -> value.string(row, false) == null ? 0 : 1;
            }
            case REGEX -> {
                like.prepare(glob, insensitive);
                return like;
            }
            default -> {
            }
        }
        String literal = AbstractLikeStrFunctionFactory.likeLiteral(glob, shape);
        final boolean utf8 = call.getOverload().getArgType(0) == ColumnType.VARCHAR && (!insensitive || Chars.isAscii(literal));
        if (insensitive) {
            literal = literal.toLowerCase();
        }
        if (utf8) {
            final Utf8String term = new Utf8String(literal);
            final BiPredicate<Utf8Sequence, Utf8Sequence> predicate = switch (shape) {
                case CONTAINS -> insensitive ? Utf8s::containsLowerCaseAscii : Utf8s::contains;
                case SUFFIX -> insensitive ? Utf8s::endsWithLowerCaseAscii : Utf8s::endsWith;
                default -> insensitive ? Utf8s::startsWithLowerCaseAscii : Utf8s::startsWith;
            };
            return row -> {
                final Utf8Sequence text = value.varchar(row, false);
                return text != null && predicate.test(text, term) ? 1 : 0;
            };
        }
        final String term = literal;
        final BiPredicate<CharSequence, CharSequence> predicate = switch (shape) {
            case CONTAINS -> insensitive ? Chars::containsLowerCase : Chars::contains;
            case SUFFIX -> insensitive ? Chars::endsWithLowerCase : Chars::endsWith;
            default -> insensitive ? Chars::startsWithLowerCase : Chars::startsWith;
        };
        return row -> {
            final CharSequence text = value.string(row, false);
            return text != null && predicate.test(text, term) ? 1 : 0;
        };
    }

    @Override
    public long get(int row) {
        if (matcher == null) {
            return 0;
        }
        final CharSequence text = value.string(row, false);
        return text != null && matcher.reset(text).matches() ? 1 : 0;
    }

    private void prepare(CharSequence glob, boolean insensitive) throws SqlException {
        if (Chars.empty(glob)) {
            previous = null;
            matcher = null;
        } else {
            final String escaped = AbstractLikeStrFunctionFactory.escapeSpecialChars(glob, previous);
            if (escaped != null) {
                matcher = RegexUtils.likeMatcher(escaped, insensitive);
                previous = escaped;
            }
        }
    }
}
