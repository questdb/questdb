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

package io.questdb.griffin.bind;

import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Chars;
import org.jetbrains.annotations.Nullable;

/**
 * Zero-allocation qualifier and column-name slice matching over expression tokens.
 * Preserves {@link io.questdb.std.GenericLexer#unquote(CharSequence)} semantics without calling
 * {@link CharSequence#subSequence(int, int)}.
 */
final class QualifiedNames {

    private QualifiedNames() {
    }

    static boolean equalsSlice(CharSequence token, int lo, int hi, @Nullable CharSequence target) {
        final int len = hi - lo;
        if (target == null || target.length() != len) {
            return false;
        }
        for (int i = 0; i < len; i++) {
            if (token.charAt(lo + i) != target.charAt(i)) {
                return false;
            }
        }
        return true;
    }

    static boolean equalsSliceIgnoreCase(CharSequence token, int lo, int hi, @Nullable CharSequence target) {
        final int len = hi - lo;
        if (target == null || target.length() != len) {
            return false;
        }
        for (int i = 0; i < len; i++) {
            final char c1 = token.charAt(lo + i);
            final char c2 = target.charAt(i);
            if (c1 != c2 && Character.toLowerCase(c1) != Character.toLowerCase(c2)) {
                return false;
            }
        }
        return true;
    }

    static boolean equalsUnquotedIgnoreCase(CharSequence token, int lo, int hi, @Nullable CharSequence target) {
        if (isQuotedSlice(token, lo, hi)) {
            lo++;
            hi--;
        }
        return equalsSliceIgnoreCase(token, lo, hi, target);
    }

    static int findColumnIndex(RecordMetadata metadata, CharSequence token, int lo, int hi) {
        if (lo == 0 && hi == token.length() && !isQuotedSlice(token, lo, hi)) {
            return metadata.getColumnIndexQuiet(token);
        }
        if (isQuotedSlice(token, lo, hi)) {
            lo++;
            hi--;
        }
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (equalsSliceIgnoreCase(token, lo, hi, metadata.getColumnName(i))) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Returns the first matching column qualifier stored in {@code schema} for the unquoted prefix
     * {@code token[0..dot)}, or {@code null} when no column carries that qualifier.
     */
    static @Nullable CharSequence findColumnQualifier(OutputSchema schema, CharSequence token, int dot) {
        if (dot < 0) {
            return null;
        }
        int lo = 0;
        int hi = dot;
        if (isQuotedSlice(token, lo, hi)) {
            lo++;
            hi--;
        }
        for (int i = 0, n = schema.getColumnCount(); i < n; i++) {
            final CharSequence qualifier = schema.getColumnQualifier(i);
            if (equalsSliceIgnoreCase(token, lo, hi, qualifier)) {
                return qualifier;
            }
        }
        return null;
    }

    static boolean hasColumnQualifier(OutputSchema schema, CharSequence token, int dot) {
        return findColumnQualifier(schema, token, dot) != null;
    }

    static boolean isQuotedSlice(CharSequence token, int lo, int hi) {
        if (hi - lo < 2) {
            return false;
        }
        final char open = token.charAt(lo);
        return Chars.isQuote(open) && open == token.charAt(hi - 1);
    }

    static boolean qualifierEqualsIgnoreCase(CharSequence token, int dot, @Nullable CharSequence target) {
        return dot >= 0 && equalsUnquotedIgnoreCase(token, 0, dot, target);
    }

    static boolean unqualifiedEquals(ExpressionNode literal, @Nullable OutputSchema columns, @Nullable CharSequence target) {
        final int dot = FunctionBinder.qualifierEnd(literal, columns);
        return equalsSlice(literal.token, dot < 0 ? 0 : dot + 1, literal.token.length(), target);
    }
}
