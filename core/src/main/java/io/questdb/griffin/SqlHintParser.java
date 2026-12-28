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

package io.questdb.griffin;

import io.questdb.cairo.read.ScanReadMode;
import io.questdb.griffin.model.QueryModel;
import io.questdb.std.Chars;
import io.questdb.std.GenericLexer;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.str.AbstractCharSequence;
import io.questdb.std.str.CharSink;

/**
 * Parses the hints of a SELECT, <code>/*+ name(arguments) name ... *&#47;</code>, into its model. A hint never fails a
 * query: a syntax error drops the hint that has it and every hint after it. A plan hint, see
 * {@link SqlHints#isPlanHint}, that the parser drops leaves a note with the reason and the position, see
 * {@link QueryModel#addIgnoredHint}, which EXPLAIN shows; the other hints drop silently.
 * <p>
 * The arguments of a plan hint are names separated by whitespace, each of a table, {@code table}, of a table of a
 * sub-query, {@code table@sub_query}, or of a sub-query, {@code @sub_query}, quoted where they need to be. Those of
 * {@code leading} group with parentheses. The model holds them as {@link HintArguments} reads them.
 */
final class SqlHintParser {
    private final CharacterStore characterStore;
    private final Slice slice = new Slice();
    private CharSequence error;
    private int errorPosition;
    /**
     * The slice {@code [partLo, partHi)} of {@link #token} last read, see {@link #nextPart}.
     */
    private int partHi;
    private int partLo;
    private int partPosition;
    /**
     * The token last read, null once the hint block has ended.
     */
    private CharSequence token;

    SqlHintParser(CharacterStore characterStore) {
        this.characterStore = characterStore;
    }

    /**
     * Parses up to the end of the hint block, whose start the lexer has read.
     */
    void parse(GenericLexer lexer, QueryModel model) {
        CharSequence name = null;
        while (next(lexer)) {
            final boolean isOpen = Chars.equals(token, '(');
            if (isOpen && name != null) {
                final boolean isPlanHint = SqlHints.isPlanHint(name);
                if (!(isPlanHint ? parsePlanHint(lexer, model, name) : parseHint(lexer, model, name))) {
                    if (isPlanHint) {
                        ignore(model, name, error, errorPosition);
                    }
                    dropRest(lexer, model);
                    return;
                }
                name = null;
            } else if (isOpen || Chars.equals(token, ')')) {
                fail(lexer.lastTokenPosition(), "syntax error");
                dropRest(lexer, model);
                return;
            } else {
                if (name != null) {
                    add(model, name, null);
                }
                final CharacterStoreEntry entry = characterStore.newEntry();
                entry.put(token);
                name = entry.toImmutable();
            }
        }
        if (name != null) {
            add(model, name, null);
        }
    }

    private static boolean isDegree(CharSequence text) {
        try {
            return Numbers.parseInt(text) > 0;
        } catch (NumericException e) {
            return false;
        }
    }

    private static boolean isName(CharSequence token, int lo, int hi) {
        if (lo >= hi) {
            return false;
        }
        final char c = token.charAt(lo);
        if (c == '"') {
            return hi - lo > 2 && token.charAt(hi - 1) == '"';
        }
        return c == '_' || c == '$' || c > 127 || Character.isLetterOrDigit(c);
    }

    private static boolean isPlain(CharSequence name, int lo, int hi) {
        for (int i = lo; i < hi; i++) {
            final char c = name.charAt(i);
            if (c != '_' && c != '$' && c <= 127 && !Character.isLetterOrDigit(c)) {
                return false;
            }
        }
        return lo < hi;
    }

    private static boolean isQuoted(CharSequence token, int lo, int hi) {
        if (hi - lo < 2) {
            return false;
        }
        final char open = token.charAt(lo);
        return Chars.isQuote(open) && open == token.charAt(hi - 1);
    }

    /**
     * Writes one part of a name, which needs quotes where it holds a character that separates names; internal double
     * quotes double so {@link HintArguments} reads the closing quote unambiguously.
     */
    private static void putName(CharSink<?> sink, CharSequence name, int lo, int hi) {
        if (isPlain(name, lo, hi)) {
            sink.put(name, lo, hi);
        } else {
            sink.put('"');
            for (int i = lo; i < hi; i++) {
                final char c = name.charAt(i);
                if (c == '"') {
                    sink.put('"');
                }
                sink.put(c);
            }
            sink.put('"');
        }
    }

    private static void putUnquotedName(CharSink<?> sink, CharSequence name, int lo, int hi) {
        if (isQuoted(name, lo, hi)) {
            lo++;
            hi--;
        }
        putName(sink, name, lo, hi);
    }

    private void add(QueryModel model, CharSequence name, CharSequence arguments) {
        if (SqlHints.isPlanHint(name)) {
            if (Chars.equalsIgnoreCase(name, SqlHints.PARALLEL_HINT) && (arguments == null || !isDegree(arguments))) {
                ignore(model, name, arguments, "not a positive integer");
                return;
            }
            if (Chars.equalsIgnoreCase(name, SqlHints.QUERY_ENGINE_HINT) && (arguments == null || QueryEngine.of(arguments) == null)) {
                ignore(model, name, arguments, "expected 'batch' or 'legacy'");
                return;
            }
            if (Chars.equalsIgnoreCase(name, SqlHints.READ_MODE_HINT) && (arguments == null || arguments.isEmpty())) {
                ignore(model, name, arguments, "expected 'mmap', 'io', or 'direct_io'");
                return;
            }
            if (Chars.equalsIgnoreCase(name, SqlHints.QB_NAME_HINT) && (arguments == null || arguments.isEmpty())) {
                ignore(model, name, arguments, "one name expected");
                return;
            }
            if (arguments == null) {
                arguments = characterStore.newEntry().toImmutable();
            }
            final int index = model.getHints().keyIndex(name);
            if (index < 0) {
                ignore(model, name, model.getHints().valueAt(index), "the SELECT has another one after it");
            }
        }
        model.addHint(name, arguments);
    }

    /**
     * Reads the rest of the hint block, which a syntax error drops.
     */
    private void dropRest(GenericLexer lexer, QueryModel model) {
        while (token != null && next(lexer)) {
            if (SqlHints.isPlanHint(token)) {
                ignore(model, token, "syntax error in the hints before it", errorPosition);
            }
        }
    }

    private boolean fail(int position, CharSequence message) {
        error = message;
        errorPosition = position;
        return false;
    }

    private boolean failUnexpectedPart() {
        final CharacterStoreEntry message = characterStore.newEntry();
        message.put("unexpected '").put(token, partLo, partHi).put('\'');
        return fail(partPosition, message.toImmutable());
    }

    private void ignore(QueryModel model, CharSequence name, CharSequence reason, int position) {
        final CharacterStoreEntry note = characterStore.newEntry();
        note.put(name).put(" ignored: ").put(reason).put(" [position=").put(position).put(']');
        model.addIgnoredHint(note.toImmutable());
    }

    private void ignore(QueryModel model, CharSequence name, CharSequence arguments, CharSequence reason) {
        final CharacterStoreEntry note = characterStore.newEntry();
        note.put(name).put('(').put(arguments).put(") ignored: ").put(reason);
        model.addIgnoredHint(note.toImmutable());
    }

    private boolean next(GenericLexer lexer) {
        token = SqlUtil.fetchNextHintToken(lexer);
        return token != null;
    }

    /**
     * Reads the next part of the arguments of a plan hint: a name, or a character that is none. The lexer returns a name
     * and the '@' next to it as one token.
     */
    private boolean nextPart(GenericLexer lexer) {
        if (partHi == token.length()) {
            if (!next(lexer)) {
                return false;
            }
            partHi = 0;
        }
        final int lo = partHi;
        final char c = token.charAt(lo);
        final int at = c == '"' ? -1 : Chars.indexOf(token, lo + 1, token.length(), '@');
        partLo = lo;
        partHi = c == '@' ? lo + 1 : at < 0 ? token.length() : at;
        partPosition = lexer.lastTokenPosition() + lo;
        return true;
    }

    /**
     * Parses the arguments of a hint that is no plan hint: words, which hold no parentheses.
     */
    private boolean parseHint(GenericLexer lexer, QueryModel model, CharSequence name) {
        final boolean isPreserveQuotes = Chars.equalsIgnoreCase(name, SqlHints.MATERIALIZE_HINT);
        CharacterStoreEntry arguments = null;
        while (next(lexer) && !Chars.equals(token, '(')) {
            if (Chars.equals(token, ')')) {
                add(model, name, arguments == null ? null : arguments.toImmutable());
                return true;
            }
            if (arguments == null) {
                arguments = characterStore.newEntry();
            } else {
                arguments.put(SqlHints.HINTS_PARAMS_DELIMITER);
            }
            if (isPreserveQuotes) {
                putUnquotedName(arguments, token, 0, token.length());
            } else if (Chars.isQuoted(token)) {
                arguments.put(token, 1, token.length() - 1);
            } else {
                arguments.put(token);
            }
        }
        return fail(lexer.lastTokenPosition(), "syntax error");
    }

    private boolean parsePlanHint(GenericLexer lexer, QueryModel model, CharSequence name) {
        if (Chars.equalsIgnoreCase(name, SqlHints.PARALLEL_HINT) || Chars.equalsIgnoreCase(name, SqlHints.QUERY_ENGINE_HINT)) {
            return parseHint(lexer, model, name);
        }
        if (Chars.equalsIgnoreCase(name, SqlHints.READ_MODE_HINT)) {
            return parseReadModeHint(lexer, model, name);
        }
        final boolean isRuntimeFilter = Chars.equalsIgnoreCase(name, SqlHints.RUNTIME_FILTER_HINT);
        final boolean isGrouped = Chars.equalsIgnoreCase(name, SqlHints.LEADING_HINT) || isRuntimeFilter;
        final boolean isBlockName = Chars.equalsIgnoreCase(name, SqlHints.QB_NAME_HINT);
        final boolean isBlockReference = Chars.equalsIgnoreCase(name, SqlHints.USE_WINDOW_HINT);
        final CharacterStoreEntry arguments = characterStore.newEntry();
        int depth = 1;
        int nameCount = 0;
        int groupNameCount = 0;
        // the character that the arguments end with, 't' for the name of a table and 'q' for that of a sub-query
        char last = '(';
        partHi = token.length();
        while (nextPart(lexer)) {
            final char c = token.charAt(partLo);
            if (last == '@') {
                if (!isName(token, partLo, partHi)) {
                    return fail(partPosition, "sub-query name expected after '@'");
                }
                putUnquotedName(arguments, token, partLo, partHi);
                last = 'q';
            } else if (c == ')') {
                if (--depth == 0) {
                    if (isBlockName && nameCount != 1) {
                        return fail(partPosition, "one name expected");
                    }
                    add(model, name, arguments.toImmutable());
                    return true;
                }
                if (last == '(') {
                    return fail(partPosition, "table name expected");
                }
                if (isRuntimeFilter && groupNameCount != 2) {
                    return fail(partPosition, "two table names expected in '(build probe)'");
                }
                groupNameCount = 0;
                arguments.put(')');
                last = ')';
            } else if (c == '@' && !isBlockName && !isBlockReference) {
                if (last != 't') {
                    return fail(partPosition, "table name expected before '@'");
                }
                arguments.put('@');
                last = '@';
            } else {
                final boolean isName = isName(token, partLo, partHi);
                if (isName && isBlockReference) {
                    return fail(partPosition, "'@' expected before a sub-query name");
                }
                if (!isName && !(c == '(' && isGrouped) && !(c == '@' && isBlockReference)) {
                    return failUnexpectedPart();
                }
                if (isRuntimeFilter && c == '(' && depth >= 2) {
                    return fail(partPosition, "two table names expected in '(build probe)'");
                }
                if (isRuntimeFilter && isName && depth == 2 && groupNameCount >= 2) {
                    return fail(partPosition, "two table names expected in '(build probe)'");
                }
                // the next argument starts
                if (last != '(') {
                    arguments.put(SqlHints.HINTS_PARAMS_DELIMITER);
                }
                if (isName) {
                    putUnquotedName(arguments, token, partLo, partHi);
                } else {
                    arguments.put(c);
                }
                if (c == '(') {
                    depth++;
                    groupNameCount = 0;
                } else {
                    nameCount++;
                    if (depth == 2) {
                        groupNameCount++;
                    }
                }
                last = isName ? 't' : c;
            }
        }
        return fail(lexer.lastTokenPosition(), "')' expected");
    }

    /**
     * Parses {@code read_mode(mode [target...])} or {@code read_mode((mode [target...]) ...)}, recording a
     * non-fatal ignore note when the mode name is unrecognized so subsequent hints in the same block still parse.
     */
    private boolean parseReadModeHint(GenericLexer lexer, QueryModel model, CharSequence name) {
        final CharacterStoreEntry arguments = characterStore.newEntry();
        int depth = 1;
        boolean hasInvalidMode = false;
        boolean isGroupedForm = false;
        // '(': start of outer or group, 'm': mode name, 't': table name, '@': after '@', 'q': block name, ')': end of group
        char last = '(';
        partHi = token.length();
        while (nextPart(lexer)) {
            final char c = token.charAt(partLo);
            if (last == '@') {
                if (!isName(token, partLo, partHi)) {
                    return fail(partPosition, "sub-query name expected after '@'");
                }
                putUnquotedName(arguments, token, partLo, partHi);
                last = 'q';
            } else if (c == ')') {
                if (--depth == 0) {
                    final CharSequence parsed = arguments.toImmutable();
                    if (hasInvalidMode) {
                        ignore(model, name, parsed, "expected 'mmap', 'io', or 'direct_io'");
                    } else {
                        add(model, name, parsed);
                    }
                    return true;
                }
                if (last == '(') {
                    return fail(partPosition, "expected 'mmap', 'io', or 'direct_io'");
                }
                arguments.put(')');
                last = ')';
            } else if (c == '@') {
                if (last != 't') {
                    return fail(partPosition, "table name expected before '@'");
                }
                arguments.put('@');
                last = '@';
            } else if (c == '(') {
                if (depth >= 2 || (!isGroupedForm && last != '(')) {
                    return fail(partPosition, "unexpected '('");
                }
                isGroupedForm = true;
                if (last != '(') {
                    arguments.put(SqlHints.HINTS_PARAMS_DELIMITER);
                }
                arguments.put('(');
                depth++;
                last = '(';
            } else {
                if (!isName(token, partLo, partHi)) {
                    return failUnexpectedPart();
                }
                if (isGroupedForm && depth == 1) {
                    return failUnexpectedPart();
                }
                int lo = partLo;
                int hi = partHi;
                if (isQuoted(token, lo, hi)) {
                    lo++;
                    hi--;
                }
                if (last != '(') {
                    arguments.put(SqlHints.HINTS_PARAMS_DELIMITER);
                }
                putName(arguments, token, lo, hi);
                if (last == '(') {
                    try {
                        if (ScanReadMode.of(slice.of(token, lo, hi)) == null) {
                            hasInvalidMode = true;
                        }
                    } finally {
                        slice.clear();
                    }
                    last = 'm';
                } else {
                    last = 't';
                }
            }
        }
        return fail(lexer.lastTokenPosition(), "')' expected");
    }

    private static final class Slice extends AbstractCharSequence {
        private int hi;
        private int lo;
        private CharSequence source;

        @Override
        public char charAt(int index) {
            return source.charAt(lo + index);
        }

        @Override
        public int length() {
            return hi - lo;
        }

        private void clear() {
            source = null;
            lo = 0;
            hi = 0;
        }

        private Slice of(CharSequence source, int lo, int hi) {
            this.source = source;
            this.lo = lo;
            this.hi = hi;
            return this;
        }
    }
}
