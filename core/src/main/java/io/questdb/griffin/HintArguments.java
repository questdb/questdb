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

import io.questdb.std.Chars;
import io.questdb.std.str.StringSink;

/**
 * Reads the arguments of a plan hint, see {@link SqlHints#isPlanHint}, as {@link SqlHintParser} writes them: names,
 * {@code table}, {@code table@sub_query} or {@code @sub_query}, each part in double quotes where it holds anything but
 * letters, digits, '_' and '$', with internal double quotes doubled, and parentheses around groups of names.
 */
public final class HintArguments {
    private final StringSink blockSink = new StringSink();
    private final StringSink tableSink = new StringSink();
    private CharSequence arguments;
    private CharSequence block;
    private int blockHi;
    private int blockLo;
    private int nameLo;
    private int position;
    private CharSequence table;
    private int tableHi;
    private int tableLo;

    public CharSequence getArguments() {
        return arguments;
    }

    /**
     * The end of the sub-query part of the name last read, in {@link #getBlockSource}.
     */
    public int getBlockHi() {
        return blockHi;
    }

    public int getBlockLo() {
        return blockLo;
    }

    /**
     * The character sequence holding the sub-query part of the name last read at [{@link #getBlockLo}, {@link #getBlockHi}).
     */
    public CharSequence getBlockSource() {
        return block;
    }

    /**
     * The name last read, as the hint spells it.
     */
    public CharSequence getName() {
        return arguments.subSequence(nameLo, position);
    }

    /**
     * The current cursor offset inside {@link #getArguments()}, just past the token last returned by {@link #next()}.
     */
    public int getPosition() {
        return position;
    }

    /**
     * The end of the table part of the name last read, in {@link #getTableSource}: its start for a name of a sub-query.
     */
    public int getTableHi() {
        return tableHi;
    }

    public int getTableLo() {
        return tableLo;
    }

    /**
     * The character sequence holding the table part of the name last read at [{@link #getTableLo}, {@link #getTableHi}).
     */
    public CharSequence getTableSource() {
        return table;
    }

    /**
     * Whether the name last read names a sub-query, or a table of one.
     */
    public boolean hasBlock() {
        return blockLo > -1;
    }

    /**
     * Whether the name last read names the table {@code table}, of a sub-query or not.
     */
    public boolean isTable(CharSequence table) {
        return table != null && Chars.equalsIgnoreCase(table, this.table, tableLo, tableHi);
    }

    public Token next() {
        final int n = arguments.length();
        while (position < n && arguments.charAt(position) == SqlHints.HINTS_PARAMS_DELIMITER) {
            position++;
        }
        if (position == n) {
            return Token.END;
        }
        final char c = arguments.charAt(position);
        if (c == '(' || c == ')') {
            position++;
            return c == '(' ? Token.OPEN : Token.CLOSE;
        }
        nameLo = position;
        readPart(tableSink, false);
        block = arguments;
        blockLo = blockHi = -1;
        if (position < n && arguments.charAt(position) == '@') {
            position++;
            readPart(blockSink, true);
        }
        return Token.NAME;
    }

    public HintArguments of(CharSequence arguments) {
        this.arguments = arguments;
        position = 0;
        return this;
    }

    private static boolean isSeparator(char c) {
        return c == SqlHints.HINTS_PARAMS_DELIMITER || c == '(' || c == ')' || c == '@';
    }

    /**
     * Reads one part of a name starting at {@link #position}, advancing past it and unescaping doubled quotes when
     * present.
     */
    private void readPart(StringSink sink, boolean isBlock) {
        final int n = arguments.length();
        final boolean isQuoted = position < n && arguments.charAt(position) == '"';
        if (isQuoted) {
            position++;
        }
        final int start = position;
        CharSequence source = arguments;
        int lo = start;
        int hi;
        if (isQuoted) {
            boolean isEscaped = false;
            while (position < n) {
                final char c = arguments.charAt(position);
                if (c == '"') {
                    if (position + 1 < n && arguments.charAt(position + 1) == '"') {
                        if (!isEscaped) {
                            sink.clear();
                            sink.put(arguments, start, position);
                            isEscaped = true;
                        }
                        sink.put('"');
                        position += 2;
                        continue;
                    }
                    break;
                }
                if (isEscaped) {
                    sink.put(c);
                }
                position++;
            }
            if (isEscaped) {
                source = sink;
                lo = 0;
                hi = sink.length();
            } else {
                hi = position;
            }
            if (position < n) {
                position++;
            }
        } else {
            while (position < n && !isSeparator(arguments.charAt(position))) {
                position++;
            }
            hi = position;
        }
        if (isBlock) {
            block = source;
            blockLo = lo;
            blockHi = hi;
        } else {
            table = source;
            tableLo = lo;
            tableHi = hi;
        }
    }

    public enum Token {
        CLOSE,
        END,
        NAME,
        OPEN
    }
}
