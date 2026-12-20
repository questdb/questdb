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

package io.questdb.cutlass.http;

import io.questdb.std.Unsafe;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8Sink;
import io.questdb.std.str.Utf8s;

public class HttpSemantics {
    /**
     * Counts characters in {@code text} that require a backslash escape inside an RFC 9110
     * quoted-string ({@code "} and {@code \}), or returns {@code -1} if {@code text} contains
     * an RFC 5234 control character ({@code 0x00..0x1F} or {@code 0x7F}).
     */
    public static int countQuotedStringEscapes(CharSequence text) {
        int escapes = 0;
        for (int i = 0, n = text.length(); i < n; i++) {
            final char c = text.charAt(i);
            if (isControlChar(c)) {
                return -1;
            }
            if (c == '"' || c == '\\') {
                escapes++;
            }
        }
        return escapes;
    }

    /**
     * Returns true when {@code text} contains an RFC 5234 control character
     * ({@code 0x00..0x1F} or {@code 0x7F}).
     */
    public static boolean hasControlChar(Utf8Sequence text) {
        for (int i = 0, n = text.size(); i < n; i++) {
            final byte b = text.byteAt(i);
            if (b >= 0 && isControlChar((char) b)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns true when {@code c} is an RFC 5234 CTL ({@code 0x00..0x1F} or {@code 0x7F}).
     * HTTP header field values reject all CTLs other than HTAB, and filenames and redirect
     * targets require none of them.
     */
    public static boolean isControlChar(char c) {
        return c < 0x20 || c == 0x7F;
    }

    /**
     * Check whether c is a <a href="https://www.rfc-editor.org/rfc/rfc9110.html#section-5.6.2-3">delimiter</a>.
     *
     * @param c the character to check
     * @return true if c is a delimiter
     */
    public static boolean isDelimiter(char c) {
        return switch (c) {
            case '"', '(', ')', ',', '/', ':', ';', '<', '=', '>', '?', '@', '[', '\\', ']', '{', '}' -> true;
            default -> false;
        };
    }

    /**
     * Check whether c is a <a href="https://www.rfc-editor.org/rfc/rfc9110.html#section-5.6.2">token</a>.
     *
     * @param c the character to check
     * @return true if c is a token
     */
    public static boolean isToken(char c) {
        return c > 32 && c < 127 && !isDelimiter(c);
    }

    /**
     * Writes {@code text} as the content of an RFC 9110 quoted-string, escaping {@code "}
     * and {@code \} with a leading backslash. Callers must reject control characters before
     * calling this method, since CR and LF terminate header lines.
     */
    public static void putQuotedStringContent(Utf8Sink sink, CharSequence text) {
        final int n = text.length();
        int i = 0;
        while (i < n) {
            final char c = text.charAt(i++);
            assert !isControlChar(c);
            if (c < 128) {
                if (c == '"' || c == '\\') {
                    sink.putAscii('\\');
                }
                sink.putAscii(c);
            } else {
                i = Utf8s.encodeUtf16Char(sink, text, n, i, c);
            }
        }
    }

    /**
     * Writes {@code text} as the content of an RFC 9110 quoted-string, escaping {@code "}
     * and {@code \} with a leading backslash. Callers must reject control characters before
     * calling this method, since CR and LF terminate header lines.
     */
    public static void putQuotedStringContent(Utf8Sink sink, Utf8Sequence text) {
        for (int i = 0, n = text.size(); i < n; i++) {
            final byte b = text.byteAt(i);
            assert b < 0 || !isControlChar((char) b);
            if (b == '"' || b == '\\') {
                sink.putAscii('\\');
            }
            sink.putAny(b);
        }
    }

    /**
     * Swallow the next character if it's a delimiter.
     *
     * @param lo the ptr to start swallowing from.
     * @param hi the last ptr to check.
     * @return the address of the next character if c is a delimiter.
     */
    public static long swallowNextDelimiter(long lo, long hi) {
        if (lo < hi && isDelimiter((char) Unsafe.getByte(lo))) {
            return lo + 1;
        }
        return lo;
    }

    /**
     * Swallow optional whitespaces.
     *
     * @param lo the ptr to start swallowing from.
     * @param hi the last ptr to check.
     * @return the address of the first character that isn't a whitespace.
     */
    public static long swallowOWS(long lo, long hi) {
        while (lo < hi && (char) Unsafe.getByte(lo) == ' ') {
            lo++;
        }
        return lo;
    }

    /**
     * Swallow <a href="https://www.rfc-editor.org/rfc/rfc9110.html#section-5.6.2">token</a>.
     *
     * @param lo the ptr to start swallowing from.
     * @param hi the last ptr to check.
     * @return the address of the first character that isn't a token.
     */
    public static long swallowTokens(long lo, long hi) {
        while (lo < hi && isToken((char) Unsafe.getByte(lo))) {
            lo++;
        }
        return lo;
    }
}
