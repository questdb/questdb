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

package io.questdb.std.str;

import io.questdb.std.Chars;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class StringSink implements MutableUtf16Sink, CharSequence, CloneableMutable, Utf16Sink {
    private final int initialCapacity;
    private char[] buffer;
    private int pos;
    private int[] ryuE10;

    public StringSink() {
        this(16);
    }

    public StringSink(int initialCapacity) {
        this.initialCapacity = initialCapacity;
        this.buffer = new char[initialCapacity];
        this.pos = 0;
    }

    public int capacity() {
        return buffer.length;
    }

    @Override
    public char charAt(int index) {
        return buffer[index];
    }

    public void clear(int pos) {
        this.pos = pos;
    }

    @Override
    public void clear() {
        clear(0);
    }

    /**
     * Empties the sink, and gives it back its initial capacity when it has room for more than
     * {@code maxRetainedCapacity} chars, so that a sink one large use grew does not keep that memory.
     */
    public void clearAndTrim(int maxRetainedCapacity) {
        if (buffer.length > maxRetainedCapacity) {
            restoreInitialCapacity();
        } else {
            clear();
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> T copy() {
        return (T) new String(buffer, 0, pos);
    }

    @Override
    public boolean equals(Object obj) {
        if (obj instanceof CharSequence cs) {
            int len = cs.length();
            if (len == pos) {
                for (int i = 0; i < len; i++) {
                    if (buffer[i] != cs.charAt(i)) {
                        return false;
                    }
                }
                return true;
            }
        }
        return false;
    }

    @Override
    public int hashCode() {
        return Chars.hashCode(buffer, 0, pos);
    }

    public int indexOf(@NotNull String s) {
        return Chars.indexOf(this, 0, pos, s);
    }

    public int indexOf(@NotNull String s, int fromIndex) {
        return Chars.indexOf(this, Math.min(fromIndex, pos), pos, s);
    }

    public int lastIndexOf(@NotNull String s) {
        return Chars.lastIndexOf(this, 0, pos, s);
    }

    public int lastIndexOf(@NotNull String s, int fromIndex) {
        return Chars.lastIndexOf(this, 0, Math.min(fromIndex + s.length(), pos), s);
    }

    @Override
    public int length() {
        return pos;
    }

    @Override
    public Utf16Sink put(@Nullable CharSequence cs) {
        if (cs != null) {
            int len = cs.length();
            checkCapacity(len);
            for (int i = 0; i < len; i++) {
                buffer[pos + i] = cs.charAt(i);
            }
            pos += len;
        }
        return this;
    }

    @Override
    public Utf16Sink put(@NotNull CharSequence cs, int lo, int hi) {
        int len = hi - lo;
        checkCapacity(len);
        for (int i = lo; i < hi; i++) {
            buffer[pos + i - lo] = cs.charAt(i);
        }
        pos += len;
        return this;
    }

    @Override
    public Utf16Sink put(char c) {
        checkCapacity(1);
        buffer[pos++] = c;
        return this;
    }

    @Override
    public Utf16Sink put(char @NotNull [] chars, int start, int len) {
        checkCapacity(len);
        System.arraycopy(chars, start, buffer, pos, len);
        pos += len;
        return this;
    }

    public Utf16Sink put(char c, int n) {
        checkCapacity(n);
        for (int i = 0; i < n; i++) {
            buffer[pos + i] = c;
        }
        pos += n;
        return this;
    }

    public Utf16Sink putStringSink(@Nullable StringSink sink) {
        // Subclasses may expose different text through length() and charAt().
        if (sink == null || sink.getClass() != StringSink.class) {
            return put((CharSequence) sink);
        }
        return put(sink.buffer, 0, sink.pos);
    }

    public void replace(char from, char to) {
        for (int i = 0; i < pos; i++) {
            if (buffer[i] == from) {
                buffer[i] = to;
            }
        }
    }

    /**
     * Empties the sink and gives it back the capacity it was created with, so that a sink one large use grew does not
     * keep that memory.
     */
    public void restoreInitialCapacity() {
        buffer = new char[initialCapacity];
        pos = 0;
    }

    @Override
    public int[] ryuScratch() {
        if (ryuE10 == null) {
            ryuE10 = new int[1];
        }
        return ryuE10;
    }

    public void setCharAt(int index, char ch) {
        buffer[index] = ch;
    }

    @Override
    public @NotNull CharSequence subSequence(int lo, int hi) {
        return new String(buffer, lo, hi - lo);
    }

    /* Either IDEA or FireBug complain, annotation galore */
    @NotNull
    @Override
    public String toString() {
        return new String(buffer, 0, pos);
    }

    public void trimTo(int pos) {
        clear(pos);
    }

    private void checkCapacity(int extra) {
        int len = pos + extra;
        if (buffer.length >= len) {
            return;
        }
        len = Math.max(pos * 2, len);
        final char[] n = new char[len];
        System.arraycopy(buffer, 0, n, 0, pos);
        buffer = n;
    }
}
