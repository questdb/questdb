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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableUtils;
import io.questdb.griffin.engine.functions.str.TrimType;
import io.questdb.std.Chars;
import io.questdb.std.FiberLocal;
import io.questdb.std.Numbers;
import io.questdb.std.RetainedRoom;
import io.questdb.std.SwarUtils;
import io.questdb.std.Unsafe;
import io.questdb.std.Utf8StringIntHashMap;
import io.questdb.std.Utf8StringObjHashMap;
import io.questdb.std.Vect;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.lang.ref.Reference;

import static io.questdb.cairo.VarcharTypeDriver.VARCHAR_INLINED_PREFIX_BYTES;
import static io.questdb.cairo.VarcharTypeDriver.VARCHAR_INLINED_PREFIX_MASK;
import static io.questdb.std.Misc.getThreadLocalUtf8Sink;

/**
 * UTF-8 specific variant of the {@link Chars} utility.
 */
public final class Utf8s {
    private static final long ASCII_MASK = 0x8080808080808080L;
    private static final long DOT_WORD = SwarUtils.broadcast((byte) '.');
    private static final char[] HEX_CHARS = "0123456789ABCDEF".toCharArray();
    private static final FiberLocal<RetainedStringSink> tlSink = new FiberLocal<>(RetainedStringSink::new);

    private Utf8s() {
    }

    /**
     * Lexicographically compares two UTF-8 sequences.
     * <br>
     * The comparison is based on the codepoints of the characters in the sequences.
     * This definition differs from lexical comparison as defined in the Java language specification, where
     * the comparison is based values of char values of Strings. It may produce different results when comparing
     * sequences that contain characters outside the Basic Multilingual Plane (BMP).
     * <br>
     * This method assume that the sequences are valid UTF-8 sequences and does not perform any validation.
     * <br>
     * This method is optimized for VARCHAR column values which store a 6-byte prefix in the auxiliary vector.
     * When comparing such values, it first compares the prefixes (from aux memory) and only accesses the
     * data vector if the prefixes are equal and the strings are longer than 6 bytes.
     *
     * @param l left sequence
     * @param r right sequence
     * @return a negative integer, zero, or a positive integer as the left sequence is less than, equal to, or greater than the right sequence
     */
    public static int compare(Utf8Sequence l, Utf8Sequence r) {
        if (l == r) {
            return 0;
        }
        if (l == null) {
            return -1;
        }
        if (r == null) {
            return 1;
        }

        final long lPrefix = l.zeroPaddedSixPrefix();
        final long rPrefix = r.zeroPaddedSixPrefix();
        if (lPrefix != rPrefix) {
            // Compare prefixes as big-endian for correct lexicographic order.
            // Since the prefix is stored in little-endian, we reverse bytes first.
            return Long.compareUnsigned(Long.reverseBytes(lPrefix), Long.reverseBytes(rPrefix));
        }

        // Prefixes are equal - compare remaining bytes from data vector.
        final int ll = l.size();
        final int rl = r.size();
        final int min = Math.min(ll, rl);

        // Compare 8 bytes at a time.
        int i = VARCHAR_INLINED_PREFIX_BYTES;
        for (; i <= min - Long.BYTES; i += Long.BYTES) {
            final long lLong = l.longAt(i);
            final long rLong = r.longAt(i);
            if (lLong != rLong) {
                return Long.compareUnsigned(Long.reverseBytes(lLong), Long.reverseBytes(rLong));
            }
        }

        // Compare remaining bytes.
        for (; i < min; i++) {
            final int k = Numbers.compareUnsigned(l.byteAt(i), r.byteAt(i));
            if (k != 0) {
                return k;
            }
        }

        return Integer.compare(ll, rl);
    }

    public static boolean contains(@NotNull Utf8Sequence sequence, @NotNull Utf8Sequence term) {
        return indexOf(sequence, 0, sequence.size(), term) != -1;
    }

    public static boolean containsAscii(@NotNull Utf8Sequence sequence, @NotNull CharSequence asciiTerm) {
        return indexOfAscii(sequence, 0, sequence.size(), asciiTerm) != -1;
    }

    // Pattern has to be lower-case.
    public static boolean containsLowerCaseAscii(@NotNull Utf8Sequence sequence, @NotNull Utf8Sequence asciiTerm) {
        return indexOfLowerCaseAscii(sequence, 0, sequence.size(), asciiTerm) != -1;
    }

    /**
     * Validates and copies the byte range {@code [byteLo, byteHi)} of {@code seq} into {@code sink}
     * in a single pass.
     * <p>
     * Unlike {@link #strCpy(Utf8Sequence, int, int, Utf8Sink)}, which takes character indices,
     * this method slices by byte offsets. When this method encounters an invalid UTF-8 sequence or
     * a multi-byte sequence truncated at {@code byteHi}, it returns {@code false}; the sink may
     * hold a partial prefix and the caller must clear or discard it.
     *
     * @param seq    input UTF-8 sequence
     * @param byteLo inclusive start byte offset
     * @param byteHi exclusive end byte offset
     * @param sink   destination sink
     * @return {@code true} if {@code [byteLo, byteHi)} contains valid UTF-8 and completes the copy,
     * {@code false} if this method encounters an invalid UTF-8 sequence
     */
    public static boolean copyValidUtf8Bytes(
            @NotNull Utf8Sequence seq,
            int byteLo,
            int byteHi,
            @NotNull Utf8Sink sink
    ) {
        assert byteLo >= 0 && byteLo <= byteHi && byteHi <= seq.size() : "byteLo=" + byteLo + ", byteHi=" + byteHi + ", size=" + seq.size();
        if (seq.isAscii()) {
            sink.putAscii(seq.asAsciiCharSequence(), byteLo, byteHi);
            return true;
        }
        for (int i = byteLo; i < byteHi; ) {
            final byte b = seq.byteAt(i);
            if (b < 0) {
                final int n = validateUtf8MultiByte(seq, i, byteHi, b);
                if (n == -1) {
                    return false;
                }
                sink.put(b);
                for (int j = 1; j < n; j++) {
                    sink.put(seq.byteAt(i + j));
                }
                i += n;
            } else {
                sink.putAscii((char) b);
                i++;
            }
        }
        return true;
    }

    /**
     * Converts a direct UTF8 sequence to UTF16, returning an ASCII view when possible.
     *
     * @throws CairoException if the sequence contains malformed UTF8
     */
    public static CharSequence directUtf8ToUtf16(
            @NotNull DirectUtf8Sequence utf8CharSeq,
            @NotNull MutableUtf16Sink tempSink
    ) {
        if (utf8CharSeq.isAscii()) {
            return utf8CharSeq.asAsciiCharSequence();
        }
        utf8ToUtf16Unchecked(utf8CharSeq, tempSink);
        return tempSink;
    }

    public static int encodeUtf16Char(@NotNull Utf8Sink sink, @NotNull CharSequence cs, int hi, int i, char c) {
        if (c < 2048) {
            sink.put((byte) (192 | c >> 6));
            sink.put((byte) (128 | c & 63));
        } else if (Character.isSurrogate(c)) {
            i = encodeUtf16Surrogate(sink, c, cs, i, hi);
        } else {
            sink.put((byte) (224 | c >> 12));
            sink.put((byte) (128 | c >> 6 & 63));
            sink.put((byte) (128 | c & 63));
        }
        return i;
    }

    /**
     * Encodes the given UTF-16 string or its fragment to UTF-8 and appends it
     * to this sink.
     *
     * @param sink     destination sink
     * @param cs       UTF-16 source string
     * @param maxBytes maximum number of bytes to write to sink; the limit is applied
     *                 with character boundaries, so the actual number of written bytes
     *                 may be lower than this value
     * @return true if the string was written fully; false otherwise
     */
    public static boolean encodeUtf16WithLimit(@NotNull Utf8Sink sink, @NotNull CharSequence cs, int maxBytes) {
        final int len = cs.length();
        int bytes = 0;
        int i = 0;
        while (i < len) {
            char c = cs.charAt(i++);
            if (c < 128) {
                if (bytes + 1 > maxBytes) {
                    return false;
                }
                sink.putAscii(c);
                bytes++;
            } else if (c < 2048) {
                if (bytes + 2 > maxBytes) {
                    return false;
                }
                sink.put((byte) (192 | c >> 6));
                sink.put((byte) (128 | c & 63));
                bytes += 2;
            } else if (Character.isSurrogate(c)) {
                boolean valid = Character.isHighSurrogate(c);
                int dword = c;
                if (valid) {
                    if (len - i < 1) {
                        valid = false;
                    } else {
                        char c2 = cs.charAt(i++);
                        if (Character.isLowSurrogate(c2)) {
                            dword = Character.toCodePoint(c, c2);
                        } else {
                            valid = false;
                        }
                    }
                }

                if (!valid) {
                    if (bytes + 1 > maxBytes) {
                        return false;
                    }
                    sink.putAscii('?');
                    bytes++;
                } else {
                    if (bytes + 4 > maxBytes) {
                        return false;
                    }
                    sink.put((byte) (240 | dword >> 18));
                    sink.put((byte) (128 | dword >> 12 & 63));
                    sink.put((byte) (128 | dword >> 6 & 63));
                    sink.put((byte) (128 | dword & 63));
                    bytes += 4;
                }
            } else {
                if (bytes + 3 > maxBytes) {
                    return false;
                }
                sink.put((byte) (224 | c >> 12));
                sink.put((byte) (128 | c >> 6 & 63));
                sink.put((byte) (128 | c & 63));
                bytes += 3;
            }
        }
        return true;
    }

    public static boolean endsWith(@NotNull Utf8Sequence seq, @NotNull Utf8Sequence endsWith) {
        int endsWithSize = endsWith.size();
        if (endsWithSize == 0) {
            return true;
        }
        int seqSize = seq.size();
        return seqSize >= endsWithSize && equalSuffixBytes(seq, endsWith, seqSize, endsWithSize);
    }

    public static boolean endsWithAscii(@NotNull Utf8Sequence seq, @NotNull CharSequence endsAscii) {
        int l = endsAscii.length();
        if (l == 0) {
            return true;
        }

        int size = seq.size();
        return !(size == 0 || size < l) && equalsAscii(endsAscii, seq, size - l, size);
    }

    public static boolean endsWithAscii(@NotNull Utf8Sequence us, char asciiChar) {
        final int size = us.size();
        return size != 0 && asciiChar == us.byteAt(size - 1);
    }

    // Pattern has to be lower-case.
    public static boolean endsWithLowerCaseAscii(@NotNull Utf8Sequence seq, @NotNull Utf8Sequence asciiEnds) {
        final int size = asciiEnds.size();
        if (size == 0) {
            return true;
        }
        final int seqSize = seq.size();
        return !(seqSize == 0 || seqSize < size) && equalsAsciiLowerCase(asciiEnds, seq, seqSize - size, seqSize);
    }

    /**
     * Checks if the given UTF-8 sequences contain equal strings. Co-exists with
     * {@link #equals(Utf8Sequence, Utf8Sequence)} merely to avoid megamorphism
     * in {@link Utf8StringIntHashMap} and {@link Utf8StringObjHashMap}. Also, unlike
     * the general equals method, this one doesn't allow nulls.
     *
     * @param l left sequence to compare
     * @param r right sequence to compare
     * @return true if the sequences contain equal strings, false otherwise
     */
    public static boolean equals(@NotNull DirectUtf8Sequence l, @NotNull Utf8String r) {
        final int lSize = l.size();
        return lSize == r.size() && dataEquals(l, r, 0, lSize);
    }

    public static boolean equals(@NotNull Utf8Sequence l, long lSixPrefix, @NotNull Utf8Sequence r, long rSixPrefix) {
        final int lSize = l.size();
        return lSize == r.size() && lSixPrefix == rSixPrefix && dataEquals(l, r, VARCHAR_INLINED_PREFIX_BYTES, lSize);
    }

    public static boolean equals(@Nullable Utf8Sequence l, @Nullable Utf8Sequence r) {
        if (l == null && r == null) {
            return true;
        }
        if (l == null || r == null) {
            return false;
        }
        final int lSize = l.size();
        return lSize == r.size()
                && l.zeroPaddedSixPrefix() == r.zeroPaddedSixPrefix()
                && dataEquals(l, r, VARCHAR_INLINED_PREFIX_BYTES, lSize);
    }

    public static boolean equals(@NotNull Utf8Sequence l, int lLo, int lHi, @NotNull Utf8Sequence r, int rLo, int rHi) {
        if (l == r) {
            return true;
        }
        int ll = lHi - lLo;
        if (ll != rHi - rLo) {
            return false;
        }
        for (int i = 0; i < ll; i++) {
            if (l.byteAt(i + lLo) != r.byteAt(i + rLo)) {
                return false;
            }
        }
        return true;
    }

    public static boolean equals(DirectUtf8Sink l, long rPtr, int rLen) {
        if (l.size() != rLen) {
            return false;
        }
        return Vect.memeq(l.ptr(), rPtr, rLen);
    }

    public static boolean equalsAscii(@NotNull CharSequence lAsciiSeq, int lLo, int lHi, @NotNull Utf8Sequence rSeq, int rLo, int rHi) {
        int ll = lHi - lLo;
        if (ll != rHi - rLo) {
            return false;
        }
        for (int i = 0; i < ll; i++) {
            if (lAsciiSeq.charAt(i + lLo) != rSeq.byteAt(i + rLo)) {
                return false;
            }
        }
        return true;
    }

    public static boolean equalsAscii(@NotNull CharSequence asciiSeq, @NotNull Utf8Sequence seq) {
        int len;
        if ((len = asciiSeq.length()) != seq.size()) {
            return false;
        }
        for (int index = 0; index < len; index++) {
            if (asciiSeq.charAt(index) != seq.byteAt(index)) {
                return false;
            }
        }
        return true;
    }

    public static boolean equalsAscii(@NotNull CharSequence asciiSeq, long rLo, long rHi) {
        int rLen = (int) (rHi - rLo);
        if (rLen != asciiSeq.length()) {
            return false;
        }
        for (int i = 0; i < rLen; i++) {
            if (asciiSeq.charAt(i) != (char) Unsafe.getByte(rLo + i)) {
                return false;
            }
        }
        return true;
    }

    public static boolean equalsAscii(@NotNull CharSequence lAsciiSeq, @NotNull Utf8Sequence rSeq, int rLo, int rHi) {
        int ll = lAsciiSeq.length();
        if (ll != rHi - rLo) {
            return false;
        }
        for (int i = 0; i < ll; i++) {
            if (lAsciiSeq.charAt(i) != rSeq.byteAt(i + rLo)) {
                return false;
            }
        }
        return true;
    }

    public static boolean equalsIgnoreCaseAscii(@NotNull Utf8Sequence lSeq, @NotNull Utf8Sequence rSeq) {
        int size = lSeq.size();
        if (size != rSeq.size()) {
            return false;
        }
        for (int index = 0; index < size; index++) {
            if (toLowerCaseAscii(lSeq.byteAt(index)) != toLowerCaseAscii(rSeq.byteAt(index))) {
                return false;
            }
        }
        return true;
    }

    public static boolean equalsIgnoreCaseAscii(@NotNull Utf8Sequence lSeq, int lLo, int lHi, @NotNull Utf8Sequence rSeq, int rLo, int rHi) {
        if (lSeq == rSeq) {
            return true;
        }
        int ll = lHi - lLo;
        if (ll != rHi - rLo) {
            return false;
        }
        for (int i = 0; i < ll; i++) {
            if (toLowerCaseAscii(lSeq.byteAt(i + lLo)) != toLowerCaseAscii(rSeq.byteAt(i + rLo))) {
                return false;
            }
        }
        return true;
    }

    public static boolean equalsIgnoreCaseAscii(@NotNull CharSequence asciiSeq, @NotNull Utf8Sequence seq) {
        int len = asciiSeq.length();
        if (len != seq.size()) {
            return false;
        }
        for (int index = 0; index < len; index++) {
            if (Chars.toLowerCaseAscii(asciiSeq.charAt(index)) != toLowerCaseAscii(seq.byteAt(index))) {
                return false;
            }
        }
        return true;
    }

    public static boolean equalsNcAscii(@NotNull CharSequence asciiSeq, @Nullable Utf8Sequence seq) {
        return seq != null && equalsAscii(asciiSeq, seq);
    }

    public static boolean equalsUtf16(CharSequence l, Utf8Sequence r) {
        return equalsUtf16(l, 0, l.length(), r, 0, r.size());
    }

    public static boolean equalsUtf16(CharSequence c, int ci, int cn, Utf8Sequence u, int ui, int un) {
        while (ui < un && ci < cn) {
            int bytes = utf16Equals(c, ci, cn, u, ui, un);
            switch (bytes) {
                case 4:
                    // 4 bytes decoded from UTF-8 sequence
                    ci++;
                    // fall through
                case 1:
                case 2:
                case 3:
                    // 1,2,3 bytes decoded from UTF-8 sequence
                    ci++;
                    ui += bytes;
                    break;
                default:
                    // Not equal or malformed
                    return false;
            }
        }
        return ui == un && ci == cn;
    }

    public static boolean equalsUtf16Nc(CharSequence l, Utf8Sequence r) {
        if (l == null || r == null) {
            return l == r;
        }

        return equalsUtf16(l, r);
    }

    public static int getUtf8Codepoint(int b1, int b2, int b3, int b4) {
        return b1 << 18 ^ b2 << 12 ^ b3 << 6 ^ b4 ^ 3678080;
    }

    /**
     * Validates if the bytes between lo,hi addresses belong to a valid UTF8 sequence.
     *
     * @return -1 if bytes are not a UTF8 sequence, 0 if this is ASCII sequence and 1 if it is non-ascii UTF8 sequence.
     */
    public static int getUtf8SequenceType(long lo, long hi) {
        long p = lo;
        int sequenceType = 0;
        while (p < hi) {
            byte b = Unsafe.getByte(p);
            if (b < 0) {
                int n = validateUtf8MultiByte(p, hi, b);
                if (n == -1) {
                    // UTF8 error
                    return -1;
                }
                p += n;
                // non-ASCII sequence
                sequenceType = 1;
            } else {
                ++p;
            }
        }
        return sequenceType;
    }

    /**
     * Strictly greater than (&gt;) comparison of two UTF8 sequences in lexicographical
     * order. For example, for:
     * l = aaaaa
     * r = aaaaaaa
     * the l &gt; r will produce "false", however for:
     * l = bbbb
     * r = aaaaaaa
     * the l &gt; r will produce "true", because b &gt; a.
     *
     * @param l left sequence, can be null
     * @param r right sequence, can be null
     * @return if either l or r is "null", the return value false, otherwise sequences are compared lexicographically.
     */
    public static boolean greaterThan(@Nullable Utf8Sequence l, @Nullable Utf8Sequence r) {
        if (l == null || r == null) {
            return false;
        }

        final int ll = l.size();
        final int rl = r.size();
        final int min = Math.min(ll, rl);
        for (int i = 0; i < min; i++) {
            final int k = Numbers.compareUnsigned(l.byteAt(i), r.byteAt(i));
            if (k != 0) {
                return k > 0;
            }
        }
        return ll > rl;
    }

    public static boolean hasDots(Utf8Sequence value) {
        final int len = value.size();
        int i = 0;
        for (; i < len - 7; i += 8) {
            final long word = value.longAt(i);
            if (SwarUtils.markZeroBytes(word ^ DOT_WORD) != 0) {
                return true;
            }
        }
        for (; i < len; i++) {
            if (value.byteAt(i) == '.') {
                return true;
            }
        }
        return false;
    }

    public static int hashCode(@NotNull Utf8Sequence value) {
        int size = value.size();
        if (size == 0) {
            return 0;
        }
        int h = 0;
        for (int p = 0; p < size; p++) {
            h = 31 * h + value.byteAt(p);
        }
        return h;
    }

    public static int hashCode(@NotNull Utf8Sequence value, int lo, int hi) {
        if (hi == lo) {
            return 0;
        }
        int h = 0;
        for (int p = lo; p < hi; p++) {
            h = 31 * h + value.byteAt(p);
        }
        return h;
    }

    public static int indexOf(@NotNull Utf8Sequence seq, int seqLo, int seqHi, @NotNull Utf8Sequence term) {
        int termSize = term.size();
        if (termSize == 0) {
            return 0;
        }

        byte first = term.byteAt(0);
        int max = seqHi - termSize;

        for (int i = seqLo; i <= max; ++i) {
            if (seq.byteAt(i) != first) {
                do {
                    ++i;
                } while (i <= max && seq.byteAt(i) != first);
            }

            if (i <= max) {
                int j = i + 1;
                int end = j + termSize - 1;
                for (int k = 1; j < end && seq.byteAt(j) == term.byteAt(k); ++k) {
                    ++j;
                }
                if (j == end) {
                    return i;
                }
            }
        }

        return -1;
    }

    public static int indexOf(@NotNull Utf8Sequence seq, int seqLo, int seqHi, @NotNull Utf8Sequence term, int occurrence) {
        if (occurrence == 0) {
            return -1;
        }

        int termSize = term.size();
        if (termSize == 0) {
            return 0;
        }

        byte first = term.byteAt(0);
        int max = seqHi - termSize;

        int count = 0;
        if (occurrence > 0) {
            for (int i = seqLo; i <= max; i++) {
                if (seq.byteAt(i) != first) {
                    do {
                        ++i;
                    } while (i <= max && seq.byteAt(i) != first);
                }

                if (i <= max) {
                    int j = i + 1;
                    int end = j + termSize - 1;
                    for (int k = 1; j < end && seq.byteAt(j) == term.byteAt(k); ++k) {
                        ++j;
                    }
                    if (j == end) {
                        count++;
                        if (count == occurrence) {
                            return i;
                        }
                    }
                }
            }
        } else {    // if occurrence is negative, search in reverse
            for (int i = seqHi - termSize; i >= seqLo; i--) {
                if (seq.byteAt(i) != first) {
                    do {
                        --i;
                    } while (i >= seqLo && seq.byteAt(i) != first);
                }

                if (i >= seqLo) {
                    int j = i + 1;
                    int end = j + termSize - 1;
                    for (int k = 1; j < end && seq.byteAt(j) == term.byteAt(k); ++k) {
                        ++j;
                    }
                    if (j == end) {
                        count--;
                        if (count == occurrence) {
                            return i;
                        }
                    }
                }
            }
        }

        return -1;
    }

    public static int indexOfAscii(@NotNull Utf8Sequence seq, char asciiChar) {
        return indexOfAscii(seq, 0, asciiChar);
    }

    public static int indexOfAscii(@NotNull Utf8Sequence seq, int seqLo, char asciiChar) {
        return indexOfAscii(seq, seqLo, seq.size(), asciiChar);
    }

    public static int indexOfAscii(@NotNull Utf8Sequence seq, int seqLo, int seqHi, char asciiChar) {
        return indexOfAscii(seq, seqLo, seqHi, asciiChar, 1);
    }

    public static int indexOfAscii(@NotNull Utf8Sequence seq, int seqLo, int seqHi, @NotNull CharSequence asciiTerm) {
        int termLen = asciiTerm.length();
        if (termLen == 0) {
            return 0;
        }

        byte first = (byte) asciiTerm.charAt(0);
        int max = seqHi - termLen;

        for (int i = seqLo; i <= max; ++i) {
            if (seq.byteAt(i) != first) {
                do {
                    ++i;
                } while (i <= max && seq.byteAt(i) != first);
            }

            if (i <= max) {
                int j = i + 1;
                int end = j + termLen - 1;

                for (int k = 1; j < end && seq.byteAt(j) == asciiTerm.charAt(k); ++k) {
                    ++j;
                }

                if (j == end) {
                    return i;
                }
            }
        }

        return -1;
    }

    public static int indexOfAscii(@NotNull Utf8Sequence seq, int seqLo, int seqHi, @NotNull CharSequence asciiTerm, int occurrence) {
        int termLen = asciiTerm.length();
        if (termLen == 0) {
            return -1;
        }

        if (occurrence == 0) {
            return -1;
        }

        int foundIndex = -1;
        int count = 0;
        if (occurrence > 0) {
            for (int i = seqLo; i < seqHi; i++) {
                if (foundIndex == -1) {
                    if (seqHi - i < termLen) {
                        return -1;
                    }
                    if (seq.byteAt(i) == asciiTerm.charAt(0)) {
                        foundIndex = i;
                    }
                } else { // first character matched, try to match the rest of the term
                    if (seq.byteAt(i) != asciiTerm.charAt(i - foundIndex)) {
                        // start again from after where the first character was found
                        i = foundIndex;
                        foundIndex = -1;
                    }
                }

                if (foundIndex != -1 && i - foundIndex == termLen - 1) {
                    count++;
                    if (count == occurrence) {
                        return foundIndex;
                    } else {
                        foundIndex = -1;
                    }
                }
            }
        } else { // if occurrence is negative, search in reverse
            for (int i = seqHi - 1; i >= seqLo; i--) {
                if (foundIndex == -1) {
                    if (i - seqLo + 1 < termLen) {
                        return -1;
                    }
                    if (seq.byteAt(i) == asciiTerm.charAt(termLen - 1)) {
                        foundIndex = i;
                    }
                } else { // last character matched, try to match the rest of the term
                    if (seq.byteAt(i) != asciiTerm.charAt(termLen - 1 + i - foundIndex)) {
                        // start again from after where the first character was found
                        i = foundIndex;
                        foundIndex = -1;
                    }
                }

                if (foundIndex != -1 && foundIndex - i == termLen - 1) {
                    count--;
                    if (count == occurrence) {
                        return foundIndex + 1 - termLen;
                    } else {
                        foundIndex = -1;
                    }
                }
            }
        }

        return -1;
    }

    public static int indexOfAscii(@NotNull Utf8Sequence seq, int seqLo, int seqHi, char asciiChar, int occurrence) {
        if (occurrence == 0) {
            return -1;
        }

        int count = 0;
        if (occurrence > 0) {
            for (int i = seqLo; i < seqHi; i++) {
                if (seq.byteAt(i) == asciiChar) {
                    count++;
                    if (count == occurrence) {
                        return i;
                    }
                }
            }
        } else { // if occurrence is negative, search in reverse
            for (int i = seqHi - 1; i >= seqLo; i--) {
                if (seq.byteAt(i) == asciiChar) {
                    count--;
                    if (count == occurrence) {
                        return i;
                    }
                }
            }
        }

        return -1;
    }

    // Term has to be lower-case.
    public static int indexOfLowerCaseAscii(@NotNull Utf8Sequence seq, int seqLo, int seqHi, @NotNull Utf8Sequence termLC) {
        int termSize = termLC.size();
        if (termSize == 0) {
            return 0;
        }

        byte first = termLC.byteAt(0);
        int max = seqHi - termSize;

        for (int i = seqLo; i <= max; ++i) {
            if (toLowerCaseAscii(seq.byteAt(i)) != first) {
                do {
                    ++i;
                } while (i <= max && toLowerCaseAscii(seq.byteAt(i)) != first);
            }

            if (i <= max) {
                int j = i + 1;
                int end = j + termSize - 1;
                for (int k = 1; j < end && toLowerCaseAscii(seq.byteAt(j)) == termLC.byteAt(k); ++k) {
                    ++j;
                }
                if (j == end) {
                    return i;
                }
            }
        }

        return -1;
    }

    /**
     * Returns whether the sequence is ASCII. A {@code true} hint is trusted;
     * bytes are scanned only when the hint is conservatively {@code false}.
     */
    public static boolean isAscii(Utf8Sequence utf8) {
        return utf8 == null || utf8.isAscii() || isAsciiBytes0(utf8);
    }

    // checks 8 consecutive bytes at once for non-ASCII chars
    public static boolean isAscii(long w) {
        return (w & ASCII_MASK) == 0;
    }

    public static boolean isAscii(long ptr, int size) {
        long i = 0;
        if (size >= Long.BYTES) {
            for (long longLimit = size - Long.BYTES; i <= longLimit; i += Long.BYTES) {
                if (!isAscii(Unsafe.getLong(ptr + i))) {
                    return false;
                }
            }
            // Check a trailing partial word with one overlapping load instead
            // of up to seven individual byte loads.
            return i >= size || isAscii(Unsafe.getLong(ptr + size - Long.BYTES));
        }
        for (; i < size; i++) {
            if (Unsafe.getByte(ptr + i) < 0) {
                return false;
            }
        }
        return true;
    }

    public static boolean isAsciiJsonUtf16(long word) {
        if ((word & 0xff80ff80ff80ff80L) != 0) {
            return false;
        }
        // ASCII lanes cannot borrow unless a forbidden character is present.
        final long controls = word - 0x0020002000200020L;
        final long quotes = (word ^ 0x0022002200220022L) - 0x0001000100010001L;
        final long backslashes = (word ^ 0x005c005c005c005cL) - 0x0001000100010001L;
        return ((controls | quotes | backslashes) & 0x8000800080008000L) == 0;
    }

    public static int lastIndexOfAscii(@NotNull Utf8Sequence seq, char asciiTerm) {
        for (int i = seq.size() - 1; i > -1; i--) {
            if (seq.byteAt(i) == asciiTerm) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Returns the length of the UTF-8 sequence as the count of code points.
     * NOTE: this number is different from the length of the equivalent Java String,
     * which counts UTF-16 code words. A surrogate pair encodes one code point, but
     * counts as two in the length of a Java String.
     */
    public static int length(Utf8Sequence value) {
        if (value == null) {
            return TableUtils.NULL_LEN;
        }
        final int size = value.size();
        if (value.isAscii()) {
            return size;
        }

        int continuationByteCount = 0;
        int i = 0;
        for (; i <= size - Long.BYTES; i += Long.BYTES) {
            long c = value.longAt(i);
            long x = c & 0x8080808080808080L;
            long y = ~c << 1;
            long swarDelta = x & y;
            int delta = Long.bitCount(swarDelta);
            continuationByteCount += delta;
        }
        for (; i < size; i++) {
            int c = value.byteAt(i);
            int x = c & 0x80;
            int y = ~c << 1;
            int delta = (x & y) >>> 7;
            continuationByteCount += delta;
        }
        return size - continuationByteCount;
    }

    /**
     * Strictly less than (&lt;) comparison of two UTF8 sequences in lexicographical
     * order. For example, for:
     * l = aaaaa
     * r = aaaaaaa
     * the l &lt; r will produce "true", however for:
     * l = bbbb
     * r = aaaaaaa
     * the l &lt; r will produce "false", because b &lt; a.
     *
     * @param l left sequence, can be null
     * @param r right sequence, can be null
     * @return if either l or r is "null", the return value false, otherwise sequences are compared lexicographically.
     */
    public static boolean lessThan(@Nullable Utf8Sequence l, @Nullable Utf8Sequence r) {
        if (l == null || r == null) {
            return false;
        }

        final int ll = l.size();
        final int rl = r.size();
        final int min = Math.min(ll, rl);
        for (int i = 0; i < min; i++) {
            final int k = Numbers.compareUnsigned(l.byteAt(i), r.byteAt(i));
            if (k != 0) {
                return k < 0;
            }
        }
        return ll < rl;
    }

    public static boolean lessThan(@Nullable Utf8Sequence l, @Nullable Utf8Sequence r, boolean negated) {
        final boolean eq = Utf8s.equals(l, r);
        return negated ? (eq || Utf8s.greaterThan(l, r)) : (!eq && Utf8s.lessThan(l, r));
    }

    public static int lowerCaseAsciiHashCode(@NotNull Utf8Sequence value) {
        int size = value.size();
        if (size == 0) {
            return 0;
        }
        int h = 0;
        for (int p = 0; p < size; p++) {
            h = 31 * h + toLowerCaseAscii(value.byteAt(p));
        }
        return h;
    }

    public static int lowerCaseAsciiHashCode(@NotNull Utf8Sequence value, int lo, int hi) {
        if (hi == lo) {
            return 0;
        }
        int h = 0;
        for (int p = lo; p < hi; p++) {
            h = 31 * h + toLowerCaseAscii(value.byteAt(p));
        }
        return h;
    }

    public static void putSafe(long lo, long hi, @NotNull Utf16Sink sink) {
        putSafe0(lo, hi, sink);
    }

    public static void putSafe(long lo, long hi, @NotNull Utf8Sink sink) {
        putSafe0(lo, hi, sink);
    }

    public static void putSafe(@NotNull Utf8Sequence source, @NotNull Utf16Sink sink) {
        putSafe0(source, 0, source.size(), sink);
    }

    public static void putSafe(@NotNull Utf8Sequence source, @NotNull Utf8Sink sink) {
        putSafe0(source, 0, source.size(), sink);
    }

    public static void putSafe(@NotNull Utf8Sequence source, int lo, int hi, @NotNull Utf16Sink sink) {
        putSafe0(source, lo, hi, sink);
    }

    public static void putSafe(@NotNull Utf8Sequence source, int lo, int hi, @NotNull Utf8Sink sink) {
        putSafe0(source, lo, hi, sink);
    }

    /**
     * Does not delegate to {@link #startsWith(Utf8Sequence, long, Utf8Sequence, long)} in order
     * to prevent unneeded calculation of six-prefix when an earlier check fails.
     */
    public static boolean startsWith(@NotNull Utf8Sequence seq, @NotNull Utf8Sequence startsWith) {
        final int startsWithSize = startsWith.size();
        return startsWithSize == 0 || seq.size() >= startsWithSize && equalPrefixBytes(
                seq, seq.zeroPaddedSixPrefix(), startsWith, startsWith.zeroPaddedSixPrefix(), startsWithSize
        );
    }

    public static boolean startsWith(
            @NotNull Utf8Sequence seq,
            long seqSixPrefix,
            @NotNull Utf8Sequence startsWith,
            long startsWithSixPrefix
    ) {
        final int startsWithSize = startsWith.size();
        return startsWithSize == 0 || seq.size() >= startsWithSize &&
                equalPrefixBytes(seq, seqSixPrefix, startsWith, startsWithSixPrefix, startsWithSize);
    }

    public static boolean startsWithAscii(@NotNull Utf8Sequence seq, @NotNull CharSequence asciiStarts) {
        final int len = asciiStarts.length();
        return seq.size() >= len && equalsAscii(asciiStarts, seq, 0, len);
    }

    // Pattern has to be lower-case.
    public static boolean startsWithLowerCaseAscii(@NotNull Utf8Sequence seq, @NotNull Utf8Sequence asciiStarts) {
        final int size = asciiStarts.size();
        if (size == 0) {
            return true;
        }
        return seq.size() >= size && equalsAsciiLowerCase(asciiStarts, seq, size);
    }

    public static void strCpy(@NotNull Utf8Sequence src, int destLen, long destAddr) {
        for (int i = 0; i < destLen; i++) {
            Unsafe.putByte(destAddr + i, src.byteAt(i));
        }
    }

    public static void strCpy(long srcLo, long srcHi, @NotNull Utf8Sink dest) {
        for (long i = srcLo; i < srcHi; i++) {
            dest.putAny(Unsafe.getByte(i));
        }
    }

    /**
     * Copies a character-indexed substring of the given UTF-8 string.
     * <p>
     * Callers must check the return value ({@code -1} indicates invalid UTF-8 and leaves a partial
     * prefix in {@code sink}). For byte-offset slicing, use
     * {@link #copyValidUtf8Bytes(Utf8Sequence, int, int, Utf8Sink)} instead.
     *
     * @param seq    input UTF-8 string
     * @param charLo character start (note: not in bytes, but in actual characters)
     * @param charHi character end (exclusive; note: not in bytes, but in actual characters)
     * @param sink   destination sink
     * @return number of copied bytes or -1 if the input is not valid UTF-8
     */
    public static int strCpy(@NotNull Utf8Sequence seq, int charLo, int charHi, @NotNull Utf8Sink sink) {
        if (seq.isAscii()) {
            for (int i = charLo; i < charHi; i++) {
                sink.putAscii((char) seq.byteAt(i));
            }
            return charHi - charLo;
        }

        return strCpyNonAscii(seq, charLo, charHi, sink);
    }

    public static void strCpyAscii(char @NotNull [] srcChars, int srcLo, int srcLen, long destAddr) {
        for (int i = 0; i < srcLen; i++) {
            Unsafe.putByte(destAddr + i, (byte) srcChars[i + srcLo]);
        }
    }

    public static long strCpyAscii(@NotNull CharSequence asciiSrc, long destAddr) {
        strCpyAscii(asciiSrc, asciiSrc.length(), destAddr);
        return destAddr;
    }

    public static void strCpyAscii(@NotNull CharSequence asciiSrc, int srcLen, long destAddr) {
        strCpyAscii(asciiSrc, 0, srcLen, destAddr);
    }

    public static void strCpyAscii(@NotNull CharSequence asciiSrc, int srcLo, int srcLen, long destAddr) {
        for (int i = 0; i < srcLen; i++) {
            Unsafe.putByte(destAddr + i, (byte) asciiSrc.charAt(srcLo + i));
        }
    }

    /**
     * Encodes a CharSequence from UTF-16 to UTF-8, writing directly to native
     * memory at {@code destAddr}. Writes at most {@code maxBytes} bytes without
     * splitting multi-byte sequences. Invalid surrogates are replaced with '?'.
     *
     * @return the number of UTF-8 bytes written
     */
    public static int strCpyUtf8(@NotNull CharSequence src, long destAddr, int maxBytes) {
        int pos = 0;
        for (int i = 0, n = src.length(); i < n; i++) {
            char c = src.charAt(i);
            if (c < 0x80) {
                if (pos + 1 > maxBytes) break;
                Unsafe.putByte(destAddr + pos, (byte) c);
                pos++;
            } else if (c < 0x800) {
                if (pos + 2 > maxBytes) break;
                Unsafe.putByte(destAddr + pos, (byte) (192 | c >> 6));
                Unsafe.putByte(destAddr + pos + 1, (byte) (128 | c & 63));
                pos += 2;
            } else if (Character.isSurrogate(c)) {
                if (Character.isHighSurrogate(c) && i + 1 < n && Character.isLowSurrogate(src.charAt(i + 1))) {
                    if (pos + 4 > maxBytes) break;
                    int cp = Character.toCodePoint(c, src.charAt(i + 1));
                    Unsafe.putByte(destAddr + pos, (byte) (240 | cp >> 18));
                    Unsafe.putByte(destAddr + pos + 1, (byte) (128 | cp >> 12 & 63));
                    Unsafe.putByte(destAddr + pos + 2, (byte) (128 | cp >> 6 & 63));
                    Unsafe.putByte(destAddr + pos + 3, (byte) (128 | cp & 63));
                    pos += 4;
                    i++;
                } else {
                    if (pos + 1 > maxBytes) break;
                    Unsafe.putByte(destAddr + pos, (byte) '?');
                    pos++;
                }
            } else {
                if (pos + 3 > maxBytes) break;
                Unsafe.putByte(destAddr + pos, (byte) (224 | c >> 12));
                Unsafe.putByte(destAddr + pos + 1, (byte) (128 | c >> 6 & 63));
                Unsafe.putByte(destAddr + pos + 2, (byte) (128 | c & 63));
                pos += 3;
            }
        }
        return pos;
    }

    public static String stringFromUtf8Bytes(byte @NotNull [] bytes, int offset, int length) {
        if (length == 0) {
            return "";
        }
        final int hi = offset + length;
        final StringSink r = getThreadLocalSink();
        if (!utf8ToUtf16(bytes, offset, hi, r)) {
            r.clear();
            putSafe0(bytes, offset, hi, r);
            throw CairoException.malformedUtf8()
                    .put("cannot convert invalid UTF-8 sequence to UTF-16 [seq=")
                    .put(r)
                    .put(']');
        }
        return r.toString();
    }

    public static String stringFromUtf8Bytes(long lo, long hi) {
        if (hi == lo) {
            return "";
        }
        StringSink r = getThreadLocalSink();
        if (!utf8ToUtf16(lo, hi, r)) {
            throw CairoException.malformedUtf8()
                    .put("cannot convert invalid UTF-8 sequence to UTF-16 [seq=")
                    .putSafe(lo, hi)
                    .put(']');
        }
        return r.toString();
    }

    public static String stringFromUtf8Bytes(@NotNull Utf8Sequence seq) {
        if (seq.size() == 0) {
            return "";
        }
        StringSink b = getThreadLocalSink();
        final boolean isValid = seq instanceof DirectUtf8Sequence direct
                ? utf8ToUtf16(direct, b)
                : utf8ToUtf16(seq, b);
        if (!isValid) {
            throw CairoException.malformedUtf8()
                    .put("cannot convert invalid UTF-8 sequence to UTF-16 [seq=")
                    .putSafe(seq)
                    .put(']');
        }
        return b.toString();
    }

    public static String stringFromUtf8BytesSafe(@NotNull Utf8Sequence seq) {
        if (seq.size() == 0) {
            return "";
        }
        StringSink b = getThreadLocalSink();
        utf8ToUtf16OrPutSafe(seq, b);
        return b.toString();
    }

    /**
     * Implements strpos() with SQL semantics. Returns the 1-based position of a non-null
     * needle within a non-null haystack, and 0 if needle doesn't occur within haystack. An
     * empty needle is specified to occur at position 1 of any haystack (even an empty one).
     */
    public static int strpos(@NotNull Utf8Sequence haystack, @NotNull Utf8Sequence needle) {
        final int substrSize = needle.size();
        if (substrSize < 1) {
            return 1;
        }
        final int strSize = haystack.size();
        if (strSize < 1) {
            return 0;
        }

        OUTER:
        for (int i = 0, strPos = 0, n = strSize - substrSize + 1; i < n; i++) {
            final byte c = haystack.byteAt(i);
            // Only advance strPos if c is not a continuation byte
            if ((c & 0b1100_0000) != 0b1000_0000) {
                strPos++;
            }
            if (c == needle.byteAt(0)) {
                for (int k = 1; k < substrSize; k++) {
                    if (haystack.byteAt(i + k) != needle.byteAt(k)) {
                        continue OUTER;
                    }
                }
                return strPos;
            }
        }
        return 0;
    }

    public static String toString(@NotNull Utf8Sequence us, int start, int end, byte unescapeAscii) {
        final Utf8Sink sink = getThreadLocalUtf8Sink();
        final int lastChar = end - 1;
        for (int i = start; i < end; i++) {
            byte b = us.byteAt(i);
            sink.putAny(b);
            if (b == unescapeAscii && i < lastChar && us.byteAt(i + 1) == unescapeAscii) {
                i++;
            }
        }
        return sink.toString();
    }

    public static String toString(@Nullable Utf8Sequence s) {
        return s == null ? null : s.toString();
    }

    public static Utf8String toUtf8String(@Nullable Utf8Sequence s) {
        return s == null ? null : Utf8String.newInstance(s);
    }

    public static void trim(TrimType type, Utf8Sequence source, Utf8Sink sink) {
        if (source == null || source.size() == 0) {
            return;
        }
        int start = 0;
        int limit = source.size();
        if (type != TrimType.RTRIM) {
            while (start < limit && source.byteAt(start) == ' ') {
                start++;
            }
        }
        if (type != TrimType.LTRIM) {
            while (limit > start && source.byteAt(limit - 1) == ' ') {
                limit--;
            }
        }
        sink.putAny(source, start, limit);
    }

    // returns number of bytes required to hold UTF-16 string after conversion to UTF-8
    public static int utf8Bytes(CharSequence sequence) {
        int count = 0;
        int len = sequence.length();

        for (int i = 0; i < len; i++) {
            char ch = sequence.charAt(i);
            if (ch < 0x80) {
                count++;
            } else if (ch < 0x800) {
                count += 2;
            } else if (Character.isSurrogate(ch)) {
                if (Character.isHighSurrogate(ch)) {
                    if (i + 1 < len && Character.isLowSurrogate(sequence.charAt(i + 1))) {
                        // high + low surrogate
                        count += 4;
                        i++;
                    } else {
                        count += 1; // '?' (1 byte)
                    }
                } else {
                    count += 1;  // '?' (1 byte)
                }
            } else {
                count += 3;
            }
        }
        return count;
    }

    /**
     * Returns the number of UTF-8 bytes needed to encode the given sequence,
     * stopping when the cumulative count would exceed {@code maxBytes}.
     * Multi-byte characters are not split; surrogate handling matches
     * {@link #strCpyUtf8(CharSequence, long, int)}.
     */
    public static int utf8Bytes(@NotNull CharSequence sequence, int maxBytes) {
        int count = 0;
        int len = sequence.length();

        for (int i = 0; i < len; i++) {
            char ch = sequence.charAt(i);
            int charBytes;
            if (ch < 0x80) {
                charBytes = 1;
            } else if (ch < 0x800) {
                charBytes = 2;
            } else if (Character.isSurrogate(ch)) {
                if (Character.isHighSurrogate(ch) && i + 1 < len && Character.isLowSurrogate(sequence.charAt(i + 1))) {
                    charBytes = 4;
                    if (count + charBytes > maxBytes) break;
                    count += charBytes;
                    i++;
                    continue;
                } else {
                    charBytes = 1; // '?' replacement
                }
            } else {
                charBytes = 3;
            }
            if (count + charBytes > maxBytes) break;
            count += charBytes;
        }
        return count;
    }

    /**
     * A specialised function to decode a single UTF-8 character.
     * Used when it doesn't make sense to allocate a temporary sink.
     * Returns 0 in the case of a surrogate pair.
     *
     * @param seq input sequence
     * @return an integer-encoded tuple (decoded number of bytes, character in UTF-16 encoding, stored as short type)
     */
    public static int utf8CharDecode(Utf8Sequence seq) {
        return utf8CharDecode(seq, 0);
    }

    /**
     * A specialised function to decode a single UTF-8 character.
     * Used when it doesn't make sense to allocate a temporary sink.
     * Returns 0 in the case of a surrogate pair.
     *
     * @param seq    input sequence
     * @param offset offset into the sequence
     * @return an integer-encoded tuple (decoded number of bytes, character in UTF-16 encoding, stored as short type)
     */
    public static int utf8CharDecode(Utf8Sequence seq, int offset) {
        int size = seq.size() - offset;
        if (size > 0) {
            byte b1 = seq.byteAt(offset);
            if (b1 < 0) {
                if (b1 >> 5 == -2 && (b1 & 30) != 0 && size > 1) {
                    byte b2 = seq.byteAt(offset + 1);
                    if (isNotContinuation(b2)) {
                        return 0;
                    }
                    return Numbers.encodeLowHighShorts((short) 2, (short) (b1 << 6 ^ b2 ^ 3968));
                }

                if (b1 >> 4 == -2 && size > 2) {
                    byte b2 = seq.byteAt(offset + 1);
                    byte b3 = seq.byteAt(offset + 2);
                    if (isMalformed3(b1, b2, b3)) {
                        return 0;
                    }

                    final char c = utf8ToChar(b1, b2, b3);
                    if (Character.isSurrogate(c)) {
                        return 0;
                    }
                    return Numbers.encodeLowHighShorts((short) 3, (short) c);
                }
                return 0;
            } else {
                return Numbers.encodeLowHighShorts((short) 1, b1);
            }
        }
        return 0;
    }

    public static int utf8DecodeMultiByte(long lo, long hi, byte b, Utf16Sink sink) {
        if (b >> 5 == -2 && (b & 30) != 0) {
            return utf8Decode2Bytes(lo, hi, b, sink);
        }
        if (b >> 4 == -2) {
            return utf8Decode3Bytes(lo, hi, b, sink);
        }
        return utf8Decode4Bytes(lo, hi, b, sink);
    }

    public static char utf8ToChar(byte b1, byte b2, byte b3) {
        return (char) (b1 << 12 ^ b2 << 6 ^ b3 ^ -123008);
    }

    /**
     * Decodes bytes between lo,hi addresses into sink.
     * Note: operation might fail in the middle and leave sink in inconsistent state.
     *
     * @return true if input is proper UTF-8 and false otherwise.
     */
    public static boolean utf8ToUtf16(long lo, long hi, @NotNull Utf16Sink sink) {
        long p = lo;
        while (p < hi) {
            byte b = Unsafe.getByte(p);
            if (b < 0) {
                int n = utf8DecodeMultiByte(p, hi, b, sink);
                if (n == -1) {
                    // UTF8 error
                    return false;
                }
                p += n;
            } else {
                sink.put((char) b);
                ++p;
            }
        }
        return true;
    }

    /**
     * Decodes bytes from the given UTF-8 sink into char sink.
     * Note: operation might fail in the middle and leave sink in inconsistent state.
     *
     * @param seq   input sequence
     * @param seqLo character bytes start in input sequence
     * @param seqHi character bytes end in input sequence (exclusive)
     * @param sink  destination sink
     * @return true if input is proper UTF-8 and false otherwise.
     */
    public static boolean utf8ToUtf16(@NotNull Utf8Sequence seq, int seqLo, int seqHi, @NotNull Utf16Sink sink) {
        int i = seqLo;
        while (i < seqHi) {
            byte b = seq.byteAt(i);
            if (b < 0) {
                int n = utf8DecodeMultiByte(seq, i, seqHi, b, sink);
                if (n == -1) {
                    // UTF-8 error
                    return false;
                }
                i += n;
            } else {
                sink.put((char) b);
                ++i;
            }
        }
        return true;
    }

    /**
     * Decodes bytes from the given UTF-8 sink into char sink.
     * Note: operation might fail in the middle and leave sink in inconsistent state.
     *
     * @return true if input is proper UTF-8 and false otherwise.
     */
    public static boolean utf8ToUtf16(@NotNull Utf8Sequence seq, @NotNull Utf16Sink sink) {
        return utf8ToUtf16(seq, 0, seq.size(), sink);
    }

    /**
     * Translates UTF8 sequence into UTF-16 sequence and returns number of bytes read from the input sequence.
     * It terminates transcoding when it encounters one of the following:
     * <ul>
     *     <li>end of the input sequence</li>
     *     <li>terminator byte</li>
     *     <li>invalid UTF-8 sequence</li>
     * </ul>
     * The terminator byte must be a valid ASCII character.
     * <p>
     * It returns number of bytes consumed from the input sequence and does not include terminator byte.
     * <p>
     * When input sequence is invalid, it returns -1 and the sink is left in undefined state and should be cleared before
     * next use.
     *
     * @param seq        input sequence encoded in UTF-8
     * @param sink       sink to write UTF-16 characters to
     * @param terminator terminator byte, must be a valid ASCII character
     * @return number of bytes read or -1 if input sequence is invalid.
     */
    public static int utf8ToUtf16(@NotNull Utf8Sequence seq, @NotNull Utf16Sink sink, byte terminator) {
        assert terminator >= 0 : "terminator must be ASCII character";

        int i = 0;
        int size = seq.size();
        while (i < size) {
            byte b = seq.byteAt(i);
            if (b == terminator) {
                return i;
            }
            if (b < 0) {
                int n = utf8DecodeMultiByte(seq, i, size, b, sink);
                if (n == -1) {
                    // UTF-8 error
                    return -1;
                }
                i += n;
            } else {
                sink.put((char) b);
                ++i;
            }
        }
        return i;
    }

    /**
     * Decodes a chunk {@code [lo, hi)} of a UTF-8 byte stream into {@code sink}, carrying an
     * incomplete trailing multi-byte sequence (1 to 3 bytes) across chunk boundaries via the
     * opaque {@code carry} state.
     * <p>
     * Pass {@code 0} for the first chunk and pass the returned state into the next chunk.
     * When the stream ends, verify that the final carry state equals {@code 0}; a non-zero
     * state at EOF indicates a truncated trailing multi-byte sequence.
     *
     * @param lo    inclusive start native address
     * @param hi    exclusive end native address
     * @param carry state returned by the previous chunk, or {@code 0} for the first chunk
     * @param sink  destination UTF-16 sink
     * @return non-negative carry state for the next chunk ({@code 0} when aligned on a code point
     * boundary), or {@code -1} when the input contains invalid UTF-8
     */
    public static int utf8ToUtf16Chunk(long lo, long hi, int carry, @NotNull Utf16Sink sink) {
        assert carry >= 0 : "invalid carry state: " + carry;
        long p = lo;
        if (p >= hi) {
            return carry;
        }
        int count = carry & 0x3;
        if (count != 0) {
            final byte b0 = (byte) ((carry >>> 2) & 0xFF);
            final int expectedLen = utf8LeadByteLength(b0);
            if (expectedLen < 2 || count >= expectedLen) {
                return -1;
            }
            byte b1 = count >= 2 ? (byte) (0x80 | ((carry >>> 10) & 0x3F)) : 0;
            byte b2 = count == 3 ? (byte) (0x80 | ((carry >>> 16) & 0x3F)) : 0;
            byte b3 = 0;
            while (count < expectedLen && p < hi) {
                final byte next = Unsafe.getByte(p++);
                if (isNotContinuation(next)) {
                    return -1;
                }
                if (count == 1) {
                    b1 = next;
                } else if (count == 2) {
                    b2 = next;
                } else {
                    b3 = next;
                }
                count++;
            }
            if (count < expectedLen) {
                return packUtf8Carry(count, b0, b1, b2);
            }
            final int decoded;
            if (expectedLen == 2) {
                sink.put((char) (b0 << 6 ^ b1 ^ 3968));
                decoded = 2;
            } else if (expectedLen == 3) {
                decoded = utf8Decode3Byte0(b0, sink, b1, b2);
            } else {
                decoded = utf8Decode4Bytes0(b0, sink, b1, b2, b3);
            }
            if (decoded == -1) {
                return -1;
            }
        }

        // Split off an incomplete trailing multi-byte sequence (at most 3 bytes) at the end of [p, hi).
        long decodeHi = hi;
        int nextCarry = 0;
        if (p < hi && Unsafe.getByte(hi - 1) < 0) {
            long tail = hi - 1;
            int contCount = 0;
            while (contCount < 3 && tail > p && !isNotContinuation(Unsafe.getByte(tail))) {
                contCount++;
                tail--;
            }
            final byte lead = Unsafe.getByte(tail);
            final int expectedLen = utf8LeadByteLength(lead);
            final int avail = (int) (hi - tail);
            if (expectedLen >= 2 && avail < expectedLen) {
                final byte b1 = avail >= 2 ? Unsafe.getByte(tail + 1) : 0;
                final byte b2 = avail == 3 ? Unsafe.getByte(tail + 2) : 0;
                decodeHi = tail;
                nextCarry = packUtf8Carry(avail, lead, b1, b2);
            }
        }

        if (!utf8ToUtf16(p, decodeHi, sink)) {
            return -1;
        }
        return nextCarry;
    }

    /**
     * Decodes bytes between lo,hi addresses into sink while replacing consecutive
     * quotes with a single one.
     * <p>
     * Note: operation might fail in the middle and leave sink in inconsistent state.
     *
     * @return true if input is proper UTF-8 and false otherwise.
     */
    public static boolean utf8ToUtf16EscConsecutiveQuotes(long lo, long hi, @NotNull Utf16Sink sink) {
        long p = lo;
        int quoteCount = 0;

        while (p < hi) {
            byte b = Unsafe.getByte(p);
            if (b < 0) {
                int n = utf8DecodeMultiByte(p, hi, b, sink);
                if (n == -1) {
                    // UTF-8 error
                    return false;
                }
                p += n;
            } else {
                if (b == '"') {
                    if (quoteCount++ % 2 == 0) {
                        sink.put('"');
                    }
                } else {
                    quoteCount = 0;
                    sink.put((char) b);
                }
                ++p;
            }
        }
        return true;
    }

    /**
     * Decodes {@code [lo, hi)} into {@code sink} as UTF-16. For valid UTF-8, this method appends
     * every code point verbatim, including ASCII control characters. For malformed UTF-8, it
     * rewinds {@code sink} to its prior length and delegates to {@link #putSafe(long, long, Utf16Sink)},
     * which hex-escapes both invalid UTF-8 bytes and ASCII control characters instead of truncating
     * at the first invalid byte.
     */
    public static void utf8ToUtf16OrPutSafe(long lo, long hi, @NotNull StringSink sink) {
        final int startLen = sink.length();
        if (!utf8ToUtf16(lo, hi, sink)) {
            sink.clear(startLen);
            putSafe(lo, hi, sink);
        }
    }

    /**
     * Decodes {@code seq} into {@code sink} as UTF-16, or does nothing when {@code seq} is null.
     * For valid UTF-8, this method appends every code point verbatim, including ASCII control
     * characters. For malformed UTF-8, it rewinds {@code sink} to its prior length and delegates
     * to {@link #putSafe(Utf8Sequence, Utf16Sink)}, which hex-escapes both invalid UTF-8 bytes
     * and ASCII control characters ({@code 0x00..0x1F}, {@code 0x7F}) instead of truncating at
     * the first invalid byte.
     */
    public static void utf8ToUtf16OrPutSafe(@Nullable Utf8Sequence seq, @NotNull StringSink sink) {
        if (seq == null) {
            return;
        }
        final int startLen = sink.length();
        final boolean isValid = seq instanceof DirectUtf8Sequence direct
                ? utf8ToUtf16(direct, sink)
                : utf8ToUtf16(seq, sink);
        if (!isValid) {
            sink.clear(startLen);
            putSafe(seq, sink);
        }
    }

    /**
     * Same as {@link #utf8ToUtf16OrView(Utf8Sequence, MutableUtf16Sink)}, except that malformed
     * UTF-8 raises an error instead of reading as null. Write paths call this one: a reader can
     * only choose between null and garbage, but a writer would be discarding a value it was given.
     *
     * @param seq        source UTF-8 sequence; must be non-null
     * @param decodeSink scratch UTF-16 sink used only on the non-ASCII path
     * @return a CharSequence exposing {@code seq} as UTF-16 code points
     * @throws CairoException if {@code seq} contains malformed UTF-8
     */
    public static @NotNull CharSequence utf8ToUtf16OrThrow(@NotNull Utf8Sequence seq, @NotNull MutableUtf16Sink decodeSink) {
        final CharSequence utf16 = utf8ToUtf16OrView(seq, decodeSink);
        if (utf16 == null) {
            throw CairoException.malformedUtf8(seq);
        }
        return utf16;
    }

    /**
     * Returns a CharSequence view of {@code seq} whose chars are real UTF-16 code
     * points. If {@link #isAscii(Utf8Sequence)} reports true, the raw bytes are
     * already valid code points one-to-one and the zero-allocation
     * {@link Utf8Sequence#asAsciiCharSequence()} view is returned. Otherwise the
     * sequence is decoded into {@code decodeSink}, which is cleared first.
     * <p>
     * Callers must not mutate {@code decodeSink} until they finish reading the
     * returned CharSequence, since the returned reference may alias it.
     * <p>
     * Read-path conversion: malformed UTF-8 reads as null. Write paths call
     * {@link #utf8ToUtf16OrThrow(Utf8Sequence, MutableUtf16Sink)} instead.
     *
     * @param seq        source UTF-8 sequence; must be non-null
     * @param decodeSink scratch UTF-16 sink used only on the non-ASCII path
     * @return a CharSequence exposing {@code seq} as UTF-16 code points, or null
     * if {@code seq} contains malformed UTF-8
     */
    public static @Nullable CharSequence utf8ToUtf16OrView(@NotNull Utf8Sequence seq, @NotNull MutableUtf16Sink decodeSink) {
        if (isAscii(seq)) {
            return seq.asAsciiCharSequence();
        }
        decodeSink.clear();
        final boolean valid = seq instanceof DirectUtf8Sequence direct
                ? utf8ToUtf16(direct, decodeSink)
                : utf8ToUtf16(seq, decodeSink);
        return valid ? decodeSink : null;
    }

    /**
     * Converts a direct UTF8 sequence to UTF16 or throws. The historical "unchecked"
     * name means that failure is not returned as a boolean; the UTF8 bytes are validated.
     *
     * @throws CairoException if the sequence contains malformed UTF8
     */
    public static void utf8ToUtf16Unchecked(@NotNull DirectUtf8Sequence utf8CharSeq, @NotNull MutableUtf16Sink tempSink) {
        tempSink.clear();
        if (!utf8ToUtf16(utf8CharSeq, tempSink)) {
            throw CairoException.malformedUtf8(utf8CharSeq);
        }
    }

    public static boolean utf8ToUtf16Z(long lo, Utf16Sink sink) {
        long p = lo;
        while (true) {
            byte b = Unsafe.getByte(p);
            if (b == 0) {
                break;
            }
            if (b < 0) {
                int n = utf8DecodeMultiByteZ(p, b, sink);
                if (n == -1) {
                    // UTF-8 error
                    return false;
                }
                p += n;
            } else {
                sink.put((char) b);
                ++p;
            }
        }
        return true;
    }

    /**
     * Copies UTF8 null-terminated string into UTF8 sink excluding zero byte.
     *
     * @param addr pointer at the beginning of UTF8 null-terminated string
     * @param sink copy target
     */
    public static void utf8ZCopy(long addr, Utf8Sink sink) {
        long p = addr;
        while (true) {
            byte b = Unsafe.getByte(p++);
            if (b == 0) {
                break;
            }
            sink.putAny(b);
        }
    }

    public static int validateUtf8(@NotNull Utf8Sequence seq) {
        if (seq.isAscii()) {
            return seq.size();
        }
        int len = 0;
        for (int i = 0, hi = seq.size(); i < hi; ) {
            byte b = seq.byteAt(i);
            if (b < 0) {
                int n = validateUtf8MultiByte(seq, i, b);
                if (n == -1) {
                    // UTF-8 error
                    return -1;
                }
                i += n;
            } else {
                ++i;
            }
            ++len;
        }
        return len;
    }

    public static int validateUtf8MultiByte(long lo, long hi, byte b) {
        if (b >> 5 == -2 && (b & 30) != 0) {
            return validateUtf8Decode2Bytes(lo, hi);
        }
        if (b >> 4 == -2) {
            return validateUtf8Decode3Bytes(lo, hi, b);
        }
        return validateUtf8Decode4Bytes(lo, hi, b);
    }

    /**
     * Returns up to 6 initial bytes of the given UTF-8 sequence (less if it's shorter)
     * packed into a zero-padded long value, in little-endian order. This prefix is
     * stored inline in the auxiliary vector of a VARCHAR column, so asking for it is a
     * matter of optimized data access. This is not a general access method, it
     * shouldn't be called unless looking to optimize the access of the VARCHAR column.
     *
     * @param seq UTF8 sequence
     * @return up to 6 initial bytes
     */
    public static long zeroPaddedSixPrefix(@NotNull Utf8Sequence seq) {
        final int size = seq.size();
        if (size >= Long.BYTES) {
            return seq.longAt(0) & VARCHAR_INLINED_PREFIX_MASK;
        }
        final long limit = Math.min(size, VARCHAR_INLINED_PREFIX_BYTES);
        long result = 0;
        for (int i = 0; i < limit; i++) {
            result |= (seq.byteAt(i) & 0xffL) << (8 * i);
        }
        return result;
    }

    private static boolean dataEquals(@NotNull Utf8Sequence l, @NotNull Utf8Sequence r, int start, int limit) {
        int i = start;
        for (; i <= limit - Long.BYTES; i += Long.BYTES) {
            if (l.longAt(i) != r.longAt(i)) {
                return false;
            }
        }

        if (i <= limit - Integer.BYTES) {
            if (l.intAt(i) != r.intAt(i)) {
                return false;
            }
            i += Integer.BYTES;
        }

        if (i <= limit - Short.BYTES) {
            if (l.shortAt(i) != r.shortAt(i)) {
                return false;
            }
            i += Short.BYTES;
        }

        return i >= limit || l.byteAt(i) == r.byteAt(i);
    }

    private static int encodeUtf16Surrogate(@NotNull Utf8Sink sink, char c, @NotNull CharSequence in, int pos, int hi) {
        int dword;
        if (Character.isHighSurrogate(c)) {
            if (hi - pos < 1) {
                sink.putAscii('?');
                return pos;
            } else {
                char c2 = in.charAt(pos++);
                if (Character.isLowSurrogate(c2)) {
                    dword = Character.toCodePoint(c, c2);
                } else {
                    sink.putAscii('?');
                    return pos;
                }
            }
        } else { // assume orphaned low surrogate -- the caller already checked it's a surrogate
            sink.putAscii('?');
            return pos;
        }
        sink.put((byte) (240 | dword >> 18));
        sink.put((byte) (128 | dword >> 12 & 63));
        sink.put((byte) (128 | dword >> 6 & 63));
        sink.put((byte) (128 | dword & 63));
        return pos;
    }

    private static boolean equalPrefixBytes(
            @NotNull Utf8Sequence l,
            long lSixPrefix,
            @NotNull Utf8Sequence r,
            long rSixPrefix,
            int prefixSize
    ) {
        long prefixMask = (1L << 8 * Math.min(VARCHAR_INLINED_PREFIX_BYTES, prefixSize)) - 1;
        return ((lSixPrefix ^ rSixPrefix) & prefixMask) == 0
                && dataEquals(l, r, VARCHAR_INLINED_PREFIX_BYTES, prefixSize);
    }

    private static boolean equalSuffixBytes(
            @NotNull Utf8Sequence seq,
            @NotNull Utf8Sequence suffix,
            int seqSize,
            int suffixSize
    ) {
        int seqLo = seqSize - suffixSize;
        int i = 0;
        for (; i <= suffixSize - Long.BYTES; i += Long.BYTES) {
            if (suffix.longAt(i) != seq.longAt(i + seqLo)) {
                return false;
            }
        }
        for (; i < suffixSize; i++) {
            if (suffix.byteAt(i) != seq.byteAt(i + seqLo)) {
                return false;
            }
        }
        return true;
    }

    // Left hand has to be lower-case.
    private static boolean equalsAsciiLowerCase(@NotNull Utf8Sequence lLC, @NotNull Utf8Sequence r, int size) {
        for (int i = 0; i < size; i++) {
            if (lLC.byteAt(i) != toLowerCaseAscii(r.byteAt(i))) {
                return false;
            }
        }
        return true;
    }

    // Left hand has to be lower-case.
    private static boolean equalsAsciiLowerCase(@NotNull Utf8Sequence lLC, @NotNull Utf8Sequence r, int rLo, int rHi) {
        int ls = lLC.size();
        if (ls != rHi - rLo) {
            return false;
        }

        for (int i = 0; i < ls; i++) {
            if (lLC.byteAt(i) != toLowerCaseAscii(r.byteAt(i + rLo))) {
                return false;
            }
        }
        return true;
    }

    private static StringSink getThreadLocalSink() {
        return tlSink.get().acquire();
    }

    private static boolean isAsciiBytes0(@NotNull Utf8Sequence utf8) {
        final int size = utf8.size();
        if (utf8 instanceof DirectUtf8Sequence direct) {
            final boolean ascii = isAscii(direct.ptr(), size);
            Reference.reachabilityFence(direct);
            return ascii;
        }
        if (size >= Long.BYTES) {
            int i = 0;
            for (int longLimit = size - Long.BYTES; i <= longLimit; i += Long.BYTES) {
                if (!isAscii(utf8.longAt(i))) {
                    return false;
                }
            }
            // Check a trailing partial word with one overlapping load instead
            // of up to seven individual byteAt() calls.
            return i >= size || isAscii(utf8.longAt(size - Long.BYTES));
        }
        for (int i = 0; i < size; i++) {
            if (utf8.byteAt(i) < 0) {
                return false;
            }
        }
        return true;
    }

    private static boolean isMalformed3(int b1, int b2, int b3) {
        return b1 == -32 && (b2 & 224) == 128 || (b2 & 192) != 128 || (b3 & 192) != 128;
    }

    private static boolean isMalformed4(int b2, int b3, int b4) {
        return (b2 & 192) != 128 || (b3 & 192) != 128 || (b4 & 192) != 128;
    }

    private static boolean isNotContinuation(int b) {
        return (b & 192) != 128;
    }

    private static int packUtf8Carry(int count, byte b0, byte b1, byte b2) {
        int state = count | ((b0 & 0xFF) << 2);
        if (count >= 2) {
            state |= (b1 & 0x3F) << 10;
        }
        if (count == 3) {
            state |= (b2 & 0x3F) << 16;
        }
        return state;
    }

    private static void put2BytesSafe(byte b1, byte b2, @NotNull CharSink<?> sink) {
        if (isNotContinuation(b2)) {
            putHexByte(b1, sink);
            putPrintableOrHexByte(b2, sink);
            return;
        }
        if (sink instanceof Utf8Sink utf8Sink) {
            utf8Sink.put(b1);
            utf8Sink.put(b2);
        } else {
            sink.put((char) (b1 << 6 ^ b2 ^ 3968));
        }
    }

    private static void put3BytesSafe(byte b1, byte b2, byte b3, @NotNull CharSink<?> sink) {
        if (!isMalformed3(b1, b2, b3)) {
            char c = utf8ToChar(b1, b2, b3);
            if (!Character.isSurrogate(c)) {
                if (sink instanceof Utf8Sink utf8Sink) {
                    utf8Sink.put(b1);
                    utf8Sink.put(b2);
                    utf8Sink.put(b3);
                } else {
                    sink.put(c);
                }
                return;
            }
        }
        putHexByte(b1, sink);
        putPrintableOrHexByte(b2, sink);
        putPrintableOrHexByte(b3, sink);
    }

    private static void put4BytesSafe(byte b1, byte b2, byte b3, byte b4, @NotNull CharSink<?> sink) {
        if (!isMalformed4(b2, b3, b4)) {
            final int codePoint = getUtf8Codepoint(b1, b2, b3, b4);
            if (Character.isSupplementaryCodePoint(codePoint)) {
                if (sink instanceof Utf8Sink utf8Sink) {
                    utf8Sink.put(b1);
                    utf8Sink.put(b2);
                    utf8Sink.put(b3);
                    utf8Sink.put(b4);
                } else {
                    sink.put(Character.highSurrogate(codePoint));
                    sink.put(Character.lowSurrogate(codePoint));
                }
                return;
            }
        }
        putHexByte(b1, sink);
        putPrintableOrHexByte(b2, sink);
        putPrintableOrHexByte(b3, sink);
        putPrintableOrHexByte(b4, sink);
    }

    public static void putHexByte(byte b, @NotNull CharSink<?> sink) {
        sink.putAscii('\\');
        sink.putAscii('x');
        sink.putAscii(HEX_CHARS[(b & 0xFF) >>> 4]);
        sink.putAscii(HEX_CHARS[b & 0x0F]);
    }

    private static int putInvalidBytes(byte @NotNull [] bytes, int lo, int hi, byte b, @NotNull CharSink<?> sink) {
        putHexByte(b, sink);
        int i = 1;
        for (; lo + i < hi; i++) {
            byte val = bytes[lo + i];
            if (val >= 0) {
                break;
            }
            putHexByte(val, sink);
        }
        return i;
    }

    private static long putInvalidBytes(long lo, long hi, byte b, @NotNull CharSink<?> sink) {
        putHexByte(b, sink);
        long i = 1;
        for (; lo + i < hi; i++) {
            byte val = Unsafe.getByte(lo + i);
            if (val >= 0) {
                break;
            }
            putHexByte(val, sink);
        }
        return i;
    }

    private static int putInvalidBytes(@NotNull Utf8Sequence source, int lo, int hi, byte b, @NotNull CharSink<?> sink) {
        putHexByte(b, sink);
        int i = 1;
        for (; lo + i < hi; i++) {
            byte val = source.byteAt(lo + i);
            if (val >= 0) {
                break;
            }
            putHexByte(val, sink);
        }
        return i;
    }

    private static int putMultibyteSafe(byte @NotNull [] bytes, int lo, int hi, byte b, @NotNull CharSink<?> sink) {
        if (b >> 5 == -2 && (b & 30) != 0) {
            return putUpTo2BytesSafe(bytes, lo, hi, b, sink);
        }
        if (b >> 4 == -2) {
            return putUpTo3BytesSafe(bytes, lo, hi, b, sink);
        }
        if (b >> 3 == -2) {
            return putUpTo4BytesSafe(bytes, lo, hi, b, sink);
        }
        return putInvalidBytes(bytes, lo, hi, b, sink);
    }

    public static long putMultibyteSafe(long lo, long hi, byte b, @NotNull CharSink<?> sink) {
        if (b >> 5 == -2 && (b & 30) != 0) {
            return putUpTo2BytesSafe(lo, hi, b, sink);
        }
        if (b >> 4 == -2) {
            return putUpTo3BytesSafe(lo, hi, b, sink);
        }
        if (b >> 3 == -2) {
            return putUpTo4BytesSafe(lo, hi, b, sink);
        }
        return putInvalidBytes(lo, hi, b, sink);
    }

    public static int putMultibyteSafe(@NotNull Utf8Sequence source, int lo, int hi, byte b, @NotNull CharSink<?> sink) {
        if (b >> 5 == -2 && (b & 30) != 0) {
            return putUpTo2BytesSafe(source, lo, hi, b, sink);
        }
        if (b >> 4 == -2) {
            return putUpTo3BytesSafe(source, lo, hi, b, sink);
        }
        if (b >> 3 == -2) {
            return putUpTo4BytesSafe(source, lo, hi, b, sink);
        }
        return putInvalidBytes(source, lo, hi, b, sink);
    }

    private static void putPrintableOrHexByte(byte b, @NotNull CharSink<?> sink) {
        if (b >= ' ' && b < 127) {
            sink.putAscii((char) b);
            return;
        }
        putHexByte(b, sink);
    }

    private static void putSafe0(byte @NotNull [] bytes, int lo, int hi, @NotNull CharSink<?> sink) {
        int pos = lo;
        while (pos < hi) {
            byte b = bytes[pos];
            if (b < 0) {
                pos += putMultibyteSafe(bytes, pos, hi, b, sink);
            } else {
                putPrintableOrHexByte(b, sink);
                ++pos;
            }
        }
    }

    private static void putSafe0(long lo, long hi, @NotNull CharSink<?> sink) {
        long p = lo;
        while (p < hi) {
            byte b = Unsafe.getByte(p);
            if (b < 0) {
                p += putMultibyteSafe(p, hi, b, sink);
            } else {
                putPrintableOrHexByte(b, sink);
                ++p;
            }
        }
    }

    private static void putSafe0(@NotNull Utf8Sequence source, int lo, int hi, @NotNull CharSink<?> sink) {
        if (source instanceof DirectUtf8Sequence direct && !(sink instanceof DirectUtf8Sequence)) {
            if (lo < hi) {
                try {
                    putSafe0(direct.ptr() + lo, direct.ptr() + hi, sink);
                } finally {
                    Reference.reachabilityFence(direct);
                }
            }
            return;
        }
        int pos = lo;
        while (pos < hi) {
            byte b = source.byteAt(pos);
            if (b < 0) {
                pos += putMultibyteSafe(source, pos, hi, b, sink);
            } else {
                putPrintableOrHexByte(b, sink);
                ++pos;
            }
        }
    }

    private static int putUpTo2BytesSafe(byte @NotNull [] bytes, int lo, int hi, byte b1, @NotNull CharSink<?> sink) {
        if (hi - lo >= 2) {
            byte b2 = bytes[lo + 1];
            put2BytesSafe(b1, b2, sink);
            return 2;
        }
        putHexByte(b1, sink);
        return 1;
    }

    private static int putUpTo2BytesSafe(long lo, long hi, byte b1, @NotNull CharSink<?> sink) {
        if (hi - lo >= 2) {
            byte b2 = Unsafe.getByte(lo + 1);
            put2BytesSafe(b1, b2, sink);
            return 2;
        }
        putHexByte(b1, sink);
        return 1;
    }

    private static int putUpTo2BytesSafe(@NotNull Utf8Sequence source, int lo, int hi, byte b1, @NotNull CharSink<?> sink) {
        if (hi - lo >= 2) {
            byte b2 = source.byteAt(lo + 1);
            put2BytesSafe(b1, b2, sink);
            return 2;
        }
        putHexByte(b1, sink);
        return 1;
    }

    private static int putUpTo3BytesSafe(byte @NotNull [] bytes, int lo, int hi, byte b1, @NotNull CharSink<?> sink) {
        if (hi - lo >= 3) {
            byte b2 = bytes[lo + 1];
            byte b3 = bytes[lo + 2];
            put3BytesSafe(b1, b2, b3, sink);
            return 3;
        }
        putHexByte(b1, sink);
        if (hi - lo > 1) {
            putPrintableOrHexByte(bytes[lo + 1], sink);
            return 2;
        }
        return 1;
    }

    private static int putUpTo3BytesSafe(long lo, long hi, byte b1, @NotNull CharSink<?> sink) {
        if (hi - lo >= 3) {
            byte b2 = Unsafe.getByte(lo + 1);
            byte b3 = Unsafe.getByte(lo + 2);
            put3BytesSafe(b1, b2, b3, sink);
            return 3;
        }
        putHexByte(b1, sink);
        if (hi - lo > 1) {
            putPrintableOrHexByte(Unsafe.getByte(lo + 1), sink);
            return 2;
        }
        return 1;
    }

    private static int putUpTo3BytesSafe(@NotNull Utf8Sequence source, int lo, int hi, byte b1, @NotNull CharSink<?> sink) {
        if (hi - lo >= 3) {
            byte b2 = source.byteAt(lo + 1);
            byte b3 = source.byteAt(lo + 2);
            put3BytesSafe(b1, b2, b3, sink);
            return 3;
        }
        putHexByte(b1, sink);
        if (hi - lo > 1) {
            putPrintableOrHexByte(source.byteAt(lo + 1), sink);
            return 2;
        }
        return 1;
    }

    private static int putUpTo4BytesSafe(byte @NotNull [] bytes, int lo, int hi, byte b1, @NotNull CharSink<?> sink) {
        if (hi - lo >= 4) {
            byte b2 = bytes[lo + 1];
            byte b3 = bytes[lo + 2];
            byte b4 = bytes[lo + 3];
            put4BytesSafe(b1, b2, b3, b4, sink);
            return 4;
        }
        putHexByte(b1, sink);
        if (hi - lo > 1) {
            putPrintableOrHexByte(bytes[lo + 1], sink);
            if (hi - lo > 2) {
                putPrintableOrHexByte(bytes[lo + 2], sink);
                return 3;
            }
            return 2;
        }
        return 1;
    }

    private static int putUpTo4BytesSafe(long lo, long hi, byte b1, @NotNull CharSink<?> sink) {
        if (hi - lo >= 4) {
            byte b2 = Unsafe.getByte(lo + 1);
            byte b3 = Unsafe.getByte(lo + 2);
            byte b4 = Unsafe.getByte(lo + 3);
            put4BytesSafe(b1, b2, b3, b4, sink);
            return 4;
        }
        putHexByte(b1, sink);
        if (hi - lo > 1) {
            putPrintableOrHexByte(Unsafe.getByte(lo + 1), sink);
            if (hi - lo > 2) {
                putPrintableOrHexByte(Unsafe.getByte(lo + 2), sink);
                return 3;
            }
            return 2;
        }
        return 1;
    }

    private static int putUpTo4BytesSafe(@NotNull Utf8Sequence source, int lo, int hi, byte b1, @NotNull CharSink<?> sink) {
        if (hi - lo >= 4) {
            byte b2 = source.byteAt(lo + 1);
            byte b3 = source.byteAt(lo + 2);
            byte b4 = source.byteAt(lo + 3);
            put4BytesSafe(b1, b2, b3, b4, sink);
            return 4;
        }
        putHexByte(b1, sink);
        if (hi - lo > 1) {
            putPrintableOrHexByte(source.byteAt(lo + 1), sink);
            if (hi - lo > 2) {
                putPrintableOrHexByte(source.byteAt(lo + 2), sink);
                return 3;
            }
            return 2;
        }
        return 1;
    }

    private static int strCpyNonAscii(@NotNull Utf8Sequence seq, int charLo, int charHi, @NotNull Utf8Sink sink) {
        int charPos = 0;
        int bytesCopied = 0;
        for (int i = 0, hi = seq.size(); i < hi && charPos < charHi; charPos++) {
            byte b = seq.byteAt(i);
            if (b < 0) {
                int n = validateUtf8MultiByte(seq, i, b);
                if (n == -1) {
                    // UTF-8 error
                    return -1;
                }
                if (charPos >= charLo) {
                    sink.put(b);
                    for (int j = 1; j < n; j++) {
                        sink.put(seq.byteAt(i + j));
                    }
                    bytesCopied += n;
                }
                i += n;
            } else {
                if (charPos >= charLo) {
                    sink.putAscii((char) b);
                    bytesCopied++;
                }
                i++;
            }
        }
        return bytesCopied;
    }

    private static byte toLowerCaseAscii(byte b) {
        return b > 64 && b < 91 ? (byte) (b + 32) : b;
    }

    private static int utf16Equals(CharSequence c, int ci, int cn, Utf8Sequence u, int ui, int un) {
        byte b = u.byteAt(ui);
        if ((b & 0x80) == 0x00) {
            return c.charAt(ci) == b ? 1 : -1;
        } else if ((b & 0xE0) == 0xC0) {
            return utf16Equals2Bytes(c, ci, cn, b, u, ui + 1, un);
        } else if ((b & 0xF0) == 0xE0) {
            return utf16Equals3Bytes(c, ci, cn, b, u, ui + 1, un);
        }
        return utf16Equals4Bytes(c, ci, cn, b, u, ui + 1, un);
    }

    private static int utf16Equals2Bytes(CharSequence c, int ci, int cn, byte b1, Utf8Sequence u, int ui, int un) {
        if (ui < un && ci < cn) {
            byte b2 = u.byteAt(ui);
            char c1 = (char) (b1 << 6 ^ b2 ^ 3968);
            return c.charAt(ci) == c1 ? 2 : -1;
        }
        return -1;
    }

    private static int utf16Equals3Bytes(CharSequence c, int ci, int cn, byte b1, Utf8Sequence u, int ui, int un) {
        if (ui + 1 < un && ci < cn) {
            byte b2 = u.byteAt(ui++);
            byte b3 = u.byteAt(ui);
            char c1 = utf8ToChar(b1, b2, b3);
            return c.charAt(ci) == c1 ? 3 : -1;
        }
        return -1;
    }

    private static int utf16Equals4Bytes(CharSequence c, int ci, int cn, byte b1, Utf8Sequence u, int ui, int un) {
        if (ui + 2 < un && ci + 1 < cn) {
            byte b2 = u.byteAt(ui++);
            byte b3 = u.byteAt(ui++);
            byte b4 = u.byteAt(ui);
            if (isMalformed4(b2, b3, b4)) {
                return -1;
            }
            final int codePoint = getUtf8Codepoint(b1, b2, b3, b4);
            char c1 = c.charAt(ci++);
            char c2 = c.charAt(ci);

            if (Character.isSupplementaryCodePoint(codePoint)) {
                return c1 == Character.highSurrogate(codePoint) && c2 == Character.lowSurrogate(codePoint) ? 4 : -1;
            }
        }
        return -1;
    }

    private static int utf8Decode2Bytes(byte @NotNull [] bytes, int index, int hi, int b1, @NotNull Utf16Sink sink) {
        if (hi - index < 2) {
            return -1;
        }
        byte b2 = bytes[index + 1];
        if (isNotContinuation(b2)) {
            return -1;
        }
        sink.put((char) (b1 << 6 ^ b2 ^ 3968));
        return 2;
    }

    private static int utf8Decode2Bytes(@NotNull Utf8Sequence seq, int index, int seqHi, int b1, @NotNull Utf16Sink sink) {
        if (seqHi - index < 2) {
            return -1;
        }
        byte b2 = seq.byteAt(index + 1);
        if (isNotContinuation(b2)) {
            return -1;
        }
        sink.put((char) (b1 << 6 ^ b2 ^ 3968));
        return 2;
    }

    private static int utf8Decode2Bytes(long lo, long hi, int b1, @NotNull Utf16Sink sink) {
        if (hi - lo < 2) {
            return -1;
        }
        byte b2 = Unsafe.getByte(lo + 1);
        if (isNotContinuation(b2)) {
            return -1;
        }
        sink.put((char) (b1 << 6 ^ b2 ^ 3968));
        return 2;
    }

    private static int utf8Decode2BytesZ(long lo, int b1, @NotNull Utf16Sink sink) {
        byte b2 = Unsafe.getByte(lo + 1);
        if (b2 == 0) {
            return -1;
        }
        if (isNotContinuation(b2)) {
            return -1;
        }
        sink.put((char) (b1 << 6 ^ b2 ^ 3968));
        return 2;
    }

    private static int utf8Decode3Byte0(byte b1, @NotNull Utf16Sink sink, byte b2, byte b3) {
        if (isMalformed3(b1, b2, b3)) {
            return -1;
        }
        char c = utf8ToChar(b1, b2, b3);
        if (Character.isSurrogate(c)) {
            return -1;
        }
        sink.put(c);
        return 3;
    }

    private static int utf8Decode3Bytes(byte @NotNull [] bytes, int index, int hi, byte b1, @NotNull Utf16Sink sink) {
        if (hi - index < 3) {
            return -1;
        }
        byte b2 = bytes[index + 1];
        byte b3 = bytes[index + 2];
        return utf8Decode3Byte0(b1, sink, b2, b3);
    }

    private static int utf8Decode3Bytes(long lo, long hi, byte b1, @NotNull Utf16Sink sink) {
        if (hi - lo < 3) {
            return -1;
        }
        byte b2 = Unsafe.getByte(lo + 1);
        byte b3 = Unsafe.getByte(lo + 2);
        return utf8Decode3Byte0(b1, sink, b2, b3);
    }

    private static int utf8Decode3Bytes(@NotNull Utf8Sequence seq, int index, int seqHi, byte b1, @NotNull Utf16Sink sink) {
        if (seqHi - index < 3) {
            return -1;
        }
        byte b2 = seq.byteAt(index + 1);
        byte b3 = seq.byteAt(index + 2);
        return utf8Decode3Byte0(b1, sink, b2, b3);
    }

    private static int utf8Decode3BytesZ(long lo, byte b1, @NotNull Utf16Sink sink) {
        byte b2 = Unsafe.getByte(lo + 1);
        if (b2 == 0) {
            return -1;
        }
        byte b3 = Unsafe.getByte(lo + 2);
        if (b3 == 0) {
            return -1;
        }
        return utf8Decode3Byte0(b1, sink, b2, b3);
    }

    private static int utf8Decode4Bytes(byte @NotNull [] bytes, int index, int hi, int b, @NotNull Utf16Sink sink) {
        if (b >> 3 != -2 || hi - index < 4) {
            return -1;
        }
        byte b2 = bytes[index + 1];
        byte b3 = bytes[index + 2];
        byte b4 = bytes[index + 3];
        return utf8Decode4Bytes0(b, sink, b2, b3, b4);
    }

    private static int utf8Decode4Bytes(long lo, long hi, int b, @NotNull Utf16Sink sink) {
        if (b >> 3 != -2 || hi - lo < 4) {
            return -1;
        }
        byte b2 = Unsafe.getByte(lo + 1);
        byte b3 = Unsafe.getByte(lo + 2);
        byte b4 = Unsafe.getByte(lo + 3);
        return utf8Decode4Bytes0(b, sink, b2, b3, b4);
    }

    private static int utf8Decode4Bytes(@NotNull Utf8Sequence seq, int index, int seqHi, int b, @NotNull Utf16Sink sink) {
        if (b >> 3 != -2 || seqHi - index < 4) {
            return -1;
        }
        byte b2 = seq.byteAt(index + 1);
        byte b3 = seq.byteAt(index + 2);
        byte b4 = seq.byteAt(index + 3);
        return utf8Decode4Bytes0(b, sink, b2, b3, b4);
    }

    private static int utf8Decode4Bytes0(int b, @NotNull Utf16Sink sink, byte b2, byte b3, byte b4) {
        if (isMalformed4(b2, b3, b4)) {
            return -1;
        }
        final int codePoint = getUtf8Codepoint(b, b2, b3, b4);
        if (Character.isSupplementaryCodePoint(codePoint)) {
            sink.put(Character.highSurrogate(codePoint));
            sink.put(Character.lowSurrogate(codePoint));
            return 4;
        }
        return -1;
    }

    private static int utf8Decode4BytesZ(long lo, int b, Utf16Sink sink) {
        if (b >> 3 != -2) {
            return -1;
        }
        byte b2 = Unsafe.getByte(lo + 1);
        if (b2 == 0) {
            return -1;
        }
        byte b3 = Unsafe.getByte(lo + 2);
        if (b3 == 0) {
            return -1;
        }
        byte b4 = Unsafe.getByte(lo + 3);
        if (b4 == 0) {
            return -1;
        }
        return utf8Decode4Bytes0(b, sink, b2, b3, b4);
    }

    private static int utf8DecodeMultiByte(byte @NotNull [] bytes, int index, int hi, byte b, @NotNull Utf16Sink sink) {
        if (b >> 5 == -2 && (b & 30) != 0) {
            return utf8Decode2Bytes(bytes, index, hi, b, sink);
        }
        if (b >> 4 == -2) {
            return utf8Decode3Bytes(bytes, index, hi, b, sink);
        }
        return utf8Decode4Bytes(bytes, index, hi, b, sink);
    }

    private static int utf8DecodeMultiByte(Utf8Sequence seq, int index, int seqHi, byte b, @NotNull Utf16Sink sink) {
        if (b >> 5 == -2 && (b & 30) != 0) {
            // we should allow 11000001, as it is a valid UTF8 byte?
            return utf8Decode2Bytes(seq, index, seqHi, b, sink);
        }
        if (b >> 4 == -2) {
            return utf8Decode3Bytes(seq, index, seqHi, b, sink);
        }
        return utf8Decode4Bytes(seq, index, seqHi, b, sink);
    }

    private static int utf8DecodeMultiByteZ(long lo, byte b, @NotNull Utf16Sink sink) {
        if (b >> 5 == -2 && (b & 30) != 0) {
            return utf8Decode2BytesZ(lo, b, sink);
        }
        if (b >> 4 == -2) {
            return utf8Decode3BytesZ(lo, b, sink);
        }
        return utf8Decode4BytesZ(lo, b, sink);
    }

    private static int utf8LeadByteLength(byte b) {
        if (b >> 5 == -2 && (b & 30) != 0) {
            return 2;
        }
        if (b >> 4 == -2) {
            return 3;
        }
        if (b >> 3 == -2 && (b & 0xFF) <= 0xF4) {
            return 4;
        }
        return -1;
    }

    private static boolean utf8ToUtf16(byte @NotNull [] bytes, int lo, int hi, @NotNull Utf16Sink sink) {
        int i = lo;
        while (i < hi) {
            byte b = bytes[i];
            if (b < 0) {
                int n = utf8DecodeMultiByte(bytes, i, hi, b, sink);
                if (n == -1) {
                    return false;
                }
                i += n;
            } else {
                sink.put((char) b);
                ++i;
            }
        }
        return true;
    }

    private static boolean utf8ToUtf16(@NotNull DirectUtf8Sequence seq, @NotNull Utf16Sink sink) {
        try {
            return utf8ToUtf16(seq.lo(), seq.hi(), sink);
        } finally {
            Reference.reachabilityFence(seq);
        }
    }

    private static int validateUtf8Decode2Bytes(@NotNull Utf8Sequence seq, int index, int hi) {
        if (hi - index < 2) {
            return -1;
        }
        byte b2 = seq.byteAt(index + 1);
        if (isNotContinuation(b2)) {
            return -1;
        }
        return 2;
    }

    private static int validateUtf8Decode2Bytes(long lo, long hi) {
        if (hi - lo < 2) {
            return -1;
        }
        byte b2 = Unsafe.getByte(lo + 1);
        if (isNotContinuation(b2)) {
            return -1;
        }
        return 2;
    }

    private static int validateUtf8Decode3Bytes(long lo, long hi, byte b1) {
        if (hi - lo < 3) {
            return -1;
        }

        byte b2 = Unsafe.getByte(lo + 1);
        byte b3 = Unsafe.getByte(lo + 2);

        if (isMalformed3(b1, b2, b3)) {
            return -1;
        }

        char c = utf8ToChar(b1, b2, b3);
        if (Character.isSurrogate(c)) {
            return -1;
        }
        return 3;
    }

    private static int validateUtf8Decode3Bytes(@NotNull Utf8Sequence seq, int index, int hi, byte b1) {
        if (hi - index < 3) {
            return -1;
        }
        byte b2 = seq.byteAt(index + 1);
        byte b3 = seq.byteAt(index + 2);

        if (isMalformed3(b1, b2, b3)) {
            return -1;
        }

        char c = utf8ToChar(b1, b2, b3);
        if (Character.isSurrogate(c)) {
            return -1;
        }
        return 3;
    }

    private static int validateUtf8Decode4Bytes(long lo, long hi, int b) {
        if (b >> 3 != -2 || hi - lo < 4) {
            return -1;
        }
        byte b2 = Unsafe.getByte(lo + 1);
        byte b3 = Unsafe.getByte(lo + 2);
        byte b4 = Unsafe.getByte(lo + 3);

        if (isMalformed4(b2, b3, b4)) {
            return -1;
        }
        final int codePoint = getUtf8Codepoint(b, b2, b3, b4);
        if (!Character.isSupplementaryCodePoint(codePoint)) {
            return -1;
        }
        return 4;
    }

    private static int validateUtf8Decode4Bytes(@NotNull Utf8Sequence seq, int index, int hi, int b) {
        if (b >> 3 != -2 || hi - index < 4) {
            return -1;
        }
        byte b2 = seq.byteAt(index + 1);
        byte b3 = seq.byteAt(index + 2);
        byte b4 = seq.byteAt(index + 3);

        if (isMalformed4(b2, b3, b4)) {
            return -1;
        }
        final int codePoint = getUtf8Codepoint(b, b2, b3, b4);
        if (!Character.isSupplementaryCodePoint(codePoint)) {
            return -1;
        }
        return 4;
    }

    private static int validateUtf8MultiByte(Utf8Sequence seq, int index, byte b) {
        return validateUtf8MultiByte(seq, index, seq.size(), b);
    }

    private static int validateUtf8MultiByte(Utf8Sequence seq, int index, int hi, byte b) {
        if (b >> 5 == -2 && (b & 30) != 0) {
            // we should allow 11000001, as it is a valid UTF8 byte?
            return validateUtf8Decode2Bytes(seq, index, hi);
        }
        if (b >> 4 == -2) {
            return validateUtf8Decode3Bytes(seq, index, hi, b);
        }
        return validateUtf8Decode4Bytes(seq, index, hi, b);
    }

    private static final class RetainedStringSink {
        private final RetainedRoom room;
        private final StringSink sink;

        private RetainedStringSink() {
            this.sink = new StringSink();
            this.room = new RetainedRoom(sink.capacity());
        }

        private StringSink acquire() {
            room.clearAndTrim(sink);
            return sink;
        }
    }
}
