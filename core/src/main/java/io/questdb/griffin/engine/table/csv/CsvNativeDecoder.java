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

package io.questdb.griffin.engine.table.csv;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableUtils;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;

/**
 * JNI bindings for the Rust SIMD-vectorized CSV/TSV reader in {@code qdbr::csv_read}.
 */
public final class CsvNativeDecoder {
    public static final int DEFAULT_SNIFF_BYTES = 256 * 1024;
    public static final int EXPLICIT_DELIM_AUTO = -1;
    public static final int EXPLICIT_HEADER_AUTO = -1;
    public static final int EXPLICIT_HEADER_FALSE = 0;
    public static final int EXPLICIT_HEADER_TRUE = 1;

    static {
        Os.init();
    }

    private CsvNativeDecoder() {
    }

    public static native long createBatchBuffers(
            long allocatorPtr,
            long projFileColsAddr,
            long projColTypesAddr,
            int numProjCols
    );

    public static native void destroyBatchBuffers(long buffersPtr);

    public static native long findFirstUnquotedNewline(
            long bufAddr,
            long bufLen,
            boolean isStartInQuote,
            boolean hasQuotes
    );

    /**
     * Scans {@code bufAddr[..bufLen]} once and returns:
     * <ul>
     *     <li>{@code >= 0}: {@code (lastNlOffset << 1) | (endInQuote ? 1 : 0)}</li>
     *     <li>{@code -1}: no unquoted newline found and {@code endInQuote == false}</li>
     *     <li>{@code -2}: no unquoted newline found and {@code endInQuote == true}</li>
     * </ul>
     */
    public static native long findLastUnquotedNewline(
            long bufAddr,
            long bufLen,
            boolean isStartInQuote,
            boolean hasQuotes
    );

    public static native int parseBatch(
            long buffersPtr,
            long inputAddr,
            long cursorOffset,
            long endOffset,
            boolean isEof,
            byte delimiter,
            boolean hasQuotes,
            int numFileCols,
            int maxRows,
            long outDescAddr
    );

    public static native long retainedCapacity(long buffersPtr);

    public static native int scanQuoteParity(long bufAddr, long bufLen);

    public static SniffResult sniff(
            long bufAddr,
            long bufLen,
            int explicitDelim,
            int explicitHeader,
            boolean isFullFile,
            int maxFileNameLength
    ) {
        final long handle = sniffSample(bufAddr, bufLen, explicitDelim, explicitHeader, isFullFile);
        if (handle == 0) {
            throw CairoException.nonCritical().put("CSV schema sniffer returned null handle");
        }
        try {
            final long ptr = sniffResultPtr(handle);
            final long len = sniffResultLen(handle);
            if (ptr == 0 || len < 24) {
                throw CairoException.nonCritical().put("invalid CSV sniff result buffer");
            }
            final byte delimiter = Unsafe.getByte(ptr);
            final boolean hasHeader = Unsafe.getByte(ptr + 1) != 0;
            final boolean hasQuotes = Unsafe.getByte(ptr + 2) != 0;
            final int colCount = Unsafe.getInt(ptr + 4);
            final long dataStartOffset = Unsafe.getLong(ptr + 8);
            final long estimatedRowBytes = Unsafe.getLong(ptr + 16);

            final int effectiveMaxLen = TableUtils.effectiveMaxFileNameLength(maxFileNameLength);
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            final LowerCaseCharSequenceHashSet usedNames = new LowerCaseCharSequenceHashSet();
            final DirectUtf8String utf8View = new DirectUtf8String();
            final StringSink nameSink = new StringSink();
            final StringSink cleanSink = new StringSink();
            long pos = 24;
            for (int i = 0; i < colCount; i++) {
                if (pos + 8 > len) {
                    throw CairoException.nonCritical().put("truncated CSV sniff result");
                }
                final int colType = Unsafe.getInt(ptr + pos);
                final int nameLen = Unsafe.getInt(ptr + pos + 4);
                pos += 8;
                if (nameLen < 0 || pos + nameLen > len) {
                    throw CairoException.nonCritical().put("truncated CSV column name in sniff result");
                }
                nameSink.clear();
                utf8View.of(ptr + pos, ptr + pos + nameLen);
                Utf8s.utf8ToUtf16(utf8View, nameSink);
                pos += nameLen;

                final String raw = nameSink.toString();
                final String base;
                if (TableUtils.isValidColumnName(raw, maxFileNameLength)) {
                    base = raw;
                } else {
                    cleanSink.clear();
                    final int cap = Math.min(raw.length(), Math.max(1, effectiveMaxLen));
                    for (int j = 0; j < cap; j++) {
                        final char c = raw.charAt(j);
                        cleanSink.put(isAllowedSanitizedNameChar(c) ? c : '_');
                    }
                    final String candidate = cleanSink.toString().trim();
                    base = !candidate.isEmpty() && TableUtils.isValidColumnName(candidate, maxFileNameLength)
                            ? candidate
                            : "f" + i;
                }
                String finalName = base;
                int suffix = 1;
                while (!usedNames.add(finalName)) {
                    final String suffixStr = "_" + suffix++;
                    int maxBaseLen = Math.max(1, Math.min(base.length(), effectiveMaxLen - suffixStr.length()));
                    String candidate = base.substring(0, maxBaseLen) + suffixStr;
                    while (maxBaseLen > 1 && !TableUtils.isValidColumnName(candidate, maxFileNameLength)) {
                        maxBaseLen--;
                        candidate = base.substring(0, maxBaseLen) + suffixStr;
                    }
                    finalName = TableUtils.isValidColumnName(candidate, maxFileNameLength)
                            ? candidate
                            : ("f" + i + suffixStr);
                }

                metadata.add(new TableColumnMetadata(
                        finalName,
                        colType,
                        IndexType.NONE,
                        0,
                        false,
                        null,
                        i,
                        false
                ));
            }
            return new SniffResult(
                    delimiter,
                    hasHeader,
                    hasQuotes,
                    dataStartOffset,
                    estimatedRowBytes,
                    metadata
            );
        } finally {
            destroySniffResult(handle);
        }
    }

    private static boolean isAllowedSanitizedNameChar(char c) {
        return switch (c) {
            case '?', '.', ',', '\'', '"', '\\', '/', ':', ')', '(', '+', '-', '*', '%', '~' -> false;
            default -> c >= 0x20 && c != 0x7F;
        };
    }

    private static native void destroySniffResult(long handle);

    private static native long sniffResultLen(long handle);

    private static native long sniffResultPtr(long handle);

    private static native long sniffSample(
            long bufAddr,
            long bufLen,
            int explicitDelim,
            int explicitHeader,
            boolean isFullFile
    );

    public record SniffResult(
            byte delimiter,
            boolean hasHeader,
            boolean hasQuotes,
            long dataStartOffset,
            long estimatedRowBytes,
            GenericRecordMetadata metadata
    ) {
    }
}
