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

package io.questdb.griffin.engine.functions.table;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.table.csv.CsvNativeDecoder;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

import java.io.IOException;
import java.nio.file.InvalidPathException;
import java.nio.file.LinkOption;

/**
 * {@code read_csv(path)} table function: auto-detects delimiter, header row,
 * and schema from the first 256 KiB of the file while enforcing
 * {@code cairo.sql.copy.root} path-traversal security checks.
 */
public class ReadCsvFunctionFactory implements FunctionFactory {
    public static final int HEADER_FLAG_ENDED_CLOSE_CR = 4;
    public static final int HEADER_FLAG_MALFORMED = 1;
    private static final int FLAG_HAS_QUOTED = 2;
    private static final Log LOG = LogFactory.getLog(ReadCsvFunctionFactory.class);

    @Override
    public String getSignature() {
        return "read_csv(s)";
    }

    @Override
    public boolean isCursor() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPos,
            CairoConfiguration configuration,
            SqlExecutionContext context
    ) throws SqlException {
        return createCursorFunction(
                args,
                argPos,
                configuration,
                CsvNativeDecoder.EXPLICIT_DELIM_AUTO,
                CsvNativeDecoder.EXPLICIT_HEADER_AUTO,
                null,
                -1
        );
    }

    protected static int parseDelimiterArg(Function arg, int pos) throws SqlException {
        final CharSequence raw;
        try {
            raw = arg.getStrA(null);
        } catch (CairoException e) {
            throw SqlException.$(pos, e.getFlyweightMessage());
        }
        if (raw == null || raw.length() == 0) {
            throw SqlException.$(pos, "csv delimiter cannot be empty");
        }
        final int ch;
        if (raw.length() == 1) {
            ch = raw.charAt(0);
        } else if (raw.length() == 2 && raw.charAt(0) == '\\' && raw.charAt(1) == 't') {
            ch = '\t';
        } else {
            throw SqlException.$(pos, "csv delimiter must be a single ASCII character");
        }
        if (ch > 127) {
            throw SqlException.$(pos, "csv delimiter must be a single ASCII character");
        }
        if (ch == '\n' || ch == '\r' || ch == '"') {
            throw SqlException.$(pos, "csv delimiter cannot be newline, carriage return, or double quote");
        }
        return ch;
    }

    protected Function createCursorFunction(
            ObjList<Function> args,
            IntList argPos,
            CairoConfiguration configuration,
            int explicitDelim,
            int explicitHeader,
            @Nullable CharSequence schemaSpec,
            int schemaArgPos
    ) throws SqlException {
        final CharSequence filePath;
        try {
            filePath = args.getQuick(0).getStrA(null);
        } catch (CairoException e) {
            throw SqlException.$(argPos.getQuick(0), e.getFlyweightMessage());
        }

        final int maxFileNameLength = configuration.getMaxFileNameLength();
        final GenericRecordMetadata explicitMeta = schemaSpec != null
                ? parseSchemaSpec(schemaSpec, schemaArgPos, maxFileNameLength)
                : null;

        final Path path = Path.getThreadLocal2("");
        checkPathIsSafeToRead(path, filePath, argPos.getQuick(0), configuration);

        final FilesFacade ff = configuration.getFilesFacade();
        final ScanReadMode readMode = configuration.getBatchReadMode();
        final boolean isDirect = readMode.isDirectIo();

        long fd = -1;
        long rawBuf = 0;
        long rawBufSize = 0;
        long statBuf = 0;
        try {
            fd = readMode.isExplicit() && isDirect
                    ? ff.openRODirect(path.$())
                    : TableUtils.openRONoCache(ff, path.$(), LOG);
            if (fd < 0) {
                throw CairoException.critical(ff.errno())
                        .put("could not open csv file [path=").put(path).put(']');
            }
            statBuf = Unsafe.malloc(ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_TEXT_PARSER_RSS);
            final long fileSize = ff.length(fd);
            if (fileSize < 0) {
                throw CairoException.critical(ff.errno())
                        .put("could not read csv file size [path=").put(path).put(']');
            }

            if (fileSize == 0) {
                final ReadCsvRecordCursorFactory.FileIdentity fileIdentity = explicitMeta != null
                        ? ReadCsvRecordCursorFactory.FileIdentity.capture(ff, fd, path.$(), 0, statBuf, 0, 0)
                        : null;
                return createEmptyCsvFunction(args, argPos, filePath, path, explicitMeta, fileIdentity, explicitDelim, explicitHeader, 0);
            }

            final long wantBytes = Math.min(fileSize, CsvNativeDecoder.DEFAULT_SNIFF_BYTES);
            final long alignment = isDirect ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
            final long readLen = alignUp(wantBytes, alignment);
            final long slack = alignment > 1 ? alignment : 0;
            rawBufSize = readLen + slack;
            rawBuf = Unsafe.malloc(rawBufSize, MemoryTag.NATIVE_TEXT_PARSER_RSS);
            final long bufAddr = alignment > 1 ? ((rawBuf + alignment - 1) & -alignment) : rawBuf;

            // Capture file identity (stat metadata) before reading sample bytes so concurrent
            // in-place overwrites advance mtime past the captured snapshot.
            final ReadCsvRecordCursorFactory.FileIdentity fileIdentity =
                    ReadCsvRecordCursorFactory.FileIdentity.captureFromFd(ff, fd, path.$(), fileSize, statBuf, readMode.isExplicit() && isDirect);

            final long bytesRead = ff.read(fd, bufAddr, readLen, 0);
            if (bytesRead < 0 || bytesRead < wantBytes) {
                throw CairoException.critical(bytesRead < 0 ? ff.errno() : 0)
                        .put("could not read csv sample [path=").put(path)
                        .put(", expected=").put(wantBytes)
                        .put(", read=").put(bytesRead).put(']');
            }
            final long sampleLen = Math.min(bytesRead, wantBytes);
            final boolean isFullFile = sampleLen == fileSize;

            final byte finalDelim;
            final boolean hasResolvedHeader;
            final boolean hasResolvedQuotes;
            final boolean detectUnexpectedQuotes;
            final long finalDataStart;
            final long finalEstimatedRowBytes;
            final GenericRecordMetadata finalMeta;

            long bomLen = 0;
            if (sampleLen >= 3
                    && Unsafe.getByte(bufAddr) == (byte) 0xEF
                    && Unsafe.getByte(bufAddr + 1) == (byte) 0xBB
                    && Unsafe.getByte(bufAddr + 2) == (byte) 0xBF) {
                bomLen = 3;
            }
            if (sampleLen == bomLen) {
                // BOM-only file: behave identically to a 0-byte file.
                return createEmptyCsvFunction(args, argPos, filePath, path, explicitMeta, fileIdentity, explicitDelim, explicitHeader, bomLen);
            }

            final byte candidateDelim = explicitDelim >= 0 ? (byte) explicitDelim : (byte) ',';
            final int candidateQuoteFlags = candidateDelim != '\t'
                    ? 0
                    : scanFirstLineQuoteFlags(bufAddr, bomLen, sampleLen, (byte) '\t', false);
            final boolean isCandidateQuotes = candidateDelim != '\t'
                    || ((candidateQuoteFlags & (HEADER_FLAG_MALFORMED | FLAG_HAS_QUOTED)) == FLAG_HAS_QUOTED);
            final boolean hasCompleteSampleRow = isFullFile
                    || CsvNativeDecoder.findFirstUnquotedNewline(
                    bufAddr + bomLen,
                    sampleLen - bomLen,
                    false,
                    isCandidateQuotes
            ) >= 0;

            if (explicitMeta != null && !hasCompleteSampleRow) {
                // First record exceeds the 256 KiB sniff sample; trust the caller's explicit schema
                // and let streaming runtime parsing validate column counts and quotes across chunks,
                // while rejecting an unquoted mid-field quote in the header that would swallow rows.
                finalDelim = candidateDelim;
                hasResolvedHeader = explicitHeader == CsvNativeDecoder.EXPLICIT_HEADER_TRUE;
                hasResolvedQuotes = isCandidateQuotes;
                detectUnexpectedQuotes = !hasResolvedQuotes && (candidateQuoteFlags & HEADER_FLAG_MALFORMED) == 0;
                if (hasResolvedHeader && hasResolvedQuotes
                        && hasMalformedHeaderQuote(bufAddr, bomLen, sampleLen, explicitDelim)) {
                    throw SqlException.$(argPos.getQuick(0), "unterminated quoted field in CSV header");
                }
                finalDataStart = bomLen;
                finalEstimatedRowBytes = Math.max(64L, sampleLen);
                finalMeta = explicitMeta;
            } else {
                final CsvNativeDecoder.SniffResult sniffed;
                try {
                    sniffed = CsvNativeDecoder.sniff(
                            bufAddr,
                            sampleLen,
                            explicitDelim,
                            explicitHeader,
                            isFullFile,
                            maxFileNameLength
                    );
                } catch (CairoException e) {
                    if (explicitHeader != CsvNativeDecoder.EXPLICIT_HEADER_FALSE
                            && isCandidateQuotes
                            && ((isFullFile
                            && CsvNativeDecoder.findFirstUnquotedNewline(bufAddr + bomLen, sampleLen - bomLen, false, true) < 0
                            && CsvNativeDecoder.scanQuoteParity(bufAddr + bomLen, sampleLen - bomLen) != 0)
                            || (!isFullFile && hasMalformedHeaderQuote(bufAddr, bomLen, sampleLen, explicitDelim)))) {
                        throw SqlException.$(
                                argPos.getQuick(0),
                                explicitHeader == CsvNativeDecoder.EXPLICIT_HEADER_TRUE
                                        ? "unterminated quoted field in CSV header"
                                        : "unterminated quoted field in CSV"
                        );
                    }
                    throw e;
                }
                if (explicitMeta != null) {
                    if (explicitMeta.getColumnCount() != sniffed.metadata().getColumnCount()) {
                        throw SqlException.$(schemaArgPos, "csv schema column count [")
                                .put(explicitMeta.getColumnCount())
                                .put("] does not match file column count [")
                                .put(sniffed.metadata().getColumnCount())
                                .put(']');
                    }
                    finalMeta = explicitMeta;
                } else {
                    finalMeta = sniffed.metadata();
                }
                finalDelim = sniffed.delimiter();
                hasResolvedHeader = sniffed.hasHeader();
                hasResolvedQuotes = sniffed.hasQuotes();
                detectUnexpectedQuotes = sniffed.detectUnexpectedQuotes();
                finalDataStart = sniffed.dataStartOffset();
                finalEstimatedRowBytes = sniffed.estimatedRowBytes();
                if (hasResolvedHeader && hasResolvedQuotes
                        && finalDataStart > bomLen
                        && (CsvNativeDecoder.scanQuoteParity(bufAddr + bomLen, finalDataStart - bomLen) != 0
                        || hasMalformedHeaderQuote(bufAddr, bomLen, finalDataStart, finalDelim))) {
                    throw SqlException.$(argPos.getQuick(0), "unterminated quoted field in CSV header");
                }
            }

            final Function result = new CursorFunction(new ReadCsvRecordCursorFactory(
                    path,
                    finalMeta,
                    fileIdentity,
                    finalDelim,
                    hasResolvedHeader,
                    hasResolvedQuotes,
                    detectUnexpectedQuotes,
                    finalDataStart,
                    finalEstimatedRowBytes
            ));
            Misc.freeObjList(args);
            return result;
        } catch (SqlException e) {
            throw e;
        } catch (CairoException e) {
            throw SqlException.$(argPos.getQuick(0), "error reading csv file ")
                    .put('[').put(e.getErrno()).put("]: ").put(e.getFlyweightMessage());
        } catch (Throwable e) {
            final String message = e.getMessage();
            throw SqlException.$(argPos.getQuick(0), "failed to read csv file: ")
                    .put(filePath).put(": ").put(message);
        } finally {
            if (statBuf != 0) {
                Unsafe.free(statBuf, ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_TEXT_PARSER_RSS);
            }
            if (rawBuf != 0) {
                Unsafe.free(rawBuf, rawBufSize, MemoryTag.NATIVE_TEXT_PARSER_RSS);
            }
            if (fd != -1) {
                ff.close(fd);
            }
        }
    }

    private static long alignUp(long value, long alignment) {
        return alignment <= 1 ? value : (value + alignment - 1) & -alignment;
    }

    private static void checkPathIsSafeToRead(
            Path path,
            CharSequence filePath,
            int position,
            CairoConfiguration config
    ) throws SqlException {
        final CharSequence sqlCopyInputRoot = config.getSqlCopyInputRoot();
        if (Chars.isBlank(sqlCopyInputRoot)) {
            throw SqlException.$(position, "csv files can only be read from sql.copy.input.root, please add sql.copy.input.root=<path> to your configuration");
        }
        if (Chars.isBlank(filePath)) {
            throw SqlException.$(position, "csv file path is empty");
        }
        if (Chars.indexOf(filePath, '\0') >= 0) {
            throw SqlException.$(position, "invalid csv file path");
        }
        if (Chars.contains(filePath, "../")
                || Chars.contains(filePath, "..\\")
                || Chars.equals("..", filePath)
                || Chars.endsWith(filePath, "/..")
                || Chars.endsWith(filePath, "\\..")) {
            throw SqlException.$(position, "relative path is not allowed");
        }

        if (filePath.length() > sqlCopyInputRoot.length()
                && (Chars.startsWith(filePath, sqlCopyInputRoot)
                || ((Os.isWindows() || Os.isOSX()) && Chars.startsWithIgnoreCase(filePath, sqlCopyInputRoot)))) {
            if (sqlCopyInputRoot.charAt(sqlCopyInputRoot.length() - 1) == Files.SEPARATOR
                    || filePath.charAt(sqlCopyInputRoot.length()) == Files.SEPARATOR
                    || (Os.isWindows() && filePath.charAt(sqlCopyInputRoot.length()) == '/')) {
                path.of(filePath);
                verifyWithinCanonicalRoot(sqlCopyInputRoot, path, position);
                return;
            }
        }
        path.of(sqlCopyInputRoot).concat(filePath);
        verifyWithinCanonicalRoot(sqlCopyInputRoot, path, position);
    }

    private static void verifyWithinCanonicalRoot(
            CharSequence sqlCopyInputRoot,
            Path resolvedPath,
            int position
    ) throws SqlException {
        try {
            final java.nio.file.Path rootNio = java.nio.file.Path.of(sqlCopyInputRoot.toString());
            if (!java.nio.file.Files.exists(rootNio)) {
                return;
            }
            final java.nio.file.Path rootReal = rootNio.toRealPath();
            final java.nio.file.Path targetNio = java.nio.file.Path.of(resolvedPath.toString());
            if (java.nio.file.Files.exists(targetNio)) {
                final java.nio.file.Path targetReal = targetNio.toRealPath();
                if (!targetReal.startsWith(rootReal)) {
                    throw SqlException.$(position, "relative path is not allowed");
                }
            } else if (java.nio.file.Files.isSymbolicLink(targetNio)) {
                final java.nio.file.Path parent = targetNio.getParent();
                final java.nio.file.Path parentReal = parent != null && java.nio.file.Files.exists(parent)
                        ? parent.toRealPath()
                        : rootReal;
                final java.nio.file.Path linkTarget = java.nio.file.Files.readSymbolicLink(targetNio);
                final java.nio.file.Path normalized = parentReal.resolve(linkTarget).normalize();
                if (!normalized.startsWith(rootReal)) {
                    throw SqlException.$(position, "relative path is not allowed");
                }
            } else {
                // Ensure any intermediate symlink component in existing ancestors does not escape root.
                java.nio.file.Path ancestor = targetNio.getParent();
                while (ancestor != null && !java.nio.file.Files.exists(ancestor, LinkOption.NOFOLLOW_LINKS)) {
                    ancestor = ancestor.getParent();
                }
                if (ancestor != null && java.nio.file.Files.exists(ancestor)) {
                    final java.nio.file.Path ancestorReal = ancestor.toRealPath();
                    if (!ancestorReal.startsWith(rootReal)) {
                        throw SqlException.$(position, "relative path is not allowed");
                    }
                }
            }
        } catch (SqlException e) {
            throw e;
        } catch (InvalidPathException e) {
            throw SqlException.$(position, "invalid csv file path");
        } catch (IOException | SecurityException e) {
            throw SqlException.$(position, "relative path is not allowed");
        }
    }

    private static GenericRecordMetadata parseSchemaSpec(
            CharSequence spec,
            int basePos,
            int maxFileNameLength
    ) throws SqlException {
        if (Chars.isBlank(spec)) {
            throw SqlException.$(basePos, "csv schema specification cannot be empty");
        }
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final LowerCaseCharSequenceHashSet seenNames = new LowerCaseCharSequenceHashSet();
        final StringSink nameSink = new StringSink();
        final int len = spec.length();
        int i = 0;
        int colIdx = 0;

        while (i < len) {
            while (i < len && Character.isWhitespace(spec.charAt(i))) {
                i++;
            }
            if (i >= len) {
                throw SqlException.$(basePos, "unexpected trailing comma in csv schema specification");
            }

            // Parse column name (optionally double-quoted with SQL "" unescaping).
            final String colName;
            final int nameStart = i;
            if (spec.charAt(i) == '"') {
                i++;
                nameSink.clear();
                boolean isClosed = false;
                while (i < len) {
                    final char c = spec.charAt(i++);
                    if (c == '"') {
                        if (i < len && spec.charAt(i) == '"') {
                            nameSink.put('"');
                            i++;
                        } else {
                            isClosed = true;
                            break;
                        }
                    } else {
                        nameSink.put(c);
                    }
                }
                if (!isClosed) {
                    throw SqlException.$(basePos, "unterminated quoted column name in csv schema specification");
                }
                colName = nameSink.toString();
            } else {
                while (i < len && !Character.isWhitespace(spec.charAt(i)) && spec.charAt(i) != ',') {
                    i++;
                }
                colName = spec.subSequence(nameStart, i).toString();
            }
            if (colName.isEmpty()) {
                throw SqlException.$(basePos, "empty column name in csv schema specification");
            }
            if (!TableUtils.isValidColumnName(colName, maxFileNameLength)) {
                throw SqlException.$(basePos, "invalid column name in csv schema specification: ").put(colName);
            }
            if (!seenNames.add(colName)) {
                throw SqlException.$(basePos, "duplicate column name in csv schema specification: ").put(colName);
            }

            while (i < len && Character.isWhitespace(spec.charAt(i))) {
                i++;
            }
            if (i >= len || spec.charAt(i) == ',') {
                throw SqlException.$(basePos, "missing column type for column '").put(colName).put('\'');
            }

            final int typeStart = i;
            while (i < len && !Character.isWhitespace(spec.charAt(i)) && spec.charAt(i) != ',') {
                i++;
            }
            final String typeToken = spec.subSequence(typeStart, i).toString();
            final int colType = resolveCsvColumnType(typeToken, basePos);

            metadata.add(new TableColumnMetadata(
                    colName,
                    colType,
                    IndexType.NONE,
                    0,
                    false,
                    null,
                    colIdx++,
                    false
            ));

            while (i < len && Character.isWhitespace(spec.charAt(i))) {
                i++;
            }
            if (i < len) {
                if (spec.charAt(i) != ',') {
                    throw SqlException.$(basePos, "expected ',' in csv schema specification near '")
                            .put(spec.subSequence(i, Math.min(len, i + 16))).put('\'');
                }
                i++;
                if (i >= len) {
                    throw SqlException.$(basePos, "unexpected trailing comma in csv schema specification");
                }
            }
        }

        if (metadata.getColumnCount() == 0) {
            throw SqlException.$(basePos, "csv schema specification cannot be empty");
        }
        return metadata;
    }

    /**
     * Checks whether the header row starting at {@code start} contains a malformed quote
     * (an unquoted mid-field {@code "} or trailing non-delimiter text after a closing {@code "})
     * when no unquoted newline was found in the sniff sample. Properly opened quoted header fields
     * that legitimately extend past the 256 KiB sniff sample return {@code false} and are validated
     * at runtime when scanning to EOF.
     */
    public static boolean hasMalformedHeaderQuote(long bufAddr, long start, long end, byte delim) {
        return hasMalformedHeaderQuote(bufAddr, start, end, delim, false);
    }

    public static boolean hasMalformedHeaderQuote(long bufAddr, long start, long end, byte delim, boolean isStartsInQuote) {
        return (scanFirstLineQuoteFlags(bufAddr, start, end, delim, isStartsInQuote) & HEADER_FLAG_MALFORMED) != 0;
    }

    public static boolean isValidAfterClosingQuote(byte b, byte delim) {
        return b == delim || b == (byte) '\n' || b == (byte) '\r' || b == (byte) '"';
    }

    /**
     * Validates one header chunk (initial or continuation) when {@code hasQuotes} is enabled.
     * Checks cross-chunk transitions using {@code prevByte} ({@code -1} on the initial chunk)
     * and {@code isAfterCloseCr}, then scans the chunk's first line.
     *
     * @return bitmask of {@link #HEADER_FLAG_MALFORMED} and {@link #HEADER_FLAG_ENDED_CLOSE_CR}
     */
    public static int validateHeaderChunk(
            long bufAddr,
            long start,
            long end,
            byte delim,
            boolean isStartsInQuote,
            int prevByte,
            boolean isAfterCloseCr
    ) {
        if (start >= end) {
            return isAfterCloseCr ? HEADER_FLAG_ENDED_CLOSE_CR : 0;
        }
        final byte firstByte = Unsafe.getByte(bufAddr + start);
        if (isAfterCloseCr) {
            return firstByte == (byte) '\n' ? 0 : HEADER_FLAG_MALFORMED;
        }
        if (!isStartsInQuote && prevByte == '"') {
            if (!isValidAfterClosingQuote(firstByte, delim)) {
                return HEADER_FLAG_MALFORMED;
            }
            if (firstByte == (byte) '\r') {
                if (start + 1 == end) {
                    return HEADER_FLAG_ENDED_CLOSE_CR;
                }
                return Unsafe.getByte(bufAddr + start + 1) == (byte) '\n' ? 0 : HEADER_FLAG_MALFORMED;
            }
            if (firstByte == (byte) '\n') {
                return 0;
            }
            if (firstByte == delim) {
                return scanFirstLineQuoteFlags(bufAddr, start + 1, end, delim, false);
            }
            // Escaped `""` straddling the chunk boundary: resume inside the quoted field.
            return scanFirstLineQuoteFlags(bufAddr, start + 1, end, delim, true);
        }
        if (!isStartsInQuote && prevByte >= 0
                && prevByte != delim && prevByte != '\n' && prevByte != '"'
                && firstByte == (byte) '"') {
            return HEADER_FLAG_MALFORMED;
        }
        return scanFirstLineQuoteFlags(bufAddr, start, end, delim, isStartsInQuote);
    }

    private static Function createEmptyCsvFunction(
            ObjList<Function> args,
            IntList argPos,
            CharSequence filePath,
            Path path,
            @Nullable GenericRecordMetadata explicitMeta,
            @Nullable ReadCsvRecordCursorFactory.FileIdentity fileIdentity,
            int explicitDelim,
            int explicitHeader,
            long dataStartOffset
    ) throws SqlException {
        if (explicitMeta == null || fileIdentity == null) {
            throw SqlException.$(argPos.getQuick(0), "csv file is empty: ").put(filePath);
        }
        final byte delim = explicitDelim >= 0 ? (byte) explicitDelim : (byte) ',';
        final boolean hasHeader = explicitHeader == CsvNativeDecoder.EXPLICIT_HEADER_TRUE;
        final boolean hasQuotes = delim != '\t';
        final Function result = new CursorFunction(new ReadCsvRecordCursorFactory(
                path,
                explicitMeta,
                fileIdentity,
                delim,
                hasHeader,
                hasQuotes,
                false,
                dataStartOffset,
                64
        ));
        Misc.freeObjList(args);
        return result;
    }

    private static boolean hasMalformedHeaderQuote(long bufAddr, long start, long end, int explicitDelim) {
        if (explicitDelim >= 0) {
            return hasMalformedHeaderQuote(bufAddr, start, end, (byte) explicitDelim);
        }
        return hasMalformedHeaderQuote(bufAddr, start, end, (byte) ',')
                && hasMalformedHeaderQuote(bufAddr, start, end, (byte) ';')
                && hasMalformedHeaderQuote(bufAddr, start, end, (byte) '|')
                && hasMalformedHeaderQuote(bufAddr, start, end, (byte) '\t');
    }

    /**
     * Scans the first line up to {@code '\n'} or {@code end}, returning a bitmask of
     * {@link #HEADER_FLAG_MALFORMED} (unquoted mid-field quote or trailing non-delimiter
     * text after a closing quote), {@link #FLAG_HAS_QUOTED} (valid RFC-4180 quoted field
     * observed), and {@link #HEADER_FLAG_ENDED_CLOSE_CR} (chunk ended on a closing quote
     * followed by {@code '\r'}).
     */
    private static int scanFirstLineQuoteFlags(long bufAddr, long start, long end, byte delim, boolean isStartsInQuote) {
        long pos = start;
        boolean hasValidQuoted = false;
        boolean isContinuingQuote = isStartsInQuote;
        while (pos < end) {
            if (isContinuingQuote || Unsafe.getByte(bufAddr + pos) == (byte) '"') {
                if (!isContinuingQuote) {
                    pos++;
                }
                isContinuingQuote = false;
                boolean isClosed = false;
                while (pos < end) {
                    final byte b = Unsafe.getByte(bufAddr + pos++);
                    if (b == (byte) '"') {
                        if (pos < end && Unsafe.getByte(bufAddr + pos) == (byte) '"') {
                            pos++;
                        } else {
                            isClosed = true;
                            break;
                        }
                    }
                }
                if (!isClosed || pos == end) {
                    return FLAG_HAS_QUOTED;
                }
                final byte after = Unsafe.getByte(bufAddr + pos);
                if (after == delim) {
                    hasValidQuoted = true;
                    pos++;
                    continue;
                }
                if (after == (byte) '\n') {
                    return FLAG_HAS_QUOTED;
                }
                if (after == (byte) '\r') {
                    if (pos + 1 == end) {
                        return FLAG_HAS_QUOTED | HEADER_FLAG_ENDED_CLOSE_CR;
                    }
                    if (Unsafe.getByte(bufAddr + pos + 1) == (byte) '\n') {
                        return FLAG_HAS_QUOTED;
                    }
                }
                return HEADER_FLAG_MALFORMED;
            }
            while (pos < end) {
                final byte b = Unsafe.getByte(bufAddr + pos);
                if (b == delim) {
                    pos++;
                    break;
                }
                if (b == (byte) '\n') {
                    return hasValidQuoted ? FLAG_HAS_QUOTED : 0;
                }
                if (b == (byte) '"') {
                    return HEADER_FLAG_MALFORMED;
                }
                pos++;
            }
        }
        return hasValidQuoted ? FLAG_HAS_QUOTED : 0;
    }

    private static int resolveCsvColumnType(String typeToken, int pos) throws SqlException {
        return switch (typeToken.toUpperCase(java.util.Locale.ROOT)) {
            case "BOOLEAN", "BOOL" -> ColumnType.BOOLEAN;
            case "BYTE" -> ColumnType.BYTE;
            case "SHORT", "SMALLINT" -> ColumnType.SHORT;
            case "CHAR" -> ColumnType.CHAR;
            case "INT", "INTEGER" -> ColumnType.INT;
            case "LONG", "BIGINT" -> ColumnType.LONG;
            case "FLOAT", "REAL" -> ColumnType.FLOAT;
            case "DOUBLE" -> ColumnType.DOUBLE;
            case "DATE" -> ColumnType.DATE;
            case "TIMESTAMP" -> ColumnType.TIMESTAMP_MICRO;
            case "TIMESTAMP_NS" -> ColumnType.TIMESTAMP_NANO;
            case "VARCHAR", "TEXT" -> ColumnType.VARCHAR;
            case "STRING" -> ColumnType.STRING;
            case "UUID" -> ColumnType.UUID;
            case "IPV4" -> ColumnType.IPv4;
            default ->
                    throw SqlException.$(pos, "unsupported column type in csv schema specification: ").put(typeToken);
        };
    }
}
