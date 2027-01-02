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
import io.questdb.cairo.ProjectableRecordCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.scan.BatchScanProvider;
import io.questdb.griffin.batch.scan.CsvMorselScan;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.Hash;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Transient;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

/**
 * Factory for the SIMD-vectorized {@code read_csv()} SQL table function.
 * Implements {@link BatchScanProvider} for parallel streaming {@code pread}
 * batch execution across all read modes without {@code mmap}, and provides a
 * streaming {@link ReadCsvRecordCursor} for the legacy query engine.
 */
public class ReadCsvRecordCursorFactory extends ProjectableRecordCursorFactory implements BatchScanProvider {
    private final long dataStartOffset;
    private final byte delimiter;
    private final boolean detectUnexpectedQuotes;
    private final long estimatedRowBytes;
    private final FileIdentity fileIdentity;
    private final RecordMetadata fileMetadata;
    private final boolean hasHeader;
    private final boolean hasQuotes;
    private @Nullable ReadCsvRecordCursor cursor;
    private Path path;

    public ReadCsvRecordCursorFactory(
            @Transient Path path,
            RecordMetadata fileMetadata,
            FileIdentity fileIdentity,
            byte delimiter,
            boolean hasHeader,
            boolean hasQuotes,
            boolean detectUnexpectedQuotes,
            long dataStartOffset,
            long estimatedRowBytes
    ) {
        super(fileMetadata);
        this.path = new Path().of(path);
        this.fileMetadata = fileMetadata;
        this.fileIdentity = fileIdentity;
        this.delimiter = delimiter;
        this.hasHeader = hasHeader;
        this.hasQuotes = hasQuotes;
        this.detectUnexpectedQuotes = detectUnexpectedQuotes;
        this.dataStartOffset = dataStartOffset;
        this.estimatedRowBytes = estimatedRowBytes;
    }

    @Override
    public ExplainNode explain(ObjList<CharSequence> arguments) {
        final ExplainNode node = new ExplainNode("Function Scan")
                .table("read_csv")
                .detail("path", arguments.getQuick(0));
        node.detail("delimiter", formatDelimiter(delimiter));
        node.detail("header", hasHeader ? "true" : "false");
        return node;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) {
        if (cursor == null) {
            final CairoConfiguration configuration = executionContext.getCairoEngine().getConfiguration();
            cursor = new ReadCsvRecordCursor(
                    configuration.getFilesFacade(),
                    fileMetadata,
                    getMetadata(),
                    fileIdentity,
                    delimiter,
                    hasHeader,
                    hasQuotes,
                    detectUnexpectedQuotes
            );
        }
        try {
            cursor.of(path.$(), executionContext);
            return cursor;
        } catch (Throwable th) {
            final Throwable failure = Misc.freeBestEffort(th, cursor);
            if (failure != th) {
                CairoException.rethrowCleanupFailure(failure);
            }
            throw th;
        }
    }

    @Override
    public boolean isParquetRead() {
        return false;
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return true;
    }

    @Override
    public MorselScan newExplicitScan(
            ReadPathPolicy.ReadPath readPath,
            CairoConfiguration configuration,
            RecordMetadata metadata,
            @Nullable ObjList<PushdownFilterCondition> conditions
    ) {
        return new CsvMorselScan(
                readPath,
                configuration,
                this,
                path,
                fileMetadata,
                metadata,
                conditions,
                fileIdentity,
                delimiter,
                hasHeader,
                hasQuotes,
                detectUnexpectedQuotes,
                dataStartOffset,
                estimatedRowBytes
        );
    }

    @Override
    public MorselScan newScan(RecordMetadata metadata, @Nullable ObjList<PushdownFilterCondition> conditions) {
        return new CsvMorselScan(
                null,
                null,
                this,
                path,
                fileMetadata,
                metadata,
                conditions,
                fileIdentity,
                delimiter,
                hasHeader,
                hasQuotes,
                detectUnexpectedQuotes,
                dataStartOffset,
                estimatedRowBytes
        );
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public boolean supportsExplicitIo() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("csv scan");
        sink.attr("columns").val(getMetadata());
        sink.attr("delimiter").val(formatDelimiter(delimiter));
        sink.attr("header").val(hasHeader);
    }

    @Override
    public boolean usesExternalDataSource() {
        return true;
    }

    @Override
    protected void _close() {
        final ReadCsvRecordCursor c = this.cursor;
        this.cursor = null;
        final Path p = this.path;
        this.path = null;
        Throwable failure = null;
        if (c != null) {
            try {
                c.destroy();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        failure = Misc.freeBestEffort(failure, p);
        CairoException.rethrowCleanupFailure(failure);
    }

    private static String formatDelimiter(byte delimiter) {
        final int b = delimiter & 0xFF;
        if (b == '\t') {
            return "\\t";
        }
        if (b >= 0x20 && b < 0x7F) {
            return String.valueOf((char) b);
        }
        final String hex = Integer.toHexString(b);
        return hex.length() == 1 ? "\\x0" + hex : "\\x" + hex;
    }

    /**
     * Snapshot of a CSV file's OS identity (device, inode, size, mtime, ctime) and prefix content
     * fingerprint captured at compile time so cached plans detect replaced or modified files on
     * subsequent opens — including same-size in-place overwrites and same-tick renames — and
     * trigger plan recompilation via {@code TableReferenceOutOfDateException}.
     */
    public static final class FileIdentity {
        public static final int FULL_HASH_MAX_BYTES = 256 * 1024;
        public static final int PREFIX_HASH_BYTES = 4096;

        private final long ctimeNsec;
        private final long ctimeSec;
        private final long dev;
        private final boolean endsWithNewline;
        private final long fullContentHash;
        private final boolean hasFullContentHash;
        private final boolean hasStat;
        private final long ino;
        private final long lastModifiedMillis;
        private final long mtimeNsec;
        private final long mtimeSec;
        private final long prefixHash;
        private final long size;

        public static FileIdentity capture(
                FilesFacade ff,
                long fd,
                LPSZ path,
                long fileSize,
                long statBuf,
                long prefixAddr,
                long prefixLen
        ) {
            return capture(ff, fd, path, fileSize, statBuf, prefixAddr, prefixLen, false);
        }

        public static FileIdentity captureFromFd(
                FilesFacade ff,
                long fd,
                LPSZ path,
                long fileSize,
                long statBuf,
                boolean isDirectIo
        ) {
            return capture(ff, fd, path, fileSize, statBuf, 0, 0, isDirectIo);
        }

        public static FileIdentity capture(
                FilesFacade ff,
                long fd,
                LPSZ path,
                long fileSize,
                long statBuf,
                long prefixAddr,
                long prefixLen,
                boolean isDirectIo
        ) {
            // Capture file metadata BEFORE any ff.read() so an in-place overwrite occurring
            // concurrently with the read below advances mtime past the captured snapshot.
            boolean capturedStat = false;
            long dev = 0;
            long ino = 0;
            long mtimeSec = 0;
            long mtimeNsec = 0;
            long ctimeSec = 0;
            long ctimeNsec = 0;
            long lastModifiedMillis = -1L;
            if (!Os.isWindows() && ff.isCachingSafe() && statBuf != 0
                    && ParquetFooterCache.fstatFileIdentity(Files.toOsFd(fd), statBuf) == 0) {
                final long statSize = Unsafe.getLong(statBuf + 2L * Long.BYTES);
                if (statSize == fileSize) {
                    capturedStat = true;
                    dev = Unsafe.getLong(statBuf);
                    ino = Unsafe.getLong(statBuf + Long.BYTES);
                    mtimeSec = Unsafe.getLong(statBuf + 3L * Long.BYTES);
                    mtimeNsec = Unsafe.getLong(statBuf + 4L * Long.BYTES);
                    ctimeSec = Unsafe.getLong(statBuf + 5L * Long.BYTES);
                    ctimeNsec = Unsafe.getLong(statBuf + 6L * Long.BYTES);
                }
            }
            if (!capturedStat) {
                lastModifiedMillis = ff.getLastModified(path);
            }

            final long prefixWant = Math.min(fileSize, PREFIX_HASH_BYTES);
            long hash = 0L;
            long fullHash = 0L;
            boolean hasFullHash = false;
            boolean hasTrailingNewline = false;
            final boolean isFullHashCandidate = fileSize > 0 && fileSize <= FULL_HASH_MAX_BYTES;
            final boolean hasInMemoryFull = isFullHashCandidate && prefixAddr != 0 && prefixLen >= fileSize;
            final boolean needPrefixRead = prefixWant > 0 && (prefixAddr == 0 || prefixLen < prefixWant);

            if (hasInMemoryFull) {
                hash = Hash.hashMem64(prefixAddr, prefixWant);
                fullHash = Hash.hashMem64(prefixAddr, fileSize);
                hasFullHash = true;
                hasTrailingNewline = Unsafe.getByte(prefixAddr + fileSize - 1) == (byte) '\n';
            } else {
                if (prefixWant > 0 && !needPrefixRead) {
                    hash = Hash.hashMem64(prefixAddr, prefixWant);
                }
                if (isFullHashCandidate) {
                    final long alignment = isDirectIo ? Files.DIRECT_IO_ALIGNMENT : 1L;
                    final long readLen = alignUp(fileSize, alignment);
                    final long allocSize = readLen + alignment;
                    final long rawBuf = Unsafe.malloc(allocSize, MemoryTag.NATIVE_TEXT_PARSER_RSS);
                    try {
                        final long alignedBuf = alignment > 1 ? ((rawBuf + alignment - 1) & -alignment) : rawBuf;
                        final long n = ff.read(fd, alignedBuf, readLen, 0);
                        if (n >= fileSize) {
                            hash = Hash.hashMem64(alignedBuf, prefixWant);
                            fullHash = Hash.hashMem64(alignedBuf, fileSize);
                            hasFullHash = true;
                            hasTrailingNewline = Unsafe.getByte(alignedBuf + fileSize - 1) == (byte) '\n';
                        }
                    } finally {
                        Unsafe.free(rawBuf, allocSize, MemoryTag.NATIVE_TEXT_PARSER_RSS);
                    }
                } else if (needPrefixRead) {
                    final long alignment = isDirectIo ? Files.DIRECT_IO_ALIGNMENT : 1L;
                    final long readLen = alignUp(prefixWant, alignment);
                    final long allocSize = readLen + alignment;
                    final long rawBuf = Unsafe.malloc(allocSize, MemoryTag.NATIVE_TEXT_PARSER_RSS);
                    try {
                        final long alignedBuf = alignment > 1 ? ((rawBuf + alignment - 1) & -alignment) : rawBuf;
                        final long n = ff.read(fd, alignedBuf, readLen, 0);
                        if (n >= prefixWant) {
                            hash = Hash.hashMem64(alignedBuf, prefixWant);
                        }
                    } finally {
                        Unsafe.free(rawBuf, allocSize, MemoryTag.NATIVE_TEXT_PARSER_RSS);
                    }
                }
            }

            if (capturedStat) {
                return new FileIdentity(
                        dev,
                        ino,
                        fileSize,
                        mtimeSec,
                        mtimeNsec,
                        ctimeSec,
                        ctimeNsec,
                        -1L,
                        hash,
                        fullHash,
                        hasFullHash,
                        hasTrailingNewline,
                        true
                );
            }
            return new FileIdentity(0, 0, fileSize, 0, 0, 0, 0, lastModifiedMillis, hash, fullHash, hasFullHash, hasTrailingNewline, false);
        }

        private FileIdentity(
                long dev,
                long ino,
                long size,
                long mtimeSec,
                long mtimeNsec,
                long ctimeSec,
                long ctimeNsec,
                long lastModifiedMillis,
                long prefixHash,
                long fullContentHash,
                boolean hasFullContentHash,
                boolean endsWithNewline,
                boolean hasStat
        ) {
            this.dev = dev;
            this.ino = ino;
            this.size = size;
            this.mtimeSec = mtimeSec;
            this.mtimeNsec = mtimeNsec;
            this.ctimeSec = ctimeSec;
            this.ctimeNsec = ctimeNsec;
            this.lastModifiedMillis = lastModifiedMillis;
            this.prefixHash = prefixHash;
            this.fullContentHash = fullContentHash;
            this.hasFullContentHash = hasFullContentHash;
            this.endsWithNewline = endsWithNewline;
            this.hasStat = hasStat;
        }

        public boolean hasFullContentHash() {
            return hasFullContentHash;
        }

        public boolean matchesPrefix(long prefixAddr, long availableLen) {
            final long want = Math.min(size, PREFIX_HASH_BYTES);
            if (want == 0) {
                return true;
            }
            if (prefixAddr == 0 || availableLen < want) {
                return false;
            }
            return Hash.hashMem64(prefixAddr, want) == prefixHash;
        }

        /**
         * Verifies that {@code path} still resolves to the same POSIX device and inode as this
         * identity. Used before and after native path-based readers to detect concurrent replacement.
         */
        public boolean matchesPathInode(FilesFacade ff, LPSZ path, long statBuf) {
            if (!hasStat) {
                return true;
            }
            if (Os.isWindows() || !ff.isCachingSafe() || statBuf == 0) {
                return false;
            }
            final long probeFd = ff.openRONoCache(path);
            if (probeFd < 0) {
                return false;
            }
            try {
                if (ParquetFooterCache.fstatFileIdentity(Files.toOsFd(probeFd), statBuf) != 0) {
                    return false;
                }
                return Unsafe.getLong(statBuf) == dev && Unsafe.getLong(statBuf + Long.BYTES) == ino;
            } finally {
                ff.close(probeFd);
            }
        }

        /**
         * Verifies that an already-open descriptor still matches its captured snapshot.
         * Shrinks and in-place overwrites fail; append-only growth past a newline boundary is
         * allowed only when a full-content checksum of {@code [0, size)} was captured and still
         * matches with the same inode.
         */
        public boolean matchesOpenFdData(FilesFacade ff, long fd, LPSZ path, long currentSize, long statBuf) {
            return matchesOpenFdData(ff, fd, path, currentSize, statBuf, false);
        }

        public boolean matchesOpenFdData(FilesFacade ff, long fd, LPSZ path, long currentSize, long statBuf, boolean isDirectIo) {
            if (currentSize < size) {
                return false;
            }
            if (currentSize == size) {
                return matchesStatInternal(ff, fd, path, currentSize, statBuf, false);
            }
            // File grew during read: allow append-only completion only when the entire
            // [0, size) snapshot can be verified unchanged against its captured full hash.
            if (size <= 0 || !hasFullContentHash || !endsWithNewline) {
                return false;
            }
            if (hasStat) {
                if (Os.isWindows() || !ff.isCachingSafe() || statBuf == 0
                        || ParquetFooterCache.fstatFileIdentity(Files.toOsFd(fd), statBuf) != 0) {
                    return false;
                }
                if (Unsafe.getLong(statBuf) != dev || Unsafe.getLong(statBuf + Long.BYTES) != ino) {
                    return false;
                }
            }
            return verifyFullContent(ff, fd, isDirectIo);
        }

        public boolean matchesStat(FilesFacade ff, long fd, LPSZ path, long currentSize, long statBuf) {
            return matchesStatInternal(ff, fd, path, currentSize, statBuf, true);
        }

        private static long alignUp(long value, long alignment) {
            if (alignment <= 1) {
                return value;
            }
            return (value + alignment - 1) & -alignment;
        }

        private boolean verifyFullContent(FilesFacade ff, long fd, boolean isDirectIo) {
            final long alignment = isDirectIo ? Files.DIRECT_IO_ALIGNMENT : 1L;
            final long readLen = alignUp(size, alignment);
            final long allocSize = readLen + alignment;
            final long rawBuf = Unsafe.malloc(allocSize, MemoryTag.NATIVE_TEXT_PARSER_RSS);
            try {
                final long alignedBuf = alignment > 1 ? ((rawBuf + alignment - 1) & -alignment) : rawBuf;
                final long n = ff.read(fd, alignedBuf, readLen, 0);
                if (n < size) {
                    return false;
                }
                return Unsafe.getByte(alignedBuf + size - 1) == (byte) '\n'
                        && Hash.hashMem64(alignedBuf, size) == fullContentHash;
            } finally {
                Unsafe.free(rawBuf, allocSize, MemoryTag.NATIVE_TEXT_PARSER_RSS);
            }
        }

        private boolean matchesStatInternal(
                FilesFacade ff,
                long fd,
                LPSZ path,
                long currentSize,
                long statBuf,
                boolean isCheckCtime
        ) {
            if (currentSize != size) {
                return false;
            }
            if (hasStat) {
                if (Os.isWindows() || !ff.isCachingSafe() || statBuf == 0
                        || ParquetFooterCache.fstatFileIdentity(Files.toOsFd(fd), statBuf) != 0) {
                    return false;
                }
                final boolean isDataMatch = Unsafe.getLong(statBuf) == dev
                        && Unsafe.getLong(statBuf + Long.BYTES) == ino
                        && Unsafe.getLong(statBuf + 2L * Long.BYTES) == size
                        && Unsafe.getLong(statBuf + 3L * Long.BYTES) == mtimeSec
                        && Unsafe.getLong(statBuf + 4L * Long.BYTES) == mtimeNsec;
                if (!isDataMatch) {
                    return false;
                }
                return !isCheckCtime
                        || (Unsafe.getLong(statBuf + 5L * Long.BYTES) == ctimeSec
                        && Unsafe.getLong(statBuf + 6L * Long.BYTES) == ctimeNsec);
            }
            final long currentLastModified = ff.getLastModified(path);
            return lastModifiedMillis >= 0 && currentLastModified == lastModifiedMillis;
        }
    }
}
