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

package io.questdb.cutlass.text;

import io.questdb.cairo.BulkParallelRunner;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.MapWriter;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.ParquetWindowEncodeScheduler;
import io.questdb.cairo.SymbolMapWriter;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.idx.PartitionIndexStreamBuilder;
import io.questdb.cairo.sql.ExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.vm.api.MemoryMA;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.cutlass.text.types.BadDateAdapter;
import io.questdb.cutlass.text.types.BadTimestampAdapter;
import io.questdb.cutlass.text.types.DateAdapter;
import io.questdb.cutlass.text.types.LongAdapter;
import io.questdb.cutlass.text.types.OtherToTimestampAdapter;
import io.questdb.cutlass.text.types.TimestampAdapter;
import io.questdb.cutlass.text.types.TimestampCompatibleAdapter;
import io.questdb.cutlass.text.types.TypeAdapter;
import io.questdb.griffin.batch.ParquetPartitionSink;
import io.questdb.griffin.engine.functions.table.ParquetFooterCache;
import io.questdb.griffin.engine.functions.table.ReadCsvFunctionFactory;
import io.questdb.griffin.engine.functions.table.ReadCsvRecordCursorFactory;
import io.questdb.griffin.engine.table.csv.CsvNativeDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.BitSet;
import io.questdb.std.Chars;
import io.questdb.std.DirectIntList;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateFormat;
import io.questdb.std.datetime.DateLocale;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;

import static io.questdb.std.datetime.DateLocaleFactory.EN_LOCALE;

/**
 * SIMD-vectorized CSV {@code COPY ... FROM} fast path powered by {@code qdbr::csv_read}
 * and {@code qdbr::parquet_write::direct_sink}.
 * <p>
 * Accelerates eligible {@code COPY} imports for:
 * <ul>
 *     <li>Partitioned {@code FORMAT NATIVE} tables (WAL and non-WAL): parallel SIMD parse,
 *         lock-free per-worker symbol interning, parallel partition merge + sort, and
 *         kill-safe {@code .attachable} column file emission via the import work directory.</li>
 *     <li>Partitioned {@code FORMAT PARQUET} tables (WAL and non-WAL): parallel SIMD parse
 *         straight into parallel {@code data.parquet} + {@code _pm} encoding and atomic
 *         {@link TableWriter#commitDirectParquetPartitions} without intermediate native files.</li>
 *     <li>Non-partitioned ({@code PARTITION BY NONE}) tables: bounded sliding-buffer SIMD
 *         columnar batch decode directly into {@link TableWriter} bulk append buffers with O3
 *         row fallback.</li>
 * </ul>
 * External CSV files are always read through {@link FilesFacade#read} into bounded native buffers
 * (never {@code mmap}), so concurrent truncation or overwrite fails cleanly without SIGBUS.
 * Any unsupported option, column type, custom timestamp/date pattern, insufficient RSS headroom,
 * or {@code ON ERROR SKIP_COLUMN} returns {@code false} cleanly before mutating any state so the
 * caller runs its legacy Java path.
 */
public final class CopySimdCsvImporter {
    public static final String COPY_STAGED_MARKER_FILE = ".qdb_copy_staged";

    private static final long DEFAULT_SPILL_BUDGET_MAX_BYTES = 4L * 1024L * 1024L * 1024L;
    private static final long DEFAULT_SPILL_BUDGET_UNBOUNDED_BYTES = 2L * 1024L * 1024L * 1024L;
    private static final long HEADER_SCAN_INITIAL_BYTES = 64L * 1024L;
    private static final long HEADER_SCAN_MAX_BYTES = 16L * 1024L * 1024L;
    private static final Log LOG = LogFactory.getLog(CopySimdCsvImporter.class);
    private static final long MAX_ENCODE_WINDOW_BYTES = 32L * 1024L * 1024L;
    private static final long MAX_FF_IN_MEMORY_CSV_BYTES = 16L * 1024L * 1024L;
    private static final long MAX_SERIAL_SLIDING_BUF_BYTES = 64L * 1024L * 1024L;
    private static final long MIN_ENCODE_WINDOW_BYTES = 4L * 1024L * 1024L;
    private static final long MIN_SERIAL_SLIDING_BUF_BYTES = 2L * 1024L * 1024L;
    private static final long PARTITIONED_READ_CHUNK_BYTES = 2L * 1024L * 1024L;
    private static final int SERIAL_BATCH_ROWS = 4_096;
    private static final AtomicLong SPILLED_COPY_COUNT = new AtomicLong();
    private static final AtomicLong STAGING_ID = new AtomicLong();

    private static volatile boolean isForceRustFileStreamForTesting = false;
    private static volatile boolean isSimdCopyEnabled = true;
    private static volatile long ramSpillBudgetOverrideForTesting = -1L;
    private static volatile long spillBudgetOverrideForTesting = -1L;

    private CopySimdCsvImporter() {
    }

    @TestOnly
    public static long getSpilledCopyCountForTesting() {
        return SPILLED_COPY_COUNT.get();
    }

    public static boolean isEnabled() {
        return isSimdCopyEnabled;
    }

    @TestOnly
    public static void setEnabledForTesting(boolean isEnabled) {
        isSimdCopyEnabled = isEnabled;
    }

    @TestOnly
    public static void setForceRustFileStreamForTesting(boolean isForce) {
        isForceRustFileStreamForTesting = isForce;
    }

    @TestOnly
    public static void setRamSpillBudgetBytesForTesting(long bytes) {
        ramSpillBudgetOverrideForTesting = bytes;
    }

    @TestOnly
    public static void setSpillBudgetBytesForTesting(long bytes) {
        spillBudgetOverrideForTesting = bytes;
    }

    /**
     * Attempts to execute a partitioned {@code COPY ... FROM} import on the Rust SIMD CSV
     * engine. Returns {@code true} if handled, or {@code false} if ineligible (before mutating
     * any table or phase state) so {@link ParallelCsvFileImporter} falls back to its legacy path.
     */
    static boolean tryProcessPartitioned(
            ParallelCsvFileImporter importer,
            long fd,
            long fileLength
    ) throws TextImportException {
        final CairoConfiguration configuration = importer.getConfiguration();
        if (!isSimdCopyEnabled || !configuration.isSqlCopySimdEnabled() || fileLength <= 0) {
            return false;
        }
        final int atomicity = importer.getAtomicity();
        if (atomicity != Atomicity.SKIP_ALL && atomicity != Atomicity.SKIP_ROW) {
            return false;
        }
        final byte delimiter = importer.getColumnDelimiter();
        if (!isSupportedDelimiter(delimiter)) {
            return false;
        }

        final TableWriter writer = importer.getWriter();
        if (writer == null) {
            return false;
        }
        final TableRecordMetadata writerMeta = writer.getMetadata();
        final int targetColCount = writerMeta.getColumnCount();
        final int targetTsIdx = writerMeta.getTimestampIndex();
        if (targetColCount <= 0 || targetTsIdx < 0) {
            return false;
        }

        final CairoEngine engine = importer.getCairoEngine();
        final TableToken tableToken = importer.getTableToken();
        final ExecutionCircuitBreaker circuitBreaker = importer.getCircuitBreaker();
        final long snapshotMetadataVersion = writer.getMetadataVersion();
        final long snapshotStructureVersion = tableToken.isWal()
                ? engine.getTableSequencerAPI().getStructureVersion(tableToken)
                : snapshotMetadataVersion;
        final long snapshotSeqTxn = writer.getSeqTxn();
        final long snapshotTxn = writer.getTxn();
        final int flushMode = writer.getFlushCommitMode();

        final boolean isParquetTarget = writer.getMetadata().getTableFormat() == TableUtils.TABLE_FORMAT_PARQUET;
        if (isParquetTarget) {
            if (!ParquetPartitionSink.isEnabled()
                    || !configuration.isSqlDirectParquetSinkEnabled()
                    || !writer.isEligibleForDirectParquetCommit()) {
                return false;
            }
        }

        final int partitionBy = importer.getPartitionBy();
        if (!PartitionBy.isPartitioned(partitionBy)) {
            return false;
        }

        // Validate every target column has no dropped columns and is SIMD-supported.
        // Indexed SYMBOL columns (BITMAP, POSTING*, and covering INCLUDE) are built directly from
        // Rust RAM buffers via PartitionIndexStreamBuilder (0x Parquet decode, 0x native readback).
        for (int c = 0; c < targetColCount; c++) {
            final int colType = writerMeta.getColumnType(c);
            if (colType <= 0 || !isSupportedColumnType(colType)) {
                return false;
            }
        }

        // Build targetCol -> fileCol mapping and validate timestamp/date adapters.
        final int csvColCount = importer.getCsvColumnCount();
        final IntList csvToTarget = importer.getCsvToTargetMap();
        final ObjList<TypeAdapter> adapters = importer.getTypes();
        if (csvColCount <= 0 || csvColCount > adapters.size()) {
            return false;
        }

        final int[] targetToFileCol = new int[targetColCount];
        final byte[] targetTsModes = new byte[targetColCount];
        for (int c = 0; c < targetColCount; c++) {
            targetToFileCol[c] = -1;
            targetTsModes[c] = CsvNativeDecoder.TS_FMT_ISO_FLEXIBLE;
        }

        for (int f = 0; f < csvColCount; f++) {
            final int targetCol = csvToTarget.size() > 0 ? csvToTarget.getQuick(f) : f;
            if (targetCol < 0 || targetCol >= targetColCount || targetToFileCol[targetCol] != -1) {
                return false;
            }
            targetToFileCol[targetCol] = f;

            final int colType = writerMeta.getColumnType(targetCol);
            final int tag = ColumnType.tagOf(colType);
            if (tag == ColumnType.TIMESTAMP || tag == ColumnType.DATE) {
                final TypeAdapter colAdapter = (targetCol == targetTsIdx && importer.getTimestampAdapter() != null)
                        ? importer.getTimestampAdapter()
                        : adapters.getQuick(f);
                final byte mode = resolveTsFormatMode(colAdapter, colType);
                if (mode < 0) {
                    return false;
                }
                targetTsModes[targetCol] = mode;
            }
        }

        // Designated timestamp must be present in the CSV file.
        if (targetToFileCol[targetTsIdx] < 0) {
            return false;
        }

        final CopyImportParallelRunner runner = importer.getParallelRunner();
        final int effectiveWorkers = Math.min(Math.max(1, importer.getWorkerCount()), runner.getMaxWorkers());
        final long rowGroupSize = configuration.getPartitionEncoderParquetRowGroupSize();
        final long rowGroupMaxBytes = configuration.getPartitionEncoderParquetRowGroupMaxBytes();

        // Determine bounded spill budget and RAM-first compressed run pool budget. If RSS
        // headroom is too tight for even a single worker's working set, fall back cleanly.
        final long spillBudgetBytes = resolveSpillBudgetBytes();
        if (spillBudgetBytes < 0) {
            LOG.info().$("SIMD partitioned COPY falling back to legacy importer [table=").$(tableToken)
                    .$(", reason=insufficient_rss_headroom]").$();
            return false;
        }
        final long ramSpillBudgetBytes = resolveRamSpillBudgetBytes(
                spillBudgetBytes,
                effectiveWorkers,
                targetColCount,
                rowGroupSize,
                rowGroupMaxBytes,
                isParquetTarget
        );

        final FilesFacade ff = importer.getFilesFacade();
        final Path inputFilePath = importer.getInputFilePath();
        long statBuf = 0;
        final ReadCsvRecordCursorFactory.FileIdentity fileIdentity;
        try {
            statBuf = Unsafe.malloc(ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_PARALLEL_IMPORT);
            fileIdentity = ReadCsvRecordCursorFactory.FileIdentity.captureFromFd(
                    ff, fd, inputFilePath.$(), fileLength, statBuf, false
            );
        } catch (Throwable t) {
            if (statBuf != 0) {
                Unsafe.free(statBuf, ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_PARALLEL_IMPORT);
            }
            throw t;
        }
        // Always stream via Rust bounded 8 MiB/worker pread on standard FilesFacadeImpl (and on
        // any file > 16 MiB) so external CSVs are never mmapped and never buffered whole in RAM.
        // Only small files under custom TestFilesFacadeImpl overrides read through ff.read into RAM.
        final boolean isUseRustFileStream = isForceRustFileStreamForTesting
                || ff.getClass() == FilesFacadeImpl.class
                || fileLength > MAX_FF_IN_MEMORY_CSV_BYTES;

        long inputAddr = 0;
        if (!isUseRustFileStream) {
            try {
                inputAddr = Unsafe.malloc(fileLength, MemoryTag.NATIVE_PARALLEL_IMPORT);
            } catch (CairoException e) {
                Unsafe.free(statBuf, ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_PARALLEL_IMPORT);
                if (e.isOutOfMemory()) {
                    return false;
                }
                throw e;
            }
        }

        final boolean isNanoTs = ColumnType.isTimestampNano(writerMeta.getColumnType(targetTsIdx));

        long sessionPtr = 0;
        long colMetaAddr = 0;
        long statsAddr = 0;
        long partsAddr = 0;
        long resultsAddr = 0;
        long symRemapsAddr = 0;
        long symRemapsBytes = 0;
        long symDescsAddr = 0;
        long symDescsBytes = 0;
        long cancelFlagAddr = 0;
        final long colMetaBytes = (long) targetColCount * 5L * Long.BYTES;
        final long statsBytes = (long) CsvNativeDecoder.COPY_STATS_LONGS * Long.BYTES;
        long partsBytes = 0;
        long resultsBytes = 0;

        final ObjList<DirectIntList> unifiedToGlobal = new ObjList<>();
        final ObjList<DirectUtf8Sink> pathSinks = new ObjList<>();
        final ObjList<String> createdAttachableDirs = new ObjList<>();
        final LongList projectedBufAddrs = new LongList();
        final LongList projectedBufSizes = new LongList();
        final Path stagingRoot = new Path();
        final Path spillRoot = new Path();
        String stagedDirName = null;
        String spillRegisteredDirName = null;
        boolean isStagingCreated = false;
        boolean isSpillDirCreated = false;
        boolean isBeforePhasePrologues = true;

        try {
            final long dataStart;
            if (!isUseRustFileStream) {
                // Small custom-FilesFacade path: read via ff.read into a native buffer (never mmap).
                long readOffset = 0;
                while (readOffset < fileLength) {
                    checkCancelled(circuitBreaker, CopyImportTask.PHASE_BOUNDARY_CHECK);
                    final long toRead = Math.min(PARTITIONED_READ_CHUNK_BYTES, fileLength - readOffset);
                    final long bytesRead = ff.read(fd, inputAddr + readOffset, toRead, readOffset);
                    if (bytesRead <= 0) {
                        throw TextImportException.instance(
                                CopyImportTask.PHASE_BOUNDARY_CHECK,
                                "could not read import file (file may have been truncated or modified concurrently) [offset="
                        ).put(readOffset).put(", expected=").put(fileLength).put(", errno=").put(ff.errno()).put(']');
                    }
                    readOffset += bytesRead;
                }
                final long endLen = ff.length(fd);
                if (endLen < 0 || !fileIdentity.matchesOpenFdData(ff, fd, inputFilePath.$(), endLen, statBuf, false)) {
                    throw TextImportException.instance(
                            CopyImportTask.PHASE_BOUNDARY_CHECK,
                            "import file was modified concurrently during COPY [expectedLen="
                    ).put(fileLength).put(", actualLen=").put(endLen).put(']');
                }
                checkCancelled(circuitBreaker, CopyImportTask.PHASE_BOUNDARY_CHECK);
                dataStart = computeDataStart(inputAddr, fileLength, importer.isForceHeader(), delimiter);
            } else {
                checkCancelled(circuitBreaker, CopyImportTask.PHASE_BOUNDARY_CHECK);
                if (!fileIdentity.matchesPathInode(ff, inputFilePath.$(), statBuf)) {
                    throw TextImportException.instance(
                            CopyImportTask.PHASE_BOUNDARY_CHECK,
                            "import file was modified concurrently during COPY [expectedLen="
                    ).put(fileLength).put(", actualLen=").put(ff.length(fd)).put(']');
                }
                dataStart = computeDataStartFromFd(ff, fd, fileLength, importer.isForceHeader(), delimiter);
            }
            if (dataStart < 0) {
                LOG.info().$("SIMD partitioned COPY falling back to legacy importer [table=").$(tableToken)
                        .$(", reason=header_bare_cr_or_long_header]").$();
                return false;
            }
            checkCancelled(circuitBreaker, CopyImportTask.PHASE_INDEXING);

            // Create a dedicated temporary spill directory (preferring sqlCopyInputWorkRoot; falling
            // back to a registered staging dir under dbRoot/tableToken) cleaned up in finally.
            final CharSequence workRoot = configuration.getSqlCopyInputWorkRoot();
            if (workRoot != null && workRoot.length() > 0) {
                spillRoot.of(workRoot);
                if (!ff.exists(spillRoot.$())) {
                    ff.mkdirs(spillRoot.slash(), configuration.getMkDirMode());
                }
                spillRoot.of(workRoot).concat(".qdb_simd_spill_")
                        .put(tableToken.getTableId()).put('_')
                        .put(System.nanoTime()).put('_')
                        .put(STAGING_ID.incrementAndGet());
                if (ff.mkdir(spillRoot.$(), configuration.getMkDirMode()) == 0) {
                    isSpillDirCreated = true;
                }
            }
            if (!isSpillDirCreated) {
                final StringSink spillNameSink = new StringSink();
                spillNameSink.put(TableUtils.DIRECT_PARQUET_STAGING_PREFIX)
                        .put("spill_").put(snapshotTxn).put('_')
                        .put(System.nanoTime()).put('_')
                        .put(STAGING_ID.incrementAndGet());
                spillRegisteredDirName = spillNameSink.toString();
                TableUtils.registerDirectParquetStagingDir(spillRegisteredDirName);
                spillRoot.of(configuration.getDbRoot()).concat(tableToken).concat(spillRegisteredDirName);
                if (ff.mkdir(spillRoot.$(), configuration.getMkDirMode()) == 0) {
                    isSpillDirCreated = true;
                } else {
                    TableUtils.unregisterDirectParquetStagingDir(spillRegisteredDirName);
                    spillRegisteredDirName = null;
                }
            }

            cancelFlagAddr = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_PARALLEL_IMPORT);
            Unsafe.putLong(cancelFlagAddr, 0L);

            // Phase 1 & 2: plan slices in Rust, fan out single-threaded SIMD CSV slice parsing on
            // CopyImportParallelRunner (sharedPoolWrite), then reconcile multiline quote boundaries
            // and unify symbol dictionaries BEFORE emitting phase prologues so COPY_ERR_FALLBACK
            // returns cleanly with zero side effects.
            long planPtr = 0;
            boolean isPlanReconciled = false;
            try (DirectUtf8Sink tableNameSink = new DirectUtf8Sink(64, true, MemoryTag.NATIVE_PARALLEL_IMPORT);
                 DirectUtf8Sink colNamesSink = new DirectUtf8Sink(256, true, MemoryTag.NATIVE_PARALLEL_IMPORT);
                 DirectUtf8Sink inputPathSink = new DirectUtf8Sink(128, true, MemoryTag.NATIVE_PARALLEL_IMPORT);
                 DirectUtf8Sink spillDirSink = new DirectUtf8Sink(128, true, MemoryTag.NATIVE_PARALLEL_IMPORT)) {
                tableNameSink.put(tableToken.getTableName());
                if (isUseRustFileStream) {
                    inputPathSink.put(inputFilePath);
                }
                if (isSpillDirCreated) {
                    spillDirSink.put(spillRoot);
                }
                colMetaAddr = Unsafe.malloc(colMetaBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                for (int c = 0; c < targetColCount; c++) {
                    final TableColumnMetadata colMeta = writerMeta.getColumnMetadata(c);
                    final int beforeLen = colNamesSink.size();
                    colNamesSink.put(writerMeta.getColumnName(c));
                    final int nameBytes = colNamesSink.size() - beforeLen;

                    final int encConfig = colMeta.getParquetEncodingConfig();
                    final long encAndFlags = (encConfig & 0xFFFF_FFFFL)
                            | (TableUtils.isParquetConfigBloomFilter(encConfig) ? (1L << 32) : 0L);
                    final long fileColAndMode = (targetToFileCol[c] & 0xFFFF_FFFFL)
                            | ((targetTsModes[c] & 0xFFL) << 32);

                    final long base = colMetaAddr + (long) c * 5L * Long.BYTES;
                    Unsafe.putLong(base, nameBytes);
                    Unsafe.putLong(base + 8, colMeta.getOriginalWriterIndex());
                    Unsafe.putLong(base + 16, writerMeta.getColumnType(c));
                    Unsafe.putLong(base + 24, encAndFlags);
                    Unsafe.putLong(base + 32, fileColAndMode);
                }

                statsAddr = Unsafe.malloc(statsBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_PARALLEL_IMPORT);
                Unsafe.getUnsafe().putByteVolatile(null, cancelFlagAddr, (byte) 0);
                planPtr = CsvNativeDecoder.copyIngestPlanCreate(
                        allocator,
                        tableNameSink.ptr(),
                        tableNameSink.size(),
                        targetColCount,
                        colNamesSink.ptr(),
                        colNamesSink.size(),
                        colMetaAddr,
                        targetTsIdx,
                        partitionBy,
                        isNanoTs,
                        inputAddr,
                        fileLength,
                        isUseRustFileStream ? inputPathSink.ptr() : 0L,
                        isUseRustFileStream ? inputPathSink.size() : 0,
                        dataStart,
                        0L,
                        delimiter,
                        csvColCount,
                        atomicity == Atomicity.SKIP_ROW,
                        effectiveWorkers,
                        isSpillDirCreated ? spillDirSink.ptr() : 0L,
                        isSpillDirCreated ? spillDirSink.size() : 0,
                        isSpillDirCreated ? spillBudgetBytes : 0L,
                        isSpillDirCreated ? ramSpillBudgetBytes : 0L
                );
                final int sliceCount = CsvNativeDecoder.copyIngestPlanGetSliceCount(planPtr);
                if (sliceCount > 0) {
                    final long finalPlanPtr = planPtr;
                    final long finalCancelFlagAddr = cancelFlagAddr;
                    runParallelPhase(
                            runner,
                            sliceCount,
                            effectiveWorkers,
                            sliceIdx -> CsvNativeDecoder.copyIngestParseSlice(finalPlanPtr, sliceIdx, finalCancelFlagAddr),
                            circuitBreaker,
                            cancelFlagAddr,
                            CopyImportTask.PHASE_INDEXING
                    );
                }
                checkCancelled(circuitBreaker, CopyImportTask.PHASE_INDEXING);
                isPlanReconciled = true;
                try {
                    sessionPtr = CsvNativeDecoder.copyIngestReconcileSlices(planPtr, statsAddr, cancelFlagAddr);
                } catch (CairoException e) {
                    rethrowOrCancel(e, circuitBreaker, cancelFlagAddr, CopyImportTask.PHASE_INDEXING);
                }
                planPtr = 0;
            } finally {
                if (planPtr != 0 && !isPlanReconciled) {
                    CsvNativeDecoder.copyIngestPlanDestroy(planPtr);
                }
                // Release the raw CSV input buffer immediately once reconciliation finishes so it
                // never overlaps with symbol merge, sort, or Parquet encoding peak RSS.
                if (inputAddr != 0) {
                    Unsafe.free(inputAddr, fileLength, MemoryTag.NATIVE_PARALLEL_IMPORT);
                    inputAddr = 0;
                }
                if (colMetaAddr != 0) {
                    Unsafe.free(colMetaAddr, colMetaBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                    colMetaAddr = 0;
                }
            }

            if (isUseRustFileStream && sessionPtr != 0) {
                final long endLen = ff.length(fd);
                if (endLen < 0
                        || !fileIdentity.matchesPathInode(ff, inputFilePath.$(), statBuf)
                        || !fileIdentity.matchesOpenFdData(ff, fd, inputFilePath.$(), endLen, statBuf, false)) {
                    throw TextImportException.instance(
                            CopyImportTask.PHASE_BOUNDARY_CHECK,
                            "import file was modified concurrently during COPY [expectedLen="
                    ).put(fileLength).put(", actualLen=").put(endLen).put(']');
                }
            }

            final long rowsValid = Unsafe.getLong(statsAddr);
            final long rowsSeen = Unsafe.getLong(statsAddr + 8);
            final long tsErrors = Unsafe.getLong(statsAddr + 16);
            final long colErrors = Unsafe.getLong(statsAddr + 24);
            final int partCount = (int) Unsafe.getLong(statsAddr + 32);
            final long errorKind = Unsafe.getLong(statsAddr + 40);
            final long errorLine = Unsafe.getLong(statsAddr + 48);
            final long errorOffset = Unsafe.getLong(statsAddr + 56);
            final long errorFileCol = Unsafe.getLong(statsAddr + 64);

            if (sessionPtr == 0 && errorKind == CsvNativeDecoder.COPY_ERR_FALLBACK) {
                LOG.info().$("SIMD partitioned COPY falling back to legacy importer [table=").$(tableToken)
                        .$(", reason=syntax_fallback]").$();
                return false;
            }

            isBeforePhasePrologues = false;
            importer.runSimdPhasePrologue(CopyImportTask.PHASE_BOUNDARY_CHECK);
            if (sessionPtr == 0 && errorKind == CsvNativeDecoder.COPY_ERR_IO) {
                throw TextImportException.instance(
                        CopyImportTask.PHASE_BOUNDARY_CHECK,
                        "could not read import file (file may have been truncated or modified concurrently) [offset="
                ).put(errorOffset).put(", expected=").put(fileLength).put(']');
            }
            importer.runSimdPhaseEpilogue(CopyImportTask.PHASE_BOUNDARY_CHECK, 0);
            importer.runSimdPhasePrologue(CopyImportTask.PHASE_INDEXING);
            importer.validateWorkDirForSimd();

            if (sessionPtr == 0) {
                throwStructuredPartitionedError(
                        importer,
                        writerMeta.getColumnType(targetTsIdx),
                        fileLength,
                        errorKind,
                        errorLine,
                        errorOffset,
                        errorFileCol
                );
            }

            // Indexing phase succeeded (with tsErrors skipped in SKIP_ROW mode).
            importer.runSimdPhaseEpilogue(CopyImportTask.PHASE_INDEXING, tsErrors);

            // Match exact legacy 0-valid-row checks before starting partition_import.
            if (rowsSeen == 0) {
                throw TextImportException.instance(
                        CopyImportTask.PHASE_PARTITION_IMPORT,
                        "No rows in input file to import."
                );
            }
            if (tsErrors == rowsSeen) {
                throw TextImportException.instance(
                        CopyImportTask.PHASE_PARTITION_IMPORT,
                        "All rows were skipped. Possible reasons: timestamp format mismatch or rows exceed maximum line length (65k)."
                );
            }

            checkCancelled(circuitBreaker, CopyImportTask.PHASE_PARTITION_IMPORT);
            importer.runSimdPhasePrologue(CopyImportTask.PHASE_PARTITION_IMPORT);
            final long rowsHandled = rowsSeen - tsErrors;
            final long totalErrors = tsErrors + colErrors;
            importer.setSimdStats(rowsHandled, rowsValid, totalErrors);
            importer.runSimdPhaseEpilogue(CopyImportTask.PHASE_PARTITION_IMPORT, colErrors);

            // Symbol table merge phase:
            // - For FORMAT PARQUET: build read-only projected symbol tables (never mutating TableWriter
            //   before atomic commitDirectParquetPartitions under the sequencer write lock).
            // - For FORMAT NATIVE: register unified unique symbols directly into TableWriter.
            checkCancelled(circuitBreaker, CopyImportTask.PHASE_SYMBOL_TABLE_MERGE);
            importer.runSimdPhasePrologue(CopyImportTask.PHASE_SYMBOL_TABLE_MERGE);

            final BitSet symbolNullFlags = new BitSet(targetColCount);
            final BitSet seenSymCols = new BitSet(targetColCount);
            final IntList symColIndices = new IntList();
            final IntList expectedSymbolCounts = isParquetTarget ? new IntList(targetColCount) : null;
            final ObjList<ObjList<String>> newSymbolsToAdd = isParquetTarget ? new ObjList<>(targetColCount) : null;
            if (isParquetTarget) {
                expectedSymbolCounts.setAll(targetColCount, -1);
                for (int c = 0; c < targetColCount; c++) {
                    newSymbolsToAdd.add(null);
                }
            }
            final long symWirePtr = CsvNativeDecoder.copyIngestGetSymbolsPtr(sessionPtr);
            final long symWireLen = CsvNativeDecoder.copyIngestGetSymbolsLen(sessionPtr);

            if (rowsValid > 0 && symWirePtr != 0 && symWireLen >= 4) {
                final int symCols = Unsafe.getInt(symWirePtr);
                long pos = 4;
                final DirectUtf8String utf8View = new DirectUtf8String();
                final StringSink strSink = new StringSink();
                for (int s = 0; s < symCols; s++) {
                    if (pos + 12 > symWireLen) {
                        throw CairoException.nonCritical().put("truncated unified symbol wire header");
                    }
                    final int targetCol = Unsafe.getInt(symWirePtr + pos);
                    final boolean hasNull = Unsafe.getByte(symWirePtr + pos + 4) != 0;
                    final int uniqueCount = Unsafe.getInt(symWirePtr + pos + 8);
                    pos += 12;

                    seenSymCols.set(targetCol);
                    if (hasNull) {
                        symbolNullFlags.set(targetCol);
                    }
                    final MapWriter mapWriter = writer.getSymbolMapWriter(targetCol);
                    final DirectIntList remap = new DirectIntList(Math.max(uniqueCount, 1), MemoryTag.NATIVE_PARALLEL_IMPORT);
                    unifiedToGlobal.add(remap);
                    symColIndices.add(targetCol);

                    if (!isParquetTarget && uniqueCount > 0) {
                        writer.preScaleSymbolCapacity(targetCol, mapWriter.getSymbolCount() + uniqueCount);
                    }
                    final MapWriter activeMapWriter = writer.getSymbolMapWriter(targetCol);

                    final int existingCount = isParquetTarget ? activeMapWriter.getSymbolCount() : 0;
                    final ObjList<String> added = isParquetTarget
                            ? new ObjList<>(existingCount == 0 ? uniqueCount : 16)
                            : null;
                    if (isParquetTarget) {
                        expectedSymbolCounts.setQuick(targetCol, existingCount);
                        newSymbolsToAdd.setQuick(targetCol, added);
                    }

                    for (int u = 0; u < uniqueCount; u++) {
                        if (pos + 4 > symWireLen) {
                            throw CairoException.nonCritical().put("truncated unified symbol wire length");
                        }
                        final int byteLen = Unsafe.getInt(symWirePtr + pos);
                        pos += 4;
                        if (byteLen < 0 || pos + byteLen > symWireLen) {
                            throw CairoException.nonCritical().put("truncated unified symbol wire payload");
                        }
                        strSink.clear();
                        utf8View.of(symWirePtr + pos, symWirePtr + pos + byteLen);
                        if (!Utf8s.utf8ToUtf16(utf8View, strSink)) {
                            throw CairoException.nonCritical().put("invalid UTF-8 in unified symbol buffer");
                        }
                        pos += byteLen;
                        if (isParquetTarget) {
                            final int existingKey = existingCount > 0 ? activeMapWriter.lookup(strSink) : SymbolTable.VALUE_NOT_FOUND;
                            if (existingKey >= 0) {
                                remap.add(existingKey);
                            } else {
                                remap.add(existingCount + added.size());
                                added.add(strSink.toString());
                            }
                        } else {
                            final int globalKey = activeMapWriter.put(strSink);
                            remap.add(globalKey);
                        }
                    }
                }
            }

            // Ensure any target SYMBOL column omitted from the CSV file marks nullFlag and
            // emits an explicit SymbolEncodeDesc on FORMAT PARQUET.
            if (rowsValid > 0) {
                for (int c = 0; c < targetColCount; c++) {
                    if (ColumnType.isSymbol(writerMeta.getColumnType(c)) && targetToFileCol[c] < 0) {
                        symbolNullFlags.set(c);
                        if (!seenSymCols.get(c)) {
                            final MapWriter mapWriter = writer.getSymbolMapWriter(c);
                            final DirectIntList remap = new DirectIntList(1, MemoryTag.NATIVE_PARALLEL_IMPORT);
                            unifiedToGlobal.add(remap);
                            symColIndices.add(c);
                            if (isParquetTarget) {
                                expectedSymbolCounts.setQuick(c, mapWriter.getSymbolCount());
                                newSymbolsToAdd.setQuick(c, new ObjList<>(0));
                            }
                        }
                    }
                }
            }

            importer.runSimdPhaseEpilogue(CopyImportTask.PHASE_SYMBOL_TABLE_MERGE, 0);

            // Key remapping and index build phases (remapping runs fused inside Rust merge).
            checkCancelled(circuitBreaker, CopyImportTask.PHASE_UPDATE_SYMBOL_KEYS);
            importer.runSimdPhasePrologue(CopyImportTask.PHASE_UPDATE_SYMBOL_KEYS);
            importer.runSimdPhaseEpilogue(CopyImportTask.PHASE_UPDATE_SYMBOL_KEYS, 0);

            checkCancelled(circuitBreaker, CopyImportTask.PHASE_BUILD_SYMBOL_INDEX);
            importer.runSimdPhasePrologue(CopyImportTask.PHASE_BUILD_SYMBOL_INDEX);
            importer.runSimdPhaseEpilogue(CopyImportTask.PHASE_BUILD_SYMBOL_INDEX, 0);

            if (partCount <= 0 || rowsValid == 0) {
                importer.runSimdPhasePrologue(CopyImportTask.PHASE_MOVE_PARTITIONS);
                importer.runSimdPhaseEpilogue(CopyImportTask.PHASE_MOVE_PARTITIONS, 0);
                importer.runSimdPhasePrologue(CopyImportTask.PHASE_ATTACH_PARTITIONS);
                importer.runSimdPhaseEpilogue(CopyImportTask.PHASE_ATTACH_PARTITIONS, 0);
                return true;
            }

            // Read sorted (partition_ts, row_count) summaries from Rust.
            partsBytes = (long) partCount * 2L * Long.BYTES;
            partsAddr = Unsafe.malloc(partsBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
            final int actualParts = CsvNativeDecoder.copyIngestGetPartitions(sessionPtr, partsAddr, partCount);
            if (actualParts != partCount) {
                throw CairoException.nonCritical()
                        .put("partition count mismatch [expected=").put(partCount)
                        .put(", actual=").put(actualParts).put(']');
            }

            final boolean isSessionSpilled = CsvNativeDecoder.copyIngestHasSpilled(sessionPtr);
            if (isSessionSpilled) {
                SPILLED_COPY_COUNT.incrementAndGet();
            }

            // Snapshot column-name txns and build PartitionIndexStreamBuilder.Factory if any column is indexed.
            // - FORMAT PARQUET: default columnNameTxn per writer column index (exact post-commit txn for
            //   brand-new partitions committed via commitDirectParquetPartitions).
            // - Native .attachable: COLUMN_NAME_TXN_NONE (-1L) for all columns, matching TableWriter.attachPartition
            //   pinning -1L for plain .d files when !isColumnVersionKnown.
            // txnAtSeal = snapshotTxn guarantees sealTxn <= committedTxn even if symbol pre-scaling bumps txn.
            final long[] indexColNameTxns = new long[targetColCount];
            final PartitionIndexStreamBuilder.Factory indexFactory = buildIndexFactory(
                    configuration,
                    writerMeta,
                    writer,
                    isParquetTarget,
                    snapshotTxn,
                    indexColNameTxns
            );

            // Build CopyIngestSymbolRemap array shared by both Parquet and Native createMergePlan / createSpillRunSet.
            final int symCount = symColIndices.size();
            if (symCount > 0) {
                symRemapsBytes = (long) symCount * CsvNativeDecoder.COPY_SYMBOL_REMAP_BYTES;
                symRemapsAddr = Unsafe.malloc(symRemapsBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                for (int s = 0; s < symCount; s++) {
                    final int targetCol = symColIndices.getQuick(s);
                    final DirectIntList remap = unifiedToGlobal.getQuick(s);
                    final long base = symRemapsAddr + (long) s * CsvNativeDecoder.COPY_SYMBOL_REMAP_BYTES;
                    Unsafe.putInt(base, targetCol);
                    Unsafe.putInt(base + 4, 0);
                    Unsafe.putLong(base + 8, remap.size() > 0 ? remap.getAddress() : 0L);
                    Unsafe.putLong(base + 16, remap.size());
                }
            }

            checkCancelled(circuitBreaker, CopyImportTask.PHASE_MOVE_PARTITIONS);
            importer.runSimdPhasePrologue(CopyImportTask.PHASE_MOVE_PARTITIONS);

            if (isParquetTarget) {
                resultsBytes = (long) partCount * CsvNativeDecoder.COPY_PARTITION_RESULT_BYTES;
                resultsAddr = Unsafe.malloc(resultsBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);

                // Build self-owned read-only projected symbol tables (remapPtr=0, remapLen=0 because
                // PartitionMergePlan / SpillRunSet already remaps symbols to global IDs using symRemapsAddr!).
                if (symCount > 0) {
                    symDescsBytes = (long) symCount * CsvNativeDecoder.COPY_SYMBOL_DESC_BYTES;
                    symDescsAddr = Unsafe.malloc(symDescsBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                    fillProjectedSymbolDescs(
                            writer,
                            symColIndices,
                            expectedSymbolCounts,
                            newSymbolsToAdd,
                            symbolNullFlags,
                            symDescsAddr,
                            projectedBufAddrs,
                            projectedBufSizes
                    );
                }

                // Collision-resistant staging directory registered so concurrent startup/cleanup
                // scanners never remove an in-flight staging tree, created via ff.mkdir (never reusing a crashed dir).
                final StringSink dirNameSink = new StringSink();
                dirNameSink.put(TableUtils.DIRECT_PARQUET_STAGING_PREFIX)
                        .put(snapshotTxn).put('_')
                        .put(System.nanoTime()).put('_')
                        .put(STAGING_ID.incrementAndGet());
                stagedDirName = dirNameSink.toString();
                TableUtils.registerDirectParquetStagingDir(stagedDirName);

                stagingRoot.of(configuration.getDbRoot())
                        .concat(tableToken)
                        .concat(stagedDirName);
                if (ff.mkdir(stagingRoot.$(), configuration.getMkDirMode()) != 0) {
                    throw CairoException.critical(ff.errno())
                            .put("could not create direct parquet staging directory [path=").put(stagingRoot).put(']');
                }
                isStagingCreated = true;
                final int stagingLen = stagingRoot.size();

                final ObjList<DirectUtf8Sink> partDirSinks = new ObjList<>(partCount);
                final ObjList<DirectUtf8Sink> partParquetPathSinks = new ObjList<>(partCount);
                try (Path partPath = new Path()) {
                    for (int p = 0; p < partCount; p++) {
                        partPath.of(stagingRoot).trimTo(stagingLen).concat("p").put(p);
                        if (ff.mkdir(partPath.$(), configuration.getMkDirMode()) != 0) {
                            throw CairoException.critical(ff.errno())
                                    .put("could not create staged parquet partition directory [path=").put(partPath).put(']');
                        }
                        final DirectUtf8Sink dirSink = new DirectUtf8Sink(partPath.size(), true, MemoryTag.NATIVE_PARALLEL_IMPORT);
                        dirSink.put(partPath);
                        partDirSinks.add(dirSink);
                        pathSinks.add(dirSink);

                        partPath.concat(TableUtils.PARQUET_PARTITION_NAME);
                        final DirectUtf8Sink pqSink = new DirectUtf8Sink(partPath.size(), true, MemoryTag.NATIVE_PARALLEL_IMPORT);
                        pqSink.put(partPath);
                        partParquetPathSinks.add(pqSink);
                        pathSinks.add(pqSink);
                    }
                }

                checkCancelled(circuitBreaker, CopyImportTask.PHASE_MOVE_PARTITIONS);

                final long compressionCodec = ParquetCompression.packCompressionCodecLevel(
                        configuration.getPartitionEncoderParquetCompressionCodec(),
                        configuration.getPartitionEncoderParquetCompressionLevel()
                );
                final boolean isStatisticsEnabled = configuration.isPartitionEncoderParquetStatisticsEnabled();
                final boolean isRawArrayEncoding = configuration.isPartitionEncoderParquetRawArrayEncoding();
                final boolean isByteStreamSplitEnabled = configuration.isPartitionEncoderParquetByteStreamSplitEnabled();
                final long dataPageSize = configuration.getPartitionEncoderParquetDataPageSize();
                final int parquetVersion = configuration.getPartitionEncoderParquetVersion();
                final double bloomFilterFpp = configuration.getPartitionEncoderParquetBloomFilterFpp();
                final double minCompressionRatio = configuration.getPartitionEncoderParquetMinCompressionRatio();
                final long maxWindowBytes = Math.min(
                        MAX_ENCODE_WINDOW_BYTES,
                        Math.max(MIN_ENCODE_WINDOW_BYTES, spillBudgetBytes / 4L)
                );

                Unsafe.getUnsafe().putByteVolatile(null, cancelFlagAddr, (byte) 0);
                if (isSessionSpilled) {
                    encodeParquetSpilled(
                            sessionPtr,
                            symRemapsAddr,
                            symDescsAddr,
                            symCount,
                            targetColCount,
                            partCount,
                            partsAddr,
                            partDirSinks,
                            partParquetPathSinks,
                            resultsAddr,
                            indexFactory,
                            compressionCodec,
                            isStatisticsEnabled,
                            isRawArrayEncoding,
                            isByteStreamSplitEnabled,
                            rowGroupSize,
                            rowGroupMaxBytes,
                            dataPageSize,
                            parquetVersion,
                            bloomFilterFpp,
                            minCompressionRatio,
                            snapshotSeqTxn,
                            runner,
                            effectiveWorkers,
                            circuitBreaker,
                            cancelFlagAddr
                    );
                } else {
                    encodeParquetInRam(
                            sessionPtr,
                            symRemapsAddr,
                            symDescsAddr,
                            symCount,
                            targetColCount,
                            partCount,
                            partsAddr,
                            partDirSinks,
                            partParquetPathSinks,
                            resultsAddr,
                            indexFactory,
                            compressionCodec,
                            isStatisticsEnabled,
                            isRawArrayEncoding,
                            isByteStreamSplitEnabled,
                            rowGroupSize,
                            rowGroupMaxBytes,
                            dataPageSize,
                            parquetVersion,
                            bloomFilterFpp,
                            minCompressionRatio,
                            snapshotSeqTxn,
                            maxWindowBytes,
                            runner,
                            effectiveWorkers,
                            circuitBreaker,
                            cancelFlagAddr
                    );
                }

                // Fsync staged index files (value/sidecar -> key), data.parquet -> _pm, and partition dirs
                // before acquiring publish locks.
                if (flushMode != CommitMode.NOSYNC) {
                    try (Path syncPath = new Path()) {
                        for (int p = 0; p < partCount; p++) {
                            syncPath.of(stagingRoot).trimTo(stagingLen).concat("p").put(p);
                            TableUtils.fsyncStagedParquetPartitionDir(
                                    ff,
                                    syncPath,
                                    writerMeta,
                                    indexColNameTxns,
                                    flushMode,
                                    true
                            );
                        }
                    }
                }
                final boolean isStagingFilesSynced = flushMode != CommitMode.NOSYNC;

                importer.runSimdPhaseEpilogue(CopyImportTask.PHASE_MOVE_PARTITIONS, 0);

                checkCancelled(circuitBreaker, CopyImportTask.PHASE_ATTACH_PARTITIONS);
                importer.runSimdPhasePrologue(CopyImportTask.PHASE_ATTACH_PARTITIONS);

                final LongList partitionMeta = new LongList(partCount * 5);
                for (int p = 0; p < partCount; p++) {
                    final long base = resultsAddr + (long) p * CsvNativeDecoder.COPY_PARTITION_RESULT_BYTES;
                    partitionMeta.add(Unsafe.getLong(base));      // partition_ts
                    partitionMeta.add(Unsafe.getLong(base + 8));  // row_count
                    partitionMeta.add(Unsafe.getLong(base + 16)); // min_ts
                    partitionMeta.add(Unsafe.getLong(base + 24)); // max_ts
                    partitionMeta.add(Unsafe.getLong(base + 32)); // parquet_file_size
                }

                final long committed;
                final Lock roleLock = engine.getRoleSwitchReadLock();
                roleLock.lock();
                try {
                    if (engine.isReadOnlyMode()) {
                        throw CairoException.readOnlyAccess();
                    }
                    stagingRoot.trimTo(stagingLen);
                    committed = writer.commitDirectParquetPartitions(
                            stagingRoot,
                            partitionMeta,
                            symbolNullFlags,
                            snapshotSeqTxn,
                            snapshotTxn,
                            snapshotMetadataVersion,
                            snapshotStructureVersion,
                            tableToken.getTableName(),
                            expectedSymbolCounts,
                            newSymbolsToAdd,
                            isStagingFilesSynced
                    );
                } catch (TableReferenceOutOfDateException e) {
                    importer.setSkipTruncateOnCleanUp(true);
                    throw TextImportException.instance(
                            CopyImportTask.PHASE_ATTACH_PARTITIONS,
                            e.getFlyweightMessage()
                    );
                } finally {
                    roleLock.unlock();
                }
                if (committed < 0) {
                    // Allow pending concurrent WAL inserts (tracker seqTxn advanced while the
                    // target writer is still empty and schema is unchanged) to fall back cleanly
                    // to the legacy path so both the COPY rows and concurrent WAL rows survive.
                    // Note: ParallelCsvFileImporter holds the exclusive TableWriter lock, so
                    // writer.txn / metadataVersion can only advance from our own symbol pre-scaling.
                    final boolean isTableModifiedConcurrently = writer.getRowCount() > 0
                            || writer.getSeqTxn() != snapshotSeqTxn
                            || (tableToken.isWal()
                            && engine.getTableSequencerAPI().getStructureVersion(tableToken) != snapshotStructureVersion);
                    if (isTableModifiedConcurrently) {
                        importer.setSkipTruncateOnCleanUp(true);
                        throw TextImportException.instance(
                                CopyImportTask.PHASE_ATTACH_PARTITIONS,
                                "target table modified concurrently during COPY [table="
                        ).put(tableToken.getTableName()).put(']');
                    }
                    // Table is still empty and structurally unchanged (e.g., pending WAL txn,
                    // checkpoint, purge lock, or MV registered); fall back cleanly to legacy COPY.
                    importer.resetSimdStateForFallback();
                    return false;
                }

                // Enforce the same dual-generation durable epoch check as attachPartitions() for WAL ADAPTIVE.
                if (writer.getEffectiveCommitMode() == CommitMode.ADAPTIVE
                        && tableToken.isWal()
                        && writerMeta.isWalEnabled()
                        && engine.getLocalDurabilityPolicy().isLocalDurabilityEnabled()) {
                    final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(tableToken);
                    final long commitTxn = writer.getTxn();
                    if (tracker.getPinnedEpochTxn() >= commitTxn && tracker.getOtherPinnedEpochTxn() < commitTxn) {
                        try {
                            writer.advanceDurableEpochAfter("direct parquet copy, second generation");
                        } catch (CairoException e) {
                            if (engine.isDataSyncFailureFatal(e)) {
                                throw e;
                            }
                            LOG.critical().$("could not take the save points that cover the import [table=").$(tableToken)
                                    .$(", e=").$((Throwable) e).I$();
                            throw importer.buildImportNotDurableException();
                        }
                    }
                    if (tracker.getPinnedEpochTxn() < commitTxn || tracker.getOtherPinnedEpochTxn() < commitTxn) {
                        throw importer.buildImportNotDurableException();
                    }
                }

                importer.runSimdPhaseEpilogue(CopyImportTask.PHASE_ATTACH_PARTITIONS, 0);
            } else {
                // Native table path: mark symbol null flags, pre-create kill-safe .attachable dirs,
                // merge/sort/write .d/.i + build symbol/covering indexes directly from RAM (0x disk
                // readback!) on CopyImportParallelRunner, then move & attach via TableWriter.
                for (int c = 0; c < targetColCount; c++) {
                    if (symbolNullFlags.get(c)) {
                        final MapWriter mapWriter = writer.getSymbolMapWriter(c);
                        if (!mapWriter.getNullFlag()) {
                            mapWriter.updateNullFlag(true);
                        }
                    }
                }

                checkCancelled(circuitBreaker, CopyImportTask.PHASE_MOVE_PARTITIONS);
                importer.prepareWorkDirForSimd();

                final DateFormat dirFormat = PartitionBy.getPartitionDirFormatMethod(
                        writerMeta.getTimestampType(),
                        partitionBy
                );
                final StringSink dirNameSink = new StringSink();
                final int fileOpenOpts = configuration.getWriterFileOpenOpts();
                final int mkDirMode = configuration.getMkDirMode();

                final ObjList<String> partDirNames = new ObjList<>(partCount);
                final ObjList<DirectUtf8Sink> workPartDirSinks = new ObjList<>(partCount);

                try (Path workPartPath = new Path();
                     Path dstPath = new Path()) {
                    workPartPath.of(importer.getImportRoot());
                    final int workRootLen = workPartPath.size();

                    dstPath.of(configuration.getDbRoot()).concat(tableToken);
                    final int tableRootLen = dstPath.size();
                    if (!ff.exists(dstPath.slash$())) {
                        if (ff.mkdirs(dstPath, mkDirMode) != 0) {
                            throw CairoException.critical(ff.errno())
                                    .put("could not create table directory [path='").put(dstPath).put("']");
                        }
                    }

                    // Pre-create staged .attachable directories and validate destination collisions
                    // upfront so a pre-existing user .attachable dir fails fast without touching it.
                    for (int p = 0; p < partCount; p++) {
                        checkCancelled(circuitBreaker, CopyImportTask.PHASE_MOVE_PARTITIONS);
                        final long partTs = Unsafe.getLong(partsAddr + (long) p * 16L);

                        dirNameSink.clear();
                        dirFormat.format(partTs, EN_LOCALE, null, dirNameSink);
                        final String dirName = dirNameSink.toString();
                        partDirNames.add(dirName);

                        dstPath.trimTo(tableRootLen)
                                .concat(dirName)
                                .put(configuration.getAttachPartitionSuffix());
                        final int dstPartLen = dstPath.size();
                        if (ff.exists(dstPath.$())) {
                            dstPath.concat(COPY_STAGED_MARKER_FILE);
                            final boolean isStaleCopyLeftover = ff.exists(dstPath.$());
                            dstPath.trimTo(dstPartLen);
                            if (isStaleCopyLeftover) {
                                ff.rmdir(dstPath);
                            } else {
                                throw CairoException.critical(0)
                                        .put("could not create attachable partition directory, already exists [path='").put(dstPath).put("']");
                            }
                        }

                        workPartPath.trimTo(workRootLen)
                                .concat(dirName)
                                .put(configuration.getAttachPartitionSuffix());
                        if (ff.mkdir(workPartPath.$(), mkDirMode) != 0) {
                            throw CairoException.critical(ff.errno())
                                    .put("could not create staged attachable partition directory [path='").put(workPartPath).put("']");
                        }
                        final int workPartLen = workPartPath.size();
                        workPartPath.concat(COPY_STAGED_MARKER_FILE);
                        writeNativeBufferViaFf(ff, workPartPath, 0L, 0L, fileOpenOpts);
                        workPartPath.trimTo(workPartLen);

                        final DirectUtf8Sink dirSink = new DirectUtf8Sink(workPartPath.size(), true, MemoryTag.NATIVE_PARALLEL_IMPORT);
                        dirSink.put(workPartPath);
                        workPartDirSinks.add(dirSink);
                        pathSinks.add(dirSink);
                    }

                    Unsafe.getUnsafe().putByteVolatile(null, cancelFlagAddr, (byte) 0);
                    if (isSessionSpilled) {
                        writeNativeSpilled(
                                sessionPtr,
                                symRemapsAddr,
                                symCount,
                                targetColCount,
                                partCount,
                                partsAddr,
                                workPartDirSinks,
                                indexFactory,
                                runner,
                                effectiveWorkers,
                                circuitBreaker,
                                cancelFlagAddr
                        );
                    } else {
                        writeNativeInRam(
                                sessionPtr,
                                symRemapsAddr,
                                symCount,
                                targetColCount,
                                partCount,
                                partsAddr,
                                workPartDirSinks,
                                writerMeta,
                                ff,
                                fileOpenOpts,
                                indexFactory,
                                runner,
                                effectiveWorkers,
                                circuitBreaker,
                                cancelFlagAddr
                        );
                    }

                    for (int p = 0; p < partCount; p++) {
                        checkCancelled(circuitBreaker, CopyImportTask.PHASE_MOVE_PARTITIONS);
                        final long partTs = Unsafe.getLong(partsAddr + (long) p * 16L);
                        final long partRows = Unsafe.getLong(partsAddr + (long) p * 16L + 8L);
                        final String dirName = partDirNames.getQuick(p);

                        workPartPath.trimTo(workRootLen)
                                .concat(dirName)
                                .put(configuration.getAttachPartitionSuffix());
                        dstPath.trimTo(tableRootLen)
                                .concat(dirName)
                                .put(configuration.getAttachPartitionSuffix());
                        if (ff.rename(workPartPath.$(), dstPath.$()) != Files.FILES_RENAME_OK) {
                            // Cross-device fallback when inputWorkRoot and dbRoot sit on different mounts.
                            if (ff.copyRecursive(workPartPath, dstPath, mkDirMode) != 0) {
                                final int errno = ff.errno();
                                ff.rmdir(dstPath);
                                throw CairoException.critical(errno)
                                        .put("could not move staged attachable partition directory [from='").put(workPartPath)
                                        .put("', to='").put(dstPath).put("']");
                            }
                            ff.rmdir(workPartPath);
                        }
                        createdAttachableDirs.add(dstPath.toString());
                        importer.addSimdPartition(partTs, dirName, partRows);
                    }
                }

                importer.runSimdPhaseEpilogue(CopyImportTask.PHASE_MOVE_PARTITIONS, 0);

                // Attach all .attachable partitions and flush through ParallelCsvFileImporter's
                // standard attachPartitions() + flushImportedTable() path!
                checkCancelled(circuitBreaker, CopyImportTask.PHASE_ATTACH_PARTITIONS);
                importer.runSimdAttachAndFlush();
                createdAttachableDirs.clear();
            }

            return true;
        } catch (Throwable t) {
            if (!engine.isDataSyncFailureFatal(t)) {
                if (createdAttachableDirs.size() > 0) {
                    try (Path cleanPath = new Path()) {
                        for (int i = 0, n = createdAttachableDirs.size(); i < n; i++) {
                            cleanPath.of(createdAttachableDirs.getQuick(i));
                            if (ff.exists(cleanPath.$())) {
                                ff.rmdir(cleanPath);
                            }
                        }
                    }
                }
            }
            if (isBeforePhasePrologues && t instanceof CairoException ce && ce.isOutOfMemory()) {
                LOG.info().$("SIMD partitioned COPY hit memory limit before phase prologues; falling back to legacy path [table=").$(tableToken).I$();
                importer.resetSimdStateForFallback();
                return false;
            }
            throw t;
        } finally {
            for (int i = 0, n = pathSinks.size(); i < n; i++) {
                Misc.free(pathSinks.getQuick(i));
            }
            for (int i = 0, n = unifiedToGlobal.size(); i < n; i++) {
                Misc.free(unifiedToGlobal.getQuick(i));
            }
            for (int i = 0, n = projectedBufAddrs.size(); i < n; i++) {
                Unsafe.free(projectedBufAddrs.getQuick(i), projectedBufSizes.getQuick(i), MemoryTag.NATIVE_PARALLEL_IMPORT);
            }
            if (sessionPtr != 0) {
                CsvNativeDecoder.copyIngestDestroy(sessionPtr);
            }
            if (cancelFlagAddr != 0) {
                Unsafe.free(cancelFlagAddr, Long.BYTES, MemoryTag.NATIVE_PARALLEL_IMPORT);
            }
            if (colMetaAddr != 0) {
                Unsafe.free(colMetaAddr, colMetaBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
            }
            if (statsAddr != 0) {
                Unsafe.free(statsAddr, statsBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
            }
            if (partsAddr != 0) {
                Unsafe.free(partsAddr, partsBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
            }
            if (resultsAddr != 0) {
                Unsafe.free(resultsAddr, resultsBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
            }
            if (symRemapsAddr != 0) {
                Unsafe.free(symRemapsAddr, symRemapsBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
            }
            if (symDescsAddr != 0) {
                Unsafe.free(symDescsAddr, symDescsBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
            }
            if (inputAddr != 0) {
                Unsafe.free(inputAddr, fileLength, MemoryTag.NATIVE_PARALLEL_IMPORT);
            }
            if (statBuf != 0) {
                Unsafe.free(statBuf, ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_PARALLEL_IMPORT);
            }
            if (isStagingCreated) {
                ff.rmdir(stagingRoot);
            }
            if (stagedDirName != null) {
                TableUtils.unregisterDirectParquetStagingDir(stagedDirName);
            }
            stagingRoot.close();
            if (isSpillDirCreated) {
                ff.rmdir(spillRoot);
            }
            if (spillRegisteredDirName != null) {
                TableUtils.unregisterDirectParquetStagingDir(spillRegisteredDirName);
            }
            spillRoot.close();
        }
    }

    /**
     * Attempts to execute a non-partitioned ({@code PARTITION BY NONE}) {@code COPY ... FROM}
     * import on the Rust SIMD CSV engine using bounded sliding-buffer reads and columnar bulk
     * appends into {@link TableWriter}.
     * <p>
     * Called right after {@link TextLoader#analyzeAndPrepareTable} has determined the schema,
     * opened/created the target table, and bound all type adapters. Returns {@code true} if
     * handled (writing {@code [rowsHandled, rowsImported, errors]} into {@code outStats}), or
     * {@code false} if ineligible before committing any rows so {@link SerialCsvFileImporter}
     * falls back cleanly to {@link TextLoader}.
     */
    static boolean tryProcessSerial(
            FilesFacade ff,
            long fd,
            LPSZ inputFilePath,
            long fileLength,
            @Nullable ReadCsvRecordCursorFactory.FileIdentity initialIdentity,
            TextLoader textLoader,
            ExecutionCircuitBreaker circuitBreaker,
            long[] outStats
    ) throws TextImportException {
        final CairoTextWriter textWriter = textLoader.getTextWriter();
        final CairoEngine engine = textWriter.getEngine();
        if (!isSimdCopyEnabled || !engine.getConfiguration().isSqlCopySimdEnabled() || fileLength <= 0) {
            return false;
        }
        final int atomicity = textWriter.getAtomicity();
        if (atomicity != Atomicity.SKIP_ALL && atomicity != Atomicity.SKIP_ROW) {
            return false;
        }
        final byte delimiter = textLoader.getColumnDelimiter();
        if (!isSupportedDelimiter(delimiter)) {
            return false;
        }

        final TableWriterAPI writer = textWriter.getWriter();
        if (!(writer instanceof TableWriter tableWriter) || PartitionBy.isPartitioned(tableWriter.getPartitionBy())) {
            return false;
        }
        final TableRecordMetadata writerMeta = tableWriter.getMetadata();
        final int targetColCount = writerMeta.getColumnCount();
        final int targetTsIdx = writerMeta.getTimestampIndex();
        if (targetColCount <= 0) {
            return false;
        }

        // Validate no dropped columns and all column types are SIMD-supported.
        // Indexed columns (BITMAP, POSTING*, and covering INCLUDE) are built by TableWriter.commit()
        // via updateIndexes() and syncColumns().
        for (int c = 0; c < targetColCount; c++) {
            final int colType = writerMeta.getColumnType(c);
            if (colType <= 0 || !isSupportedColumnType(colType)) {
                return false;
            }
        }

        final ObjList<TypeAdapter> adapters = textWriter.getTypes();
        final IntList remapIndex = textWriter.getRemapIndex();
        final int csvColCount = adapters != null ? adapters.size() : 0;
        if (csvColCount <= 0) {
            return false;
        }

        final int[] targetToFileCol = new int[targetColCount];
        final byte[] targetTsModes = new byte[targetColCount];
        for (int c = 0; c < targetColCount; c++) {
            targetToFileCol[c] = -1;
            targetTsModes[c] = CsvNativeDecoder.TS_FMT_ISO_FLEXIBLE;
        }

        for (int f = 0; f < csvColCount; f++) {
            final int targetCol = remapIndex.size() > 0 ? remapIndex.getQuick(f) : f;
            if (targetCol < 0 || targetCol >= targetColCount || targetToFileCol[targetCol] != -1) {
                return false;
            }
            targetToFileCol[targetCol] = f;

            final int colType = writerMeta.getColumnType(targetCol);
            final int tag = ColumnType.tagOf(colType);
            if (tag == ColumnType.TIMESTAMP || tag == ColumnType.DATE) {
                final byte mode = resolveTsFormatMode(adapters.getQuick(f), colType);
                if (mode < 0) {
                    return false;
                }
                targetTsModes[targetCol] = mode;
            }
        }

        if (targetTsIdx >= 0 && targetToFileCol[targetTsIdx] < 0) {
            return false;
        }

        // Build projected CSV columns for CsvBatchBuffers.
        final IntList projFileCols = new IntList(targetColCount);
        final IntList projTargetCols = new IntList(targetColCount);
        final IntList projColTypes = new IntList(targetColCount);
        final IntList omittedTargetCols = new IntList();
        final byte[] projTsModes = new byte[targetColCount];
        int designatedTsProjIdx = -1;

        for (int c = 0; c < targetColCount; c++) {
            final int f = targetToFileCol[c];
            if (f < 0) {
                omittedTargetCols.add(c);
                continue;
            }
            final int p = projFileCols.size();
            projFileCols.add(f);
            projTargetCols.add(c);
            projColTypes.add(writerMeta.getColumnType(c));
            projTsModes[p] = targetTsModes[c];
            if (c == targetTsIdx) {
                designatedTsProjIdx = p;
            }
        }

        final int numProj = projFileCols.size();
        final boolean isNanoTs = targetTsIdx >= 0 && ColumnType.isTimestampNano(writerMeta.getColumnType(targetTsIdx));

        long bufCap = Math.min(
                fileLength,
                Math.max(engine.getConfiguration().getSqlCopyBufferSize(), MIN_SERIAL_SLIDING_BUF_BYTES)
        );
        long statBuf = 0;
        long bufAddr = 0;
        long projFileColsAddr = 0;
        long projColTypesAddr = 0;
        long projTsModesAddr = 0;
        long outDescAddr = 0;
        long buffersPtr = 0;
        final long intArrBytes = (long) Math.max(numProj, 1) * Integer.BYTES;
        final long modeBytes = Math.max(numProj, 1);
        final long outDescBytes = (10L + 4L * numProj) * Long.BYTES;

        try {
            statBuf = Unsafe.malloc(ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_IMPORT);
            final ReadCsvRecordCursorFactory.FileIdentity fileIdentity = initialIdentity != null
                    ? initialIdentity
                    : ReadCsvRecordCursorFactory.FileIdentity.captureFromFd(
                    ff, fd, inputFilePath, fileLength, statBuf, false
            );
            bufAddr = Unsafe.malloc(bufCap, MemoryTag.NATIVE_IMPORT);
            projFileColsAddr = Unsafe.malloc(intArrBytes, MemoryTag.NATIVE_IMPORT);
            projColTypesAddr = Unsafe.malloc(intArrBytes, MemoryTag.NATIVE_IMPORT);
            projTsModesAddr = Unsafe.malloc(modeBytes, MemoryTag.NATIVE_IMPORT);
            outDescAddr = Unsafe.malloc(outDescBytes, MemoryTag.NATIVE_IMPORT);

            for (int p = 0; p < numProj; p++) {
                Unsafe.putInt(projFileColsAddr + ((long) p << 2), projFileCols.getQuick(p));
                Unsafe.putInt(projColTypesAddr + ((long) p << 2), projColTypes.getQuick(p));
                Unsafe.putByte(projTsModesAddr + p, projTsModes[p]);
            }

            final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_IMPORT);
            buffersPtr = CsvNativeDecoder.createCopyBatchBuffers(
                    allocator,
                    projFileColsAddr,
                    projColTypesAddr,
                    numProj
            );

            final DirectUtf8String utf8View = new DirectUtf8String();
            final StringSink strSink = new StringSink();
            final DirectString directStr = new DirectString();

            long fileOffset = 0;
            long bufLen = 0;
            final boolean hasHeader = textLoader.isHeaderDetected();
            boolean isStartDone = false;
            long totalRowsSeen = 0;
            long totalRowsImported = 0;
            long totalErrors = 0;

            try {
                while (bufLen > 0 || fileOffset < fileLength) {
                    if (circuitBreaker != null && circuitBreaker.checkIfTripped()) {
                        safeRollback(tableWriter);
                        final TextImportException ex = TextImportException.instance(CopyImportTask.NO_PHASE, "import was cancelled");
                        ex.setCancelled(true);
                        throw ex;
                    }

                    // Fill sliding buffer up to bufCap via FilesFacade.read (never mmap).
                    while (bufLen < bufCap && fileOffset < fileLength) {
                        final long toRead = Math.min(bufCap - bufLen, fileLength - fileOffset);
                        final long bytesRead = ff.read(fd, bufAddr + bufLen, toRead, fileOffset);
                        if (bytesRead <= 0) {
                            throw TextImportException.instance(
                                    CopyImportTask.NO_PHASE,
                                    "could not read import file (file may have been truncated or modified concurrently) [offset="
                            ).put(fileOffset).put(", expected=").put(fileLength).put(", errno=").put(ff.errno()).put(']');
                        }
                        bufLen += bytesRead;
                        fileOffset += bytesRead;
                    }

                    final boolean isAtEof = fileOffset >= fileLength;
                    if (!isStartDone) {
                        if (!hasHeader) {
                            final long dataStart = skipUtf8Bom(bufAddr, bufLen);
                            isStartDone = true;
                            if (dataStart > 0) {
                                final long remainingAfterBom = bufLen - dataStart;
                                if (remainingAfterBom <= 0) {
                                    bufLen = 0;
                                    continue;
                                }
                                Vect.memmove(bufAddr, bufAddr + dataStart, remainingAfterBom);
                                bufLen = remainingAfterBom;
                            }
                        } else {
                            final long headerStart = skipUtf8Bom(bufAddr, bufLen);
                            if (headerStart < bufLen
                                    && ReadCsvFunctionFactory.hasMalformedHeaderQuote(bufAddr, headerStart, bufLen, delimiter)) {
                                safeRollback(tableWriter);
                                return false;
                            }
                            final long nlOff = CsvNativeDecoder.findFirstUnquotedNewline(
                                    bufAddr + headerStart,
                                    bufLen - headerStart,
                                    false,
                                    true
                            );
                            if (nlOff < 0 && !isAtEof) {
                                if (bufCap >= MAX_SERIAL_SLIDING_BUF_BYTES) {
                                    safeRollback(tableWriter);
                                    return false;
                                }
                                final long newCap = Math.min(fileLength, Math.min(bufCap * 2L, MAX_SERIAL_SLIDING_BUF_BYTES));
                                bufAddr = Unsafe.realloc(bufAddr, bufCap, newCap, MemoryTag.NATIVE_IMPORT);
                                bufCap = newCap;
                                continue;
                            }
                            final long dataStart = computeDataStart(bufAddr, bufLen, true, delimiter);
                            if (dataStart < 0) {
                                safeRollback(tableWriter);
                                return false;
                            }
                            isStartDone = true;
                            final long remainingAfterHeader = bufLen - dataStart;
                            if (remainingAfterHeader <= 0) {
                                bufLen = 0;
                                continue;
                            }
                            if (dataStart > 0) {
                                Vect.memmove(bufAddr, bufAddr + dataStart, remainingAfterHeader);
                                bufLen = remainingAfterHeader;
                            }
                        }
                    }

                    final long chunkStart = 0;
                    final long chunkEnd;
                    if (isAtEof) {
                        chunkEnd = bufLen;
                    } else {
                        final long nlRes = CsvNativeDecoder.findLastUnquotedNewline(
                                bufAddr + chunkStart,
                                bufLen - chunkStart,
                                false,
                                true
                        );
                        if (nlRes < 0) {
                            if (bufCap >= MAX_SERIAL_SLIDING_BUF_BYTES) {
                                safeRollback(tableWriter);
                                return false;
                            }
                            final long newCap = Math.min(fileLength, Math.min(bufCap * 2L, MAX_SERIAL_SLIDING_BUF_BYTES));
                            bufAddr = Unsafe.realloc(bufAddr, bufCap, newCap, MemoryTag.NATIVE_IMPORT);
                            bufCap = newCap;
                            continue;
                        }
                        chunkEnd = chunkStart + (nlRes >>> 1) + 1L;
                    }

                    final int preflight = CsvNativeDecoder.scanCopyPreflight(
                            bufAddr + chunkStart,
                            chunkEnd - chunkStart,
                            delimiter
                    );
                    if (preflight < 0) {
                        safeRollback(tableWriter);
                        return false;
                    }
                    final boolean hasQuotes = preflight > 0;

                    long cursor = chunkStart;
                    while (cursor < chunkEnd) {
                        if (circuitBreaker != null && circuitBreaker.checkIfTripped()) {
                            safeRollback(tableWriter);
                            final TextImportException ex = TextImportException.instance(CopyImportTask.NO_PHASE, "import was cancelled");
                            ex.setCancelled(true);
                            throw ex;
                        }

                        final int rowsValid = CsvNativeDecoder.parseBatchCopy(
                                buffersPtr,
                                bufAddr,
                                cursor,
                                chunkEnd,
                                true,
                                delimiter,
                                hasQuotes,
                                csvColCount,
                                SERIAL_BATCH_ROWS,
                                projTsModesAddr,
                                atomicity == Atomicity.SKIP_ROW,
                                designatedTsProjIdx,
                                isNanoTs,
                                totalRowsSeen,
                                false,
                                outDescAddr
                        );

                        if (rowsValid < 0) {
                            final long errKind = Unsafe.getLong(outDescAddr + 5L * Long.BYTES);
                            safeRollback(tableWriter);
                            if (errKind == CsvNativeDecoder.COPY_ERR_FALLBACK) {
                                return false;
                            }
                            final long errLine = Unsafe.getLong(outDescAddr + 6L * Long.BYTES);
                            final long errCol = Unsafe.getLong(outDescAddr + 8L * Long.BYTES);
                            if (errKind == CsvNativeDecoder.COPY_ERR_TS_OOB && targetTsIdx >= 0) {
                                ColumnType.getTimestampDriver(writerMeta.getColumnType(targetTsIdx)).validateBounds(-1L);
                            }
                            throw TextImportException.instance(CopyImportTask.NO_PHASE, "bad syntax [line=")
                                    .put(errLine).put(", col=").put(errCol).put(']');
                        }

                        final long nextCursor = Unsafe.getLong(outDescAddr);
                        if (nextCursor <= cursor) {
                            throw CairoException.nonCritical()
                                    .put("SIMD CSV serial parser made no progress [offset=").put(cursor).put(']');
                        }
                        cursor = nextCursor;
                        final long rowsSeen = Unsafe.getLong(outDescAddr + 2L * Long.BYTES);
                        final long tsErrs = Unsafe.getLong(outDescAddr + 3L * Long.BYTES);
                        final long colErrs = Unsafe.getLong(outDescAddr + 4L * Long.BYTES);
                        totalRowsSeen += rowsSeen;
                        totalErrors += tsErrs + colErrs;

                        if (rowsValid > 0) {
                            final long o3Skipped = writeSerialTableBatch(
                                    tableWriter,
                                    outDescAddr,
                                    numProj,
                                    projTargetCols,
                                    projColTypes,
                                    omittedTargetCols,
                                    designatedTsProjIdx,
                                    targetTsIdx,
                                    isNanoTs,
                                    atomicity == Atomicity.SKIP_ROW,
                                    rowsValid,
                                    utf8View,
                                    strSink,
                                    directStr
                            );
                            totalRowsImported += rowsValid - o3Skipped;
                            totalErrors += o3Skipped;
                        }
                    }

                    final long remaining = bufLen - chunkEnd;
                    if (remaining > 0) {
                        Unsafe.getUnsafe().copyMemory(bufAddr + chunkEnd, bufAddr, remaining);
                    }
                    bufLen = remaining;
                }

                // Verify file snapshot before committing so concurrent overwrites/truncations fail cleanly
                // while safe append-only growth past a newline boundary is allowed.
                final long endLen = ff.length(fd);
                if (endLen < 0 || !fileIdentity.matchesOpenFdData(ff, fd, inputFilePath, endLen, statBuf, false)) {
                    throw TextImportException.instance(
                            CopyImportTask.NO_PHASE,
                            "import file was modified concurrently during COPY [expectedLen="
                    ).put(fileLength).put(", actualLen=").put(endLen).put(']');
                }

                fencedCommit(engine, tableWriter);
            } catch (Throwable t) {
                safeRollback(tableWriter);
                throw t;
            }
            outStats[0] = totalRowsSeen;
            outStats[1] = totalRowsImported;
            outStats[2] = totalErrors;
            return true;
        } finally {
            if (buffersPtr != 0) {
                CsvNativeDecoder.destroyBatchBuffers(buffersPtr);
            }
            if (projFileColsAddr != 0) {
                Unsafe.free(projFileColsAddr, intArrBytes, MemoryTag.NATIVE_IMPORT);
            }
            if (projColTypesAddr != 0) {
                Unsafe.free(projColTypesAddr, intArrBytes, MemoryTag.NATIVE_IMPORT);
            }
            if (projTsModesAddr != 0) {
                Unsafe.free(projTsModesAddr, modeBytes, MemoryTag.NATIVE_IMPORT);
            }
            if (outDescAddr != 0) {
                Unsafe.free(outDescAddr, outDescBytes, MemoryTag.NATIVE_IMPORT);
            }
            if (bufAddr != 0) {
                Unsafe.free(bufAddr, bufCap, MemoryTag.NATIVE_IMPORT);
            }
            if (statBuf != 0) {
                Unsafe.free(statBuf, ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_IMPORT);
            }
        }
    }

    private static void checkCancelled(@Nullable ExecutionCircuitBreaker circuitBreaker, byte phase) {
        if (circuitBreaker != null && circuitBreaker.checkIfTripped()) {
            throwCancelled(phase);
        }
    }

    private static void checkWorkerCancelled(@Nullable ExecutionCircuitBreaker workerBreaker, long cancelFlagAddr) {
        ParquetWindowEncodeScheduler.checkBreaker(workerBreaker, cancelFlagAddr);
    }

    private static long computeDataStart(long addr, long len, boolean hasHeader, byte delimiter) {
        long start = skipUtf8Bom(addr, len);
        if (!hasHeader) {
            return start;
        }
        if (start < len) {
            if (ReadCsvFunctionFactory.hasMalformedHeaderQuote(addr, start, len, delimiter)) {
                return -1;
            }
            final long nlOff = CsvNativeDecoder.findFirstUnquotedNewline(addr + start, len - start, false, true);
            final long headerEnd = nlOff < 0 ? len : start + nlOff;
            boolean isInQuote = false;
            for (long p = start; p < headerEnd; p++) {
                final byte b = Unsafe.getByte(addr + p);
                if (b == '"') {
                    isInQuote = !isInQuote;
                } else if (b == '\r' && !isInQuote && (nlOff < 0 || p + 1 != headerEnd)) {
                    // Bare CR outside quotes inside header line: fall back cleanly to legacy lexer.
                    return -1;
                }
            }
            if (isInQuote) {
                return -1;
            }
            if (nlOff < 0) {
                return len;
            }
            start = headerEnd + 1;
        }
        return start;
    }

    private static long computeDataStartFromFd(
            FilesFacade ff,
            long fd,
            long fileLength,
            boolean hasHeader,
            byte delimiter
    ) throws TextImportException {
        if (!hasHeader) {
            if (fileLength < 3) {
                return 0;
            }
            final long bomAddr = Unsafe.malloc(3, MemoryTag.NATIVE_PARALLEL_IMPORT);
            try {
                long filled = 0;
                while (filled < 3) {
                    final long n = ff.read(fd, bomAddr + filled, 3 - filled, filled);
                    if (n <= 0) {
                        throw TextImportException.instance(
                                CopyImportTask.PHASE_BOUNDARY_CHECK,
                                "could not read import file (file may have been truncated or modified concurrently) [offset="
                        ).put(filled).put(", expected=").put(fileLength).put(", errno=").put(ff.errno()).put(']');
                    }
                    filled += n;
                }
                return skipUtf8Bom(bomAddr, 3);
            } finally {
                Unsafe.free(bomAddr, 3, MemoryTag.NATIVE_PARALLEL_IMPORT);
            }
        }
        long cap = Math.min(fileLength, HEADER_SCAN_INITIAL_BYTES);
        long bufAddr = 0;
        long filled = 0;
        try {
            bufAddr = Unsafe.malloc(cap, MemoryTag.NATIVE_PARALLEL_IMPORT);
            while (true) {
                while (filled < cap) {
                    final long n = ff.read(fd, bufAddr + filled, cap - filled, filled);
                    if (n <= 0) {
                        throw TextImportException.instance(
                                CopyImportTask.PHASE_BOUNDARY_CHECK,
                                "could not read import file (file may have been truncated or modified concurrently) [offset="
                        ).put(filled).put(", expected=").put(fileLength).put(", errno=").put(ff.errno()).put(']');
                    }
                    filled += n;
                }
                final long start = skipUtf8Bom(bufAddr, filled);
                if (start < filled && ReadCsvFunctionFactory.hasMalformedHeaderQuote(bufAddr, start, filled, delimiter)) {
                    return -1;
                }
                final long nlOff = start < filled
                        ? CsvNativeDecoder.findFirstUnquotedNewline(bufAddr + start, filled - start, false, true)
                        : -1;
                if (nlOff >= 0 || filled >= fileLength) {
                    return computeDataStart(bufAddr, filled, true, delimiter);
                }
                if (cap >= HEADER_SCAN_MAX_BYTES) {
                    return -1;
                }
                final long nextCap = Math.min(fileLength, Math.min(cap * 2L, HEADER_SCAN_MAX_BYTES));
                bufAddr = Unsafe.realloc(bufAddr, cap, nextCap, MemoryTag.NATIVE_PARALLEL_IMPORT);
                cap = nextCap;
            }
        } finally {
            if (bufAddr != 0) {
                Unsafe.free(bufAddr, cap, MemoryTag.NATIVE_PARALLEL_IMPORT);
            }
        }
    }

    /**
     * Estimates peak Stage-2 working set per concurrently active partition for Parquet or Native
     * emission (chunk/row-group buffers + encoded page or shifted aux scratch).
     */
    public static long estimateStage2PerPartitionBytes(
            int colCount,
            long rowGroupSize,
            long rowGroupMaxBytes,
            boolean isParquetTarget
    ) {
        final int safeCols = Math.max(1, colCount);
        if (isParquetTarget) {
            final long safeRgSize = rowGroupSize > 0L ? rowGroupSize : 100_000L;
            final long estRowBytes = Math.max(16L, (long) safeCols * 16L);
            final long estByRows = safeRgSize > (Long.MAX_VALUE / estRowBytes)
                    ? Long.MAX_VALUE
                    : safeRgSize * estRowBytes;
            final long rgBytes = rowGroupMaxBytes > 0L
                    ? Math.min(rowGroupMaxBytes, Math.max(4L * 1024L * 1024L, estByRows))
                    : Math.min(128L * 1024L * 1024L, Math.max(8L * 1024L * 1024L, estByRows));
            final long raw = rgBytes > (Long.MAX_VALUE / 2L) ? Long.MAX_VALUE : rgBytes * 2L;
            return Math.max(16L * 1024L * 1024L, Math.min(512L * 1024L * 1024L, raw));
        }
        final long estChunkBytes = (long) safeCols * 65_536L * 16L;
        final long raw = estChunkBytes + 16L * 1024L * 1024L;
        return Math.max(16L * 1024L * 1024L, Math.min(256L * 1024L * 1024L, raw));
    }

    /**
     * Pure self-tuning RAM-first spill budget calculation (exposed for deterministic profile tests).
     * <p>
     * Because Stage-1 worker buffers are released before Stage-2 mergers open, reserves
     * {@code peakWorkReserve = max(256 MiB, max(stage1Reserve, stage2Reserve))} where
     * {@code stage2Reserve} uses {@code plannedActiveParts} bounded by {@code 30% * effectiveAvail},
     * then allocates {@code 75%} (when {@code rssLimit > 0}) or {@code 70%} (unbounded) of
     * {@code effectiveAvail - peakWorkReserve} to the shared RAM-first spill run pool.
     */
    public static long computeRamSpillBudgetBytes(
            long rawSpillBudgetBytes,
            long rssLimit,
            long rssUsed,
            long totalPhys,
            long jvmMax,
            int effectiveWorkers,
            int colCount,
            long rowGroupSize,
            long rowGroupMaxBytes,
            boolean isParquetTarget
    ) {
        final long safeRssUsed = Math.max(0L, rssUsed);
        final long effectiveAvail;
        final boolean isBounded = rssLimit > 0L;
        if (isBounded) {
            effectiveAvail = rssLimit - safeRssUsed;
        } else {
            if (totalPhys <= 0L) {
                return 0L;
            }
            final long jvmReserve = (jvmMax > 0L && jvmMax < totalPhys) ? jvmMax : 0L;
            effectiveAvail = totalPhys - jvmReserve - safeRssUsed;
        }
        if (effectiveAvail <= 0L) {
            return 0L;
        }

        final int safeWorkers = Math.max(1, effectiveWorkers);
        final long stage2CapBudget = percentOf(effectiveAvail, 30L);
        final long estPerPartBytes = estimateStage2PerPartitionBytes(
                colCount,
                rowGroupSize,
                rowGroupMaxBytes,
                isParquetTarget
        );
        final int plannedActiveParts = ParquetWindowEncodeScheduler.computeActivePartCap(
                safeWorkers,
                safeWorkers,
                colCount,
                stage2CapBudget,
                estPerPartBytes
        );

        final long stage1Reserve = saturatingAdd(
                Math.max(0L, rawSpillBudgetBytes),
                (long) safeWorkers * 32L * 1024L * 1024L
        );
        final long activePartsMem = estPerPartBytes > 0L && plannedActiveParts > Long.MAX_VALUE / estPerPartBytes
                ? Long.MAX_VALUE
                : (long) plannedActiveParts * estPerPartBytes;
        final long stage2Reserve = saturatingAdd(
                activePartsMem,
                (long) safeWorkers * 16L * 1024L * 1024L
        );
        final long minSafetyFloor = 256L * 1024L * 1024L;
        final long peakWorkReserve = Math.max(minSafetyFloor, Math.max(stage1Reserve, stage2Reserve));
        final long headroom = effectiveAvail - peakWorkReserve;
        if (headroom <= 0L) {
            return 0L;
        }
        final long pct = isBounded ? 75L : 70L;
        return percentOf(headroom, pct);
    }

    private static long percentOf(long value, long pct) {
        return (value / 100L) * pct + ((value % 100L) * pct) / 100L;
    }

    private static long saturatingAdd(long a, long b) {
        return a > Long.MAX_VALUE - b ? Long.MAX_VALUE : a + b;
    }

    private static long resolveRamSpillBudgetBytes(
            long rawSpillBudgetBytes,
            int effectiveWorkers,
            int colCount,
            long rowGroupSize,
            long rowGroupMaxBytes,
            boolean isParquetTarget
    ) {
        final long override = ramSpillBudgetOverrideForTesting;
        if (override >= 0) {
            return override;
        }
        // When a test explicitly sets a tiny raw spill budget to exercise disk spilling, keep
        // RAM spill at 0 so deterministic disk-spill tests pass unchanged.
        if (spillBudgetOverrideForTesting > 0 && spillBudgetOverrideForTesting < 16L * 1024L * 1024L) {
            return 0L;
        }
        final long rssLimit = Unsafe.getRssMemLimit();
        final long rssUsed = Unsafe.getRssMemUsed();
        final long totalPhys = rssLimit > 0L ? 0L : Os.getMemorySizeFromMXBean();
        final long jvmMax = rssLimit > 0L ? 0L : Runtime.getRuntime().maxMemory();
        return computeRamSpillBudgetBytes(
                rawSpillBudgetBytes,
                rssLimit,
                rssUsed,
                totalPhys,
                jvmMax,
                effectiveWorkers,
                colCount,
                rowGroupSize,
                rowGroupMaxBytes,
                isParquetTarget
        );
    }

    private static long resolveStage2WorkBudgetBytes() {
        final long rssLimit = Unsafe.getRssMemLimit();
        final long safeRssUsed = Math.max(0L, Unsafe.getRssMemUsed());
        final long effectiveAvail;
        if (rssLimit > 0L) {
            effectiveAvail = rssLimit - safeRssUsed;
        } else {
            final long totalPhys = Os.getMemorySizeFromMXBean();
            if (totalPhys <= 0L) {
                return 512L * 1024L * 1024L;
            }
            final long jvmMax = Runtime.getRuntime().maxMemory();
            final long jvmReserve = (jvmMax > 0L && jvmMax < totalPhys) ? jvmMax : 0L;
            effectiveAvail = totalPhys - jvmReserve - safeRssUsed;
        }
        return effectiveAvail > 0L ? percentOf(effectiveAvail, 30L) : 0L;
    }

    private static long[] readPartitionRows(long partsAddr, int partCount) {
        final long[] rows = new long[partCount];
        for (int p = 0; p < partCount; p++) {
            rows[p] = Unsafe.getLong(partsAddr + (long) p * 16L + 8L);
        }
        return rows;
    }

    private static long[] readMergePlanPartitionRawBytes(long mergePlanPtr, int partCount) {
        final long[] rawBytes = new long[partCount];
        if (partCount <= 0) {
            return rawBytes;
        }
        final long bufBytes = (long) partCount * Long.BYTES;
        final long bufAddr = Unsafe.malloc(bufBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
        try {
            final int actual = ParquetPartitionSink.nativeGetMergePlanPartitionRawBytes(mergePlanPtr, bufAddr, partCount);
            for (int p = 0; p < actual; p++) {
                rawBytes[p] = Unsafe.getLong(bufAddr + (long) p * Long.BYTES);
            }
        } finally {
            Unsafe.free(bufAddr, bufBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
        }
        return rawBytes;
    }

    private static long[] readSpillRunSetPartitionRawBytes(long runSetPtr, int partCount) {
        final long[] rawBytes = new long[partCount];
        if (partCount <= 0) {
            return rawBytes;
        }
        final long bufBytes = (long) partCount * Long.BYTES;
        final long bufAddr = Unsafe.malloc(bufBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
        try {
            final int actual = ParquetPartitionSink.nativeGetSpillRunSetPartitionRawBytes(runSetPtr, bufAddr, partCount);
            for (int p = 0; p < actual; p++) {
                rawBytes[p] = Unsafe.getLong(bufAddr + (long) p * Long.BYTES);
            }
        } finally {
            Unsafe.free(bufAddr, bufBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
        }
        return rawBytes;
    }

    private static long resolveSpillBudgetBytes() {
        final long override = spillBudgetOverrideForTesting;
        if (override > 0) {
            return override;
        }
        final long rssLimit = Unsafe.getRssMemLimit();
        if (rssLimit <= 0) {
            return DEFAULT_SPILL_BUDGET_UNBOUNDED_BYTES;
        }
        final long rssAvailable = rssLimit - Unsafe.getRssMemUsed();
        if (rssAvailable < 1024L * 1024L) {
            return -1L;
        }
        return Math.min(DEFAULT_SPILL_BUDGET_MAX_BYTES, Math.max(512L * 1024L, rssAvailable / 4L));
    }

    private static void fencedCommit(CairoEngine engine, TableWriterAPI writer) {
        final Lock roleLock = engine.getRoleSwitchReadLock();
        roleLock.lock();
        try {
            if (engine.isReadOnlyMode()) {
                throw CairoException.readOnlyAccess();
            }
            writer.commit();
        } finally {
            roleLock.unlock();
        }
    }

    private static @Nullable PartitionIndexStreamBuilder.Factory buildIndexFactory(
            CairoConfiguration configuration,
            TableRecordMetadata writerMeta,
            TableWriter writer,
            boolean isParquetTarget,
            long snapshotTxn,
            long[] outColNameTxns
    ) {
        Arrays.fill(outColNameTxns, TableUtils.COLUMN_NAME_TXN_NONE);
        boolean isAnyIndexed = false;
        final int colCount = writerMeta.getColumnCount();
        final ColumnVersionReader cvr = isParquetTarget ? writer.columnVersionReader() : null;
        for (int c = 0; c < colCount; c++) {
            final int colType = writerMeta.getColumnType(c);
            if (colType <= 0) {
                continue;
            }
            if (writerMeta.isColumnIndexed(c)) {
                isAnyIndexed = true;
            }
            if (isParquetTarget) {
                final int rawW = writerMeta.getWriterIndex(c);
                final int wIdx = rawW >= 0 ? rawW : c;
                if (wIdx < outColNameTxns.length) {
                    outColNameTxns[wIdx] = cvr.getDefaultColumnNameTxn(wIdx);
                }
            }
        }
        if (!isAnyIndexed) {
            return null;
        }
        final PartitionIndexStreamBuilder.Factory factory = PartitionIndexStreamBuilder.Factory.create(
                configuration,
                writerMeta,
                outColNameTxns,
                snapshotTxn,
                CommitMode.NOSYNC,
                true
        );
        return factory.hasIndexedColumns() ? factory : null;
    }

    private static void encodeParquetInRam(
            long sessionPtr,
            long symRemapsAddr,
            long symDescsAddr,
            int symCount,
            int targetColCount,
            int partCount,
            long partsAddr,
            ObjList<DirectUtf8Sink> partDirSinks,
            ObjList<DirectUtf8Sink> partParquetPathSinks,
            long resultsAddr,
            @Nullable PartitionIndexStreamBuilder.Factory indexFactory,
            long compressionCodec,
            boolean isStatisticsEnabled,
            boolean isRawArrayEncoding,
            boolean isByteStreamSplitEnabled,
            long rowGroupSize,
            long rowGroupMaxBytes,
            long dataPageSize,
            int parquetVersion,
            double bloomFilterFpp,
            double minCompressionRatio,
            long seqTxn,
            long maxWindowBytes,
            CopyImportParallelRunner runner,
            int effectiveWorkers,
            @Nullable ExecutionCircuitBreaker circuitBreaker,
            long cancelFlagAddr
    ) throws TextImportException {
        long mergePlanPtr = 0;
        try {
            mergePlanPtr = CsvNativeDecoder.copyIngestCreateMergePlan(
                    sessionPtr,
                    symRemapsAddr,
                    symCount,
                    targetColCount
            );
            final int planParts = ParquetPartitionSink.nativeGetMergePlanPartitionCount(mergePlanPtr);
            if (planParts != partCount) {
                throw CairoException.nonCritical()
                        .put("merge plan partition count mismatch [expected=").put(partCount)
                        .put(", actual=").put(planParts).put(']');
            }

            final long[] partRows = readPartitionRows(partsAddr, partCount);
            final long[] partRawBytes = readMergePlanPartitionRawBytes(mergePlanPtr, partCount);
            final long stage2WorkBudgetBytes = resolveStage2WorkBudgetBytes();
            final long estPerPartBytes = estimateStage2PerPartitionBytes(
                    targetColCount,
                    rowGroupSize,
                    rowGroupMaxBytes,
                    true
            );
            try {
                ParquetWindowEncodeScheduler.runInRamParquetPartitions(
                        mergePlanPtr,
                        partCount,
                        partRows,
                        partRawBytes,
                        partDirSinks,
                        partParquetPathSinks,
                        resultsAddr,
                        symDescsAddr,
                        symCount,
                        targetColCount,
                        indexFactory,
                        compressionCodec,
                        isStatisticsEnabled,
                        isRawArrayEncoding,
                        isByteStreamSplitEnabled,
                        rowGroupSize,
                        rowGroupMaxBytes,
                        dataPageSize,
                        parquetVersion,
                        bloomFilterFpp,
                        minCompressionRatio,
                        seqTxn,
                        maxWindowBytes,
                        stage2WorkBudgetBytes,
                        estPerPartBytes,
                        runner,
                        effectiveWorkers,
                        circuitBreaker,
                        cancelFlagAddr
                );
            } catch (CairoException e) {
                rethrowOrCancel(e, circuitBreaker, cancelFlagAddr, CopyImportTask.PHASE_MOVE_PARTITIONS);
            }
        } finally {
            if (mergePlanPtr != 0) {
                ParquetPartitionSink.nativeMergePlanDestroy(mergePlanPtr);
            }
        }
    }

    private static void encodeParquetSpilled(
            long sessionPtr,
            long symRemapsAddr,
            long symDescsAddr,
            int symCount,
            int targetColCount,
            int partCount,
            long partsAddr,
            ObjList<DirectUtf8Sink> partDirSinks,
            ObjList<DirectUtf8Sink> partParquetPathSinks,
            long resultsAddr,
            @Nullable PartitionIndexStreamBuilder.Factory indexFactory,
            long compressionCodec,
            boolean isStatisticsEnabled,
            boolean isRawArrayEncoding,
            boolean isByteStreamSplitEnabled,
            long rowGroupSize,
            long rowGroupMaxBytes,
            long dataPageSize,
            int parquetVersion,
            double bloomFilterFpp,
            double minCompressionRatio,
            long seqTxn,
            CopyImportParallelRunner runner,
            int effectiveWorkers,
            @Nullable ExecutionCircuitBreaker circuitBreaker,
            long cancelFlagAddr
    ) throws TextImportException {
        final int ingestWorkerCount = CsvNativeDecoder.copyIngestGetWorkerCount(sessionPtr);
        if (ingestWorkerCount > 0) {
            runParallelPhase(
                    runner,
                    ingestWorkerCount,
                    effectiveWorkers,
                    w -> CsvNativeDecoder.copyIngestFlushWorkerToSpill(sessionPtr, w, cancelFlagAddr),
                    circuitBreaker,
                    cancelFlagAddr,
                    CopyImportTask.PHASE_MOVE_PARTITIONS
            );
        }

        long runSetPtr = 0;
        try {
            try {
                runSetPtr = CsvNativeDecoder.copyIngestCreateSpillRunSet(
                        sessionPtr,
                        symRemapsAddr,
                        symCount,
                        targetColCount,
                        cancelFlagAddr
                );
            } catch (CairoException e) {
                rethrowOrCancel(e, circuitBreaker, cancelFlagAddr, CopyImportTask.PHASE_MOVE_PARTITIONS);
            }
            final int runSetParts = ParquetPartitionSink.nativeGetSpillRunSetPartitionCount(runSetPtr);
            if (runSetParts != partCount) {
                throw CairoException.nonCritical()
                        .put("spill run set partition count mismatch [expected=").put(partCount)
                        .put(", actual=").put(runSetParts).put(']');
            }
            ParquetPartitionSink.nativeGetSpillRunSetPartitions(runSetPtr, partsAddr, partCount);

            final long[] partRows = readPartitionRows(partsAddr, partCount);
            final long[] partRawBytes = readSpillRunSetPartitionRawBytes(runSetPtr, partCount);
            final long stage2WorkBudgetBytes = resolveStage2WorkBudgetBytes();
            final long estPerPartBytes = estimateStage2PerPartitionBytes(
                    targetColCount,
                    rowGroupSize,
                    rowGroupMaxBytes,
                    true
            );
            try {
                ParquetWindowEncodeScheduler.runSpilledParquetPartitions(
                        runSetPtr,
                        partCount,
                        partsAddr,
                        partRows,
                        partRawBytes,
                        partDirSinks,
                        partParquetPathSinks,
                        resultsAddr,
                        symDescsAddr,
                        symCount,
                        targetColCount,
                        indexFactory,
                        compressionCodec,
                        isStatisticsEnabled,
                        isRawArrayEncoding,
                        isByteStreamSplitEnabled,
                        rowGroupSize,
                        rowGroupMaxBytes,
                        dataPageSize,
                        parquetVersion,
                        bloomFilterFpp,
                        minCompressionRatio,
                        seqTxn,
                        stage2WorkBudgetBytes,
                        estPerPartBytes,
                        runner,
                        effectiveWorkers,
                        circuitBreaker,
                        cancelFlagAddr
                );
            } catch (CairoException e) {
                rethrowOrCancel(e, circuitBreaker, cancelFlagAddr, CopyImportTask.PHASE_MOVE_PARTITIONS);
            }
        } finally {
            if (runSetPtr != 0) {
                ParquetPartitionSink.nativeDestroySpillRunSet(runSetPtr);
            }
        }
    }

    private static void fillProjectedSymbolDescs(
            TableWriter writer,
            IntList symColIndices,
            IntList expectedSymbolCounts,
            ObjList<ObjList<String>> newSymbolsToAdd,
            BitSet symbolNullFlags,
            long symDescsAddr,
            LongList projectedBufAddrs,
            LongList projectedBufSizes
    ) {
        final int symCount = symColIndices.size();
        for (int s = 0; s < symCount; s++) {
            final int targetCol = symColIndices.getQuick(s);
            final MapWriter mapWriter = writer.getSymbolMapWriter(targetCol);
            final int existingCount = expectedSymbolCounts.getQuick(targetCol);
            final ObjList<String> added = newSymbolsToAdd.getQuick(targetCol);
            final int addedCount = added != null ? added.size() : 0;
            final int projectedCount = existingCount + addedCount;

            final long projectedValsPtr;
            final long projectedValsSize;
            final long projectedOffsPtr;
            if (projectedCount > 0) {
                long existingValsBytes = 0;
                long existingValsSrcAddr = 0;
                long existingOffsSrcAddr = 0;
                if (existingCount > 0) {
                    final MemoryR offsetsMem = mapWriter.getSymbolOffsetsMemory();
                    final MemoryR valuesMem = mapWriter.getSymbolValuesMemory();
                    existingValsBytes = offsetsMem.getLong(SymbolMapWriter.keyToOffset(existingCount));
                    existingValsSrcAddr = existingValsBytes > 0 ? valuesMem.addressOf(0) : 0;
                    existingOffsSrcAddr = offsetsMem.addressOf(SymbolMapWriter.HEADER_SIZE);
                }
                long addedValsBytes = 0;
                for (int i = 0; i < addedCount; i++) {
                    addedValsBytes += Integer.BYTES + ((long) added.getQuick(i).length() << 1);
                }
                projectedValsSize = existingValsBytes + addedValsBytes;
                final long offsBytes = (long) projectedCount << 3;
                projectedOffsPtr = Unsafe.malloc(offsBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                projectedBufAddrs.add(projectedOffsPtr);
                projectedBufSizes.add(offsBytes);
                if (projectedValsSize > 0) {
                    projectedValsPtr = Unsafe.malloc(projectedValsSize, MemoryTag.NATIVE_PARALLEL_IMPORT);
                    projectedBufAddrs.add(projectedValsPtr);
                    projectedBufSizes.add(projectedValsSize);
                } else {
                    projectedValsPtr = 0;
                }

                if (existingCount > 0) {
                    Unsafe.getUnsafe().copyMemory(existingOffsSrcAddr, projectedOffsPtr, (long) existingCount << 3);
                    if (existingValsBytes > 0) {
                        Unsafe.getUnsafe().copyMemory(existingValsSrcAddr, projectedValsPtr, existingValsBytes);
                    }
                }
                long curValOff = existingValsBytes;
                for (int i = 0; i < addedCount; i++) {
                    final String sym = added.getQuick(i);
                    Unsafe.putLong(projectedOffsPtr + ((long) (existingCount + i) << 3), curValOff);
                    final int len = sym.length();
                    Unsafe.putInt(projectedValsPtr + curValOff, len);
                    curValOff += Integer.BYTES;
                    for (int ch = 0; ch < len; ch++) {
                        Unsafe.putChar(projectedValsPtr + curValOff, sym.charAt(ch));
                        curValOff += Character.BYTES;
                    }
                }
            } else {
                projectedValsPtr = 0;
                projectedValsSize = 0;
                projectedOffsPtr = 0;
            }

            // remapPtr = 0, remapLen = 0: PartitionMergePlan / SpillRunSet already remaps symbols to global IDs.
            final boolean isNotNull = !mapWriter.getNullFlag() && !symbolNullFlags.get(targetCol);
            final long base = symDescsAddr + (long) s * CsvNativeDecoder.COPY_SYMBOL_DESC_BYTES;
            Unsafe.putInt(base, targetCol);
            Unsafe.putInt(base + 4, isNotNull ? 1 : 0);
            Unsafe.putLong(base + 8, projectedValsPtr);
            Unsafe.putLong(base + 16, projectedValsSize);
            Unsafe.putLong(base + 24, projectedOffsPtr);
            Unsafe.putLong(base + 32, projectedCount);
            Unsafe.putLong(base + 40, 0L);
            Unsafe.putLong(base + 48, 0L);
        }
    }

    private static void rethrowOrCancel(
            CairoException e,
            @Nullable ExecutionCircuitBreaker circuitBreaker,
            long cancelFlagAddr,
            byte phase
    ) throws TextImportException {
        if (e.isCancellation() || e.isInterruption()) {
            throwCancelled(phase);
        }
        if (cancelFlagAddr != 0
                && Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr) != 0
                && !e.isOutOfMemory()
                && ((circuitBreaker != null && circuitBreaker.checkIfTripped())
                || (e.getErrno() == 0 && Chars.contains(e.getFlyweightMessage(), "cancelled")))) {
            throwCancelled(phase);
        }
        throw e;
    }

    private static void runParallelPhase(
            CopyImportParallelRunner runner,
            int itemCount,
            int maxWorkers,
            BulkParallelRunner.IndexedWork work,
            @Nullable ExecutionCircuitBreaker circuitBreaker,
            long cancelFlagAddr,
            byte phase
    ) throws TextImportException {
        final BulkParallelRunner.IndexedWork wrappedWork = itemIdx -> {
            try {
                work.run(itemIdx);
            } catch (CairoException e) {
                ParquetWindowEncodeScheduler.checkCancelledOrRethrow(e, null, cancelFlagAddr);
            }
        };
        try {
            runner.run(itemCount, maxWorkers, wrappedWork, circuitBreaker, cancelFlagAddr);
        } catch (CairoException e) {
            rethrowOrCancel(e, circuitBreaker, cancelFlagAddr, phase);
        }
    }

    private static void writeMergedNativeColumn(
            FilesFacade ff,
            long mergePlanPtr,
            int partIdx,
            int colIdx,
            TableRecordMetadata writerMeta,
            Path workPartPath,
            int workPartLen,
            long bufInfoAddr,
            int fileOpenOpts
    ) {
        ParquetPartitionSink.nativeMergePlanGetColumnBuffers(mergePlanPtr, partIdx, colIdx, bufInfoAddr);
        final long dataPtr = Unsafe.getLong(bufInfoAddr);
        final long dataBytes = Unsafe.getLong(bufInfoAddr + 8);
        final long auxPtr = Unsafe.getLong(bufInfoAddr + 16);
        final long auxBytes = Unsafe.getLong(bufInfoAddr + 24);
        final CharSequence colName = writerMeta.getColumnName(colIdx);

        workPartPath.trimTo(workPartLen).concat(colName).put(".d");
        writeNativeBufferViaFf(ff, workPartPath, dataPtr, dataBytes, fileOpenOpts);

        if (ColumnType.isVarSize(writerMeta.getColumnType(colIdx))) {
            workPartPath.trimTo(workPartLen).concat(colName).put(".i");
            writeNativeBufferViaFf(ff, workPartPath, auxPtr, auxBytes, fileOpenOpts);
        }
    }

    private static void writeNativeInRam(
            long sessionPtr,
            long symRemapsAddr,
            int symCount,
            int targetColCount,
            int partCount,
            long partsAddr,
            ObjList<DirectUtf8Sink> workPartDirSinks,
            TableRecordMetadata writerMeta,
            FilesFacade ff,
            int fileOpenOpts,
            @Nullable PartitionIndexStreamBuilder.Factory indexFactory,
            CopyImportParallelRunner runner,
            int effectiveWorkers,
            @Nullable ExecutionCircuitBreaker circuitBreaker,
            long cancelFlagAddr
    ) throws TextImportException {
        final long colDescBytes = (long) targetColCount * PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES;
        final long bufInfoBytes = 4L * Long.BYTES;
        final int idxCount = indexFactory != null ? indexFactory.getBuilderCount() : 0;
        long mergePlanPtr = 0;
        try {
            mergePlanPtr = CsvNativeDecoder.copyIngestCreateMergePlan(
                    sessionPtr,
                    symRemapsAddr,
                    symCount,
                    targetColCount
            );
            final int planParts = ParquetPartitionSink.nativeGetMergePlanPartitionCount(mergePlanPtr);
            if (planParts != partCount) {
                throw CairoException.nonCritical()
                        .put("merge plan partition count mismatch [expected=").put(partCount)
                        .put(", actual=").put(planParts).put(']');
            }

            final long finalMergePlanPtr = mergePlanPtr;
            final long[] partRows = readPartitionRows(partsAddr, partCount);
            final long[] partRawBytes = readMergePlanPartitionRawBytes(mergePlanPtr, partCount);
            final long stage2WorkBudgetBytes = resolveStage2WorkBudgetBytes();
            final long estPerPartBytes = estimateStage2PerPartitionBytes(targetColCount, 0L, 0L, false);

            final ParquetWindowEncodeScheduler.FlatPartitionDriver<NativeInRamSlot, NativeInRamWorkerLocal> driver =
                    new ParquetWindowEncodeScheduler.FlatPartitionDriver<>() {
                        @Override
                        public void cleanupSlot(NativeInRamSlot slot) {
                            if (slot.isPartHeld && slot.partIdx >= 0) {
                                ParquetPartitionSink.nativeMergePlanReleasePartition(finalMergePlanPtr, slot.partIdx);
                                slot.isPartHeld = false;
                                slot.partIdx = -1;
                            }
                            if (slot.colDescAddr != 0L) {
                                Unsafe.free(slot.colDescAddr, colDescBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                                slot.colDescAddr = 0L;
                            }
                        }

                        @Override
                        public void closeWorkerLocal(@Nullable NativeInRamWorkerLocal local) {
                            if (local == null) {
                                return;
                            }
                            if (local.colDescAddr != 0L) {
                                Unsafe.free(local.colDescAddr, colDescBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                                local.colDescAddr = 0L;
                            }
                            if (local.bufInfoAddr != 0L) {
                                Unsafe.free(local.bufInfoAddr, bufInfoBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                                local.bufInfoAddr = 0L;
                            }
                            Misc.free(local.workPath);
                        }

                        @Override
                        public NativeInRamSlot createSlot(int slotIdx, int activePartCap, int workerCount) {
                            final long colDescAddr = idxCount > 0
                                    ? Unsafe.malloc(colDescBytes, MemoryTag.NATIVE_PARALLEL_IMPORT)
                                    : 0L;
                            return new NativeInRamSlot(colDescAddr);
                        }

                        @Override
                        public NativeInRamWorkerLocal createWorkerLocal(int workerSlot) {
                            final Path workPath = new Path();
                            long bufInfoAddr = 0L;
                            try {
                                bufInfoAddr = Unsafe.malloc(bufInfoBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                                return new NativeInRamWorkerLocal(workPath, bufInfoAddr);
                            } catch (Throwable t) {
                                if (bufInfoAddr != 0L) {
                                    Unsafe.free(bufInfoAddr, bufInfoBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                                }
                                Misc.free(workPath);
                                throw t;
                            }
                        }

                        @Override
                        public boolean onPhaseComplete(
                                NativeInRamSlot slot,
                                int completedPhase,
                                NativeInRamWorkerLocal workerLocal,
                                @Nullable ExecutionCircuitBreaker workerBreaker
                        ) {
                            checkWorkerCancelled(workerBreaker, cancelFlagAddr);
                            if (completedPhase == NativeInRamSlot.PHASE_PERMUTE) {
                                ParquetPartitionSink.nativeMergePlanFinishSort(finalMergePlanPtr, slot.partIdx);
                                return startWriteAndIndexPhase(slot);
                            }
                            final int finishedPart = slot.partIdx;
                            slot.isPartHeld = false;
                            slot.partIdx = -1;
                            ParquetPartitionSink.nativeMergePlanReleasePartition(finalMergePlanPtr, finishedPart);
                            return false;
                        }

                        @Override
                        public boolean openPartitionInSlot(
                                NativeInRamSlot slot,
                                int partIdx,
                                NativeInRamWorkerLocal workerLocal,
                                @Nullable ExecutionCircuitBreaker workerBreaker
                        ) {
                            checkWorkerCancelled(workerBreaker, cancelFlagAddr);
                            slot.partIdx = partIdx;
                            slot.partRows = partRows[partIdx];
                            slot.workPartDirSink = workPartDirSinks.getQuick(partIdx);
                            slot.isPartHeld = true;
                            ParquetPartitionSink.nativeMergePlanMergePartition(finalMergePlanPtr, partIdx, false, cancelFlagAddr);
                            if (ParquetPartitionSink.nativeMergePlanPrepareSort(finalMergePlanPtr, partIdx, cancelFlagAddr) != 0) {
                                slot.publishPhase(NativeInRamSlot.PHASE_PERMUTE, targetColCount);
                                return true;
                            }
                            return startWriteAndIndexPhase(slot);
                        }

                        @Override
                        public void runSmallPartitionInline(
                                int partIdx,
                                NativeInRamWorkerLocal local,
                                @Nullable ExecutionCircuitBreaker workerBreaker
                        ) {
                            checkWorkerCancelled(workerBreaker, cancelFlagAddr);
                            final long rows = partRows[partIdx];
                            final DirectUtf8Sink dirSink = workPartDirSinks.getQuick(partIdx);
                            try {
                                ParquetPartitionSink.nativeMergePlanMergePartition(finalMergePlanPtr, partIdx, true, cancelFlagAddr);
                                local.workPath.of(dirSink);
                                final int workPartLen = local.workPath.size();
                                for (int c = 0; c < targetColCount; c++) {
                                    checkWorkerCancelled(workerBreaker, cancelFlagAddr);
                                    writeMergedNativeColumn(
                                            ff,
                                            finalMergePlanPtr,
                                            partIdx,
                                            c,
                                            writerMeta,
                                            local.workPath,
                                            workPartLen,
                                            local.bufInfoAddr,
                                            fileOpenOpts
                                    );
                                }
                                if (indexFactory != null) {
                                    checkWorkerCancelled(workerBreaker, cancelFlagAddr);
                                    if (local.colDescAddr == 0L) {
                                        local.colDescAddr = Unsafe.malloc(colDescBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                                    }
                                    ParquetPartitionSink.nativeMergePlanFillColDescs(
                                            finalMergePlanPtr,
                                            partIdx,
                                            local.colDescAddr,
                                            targetColCount
                                    );
                                    local.workPath.trimTo(workPartLen);
                                    indexFactory.buildSingleBatch(local.workPath.$(), rows, local.colDescAddr, targetColCount);
                                }
                            } finally {
                                ParquetPartitionSink.nativeMergePlanReleasePartition(finalMergePlanPtr, partIdx);
                            }
                        }

                        @Override
                        public void runTask(
                                NativeInRamSlot slot,
                                int phase,
                                int taskIdx,
                                NativeInRamWorkerLocal local,
                                @Nullable ExecutionCircuitBreaker workerBreaker
                        ) {
                            if (phase == NativeInRamSlot.PHASE_PERMUTE) {
                                ParquetPartitionSink.nativeMergePlanPermuteColumn(
                                        finalMergePlanPtr,
                                        slot.partIdx,
                                        taskIdx,
                                        cancelFlagAddr
                                );
                            } else if (taskIdx < idxCount) {
                                local.workPath.of(slot.workPartDirSink);
                                indexFactory.buildSingleBatchForColumn(
                                        taskIdx,
                                        local.workPath.$(),
                                        slot.partRows,
                                        slot.colDescAddr,
                                        targetColCount
                                );
                            } else {
                                final int colIdx = taskIdx - idxCount;
                                local.workPath.of(slot.workPartDirSink);
                                final int workPartLen = local.workPath.size();
                                writeMergedNativeColumn(
                                        ff,
                                        finalMergePlanPtr,
                                        slot.partIdx,
                                        colIdx,
                                        writerMeta,
                                        local.workPath,
                                        workPartLen,
                                        local.bufInfoAddr,
                                        fileOpenOpts
                                );
                            }
                        }

                        private boolean startWriteAndIndexPhase(NativeInRamSlot slot) {
                            if (idxCount > 0) {
                                ParquetPartitionSink.nativeMergePlanFillColDescs(
                                        finalMergePlanPtr,
                                        slot.partIdx,
                                        slot.colDescAddr,
                                        targetColCount
                                );
                            }
                            slot.publishPhase(NativeInRamSlot.PHASE_WRITE_AND_INDEX, idxCount + targetColCount);
                            return true;
                        }
                    };

            try {
                ParquetWindowEncodeScheduler.runFlatPartitionScheduler(
                        partCount,
                        partRows,
                        partRawBytes,
                        targetColCount,
                        stage2WorkBudgetBytes,
                        estPerPartBytes,
                        runner,
                        effectiveWorkers,
                        circuitBreaker,
                        cancelFlagAddr,
                        driver
                );
            } catch (CairoException e) {
                rethrowOrCancel(e, circuitBreaker, cancelFlagAddr, CopyImportTask.PHASE_MOVE_PARTITIONS);
            }
        } finally {
            if (mergePlanPtr != 0) {
                ParquetPartitionSink.nativeMergePlanDestroy(mergePlanPtr);
            }
        }
    }

    private static void writeNativeSpilled(
            long sessionPtr,
            long symRemapsAddr,
            int symCount,
            int targetColCount,
            int partCount,
            long partsAddr,
            ObjList<DirectUtf8Sink> workPartDirSinks,
            @Nullable PartitionIndexStreamBuilder.Factory indexFactory,
            CopyImportParallelRunner runner,
            int effectiveWorkers,
            @Nullable ExecutionCircuitBreaker circuitBreaker,
            long cancelFlagAddr
    ) throws TextImportException {
        final int ingestWorkerCount = CsvNativeDecoder.copyIngestGetWorkerCount(sessionPtr);
        if (ingestWorkerCount > 0) {
            runParallelPhase(
                    runner,
                    ingestWorkerCount,
                    effectiveWorkers,
                    w -> CsvNativeDecoder.copyIngestFlushWorkerToSpill(sessionPtr, w, cancelFlagAddr),
                    circuitBreaker,
                    cancelFlagAddr,
                    CopyImportTask.PHASE_MOVE_PARTITIONS
            );
        }

        final long colDescBytes = (long) targetColCount * PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES;
        final int idxCount = indexFactory != null ? indexFactory.getBuilderCount() : 0;
        long runSetPtr = 0;
        try {
            try {
                runSetPtr = CsvNativeDecoder.copyIngestCreateSpillRunSet(
                        sessionPtr,
                        symRemapsAddr,
                        symCount,
                        targetColCount,
                        cancelFlagAddr
                );
            } catch (CairoException e) {
                rethrowOrCancel(e, circuitBreaker, cancelFlagAddr, CopyImportTask.PHASE_MOVE_PARTITIONS);
            }
            final int runSetParts = ParquetPartitionSink.nativeGetSpillRunSetPartitionCount(runSetPtr);
            if (runSetParts != partCount) {
                throw CairoException.nonCritical()
                        .put("spill run set partition count mismatch [expected=").put(partCount)
                        .put(", actual=").put(runSetParts).put(']');
            }
            ParquetPartitionSink.nativeGetSpillRunSetPartitions(runSetPtr, partsAddr, partCount);

            final long finalRunSetPtr = runSetPtr;
            final long[] partRows = readPartitionRows(partsAddr, partCount);
            final long[] partRawBytes = readSpillRunSetPartitionRawBytes(runSetPtr, partCount);
            final long stage2WorkBudgetBytes = resolveStage2WorkBudgetBytes();
            final long estPerPartBytes = estimateStage2PerPartitionBytes(targetColCount, 0L, 0L, false);

            final ParquetWindowEncodeScheduler.FlatPartitionDriver<NativeSpilledSlot, NativeSpilledWorkerLocal> driver =
                    new ParquetWindowEncodeScheduler.FlatPartitionDriver<>() {
                        @Override
                        public void cleanupSlot(NativeSpilledSlot slot) {
                            if (slot.idxBuilder != null) {
                                if (!slot.isIdxFinished) {
                                    slot.idxBuilder.abort();
                                }
                                slot.idxBuilder.close();
                                slot.idxBuilder = null;
                            }
                            if (slot.mergerPtr != 0L) {
                                CsvNativeDecoder.copyIngestDestroySpilledNativeMerger(slot.mergerPtr);
                                slot.mergerPtr = 0L;
                            }
                            if (slot.colDescAddr != 0L) {
                                Unsafe.free(slot.colDescAddr, colDescBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                                slot.colDescAddr = 0L;
                            }
                            Misc.free(slot.localDirPath);
                        }

                        @Override
                        public void closeWorkerLocal(@Nullable NativeSpilledWorkerLocal local) {
                            if (local == null) {
                                return;
                            }
                            if (local.colDescAddr != 0L) {
                                Unsafe.free(local.colDescAddr, colDescBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                                local.colDescAddr = 0L;
                            }
                            Misc.free(local.localDirPath);
                        }

                        @Override
                        public NativeSpilledSlot createSlot(int slotIdx, int activePartCap, int workerCount) {
                            final long colDescAddr = idxCount > 0
                                    ? Unsafe.malloc(colDescBytes, MemoryTag.NATIVE_PARALLEL_IMPORT)
                                    : 0L;
                            try {
                                final Path localDirPath = idxCount > 0 ? new Path() : null;
                                return new NativeSpilledSlot(colDescAddr, localDirPath);
                            } catch (Throwable t) {
                                if (colDescAddr != 0L) {
                                    Unsafe.free(colDescAddr, colDescBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                                }
                                throw t;
                            }
                        }

                        @Override
                        public NativeSpilledWorkerLocal createWorkerLocal(int workerSlot) {
                            return new NativeSpilledWorkerLocal();
                        }

                        @Override
                        public boolean onPhaseComplete(
                                NativeSpilledSlot slot,
                                int completedPhase,
                                NativeSpilledWorkerLocal workerLocal,
                                @Nullable ExecutionCircuitBreaker workerBreaker
                        ) {
                            checkWorkerCancelled(workerBreaker, cancelFlagAddr);
                            if (completedPhase == NativeSpilledSlot.PHASE_MATERIALIZE_WRITE) {
                                if (slot.idxBuilder != null) {
                                    CsvNativeDecoder.copyIngestFillSpilledNativeColDescs(
                                            slot.mergerPtr,
                                            slot.colDescAddr,
                                            targetColCount
                                    );
                                    if (idxCount > 1) {
                                        slot.publishPhase(NativeSpilledSlot.PHASE_IDX_PUSH, idxCount);
                                        return true;
                                    }
                                    slot.idxBuilder.pushBatch(slot.rowOffset, slot.chunkRows, slot.colDescAddr, targetColCount);
                                }
                                CsvNativeDecoder.copyIngestCommitSpilledNativeChunk(slot.mergerPtr);
                                slot.rowOffset += slot.chunkRows;
                                return advanceChunk(slot, workerBreaker);
                            }
                            if (completedPhase == NativeSpilledSlot.PHASE_IDX_PUSH) {
                                CsvNativeDecoder.copyIngestCommitSpilledNativeChunk(slot.mergerPtr);
                                slot.rowOffset += slot.chunkRows;
                                return advanceChunk(slot, workerBreaker);
                            }
                            // PHASE_IDX_FINISH complete: close index builder; merger already finished.
                            slot.idxBuilder.close();
                            slot.idxBuilder = null;
                            slot.isIdxFinished = true;
                            slot.partIdx = -1;
                            return false;
                        }

                        @Override
                        public boolean openPartitionInSlot(
                                NativeSpilledSlot slot,
                                int partIdx,
                                NativeSpilledWorkerLocal workerLocal,
                                @Nullable ExecutionCircuitBreaker workerBreaker
                        ) {
                            checkWorkerCancelled(workerBreaker, cancelFlagAddr);
                            slot.partIdx = partIdx;
                            slot.mergerPtr = 0L;
                            slot.idxBuilder = null;
                            slot.isIdxFinished = false;
                            slot.rowOffset = 0L;
                            slot.totalWritten = 0L;
                            slot.chunkRows = 0;

                            final long partTs = Unsafe.getLong(partsAddr + (long) partIdx * 16L);
                            final DirectUtf8Sink dirSink = workPartDirSinks.getQuick(partIdx);
                            slot.mergerPtr = CsvNativeDecoder.copyIngestOpenSpilledNativeMerger(
                                    finalRunSetPtr,
                                    partTs,
                                    dirSink.ptr(),
                                    dirSink.size(),
                                    cancelFlagAddr
                            );
                            if (idxCount > 0) {
                                slot.localDirPath.of(dirSink);
                                slot.idxBuilder = indexFactory.openPartition(slot.localDirPath.$(), false);
                            }
                            return advanceChunk(slot, workerBreaker);
                        }

                        @Override
                        public void runSmallPartitionInline(
                                int partIdx,
                                NativeSpilledWorkerLocal local,
                                @Nullable ExecutionCircuitBreaker workerBreaker
                        ) {
                            checkWorkerCancelled(workerBreaker, cancelFlagAddr);
                            final long partTs = Unsafe.getLong(partsAddr + (long) partIdx * 16L);
                            final DirectUtf8Sink dirSink = workPartDirSinks.getQuick(partIdx);
                            long mergerPtr = 0L;
                            boolean isMergerFinished = false;
                            PartitionIndexStreamBuilder idxBuilder = null;
                            boolean isIdxFinished = false;
                            try {
                                mergerPtr = CsvNativeDecoder.copyIngestOpenSpilledNativeMerger(
                                        finalRunSetPtr,
                                        partTs,
                                        dirSink.ptr(),
                                        dirSink.size(),
                                        cancelFlagAddr
                                );
                                if (indexFactory != null) {
                                    if (local.colDescAddr == 0L) {
                                        local.colDescAddr = Unsafe.malloc(colDescBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                                    }
                                    if (local.localDirPath == null) {
                                        local.localDirPath = new Path();
                                    }
                                    local.localDirPath.of(dirSink);
                                    idxBuilder = indexFactory.openPartition(local.localDirPath.$(), false);
                                }
                                long rowOffset = 0L;
                                int chunkRows;
                                while ((chunkRows = CsvNativeDecoder.copyIngestNextSpilledNativeChunk(mergerPtr, cancelFlagAddr)) > 0) {
                                    for (int c = 0; c < targetColCount; c++) {
                                        checkWorkerCancelled(workerBreaker, cancelFlagAddr);
                                        CsvNativeDecoder.copyIngestMaterializeAndWriteSpilledNativeColumn(mergerPtr, c, cancelFlagAddr);
                                    }
                                    if (idxBuilder != null) {
                                        checkWorkerCancelled(workerBreaker, cancelFlagAddr);
                                        CsvNativeDecoder.copyIngestFillSpilledNativeColDescs(mergerPtr, local.colDescAddr, targetColCount);
                                        idxBuilder.pushBatch(rowOffset, chunkRows, local.colDescAddr, targetColCount);
                                    }
                                    CsvNativeDecoder.copyIngestCommitSpilledNativeChunk(mergerPtr);
                                    rowOffset += chunkRows;
                                }
                                isMergerFinished = true;
                                final long totalWritten = CsvNativeDecoder.copyIngestFinishSpilledNativeMerger(mergerPtr);
                                mergerPtr = 0L;
                                if (idxBuilder != null) {
                                    idxBuilder.finish(totalWritten);
                                    isIdxFinished = true;
                                }
                            } catch (Throwable th) {
                                if (idxBuilder != null && !isIdxFinished) {
                                    idxBuilder.abort();
                                }
                                throw th;
                            } finally {
                                if (idxBuilder != null) {
                                    idxBuilder.close();
                                }
                                if (mergerPtr != 0L && !isMergerFinished) {
                                    CsvNativeDecoder.copyIngestDestroySpilledNativeMerger(mergerPtr);
                                }
                            }
                        }

                        @Override
                        public void runTask(
                                NativeSpilledSlot slot,
                                int phase,
                                int taskIdx,
                                NativeSpilledWorkerLocal workerLocal,
                                @Nullable ExecutionCircuitBreaker workerBreaker
                        ) {
                            if (phase == NativeSpilledSlot.PHASE_MATERIALIZE_WRITE) {
                                CsvNativeDecoder.copyIngestMaterializeAndWriteSpilledNativeColumn(
                                        slot.mergerPtr,
                                        taskIdx,
                                        cancelFlagAddr
                                );
                            } else if (phase == NativeSpilledSlot.PHASE_IDX_PUSH) {
                                slot.idxBuilder.pushBatchForColumn(
                                        taskIdx,
                                        slot.rowOffset,
                                        slot.chunkRows,
                                        slot.colDescAddr,
                                        targetColCount
                                );
                            } else {
                                slot.idxBuilder.finishForColumn(taskIdx, slot.totalWritten);
                            }
                        }

                        private boolean advanceChunk(
                                NativeSpilledSlot slot,
                                @Nullable ExecutionCircuitBreaker workerBreaker
                        ) {
                            checkWorkerCancelled(workerBreaker, cancelFlagAddr);
                            final int chunkRows = CsvNativeDecoder.copyIngestNextSpilledNativeChunk(slot.mergerPtr, cancelFlagAddr);
                            if (chunkRows > 0) {
                                slot.chunkRows = chunkRows;
                                slot.publishPhase(NativeSpilledSlot.PHASE_MATERIALIZE_WRITE, targetColCount);
                                return true;
                            }
                            final long ptr = slot.mergerPtr;
                            slot.mergerPtr = 0L;
                            slot.totalWritten = CsvNativeDecoder.copyIngestFinishSpilledNativeMerger(ptr);
                            if (slot.idxBuilder != null) {
                                if (idxCount > 1) {
                                    slot.publishPhase(NativeSpilledSlot.PHASE_IDX_FINISH, idxCount);
                                    return true;
                                }
                                slot.idxBuilder.finish(slot.totalWritten);
                                slot.idxBuilder.close();
                                slot.idxBuilder = null;
                                slot.isIdxFinished = true;
                            }
                            slot.partIdx = -1;
                            return false;
                        }
                    };

            try {
                ParquetWindowEncodeScheduler.runFlatPartitionScheduler(
                        partCount,
                        partRows,
                        partRawBytes,
                        targetColCount,
                        stage2WorkBudgetBytes,
                        estPerPartBytes,
                        runner,
                        effectiveWorkers,
                        circuitBreaker,
                        cancelFlagAddr,
                        driver
                );
            } catch (CairoException e) {
                rethrowOrCancel(e, circuitBreaker, cancelFlagAddr, CopyImportTask.PHASE_MOVE_PARTITIONS);
            }
        } finally {
            if (runSetPtr != 0) {
                ParquetPartitionSink.nativeDestroySpillRunSet(runSetPtr);
            }
        }
    }

    private static final class NativeInRamSlot extends ParquetWindowEncodeScheduler.FlatSlot {
        static final int PHASE_PERMUTE = 1;
        static final int PHASE_WRITE_AND_INDEX = 2;

        long colDescAddr;
        boolean isPartHeld;
        int partIdx = -1;
        long partRows;
        DirectUtf8Sink workPartDirSink;

        NativeInRamSlot(long colDescAddr) {
            this.colDescAddr = colDescAddr;
        }
    }

    private static final class NativeInRamWorkerLocal {
        final Path workPath;
        long bufInfoAddr;
        long colDescAddr;

        NativeInRamWorkerLocal(Path workPath, long bufInfoAddr) {
            this.workPath = workPath;
            this.bufInfoAddr = bufInfoAddr;
        }
    }

    private static final class NativeSpilledSlot extends ParquetWindowEncodeScheduler.FlatSlot {
        static final int PHASE_IDX_FINISH = 3;
        static final int PHASE_IDX_PUSH = 2;
        static final int PHASE_MATERIALIZE_WRITE = 1;

        final Path localDirPath;
        int chunkRows;
        long colDescAddr;
        PartitionIndexStreamBuilder idxBuilder;
        boolean isIdxFinished;
        long mergerPtr;
        int partIdx = -1;
        long rowOffset;
        long totalWritten;

        NativeSpilledSlot(long colDescAddr, @Nullable Path localDirPath) {
            this.colDescAddr = colDescAddr;
            this.localDirPath = localDirPath;
        }
    }

    private static final class NativeSpilledWorkerLocal {
        long colDescAddr;
        Path localDirPath;
    }

    private static void safeRollback(TableWriter writer) {
        try {
            if (!writer.isDistressed()) {
                writer.rollback();
            }
        } catch (Throwable suppressed) {
            LOG.error().$("could not rollback writer after SIMD COPY error [table=").$(writer.getTableToken())
                    .$(", error=").$(suppressed).I$();
        }
    }

    private static long skipUtf8Bom(long addr, long len) {
        if (len >= 3
                && Unsafe.getByte(addr) == (byte) 0xEF
                && Unsafe.getByte(addr + 1) == (byte) 0xBB
                && Unsafe.getByte(addr + 2) == (byte) 0xBF) {
            return 3;
        }
        return 0;
    }

    private static boolean isSupportedColumnType(int colType) {
        return switch (ColumnType.tagOf(colType)) {
            case ColumnType.BOOLEAN,
                 ColumnType.BYTE,
                 ColumnType.SHORT,
                 ColumnType.CHAR,
                 ColumnType.INT,
                 ColumnType.LONG,
                 ColumnType.FLOAT,
                 ColumnType.DOUBLE,
                 ColumnType.DATE,
                 ColumnType.TIMESTAMP,
                 ColumnType.VARCHAR,
                 ColumnType.STRING,
                 ColumnType.SYMBOL,
                 ColumnType.UUID,
                 ColumnType.IPv4 -> true;
            default -> false;
        };
    }

    private static boolean isSupportedDelimiter(byte delimiter) {
        return delimiter > 0 && delimiter != '\n' && delimiter != '\r' && delimiter != '"';
    }

    private static boolean isValidTimestamp(long ts, boolean isNano) {
        return isNano
                ? Long.compareUnsigned(ts, CommonUtils.MAX_TIMESTAMP) <= 0
                : Long.compareUnsigned(ts, Micros.YEAR_10000) < 0;
    }

    private static byte mapIsoPattern(@Nullable String pattern, @Nullable DateLocale locale) {
        if (pattern == null) {
            return -1;
        }
        if (locale != null && locale != DateLocaleFactory.EN_LOCALE) {
            final String localeName = locale.getName();
            if (!"en".equalsIgnoreCase(localeName) && !"en-US".equalsIgnoreCase(localeName)) {
                return -1;
            }
        }
        return switch (pattern) {
            case "yyyy-MM-ddTHH:mm:ss.SSSUUUz", "yyyy-MM-ddTHH:mm:ss.SSSUUUZ" -> CsvNativeDecoder.TS_FMT_ISO_T_MICROS_Z;
            case "yyyy-MM-ddTHH:mm:ss.SSSUUU" -> CsvNativeDecoder.TS_FMT_ISO_T_MICROS;
            case "yyyy-MM-ddTHH:mm:ss.SSSUUUNNNz", "yyyy-MM-ddTHH:mm:ss.SSSUUUNNNZ" ->
                    CsvNativeDecoder.TS_FMT_ISO_T_NANOS_Z;
            case "yyyy-MM-ddTHH:mm:ss.SSSUUUNNN" -> CsvNativeDecoder.TS_FMT_ISO_T_NANOS;
            case "yyyy-MM-ddTHH:mm:ss.SSSz", "yyyy-MM-ddTHH:mm:ss.SSSZ" -> CsvNativeDecoder.TS_FMT_ISO_T_MILLIS_Z;
            case "yyyy-MM-ddTHH:mm:ss.SSS" -> CsvNativeDecoder.TS_FMT_ISO_T_MILLIS;
            case "yyyy-MM-dd HH:mm:ss" -> CsvNativeDecoder.TS_FMT_ISO_SPACE_SECS;
            case "yyyy-MM-dd HH:mm:ssz", "yyyy-MM-dd HH:mm:ssZ" -> CsvNativeDecoder.TS_FMT_ISO_SPACE_SECS_Z;
            case "yyyy-MM-ddTHH:mm:ss" -> CsvNativeDecoder.TS_FMT_ISO_T_SECS;
            case "yyyy-MM-ddTHH:mm:ssz", "yyyy-MM-ddTHH:mm:ssZ" -> CsvNativeDecoder.TS_FMT_ISO_T_SECS_Z;
            case "yyyy-MM-dd" -> CsvNativeDecoder.TS_FMT_ISO_DATE_ONLY;
            case "yyyy-MM-ddTHH:mm:ss.U+" -> CsvNativeDecoder.TS_FMT_ISO_T_VAR_FRAC_6;
            case "yyyy-MM-ddTHH:mm:ss.U+z", "yyyy-MM-ddTHH:mm:ss.U+Z" -> CsvNativeDecoder.TS_FMT_ISO_T_VAR_FRAC_6_Z;
            case "yyyy-MM-ddTHH:mm:ss.N+" -> CsvNativeDecoder.TS_FMT_ISO_T_VAR_FRAC_9;
            case "yyyy-MM-ddTHH:mm:ss.N+z", "yyyy-MM-ddTHH:mm:ss.N+Z" -> CsvNativeDecoder.TS_FMT_ISO_T_VAR_FRAC_9_Z;
            case "yyyy-MM-dd HH:mm:ss.SSSUUUz", "yyyy-MM-dd HH:mm:ss.SSSUUUZ" ->
                    CsvNativeDecoder.TS_FMT_ISO_SPACE_MICROS_Z;
            case "yyyy-MM-dd HH:mm:ss.SSSUUU" -> CsvNativeDecoder.TS_FMT_ISO_SPACE_MICROS;
            case "yyyy-MM-dd HH:mm:ss.SSSUUUNNNz", "yyyy-MM-dd HH:mm:ss.SSSUUUNNNZ" ->
                    CsvNativeDecoder.TS_FMT_ISO_SPACE_NANOS_Z;
            case "yyyy-MM-dd HH:mm:ss.SSSUUUNNN" -> CsvNativeDecoder.TS_FMT_ISO_SPACE_NANOS;
            case "yyyy-MM-dd HH:mm:ss.SSSz", "yyyy-MM-dd HH:mm:ss.SSSZ" -> CsvNativeDecoder.TS_FMT_ISO_SPACE_MILLIS_Z;
            case "yyyy-MM-dd HH:mm:ss.SSS" -> CsvNativeDecoder.TS_FMT_ISO_SPACE_MILLIS;
            case "yyyy-MM-dd HH:mm:ss.U+" -> CsvNativeDecoder.TS_FMT_ISO_SPACE_VAR_FRAC_6;
            case "yyyy-MM-dd HH:mm:ss.U+z", "yyyy-MM-dd HH:mm:ss.U+Z" -> CsvNativeDecoder.TS_FMT_ISO_SPACE_VAR_FRAC_6_Z;
            case "yyyy-MM-dd HH:mm:ss.N+" -> CsvNativeDecoder.TS_FMT_ISO_SPACE_VAR_FRAC_9;
            case "yyyy-MM-dd HH:mm:ss.N+z", "yyyy-MM-dd HH:mm:ss.N+Z" -> CsvNativeDecoder.TS_FMT_ISO_SPACE_VAR_FRAC_9_Z;
            default -> -1;
        };
    }

    private static byte resolveTsFormatMode(@Nullable TypeAdapter adapter, int targetColType) {
        if (adapter == null || adapter == BadTimestampAdapter.INSTANCE || adapter == BadDateAdapter.INSTANCE) {
            return -1;
        }
        if (adapter instanceof OtherToTimestampAdapter other) {
            final TimestampCompatibleAdapter inner = other.getCompatibleAdapter();
            if (inner instanceof LongAdapter) {
                return CsvNativeDecoder.TS_FMT_RAW_INT64;
            }
            if (inner != null && inner.getClass() == DateAdapter.class) {
                final DateAdapter da = (DateAdapter) inner;
                return mapIsoPattern(da.getPattern(), da.getLocale());
            }
            return -1;
        }
        if (adapter instanceof LongAdapter && ColumnType.tagOf(targetColType) == ColumnType.TIMESTAMP) {
            return CsvNativeDecoder.TS_FMT_RAW_INT64;
        }
        if (adapter.getClass() == TimestampAdapter.class) {
            final TimestampAdapter ta = (TimestampAdapter) adapter;
            return mapIsoPattern(ta.getPattern(), ta.getLocale());
        }
        if (adapter.getClass() == DateAdapter.class && ColumnType.tagOf(targetColType) == ColumnType.DATE) {
            final DateAdapter da = (DateAdapter) adapter;
            return mapIsoPattern(da.getPattern(), da.getLocale());
        }
        return -1;
    }

    private static void throwCancelled(byte phase) throws TextImportException {
        final TextImportException ex = TextImportException.instance(phase, "import cancelled [phase=")
                .put(CopyImportTask.getPhaseName(phase))
                .put(", msg=`cancelled`]");
        ex.setCancelled(true);
        throw ex;
    }

    private static void throwStructuredPartitionedError(
            ParallelCsvFileImporter importer,
            int tsColType,
            long fileLength,
            long errorKind,
            long errorLine,
            long errorOffset,
            long errorFileCol
    ) throws TextImportException {
        if (errorKind == CsvNativeDecoder.COPY_ERR_CANCELLED) {
            throwCancelled(CopyImportTask.PHASE_INDEXING);
        }
        if (errorKind == CsvNativeDecoder.COPY_ERR_IO) {
            throw TextImportException.instance(
                    CopyImportTask.PHASE_BOUNDARY_CHECK,
                    "could not read import file (file may have been truncated or modified concurrently) [offset="
            ).put(errorOffset).put(", expected=").put(fileLength).put(']');
        }
        if (errorKind == CsvNativeDecoder.COPY_ERR_INTERNAL) {
            throw CairoException.nonCritical()
                    .put("internal SIMD CSV ingest failure [line=").put(errorLine)
                    .put(", column=").put(errorFileCol).put(']');
        }
        if (errorKind == CsvNativeDecoder.COPY_ERR_TS_PARSE) {
            throw TextImportException.instance(
                    CopyImportTask.PHASE_INDEXING,
                    "import failed [phase=indexing, msg=`could not parse timestamp [line="
            ).put(errorLine).put(", column=").put(errorFileCol).put("]`]");
        }
        if (errorKind == CsvNativeDecoder.COPY_ERR_TS_OOB) {
            CharSequence boundsMsg = "timestamp out of range";
            try {
                ColumnType.getTimestampDriver(tsColType).validateBounds(-1L);
            } catch (CairoException ce) {
                boundsMsg = ce.getFlyweightMessage();
            }
            throw TextImportException.instance(
                    CopyImportTask.PHASE_INDEXING,
                    "import failed [phase=indexing, msg=`designated timestamp out of bounds [line="
            ).put(errorLine).put(", column=").put(errorFileCol).put(", msg=").put(boundsMsg).put("]`]");
        }
        // Non-timestamp column or syntax error: close indexing cleanly and report partition_import.
        importer.runSimdPhaseEpilogue(CopyImportTask.PHASE_INDEXING, 0);
        importer.runSimdPhasePrologue(CopyImportTask.PHASE_PARTITION_IMPORT);
        throw TextImportException.instance(
                CopyImportTask.PHASE_PARTITION_IMPORT,
                "import failed [phase=partition_import, msg=`bad syntax [line offset="
        ).put(errorOffset).put(",column=").put(errorFileCol).put("]`]");
    }

    private static long writeSerialTableBatch(
            TableWriter tableWriter,
            long outDescAddr,
            int numProj,
            IntList projTargetCols,
            IntList projColTypes,
            IntList omittedTargetCols,
            int designatedTsProjIdx,
            int targetTsIdx,
            boolean isNanoTs,
            boolean isSkipRow,
            int rows,
            DirectUtf8String utf8View,
            StringSink strSink,
            DirectString directStr
    ) {
        long skipped = 0;
        int offset = 0;
        while (offset < rows) {
            final int run = tableWriter.isColumnarAppendSupported()
                    ? appendSerialTableColumnarRun(
                    tableWriter,
                    outDescAddr,
                    offset,
                    rows - offset,
                    numProj,
                    projTargetCols,
                    projColTypes,
                    omittedTargetCols,
                    designatedTsProjIdx,
                    targetTsIdx,
                    isNanoTs,
                    utf8View,
                    strSink
            )
                    : 0;
            if (run > 0) {
                offset += run;
            } else {
                if (!writeSerialSingleRow(
                        tableWriter,
                        outDescAddr,
                        offset,
                        numProj,
                        projTargetCols,
                        projColTypes,
                        designatedTsProjIdx,
                        isSkipRow,
                        utf8View,
                        strSink,
                        directStr
                )) {
                    skipped++;
                }
                offset++;
            }
        }
        return skipped;
    }

    private static int appendSerialTableColumnarRun(
            TableWriter writer,
            long outDescAddr,
            int rowOffset,
            int maxRows,
            int numProj,
            IntList projTargetCols,
            IntList projColTypes,
            IntList omittedTargetCols,
            int designatedTsProjIdx,
            int targetTsIdx,
            boolean isNanoTs,
            DirectUtf8String utf8View,
            StringSink strSink
    ) {
        final int runLen;
        final long runMaxTs;
        if (writer.isColumnarTimestamped()) {
            final long tsBase = Unsafe.getLong(outDescAddr + (10L + 4L * designatedTsProjIdx) * Long.BYTES);
            final long firstTs = Unsafe.getLong(tsBase + ((long) rowOffset << 3));
            if (!isValidTimestamp(firstTs, isNanoTs) || firstTs < writer.getColumnarMaxTimestamp()) {
                return 0;
            }
            final long partHi;
            if (!writer.isColumnarPartitionOpen() || firstTs > writer.getColumnarPartitionHi()) {
                partHi = writer.openOrSwitchColumnarPartition(firstTs);
                if (partHi == Long.MIN_VALUE) {
                    return 0;
                }
            } else {
                partHi = writer.getColumnarPartitionHi();
            }
            int len = 1;
            long prevTs = firstTs;
            for (; len < maxRows; len++) {
                final long ts = Unsafe.getLong(tsBase + ((long) (rowOffset + len) << 3));
                if (!isValidTimestamp(ts, isNanoTs) || ts < prevTs || ts > partHi) {
                    break;
                }
                prevTs = ts;
            }
            runLen = len;
            runMaxTs = prevTs;
        } else {
            runLen = maxRows;
            runMaxTs = 0L;
        }

        final long savedTransientRowCount = writer.beginColumnarAppend();
        try {
            if (writer.isColumnarTimestamped()) {
                final long tsBase = Unsafe.getLong(outDescAddr + (10L + 4L * designatedTsProjIdx) * Long.BYTES);
                writer.getColumnarPrimary(targetTsIdx).putBlockOfBytes(tsBase + ((long) rowOffset << 3), (long) runLen << 3);
            }
            for (int p = 0; p < numProj; p++) {
                if (p == designatedTsProjIdx) {
                    continue;
                }
                final int dstCol = projTargetCols.getQuick(p);
                final int colType = projColTypes.getQuick(p);
                final long colBase = outDescAddr + (10L + 4L * p) * Long.BYTES;
                final long dataPtr = Unsafe.getLong(colBase);
                final long auxPtr = Unsafe.getLong(colBase + 16);

                switch (ColumnType.tagOf(colType)) {
                    case ColumnType.SYMBOL -> {
                        final MemoryMA dst = writer.getColumnarPrimary(dstCol);
                        boolean hasNull = false;
                        for (int i = 0; i < runLen; i++) {
                            final long entry = auxPtr + ((long) (rowOffset + i) << 4);
                            final long hdr = Unsafe.getLong(entry);
                            if ((hdr & 4L) != 0) {
                                dst.putInt(SymbolTable.VALUE_IS_NULL);
                                hasNull = true;
                            } else {
                                final long len = hdr >>> 4;
                                final long ptr = Unsafe.getLong(entry + 8);
                                strSink.clear();
                                utf8View.of(ptr, ptr + len);
                                if (!Utf8s.utf8ToUtf16(utf8View, strSink)) {
                                    throw CairoException.nonCritical().put("invalid UTF-8 in symbol value");
                                }
                                dst.putInt(writer.putColumnarSymbol(dstCol, strSink));
                            }
                        }
                        if (hasNull) {
                            writer.markColumnarSymbolNull(dstCol);
                        }
                    }
                    case ColumnType.VARCHAR -> writeVarcharSliceColumn(
                            writer.getColumnarSecondary(dstCol),
                            writer.getColumnarPrimary(dstCol),
                            auxPtr,
                            rowOffset,
                            runLen,
                            utf8View
                    );
                    case ColumnType.STRING -> writeDenseStringColumn(
                            writer.getColumnarSecondary(dstCol),
                            writer.getColumnarPrimary(dstCol),
                            dataPtr,
                            auxPtr,
                            rowOffset,
                            runLen
                    );
                    default -> {
                        final int shift = ColumnType.pow2SizeOf(colType);
                        writer.getColumnarPrimary(dstCol).putBlockOfBytes(
                                dataPtr + ((long) rowOffset << shift),
                                (long) runLen << shift
                        );
                    }
                }
            }
            for (int i = 0, n = omittedTargetCols.size(); i < n; i++) {
                writer.appendColumnarNulls(omittedTargetCols.getQuick(i), runLen);
            }
            writer.commitColumnarAppend(runLen, runMaxTs);
            return runLen;
        } catch (Throwable failure) {
            writer.cancelColumnarAppend(savedTransientRowCount);
            writer.handleColumnarFailure(failure);
            throw failure;
        }
    }

    private static void writeVarcharSliceColumn(
            MemoryMA dstAux,
            MemoryMA dstData,
            long srcAuxPtr,
            int rowOffset,
            int runLen,
            DirectUtf8String utf8View
    ) {
        for (int i = 0; i < runLen; i++) {
            final long entry = srcAuxPtr + ((long) (rowOffset + i) << 4);
            final long hdr = Unsafe.getLong(entry);
            if ((hdr & 4L) != 0) {
                VarcharTypeDriver.appendValue(dstAux, dstData, null);
            } else {
                final long len = hdr >>> 4;
                final boolean isAscii = (hdr & 2L) != 0;
                final long ptr = Unsafe.getLong(entry + 8);
                utf8View.of(ptr, ptr + len, isAscii);
                VarcharTypeDriver.appendValue(dstAux, dstData, utf8View);
            }
        }
    }

    private static void writeDenseStringColumn(
            MemoryMA dstAux,
            MemoryMA dstData,
            long srcDataPtr,
            long srcAuxPtr,
            int rowOffset,
            int runLen
    ) {
        final long srcDataStart = Unsafe.getLong(srcAuxPtr + ((long) rowOffset << 3));
        final long srcDataEnd = Unsafe.getLong(srcAuxPtr + ((long) (rowOffset + runLen) << 3));
        final long srcDataBytes = srcDataEnd - srcDataStart;
        final long dstDataBase = dstData.getAppendOffset();
        if (srcDataBytes > 0) {
            dstData.putBlockOfBytes(srcDataPtr + srcDataStart, srcDataBytes);
        }
        final long shift = dstDataBase - srcDataStart;
        final long auxBytes = (long) runLen << 3;
        final long srcAuxBase = srcAuxPtr + ((long) (rowOffset + 1) << 3);
        if (shift == 0) {
            dstAux.putBlockOfBytes(srcAuxBase, auxBytes);
        } else if (auxBytes < dstAux.getAppendAddressSize()) {
            final long dstPtr = dstAux.getAppendAddress();
            for (int i = 0; i < runLen; i++) {
                Unsafe.putLong(dstPtr + ((long) i << 3), Unsafe.getLong(srcAuxBase + ((long) i << 3)) + shift);
            }
            dstAux.skip(auxBytes);
        } else {
            for (int i = 0; i < runLen; i++) {
                dstAux.putLong(Unsafe.getLong(srcAuxBase + ((long) i << 3)) + shift);
            }
        }
    }

    private static void writeNativeBufferViaFf(
            FilesFacade ff,
            Path filePath,
            long ptr,
            long byteLen,
            int fileOpenOpts
    ) {
        final long colFd = TableUtils.openRWFresh(ff, filePath.$(), LOG, fileOpenOpts);
        try {
            long offset = 0;
            while (offset < byteLen) {
                final long written = ff.write(colFd, ptr + offset, byteLen - offset, offset);
                if (written <= 0) {
                    throw CairoException.critical(ff.errno())
                            .put("could not write native column file [path='").put(filePath)
                            .put("', offset=").put(offset)
                            .put(", remaining=").put(byteLen - offset).put(']');
                }
                offset += written;
            }
        } finally {
            ff.close(colFd);
        }
    }

    private static boolean writeSerialSingleRow(
            TableWriterAPI writer,
            long outDescAddr,
            int rowIdx,
            int numProj,
            IntList projTargetCols,
            IntList projColTypes,
            int designatedTsProjIdx,
            boolean isSkipRow,
            DirectUtf8String utf8View,
            StringSink strSink,
            DirectString directStr
    ) {
        final TableWriter.Row row;
        if (designatedTsProjIdx >= 0) {
            final long tsBase = Unsafe.getLong(outDescAddr + (10L + 4L * designatedTsProjIdx) * Long.BYTES);
            try {
                row = writer.newRow(Unsafe.getLong(tsBase + ((long) rowIdx << 3)));
            } catch (CairoException e) {
                if (isSkipRow) {
                    return false;
                }
                if (writer instanceof TableWriter tw) {
                    safeRollback(tw);
                } else {
                    writer.rollback();
                }
                throw e;
            }
        } else {
            row = writer.newRow();
        }
        for (int p = 0; p < numProj; p++) {
            if (p == designatedTsProjIdx) {
                continue;
            }
            final int dstCol = projTargetCols.getQuick(p);
            final int colType = projColTypes.getQuick(p);
            final long colBase = outDescAddr + (10L + 4L * p) * Long.BYTES;
            final long dataPtr = Unsafe.getLong(colBase);
            final long auxPtr = Unsafe.getLong(colBase + 16);

            switch (ColumnType.tagOf(colType)) {
                case ColumnType.BOOLEAN -> row.putBool(dstCol, Unsafe.getBool(dataPtr + rowIdx));
                case ColumnType.BYTE -> row.putByte(dstCol, Unsafe.getByte(dataPtr + rowIdx));
                case ColumnType.SHORT -> row.putShort(dstCol, Unsafe.getShort(dataPtr + ((long) rowIdx << 1)));
                case ColumnType.CHAR -> row.putChar(dstCol, Unsafe.getChar(dataPtr + ((long) rowIdx << 1)));
                case ColumnType.INT -> row.putInt(dstCol, Unsafe.getInt(dataPtr + ((long) rowIdx << 2)));
                case ColumnType.LONG -> row.putLong(dstCol, Unsafe.getLong(dataPtr + ((long) rowIdx << 3)));
                case ColumnType.DATE -> row.putDate(dstCol, Unsafe.getLong(dataPtr + ((long) rowIdx << 3)));
                case ColumnType.TIMESTAMP -> row.putTimestamp(dstCol, Unsafe.getLong(dataPtr + ((long) rowIdx << 3)));
                case ColumnType.FLOAT -> row.putFloat(dstCol, Unsafe.getFloat(dataPtr + ((long) rowIdx << 2)));
                case ColumnType.DOUBLE -> row.putDouble(dstCol, Unsafe.getDouble(dataPtr + ((long) rowIdx << 3)));
                case ColumnType.IPv4 -> row.putIPv4(dstCol, Unsafe.getInt(dataPtr + ((long) rowIdx << 2)));
                case ColumnType.UUID -> {
                    final long addr = dataPtr + ((long) rowIdx << 4);
                    row.putLong128(dstCol, Unsafe.getLong(addr), Unsafe.getLong(addr + 8));
                }
                case ColumnType.VARCHAR -> {
                    final long entry = auxPtr + ((long) rowIdx << 4);
                    final long hdr = Unsafe.getLong(entry);
                    if ((hdr & 4L) != 0) {
                        row.putVarchar(dstCol, (DirectUtf8String) null);
                    } else {
                        final long len = hdr >>> 4;
                        final boolean isAscii = (hdr & 2L) != 0;
                        final long ptr = Unsafe.getLong(entry + 8);
                        utf8View.of(ptr, ptr + len, isAscii);
                        row.putVarchar(dstCol, utf8View);
                    }
                }
                case ColumnType.STRING -> {
                    final long off = Unsafe.getLong(auxPtr + ((long) rowIdx << 3));
                    final long cellPtr = dataPtr + off;
                    final int charLen = Unsafe.getInt(cellPtr);
                    if (charLen == TableUtils.NULL_LEN) {
                        row.putStr(dstCol, (CharSequence) null);
                    } else {
                        directStr.of(cellPtr + Integer.BYTES, cellPtr + Integer.BYTES + ((long) charLen << 1));
                        row.putStr(dstCol, directStr);
                    }
                }
                case ColumnType.SYMBOL -> {
                    final long entry = auxPtr + ((long) rowIdx << 4);
                    final long hdr = Unsafe.getLong(entry);
                    if ((hdr & 4L) != 0) {
                        row.putSym(dstCol, (CharSequence) null);
                    } else {
                        final long len = hdr >>> 4;
                        final long ptr = Unsafe.getLong(entry + 8);
                        strSink.clear();
                        utf8View.of(ptr, ptr + len);
                        if (!Utf8s.utf8ToUtf16(utf8View, strSink)) {
                            throw CairoException.nonCritical().put("invalid UTF-8 in symbol value");
                        }
                        row.putSym(dstCol, strSink);
                    }
                }
                default -> throw CairoException.nonCritical()
                        .put("unsupported serial SIMD CSV column type [type=").put(ColumnType.nameOf(colType)).put(']');
            }
        }
        row.append();
        return true;
    }
}
