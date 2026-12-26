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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.vm.NullMemoryCMR;
import io.questdb.cairo.vm.Vm;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.join.FrozenHashJoinBuild;
import io.questdb.griffin.engine.join.HashJoinPayloadSource;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.DirectByteSequenceView;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rows;
import io.questdb.std.Unsafe;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.StableStringSource;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.Arrays;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;
import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_DESC;

/**
 * The page frames of a fused hash join's build input for one execution, and the payload source
 * that probes read through them. The owner opens the build scan's page frame cursor, walks its
 * frames into an address cache and builds from them; a build row's id is its frame index and
 * its row within that frame, {@link Rows#toRowID(int, long)}. The cursor stays open until
 * {@link #clear()}, because probes read payload columns and resolve SYMBOL payloads through it.
 * <p>
 * Every probe reads through a {@link Reader} of its own, positioned at one build row at a time.
 * Matches land on build rows in no particular order, so consecutive matches often sit in
 * different frames, and a reader cannot afford to rebind a record per match. The owner therefore
 * lays out the page address of every payload column of every native frame in one flat table, once
 * per execution, with the aux page address and both page sizes of a STRING, VARCHAR, BINARY or
 * ARRAY column, and every reader's fixed-size, SYMBOL and var-size getters read through it,
 * returning the nulls a page frame record returns for a column the frame lacks. A Parquet frame,
 * and a getter without such a path, a wide decimal or a LONG256 read where it lives, reads through
 * the reader's own page frame memory pool and record over the shared, read-only address cache.
 * That pool decodes the payload columns of a Parquet frame alone:
 * no reader reads another column of the build scan, such as a key, which the key table holds, or a
 * column that only the build's own filters read. Every reader of the execution decodes and caches
 * the row groups that its own matches land on, so the readers share the configured Parquet decode
 * cache budget, see {@link #HashJoinBuildFrames(CairoConfiguration, IntList, RecordMetadata, int)},
 * and a reader whose matches alternate between more row groups than its share holds decodes them
 * again. A parallel hash join's output reader, which reads the payload of every joined row, takes
 * the whole budget instead, as the serial hash join's reader of its build does; see
 * {@link #setOutputReaders(boolean)}. To spare the readers that cost, the owner copies a payload that fits the copy whenever
 * the build's Parquet frames decode past a reader's share, see
 * {@link #isReaderCacheExceeded(long)}, for a probe whose matches can land on as many of those
 * frames as the copy decodes, and otherwise when the probe repays the copy; see
 * {@code HashJoinBuildStage.maybeCopyPayload()}. A payload that the copy cannot hold keeps
 * that cost.
 * <p>
 * Reading a column where it lives costs a cache line per payload column per match, which a probe
 * that matches every build row many times pays over and over. For such a build the owner calls
 * {@link #copyPayload(FrozenHashJoinBuild, SqlExecutionCircuitBreaker)} before the probes run: one
 * forward pass over the build rows copies their payload columns, row after row in build order,
 * into a block of fixed-size rows, and every reader then reads the copied row that the match's
 * ordinal names. The pass reads each frame once, so it decodes the payload columns of each Parquet
 * row group once as well. A parallel build keeps each hash partition's rows in one region of the
 * heap, or each frame's rows grouped by hash bucket, so its rows are not in build order; its copy
 * runs one task per frame instead, each copying the rows its frame kept through a copy reader of
 * its thread, see {@link #beginCopy}. Only fixed-size payload columns copy; a build with any other
 * payload column keeps reading where the columns live.
 */
public final class HashJoinBuildFrames implements HashJoinPayloadSource, Mutable, QuietCloseable {
    // The copy pass checks the breaker once per this many rows; a power of two.
    private static final int COPY_ROWS_PER_CHECK = 64 * 1024;
    // The source of the strings that a reader reads from a native frame, whose pages stay mapped
    // until the execution ends.
    private static final StableStringSource STABLE = () -> true;
    private final PageFrameAddressCache addressCache = new PageFrameAddressCache();
    private final CairoConfiguration configuration;
    // Byte offset of each payload column within a copied row; empty when the payload cannot be copied.
    private final int[] copyOffsets;
    // Bytes of one copied row; zero when the payload cannot be copied.
    private final int copyRowSize;
    // One reader per thread of a copy, kept across executions; see beginCopy().
    private final ObjList<Reader> copyReaders = new ObjList<>();
    // Bytes a row that a reader decodes a Parquet frame to: the size of every payload column, which
    // the planner admits as fixed-size alone; see isReaderCacheExceeded().
    private final int decodedRowSize;
    private final LongList frameRowCounts = new LongList();
    // True when a payload column is a STRING, VARCHAR, BINARY or ARRAY, whose native reads need the
    // aux page and both page sizes as well; see payloadAuxAddresses.
    private final boolean hasVarSizePayload;
    // Page address of payload column c of native frame f at f * payloadColumns.length + c; zero for a
    // column the frame lacks, and for every column of a Parquet frame, which the readers decode.
    private final LongList payloadAddresses = new LongList();
    // For a payload with a var-size column, laid out as payloadAddresses: the aux page address and
    // the sizes of both pages of each column of each native frame, zero for a fixed-size column, a
    // column the frame lacks and a Parquet frame; empty for a payload of fixed-size columns alone.
    private final LongList payloadAuxAddresses = new LongList();
    private final LongList payloadAuxSizes = new LongList();
    private final LongList payloadSizes = new LongList();
    // The build scan columns of the payload, the only columns of a Parquet frame that a reader's pool
    // decodes; every pool reads it, and none changes it.
    private final IntHashSet payloadColumnSet = new IntHashSet();
    // Build scan column of each payload column, in payload order.
    private final int[] payloadColumns;
    private final boolean[] payloadSymbols;
    // Column type tag of each payload column, in payload order.
    private final int[] payloadTypes;
    // Build scan columns that probe readers decode from Parquet frames; equal to payloadColumnSet
    // when no narrower probe projection was provided.
    private final IntHashSet probeColumnSet;
    // Per-payload-column decode mask for narrowed probe readers, or null when probe readers decode
    // every payload column.
    @Nullable
    private final boolean[] probeDecodedPayload;
    // Bytes a row that a worker probe reader decodes a Parquet frame to: the size of the distinct
    // fixed-size columns in probeColumnSet, zero when probe readers decode no build column.
    private final int probeDecodedRowSize;
    // The most probe readers that one execution reads through, which share the Parquet decode cache budget.
    private final int readerCount;
    // The copied payload of this execution, or zero while readers read the columns where they live.
    // The owner writes it before the probes are dispatched, which publishes it to their workers.
    private long copyAddress;
    private long copyCapacity;
    // The rows of the copy, which a reader's positioning asserts its locators against.
    private long copyRowCount;
    private PageFrameCursor frameCursor;
    // True while the readers that newReader() creates read a parallel hash join's output, which take
    // the whole Parquet decode cache budget; see setOutputReaders().
    private boolean isOutputReaders;
    // The bits of a locator that hold the row within its frame, as many as the largest frame of the
    // execution needs; the frame index takes the bits above them. See Reader.locator().
    private int locatorRowBits;
    @Nullable
    private MemoryTracker memoryTracker;
    // The copy that copyRows() fills until publishCopy() hands it to the readers; zero otherwise.
    private long pendingCopyAddress;
    private long pendingCopySize;
    private long rowCount;

    /**
     * Frames of a build that stages no key, read through one probe reader per execution.
     */
    public HashJoinBuildFrames(CairoConfiguration configuration, IntList payloadColumns, RecordMetadata buildMetadata) {
        this(configuration, payloadColumns, buildMetadata, 1);
    }

    /**
     * Frames whose probe readers, at most {@code readerCount} of them per execution, share the
     * configured Parquet decode cache budget. A reader caches the Parquet row groups it decodes for
     * the whole execution, and the matches of every reader land on any row group, so a full budget
     * per reader would let an execution hold the decoded build once per reader. Each reader takes an
     * even share of the budget instead, but no less than a quarter of it, the budget of a page frame
     * cursor that walks its frames in order: the readers of an execution hold at most
     * max(budget, readerCount * budget / 4) between them, and a reader whose matches land on more
     * row groups than its share holds decodes them again, see {@link #isReaderCacheExceeded(long)}.
     * The copy readers walk the build's frames in order, and keep the configured budget, and so does
     * a parallel hash join's output reader, one of the {@code readerCount}; see
     * {@link #setOutputReaders(boolean)}.
     */
    public HashJoinBuildFrames(
            CairoConfiguration configuration,
            IntList payloadColumns,
            RecordMetadata buildMetadata,
            int readerCount
    ) {
        this(configuration, payloadColumns, buildMetadata, readerCount, null);
    }

    /**
     * Frames whose probe readers, at most {@code readerCount} of them per execution, share the
     * configured Parquet decode cache budget and decode only {@code probeColumnSet} from Parquet
     * frames (a subset of {@code payloadColumns}, or all payload columns when null), while copy
     * readers and parallel hash join output readers decode every column of {@code payloadColumns}.
     */
    public HashJoinBuildFrames(
            CairoConfiguration configuration,
            IntList payloadColumns,
            RecordMetadata buildMetadata,
            int readerCount,
            @Nullable IntHashSet probeColumnSet
    ) {
        assert readerCount > 0;
        this.configuration = configuration;
        this.readerCount = readerCount;
        final int n = payloadColumns.size();
        this.payloadColumns = new int[n];
        this.payloadSymbols = new boolean[n];
        this.payloadTypes = new int[n];
        final int[] offsets = new int[n];
        boolean isCopyable = n > 0;
        boolean hasVarSizePayload = false;
        int decodedRowSize = 0;
        int offset = 0;
        int rowAlignment = 1;
        for (int i = 0; i < n; i++) {
            final int column = payloadColumns.getQuick(i);
            final int columnType = buildMetadata.getColumnType(column);
            final int type = ColumnType.tagOf(columnType);
            this.payloadColumns[i] = column;
            this.payloadSymbols[i] = type == ColumnType.SYMBOL;
            this.payloadTypes[i] = type;
            if (payloadColumnSet.add(column)) {
                decodedRowSize += Math.max(ColumnType.sizeOf(columnType), 0);
            }
            hasVarSizePayload |= isVarSize(type);
            final int size = getCopySize(type);
            if (size < 0) {
                isCopyable = false;
            } else {
                // A wider value is a run of longs, so eight bytes is its natural alignment.
                final int alignment = Math.min(size, Long.BYTES);
                offset = (offset + alignment - 1) & -alignment;
                offsets[i] = offset;
                offset += size;
                rowAlignment = Math.max(rowAlignment, alignment);
            }
        }
        if (probeColumnSet == null) {
            this.probeColumnSet = payloadColumnSet;
            this.probeDecodedPayload = null;
            this.probeDecodedRowSize = decodedRowSize;
        } else {
            int probeDecodedRowSize = 0;
            this.probeColumnSet = new IntHashSet();
            for (int i = 0, m = probeColumnSet.size(); i < m; i++) {
                final int column = probeColumnSet.get(i);
                assert payloadColumnSet.contains(column);
                this.probeColumnSet.add(column);
                probeDecodedRowSize += Math.max(ColumnType.sizeOf(buildMetadata.getColumnType(column)), 0);
            }
            boolean[] decoded = null;
            for (int i = 0; i < n; i++) {
                if (!this.probeColumnSet.contains(this.payloadColumns[i])) {
                    if (decoded == null) {
                        decoded = new boolean[n];
                        Arrays.fill(decoded, 0, i, true);
                    }
                } else if (decoded != null) {
                    decoded[i] = true;
                }
            }
            this.probeDecodedPayload = decoded;
            this.probeDecodedRowSize = probeDecodedRowSize;
        }
        this.copyOffsets = isCopyable ? offsets : new int[0];
        this.copyRowSize = isCopyable ? (offset + rowAlignment - 1) & -rowAlignment : 0;
        this.decodedRowSize = decodedRowSize;
        this.hasVarSizePayload = hasVarSizePayload;
    }

    /**
     * Releases decoded Parquet row-group buffers cached by a reader of these frames when a
     * deferred payload copy supersedes direct Parquet reads.
     */
    static void clearDecodedCache(HashJoinPayloadSource.Reader reader) {
        final Reader r = (Reader) reader;
        r.recordFrameIndex = -1;
        r.pool.clear();
    }

    /**
     * True when the scan knows, before it reads a frame, that it has no rows: it says so itself, see
     * {@link PageFrameCursor#isKnownEmpty()}, or it sizes itself at no rows, as the record cursor
     * over a serial join's input does, see {@link PageFrameRecordCursorImpl#isKnownEmpty()}. A scan
     * that may serve custom frames is not asked for its size, which may read a catalog.
     */
    static boolean isKnownEmpty(PageFrameCursor cursor) {
        return cursor.isKnownEmpty() || !cursor.hasCustomFrames() && cursor.size() == 0;
    }

    /**
     * The times that a reader bound its page frame record to another frame, for a read that the
     * reader's address table cannot serve: a read of a Parquet frame, or of a wide decimal or a
     * LONG256 that the reader does not copy. Every other read of a native frame, var-size columns
     * included, goes through the table, so a test reads it to see that it binds none for them.
     */
    @TestOnly
    public static long getRecordBindCount(HashJoinPayloadSource.Reader reader) {
        return ((Reader) reader).recordBindCount;
    }

    /**
     * The bytes of decoded Parquet row groups that a reader's cache holds now.
     */
    @TestOnly
    public static long getReaderCachedBytes(HashJoinPayloadSource.Reader reader) {
        return ((Reader) reader).pool.getCachedBytes();
    }

    /**
     * The bytes of the Parquet decode cache that a reader caches decoded row groups in: a probe
     * reader's share of the configured budget, see {@link #getReaderCacheSize()}, or, for an output
     * reader, the whole budget; see {@link #setOutputReaders(boolean)}.
     */
    @TestOnly
    public static long getReaderCacheSize(HashJoinPayloadSource.Reader reader) {
        return ((Reader) reader).cacheSize;
    }

    /**
     * The Parquet frames that a reader decoded since the execution bound it: a frame counts once for
     * each time the reader decodes it, again after its cache evicted it, and not for a match that its
     * cache serves. A copy decodes nothing through the probes' readers.
     */
    @TestOnly
    public static long getReaderFrameDecodeCount(HashJoinPayloadSource.Reader reader) {
        return ((Reader) reader).pool.getRecordFrameDecodeCount();
    }

    /**
     * The build-scan frame columns that a reader's pool decodes from Parquet frames: the probe
     * projection for a probe reader, or all payload columns for an output or copy reader.
     */
    @TestOnly
    public static IntHashSet getReaderProjection(HashJoinPayloadSource.Reader reader) {
        return ((Reader) reader).decodeColumns;
    }

    /**
     * True when the reader checks a per-payload-column decode mask rather than decoding every
     * payload column.
     */
    @TestOnly
    public static boolean hasReaderDecodeMask(HashJoinPayloadSource.Reader reader) {
        return ((Reader) reader).decodedPayload != null;
    }

    /**
     * Bytes of one copied row with these payload column types, or zero when a type cannot be copied,
     * so that the owner can bound a copy before it allocates one.
     */
    public int getCopyRowSize() {
        return copyRowSize;
    }

    /**
     * Allocates the copy of a frozen build's payload columns and binds as many copy readers, one
     * per thread that will copy, for {@link #copyRows} to fill the copy on those threads. Readers
     * of the execution keep reading the columns where they live until {@link #publishCopy()}. Call
     * it on the owner, after the build froze and before any probe of the execution runs, and only
     * for a build with rows whose payload can be copied, see {@link #getCopyRowSize()}. The copy is
     * charged to the execution's memory tracker; {@link #clear()} releases it, which the caller's
     * failure path runs.
     */
    public void beginCopy(FrozenHashJoinBuild build, int copyReaderCount, SqlExecutionCircuitBreaker circuitBreaker) {
        assert copyRowSize > 0 && copyAddress == 0 && pendingCopyAddress == 0 && frameCursor != null && copyReaderCount > 0;
        final long rowCount = build.getRowCount();
        assert rowCount > 0;
        if (rowCount > (Long.MAX_VALUE - copyRowSize) / copyRowSize) {
            throw CairoException.nonCritical().put("hash join payload copy overflow");
        }
        final long size = rowCount * copyRowSize;
        circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
        while (copyReaders.size() < copyReaderCount) {
            // A copy reader walks its frames in order, and the MONOTONIC hint caps its cache at four
            // row groups and a quarter of its budget, so it keeps the configured budget rather than
            // a probe reader's share.
            copyReaders.add(new Reader(configuration.getSqlParquetCacheMemorySize(), payloadColumnSet, null));
        }
        pendingCopyAddress = Unsafe.malloc(size, MemoryTag.NATIVE_JOIN_MAP, memoryTracker);
        pendingCopySize = size;
        for (int i = 0; i < copyReaderCount; i++) {
            // A copying thread reads its rows in build order, so a Parquet row group decodes once.
            copyReaders.getQuick(i).reopen(ParquetDecodeHint.MONOTONIC);
        }
    }

    /**
     * Closes the execution's frame cursor. Only call once every probe and reader of the execution is closed.
     */
    @Override
    public void clear() {
        Throwable failure = Misc.freeObjListAndKeepObjectsBestEffort(null, copyReaders);
        if (copyAddress != 0) {
            copyAddress = Unsafe.free(copyAddress, copyCapacity, MemoryTag.NATIVE_JOIN_MAP, memoryTracker);
            copyCapacity = 0;
            copyRowCount = 0;
        }
        if (pendingCopyAddress != 0) {
            pendingCopyAddress = Unsafe.free(pendingCopyAddress, pendingCopySize, MemoryTag.NATIVE_JOIN_MAP, memoryTracker);
            pendingCopySize = 0;
        }
        failure = Misc.freeBestEffort(failure, frameCursor);
        frameCursor = null;
        failure = Misc.freeBestEffort(failure, addressCache);
        frameRowCounts.clear();
        payloadAddresses.clear();
        payloadAuxAddresses.clear();
        payloadAuxSizes.clear();
        payloadSizes.clear();
        rowCount = 0;
        locatorRowBits = 0;
        memoryTracker = null;
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void close() {
        clear();
        copyReaders.clear();
    }

    /**
     * Copies the payload columns of every row of the frozen build, in build order, and switches
     * every reader of this execution to the copy: a reader that positions after this returns reads
     * the copied row that the match's ordinal names. The owner copies alone here; a parallel copy
     * runs {@link #beginCopy}, {@link #copyRows} and {@link #publishCopy()} instead. The conditions
     * of {@link #beginCopy} apply. On failure the copy is released at once, and the build can be
     * copied again.
     */
    public void copyPayload(FrozenHashJoinBuild build, SqlExecutionCircuitBreaker circuitBreaker) {
        final long rowCount = build.getRowCount();
        if (rowCount < 1) {
            return;
        }
        try {
            beginCopy(build, 1, circuitBreaker);
            copyRows(0, build, 0, rowCount, circuitBreaker);
        } catch (Throwable th) {
            if (pendingCopyAddress != 0) {
                pendingCopyAddress = Unsafe.free(pendingCopyAddress, pendingCopySize, MemoryTag.NATIVE_JOIN_MAP, memoryTracker);
                pendingCopySize = 0;
            }
            // The decoded frames go with the reader; clear() closes it anyway.
            Misc.freeObjListAndKeepObjects(copyReaders);
            throw th;
        }
        publishCopy();
    }

    /**
     * Copies the payload columns of the build rows with ordinals from {@code lo} to {@code hi},
     * exclusive, through the given copy reader, which one thread uses at a time. Any thread may
     * run it between {@link #beginCopy} and {@link #publishCopy()}; the caller's failure path
     * releases the copy through {@link #clear()} once every copying thread has stopped.
     */
    public void copyRows(int reader, FrozenHashJoinBuild build, long lo, long hi, SqlExecutionCircuitBreaker circuitBreaker) {
        assert pendingCopyAddress != 0 && lo >= 0 && hi <= build.getRowCount();
        final Reader copyReader = copyReaders.getQuick(reader);
        long row = pendingCopyAddress + lo * copyRowSize;
        for (long ordinal = lo; ordinal < hi; ordinal++, row += copyRowSize) {
            if ((ordinal & (COPY_ROWS_PER_CHECK - 1)) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            copyReader.positionRowId(build.getRowId(ordinal));
            copyRow(copyReader, row);
        }
    }

    public PageFrameAddressCache getAddressCache() {
        return addressCache;
    }

    /**
     * Bytes of the execution's payload copy, zero without one.
     */
    public long getCopySize() {
        return copyCapacity;
    }

    public int getFrameCount() {
        return frameRowCounts.size();
    }

    public long getFrameRowCount(int frameIndex) {
        return frameRowCounts.getQuick(frameIndex);
    }

    /**
     * Bytes of the Parquet decode cache that each probe reader of an execution caches decoded row
     * groups in: an even share of the configured budget among the readers, but no less than a
     * quarter of it; see {@link #HashJoinBuildFrames(CairoConfiguration, IntList, RecordMetadata, int)}.
     */
    public long getReaderCacheSize() {
        final long cacheSize = configuration.getSqlParquetCacheMemorySize();
        return Math.max(cacheSize / readerCount, cacheSize / 4);
    }

    /**
     * Rows of every frame, before any row filter.
     */
    public long getRowCount() {
        return rowCount;
    }

    /**
     * The id of the build row that a locator of a reader that reads the payload where it lives
     * names, see {@link HashJoinPayloadSource.Reader#locator()}: {@link Rows#toRowID(int, long)} of
     * its frame and its row within the frame.
     */
    @TestOnly
    public long getLocatorRowId(long locator) {
        assert copyAddress == 0;
        return Rows.toRowID((int) (locator >>> locatorRowBits), locator & ((1L << locatorRowBits) - 1));
    }

    /**
     * A bound on the locators that the execution's readers may hand out, see
     * {@link HashJoinPayloadSource.Reader#locator()}: the copy's last ordinal, or, while the readers
     * read the payload where it lives, the frame count shifted past the row bits, less one, since
     * every frame's rows fit the row bits, which the last row of a last frame as large as the largest
     * reaches; -1 for a build scan without frames. A caller that keeps locators in fewer bits than a
     * LONG's checks that this one fits. Call it once the frames are loaded and the copy, if any,
     * published.
     */
    public long getMaxLocator() {
        if (copyAddress != 0) {
            return copyRowCount - 1;
        }
        return ((long) frameRowCounts.size() << locatorRowBits) - 1;
    }

    /**
     * The open frame cursor, which serves the build input's symbol tables.
     */
    public SymbolTableSource getSymbolTableSource() {
        return frameCursor;
    }

    /**
     * True when the open build scan knows that it has no rows, see {@link #isKnownEmpty(PageFrameCursor)}.
     */
    public boolean isKnownEmpty() {
        return isKnownEmpty(frameCursor);
    }

    /**
     * True when a frame that {@link #loadFrames()} walked for the open execution is a Parquet
     * frame. Each probe reader decodes the Parquet row groups that its matches land on into its own
     * share of the decode cache, while a payload copy decodes each row group once.
     */
    public boolean hasDecodedFrames() {
        return addressCache.hasDecodedFrames();
    }

    /**
     * True when Parquet frames of this many rows in all decode past a reader's decode cache: either
     * the columns in {@code probeColumnSet} exceed a probe reader's share
     * ({@link #getReaderCacheSize()}) when worker probe readers decode build columns, or the full
     * payload exceeds the output reader's full budget
     * ({@code cairo.sql.parquet.cache.memory.size}). A reader decodes its columns of a frame for
     * all its rows, and keeps the frames it decoded until they fill its cache, after which it
     * evicts the least recently used one, so a reader whose matches keep moving between more frames
     * than its cache holds decodes them again and again.
     * <p>
     * A reader decodes no other column of the build scan: neither a join key, which the key table
     * holds, nor a column that only the build's own filters read, its scan's WHERE filter and an
     * outer join's ON condition on the build alone, which the build decodes once per frame through
     * pools of its own. The planner admits only fixed-size payload columns, so a frame decodes to the
     * payload's size a row, which the budget counts. A payload column that a type change turned
     * from a var-size type into a fixed-size one after its partition became Parquet decodes from
     * the stored text instead, which this count misses.
     */
    public boolean isReaderCacheExceeded(long parquetFrameRows) {
        final long cacheSize = configuration.getSqlParquetCacheMemorySize();
        if (probeDecodedRowSize > 0 && parquetFrameRows > getReaderCacheSize() / probeDecodedRowSize) {
            return true;
        }
        return parquetFrameRows > cacheSize / Math.max(decodedRowSize, 1);
    }

    /**
     * Walks the frames of the cursor that {@link #open} opened into the address cache, once per
     * execution. The walk opens every partition the build scan reads, so the owner runs it when
     * the build starts rather than when the cursor opens. On failure the caller's cleanup path
     * calls {@link #clear()}.
     */
    public void loadFrames() {
        assert frameCursor != null && frameRowCounts.size() == 0 && rowCount == 0;
        PageFrame frame;
        int frameIndex = 0;
        long maxFrameRows = 1;
        while ((frame = frameCursor.next()) != null) {
            final long frameRows = frame.getPartitionHi() - frame.getPartitionLo();
            frameRowCounts.add(frameRows);
            addressCache.add(frameIndex, frame);
            assert addressCache.getCoveredIndexReader(frameIndex) == null : "hash join build over metadata-only covered frames";
            frameIndex++;
            rowCount += frameRows;
            maxFrameRows = Math.max(maxFrameRows, frameRows);
        }
        locatorRowBits = Long.SIZE - Long.numberOfLeadingZeros(maxFrameRows - 1);
        final DirectLongList pageAddresses = addressCache.getPageAddresses();
        final DirectLongList auxPageAddresses = addressCache.getAuxPageAddresses();
        final DirectLongList pageSizes = addressCache.getPageSizes();
        final DirectLongList auxPageSizes = addressCache.getAuxPageSizes();
        for (int f = 0; f < frameIndex; f++) {
            final boolean isNative = addressCache.getFrameFormat(f) == PartitionFormat.NATIVE
                    && addressCache.getPartitionFrameState(f) == 0;
            final int columnOffset = addressCache.toColumnOffset(f);
            for (int c = 0, n = payloadColumns.length; c < n; c++) {
                final long index = columnOffset + payloadColumns[c];
                payloadAddresses.add(isNative ? pageAddresses.get(index) : 0);
                if (hasVarSizePayload) {
                    final boolean isDirectVarSize = isNative && isVarSize(payloadTypes[c]);
                    payloadAuxAddresses.add(isDirectVarSize ? auxPageAddresses.get(index) : 0);
                    payloadSizes.add(isDirectVarSize ? pageSizes.get(index) : 0);
                    payloadAuxSizes.add(isDirectVarSize ? auxPageSizes.get(index) : 0);
                }
            }
        }
    }

    /**
     * A reader whose cache takes a probe reader's share of the Parquet decode cache budget and
     * decodes {@code probeColumnSet}, see {@link #getReaderCacheSize()}, or, while
     * {@link #setOutputReaders(boolean)} says so, takes the whole budget and decodes
     * {@code payloadColumnSet}.
     */
    @Override
    public HashJoinPayloadSource.Reader newReader() {
        return isOutputReaders
                ? new Reader(configuration.getSqlParquetCacheMemorySize(), payloadColumnSet, null)
                : new Reader(getReaderCacheSize(), probeColumnSet, probeDecodedPayload);
    }

    /**
     * Switches every reader of this execution to the copy that {@link #copyRows} filled, and
     * releases what the copy readers decoded. Call it on the owner once every copying thread has
     * stopped, before the probes run.
     */
    public void publishCopy() {
        assert pendingCopyAddress != 0 && copyAddress == 0;
        // A decoded Parquet frame of the copy has no later use.
        Misc.freeObjListAndKeepObjects(copyReaders);
        copyAddress = pendingCopyAddress;
        copyCapacity = pendingCopySize;
        copyRowCount = pendingCopySize / copyRowSize;
        pendingCopyAddress = 0;
        pendingCopySize = 0;
    }

    /**
     * Makes the readers that {@link #newReader()} creates from here on, until a call with false, the
     * readers of a parallel hash join's output, which take the whole Parquet decode cache budget
     * rather than a probe reader's share of it. The join's consumer positions its output reader on
     * the match of every row it returns, in the probe's order, so the reader decodes the row groups
     * that the matches land on as the serial hash join's reader of its build does, with the budget
     * that one has: a share of it would decode a build whose payload outgrew the share again and
     * again. The probe slots' readers keep their shares, and so do the readers of the fused GROUP BY,
     * which has no output reader. A reader keeps its budget for the life of the frames.
     */
    public void setOutputReaders(boolean isOutputReaders) {
        this.isOutputReaders = isOutputReaders;
    }

    /**
     * Releases what a copy reader decoded, once its thread has copied a frame's rows.
     */
    public void releaseCopyBuffers(int reader) {
        copyReaders.getQuick(reader).pool.releaseDecodedFrameBuffers();
    }

    /**
     * Opens the build scan's page frame cursor in {@code ORDER_ASC} for an execution and walks its
     * frames: {@link #open(RecordCursorFactory, SqlExecutionContext)} and {@link #loadFrames()} in
     * one call. On failure the caller's cleanup path calls {@link #clear()}.
     */
    @TestOnly
    public void of(RecordCursorFactory buildFactory, SqlExecutionContext executionContext) throws SqlException {
        open(buildFactory, executionContext);
        loadFrames();
    }

    /**
     * {@link #open(RecordCursorFactory, int, SqlExecutionContext)} in {@code ORDER_ASC}.
     */
    @TestOnly
    public void open(RecordCursorFactory buildFactory, SqlExecutionContext executionContext) throws SqlException {
        open(buildFactory, ORDER_ASC, executionContext);
    }

    /**
     * Opens the build scan's page frame cursor for an execution, in the build input's order, and
     * reads no frame of it. The cursor serves the build input's symbol tables from here on;
     * {@link #loadFrames()} walks its frames, in the cursor's order: an {@code ORDER_DESC} scan hands
     * over its last frame first. A build that has to chain each key's rows as the serial hash join
     * chains them for the input's cursor opens the frames in the order of the input's scan and walks
     * each frame's rows in it too; see {@code IntHashJoinBuild.appendFrame()}. On failure the
     * caller's cleanup path calls {@link #clear()}.
     *
     * @param order {@code ORDER_ASC} or {@code ORDER_DESC}
     */
    public void open(RecordCursorFactory buildFactory, int order, SqlExecutionContext executionContext) throws SqlException {
        assert order == ORDER_ASC || order == ORDER_DESC;
        // The tracker of the execution as it stood before the cursor opened: opening a query's
        // outermost factory registers the query, which may bind a tracker of its own.
        final MemoryTracker memoryTracker = executionContext.getMemoryTracker();
        open0(buildFactory.getPageFrameCursor(executionContext, order), buildFactory.getMetadata(), memoryTracker);
    }

    /**
     * Adopts the build scan's page frame cursor, which the caller opened, for an execution and reads
     * no frame of it, as {@link #open(RecordCursorFactory, int, SqlExecutionContext)} does with the
     * cursor it opens. The frames own the cursor from here on, whether this returns or throws:
     * {@link #clear()} closes it, which the caller's cleanup path calls on failure. A caller that has
     * to read a cursor before it knows which role the cursor takes, such as a hash join that decides
     * which input to build from by the inputs' sizes, opens the cursor itself and hands it over.
     *
     * @param frameCursor   the open page frame cursor of the build scan, which the frames adopt
     * @param buildMetadata the metadata of the factory that opened the cursor
     */
    public void open(PageFrameCursor frameCursor, RecordMetadata buildMetadata, SqlExecutionContext executionContext) {
        open0(frameCursor, buildMetadata, executionContext.getMemoryTracker());
    }

    // A type whose values live in a data page that an aux page indexes.
    private static boolean isVarSize(int type) {
        return switch (type) {
            case ColumnType.STRING, ColumnType.VARCHAR, ColumnType.BINARY, ColumnType.ARRAY -> true;
            default -> false;
        };
    }

    /**
     * Bytes that a copied value of this column type takes, or -1 for a type the copy cannot hold.
     */
    private static int getCopySize(int type) {
        return switch (type) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.GEOBYTE, ColumnType.DECIMAL8 -> 1;
            case ColumnType.SHORT, ColumnType.CHAR, ColumnType.GEOSHORT, ColumnType.DECIMAL16 -> 2;
            case ColumnType.INT, ColumnType.FLOAT, ColumnType.SYMBOL, ColumnType.IPv4,
                 ColumnType.GEOINT, ColumnType.DECIMAL32 -> 4;
            case ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.DOUBLE,
                 ColumnType.GEOLONG, ColumnType.DECIMAL64 -> 8;
            case ColumnType.UUID, ColumnType.DECIMAL128 -> 16;
            case ColumnType.LONG256, ColumnType.DECIMAL256 -> 32;
            default -> -1;
        };
    }

    // Copies the payload columns of the row the reader is positioned at, which reads them where they live.
    private void copyRow(Reader reader, long row) {
        for (int col = 0, n = payloadTypes.length; col < n; col++) {
            final long dest = row + copyOffsets[col];
            switch (payloadTypes[col]) {
                case ColumnType.BOOLEAN -> Unsafe.putByte(dest, (byte) (reader.getBool(col) ? 1 : 0));
                case ColumnType.BYTE -> Unsafe.putByte(dest, reader.getByte(col));
                case ColumnType.SHORT -> Unsafe.putShort(dest, reader.getShort(col));
                case ColumnType.CHAR -> Unsafe.putChar(dest, reader.getChar(col));
                // A SYMBOL keeps the build input's key, which the reader resolves through its own table.
                case ColumnType.INT, ColumnType.SYMBOL -> Unsafe.putInt(dest, reader.getInt(col));
                case ColumnType.LONG -> Unsafe.putLong(dest, reader.getLong(col));
                case ColumnType.DATE -> Unsafe.putLong(dest, reader.getDate(col));
                case ColumnType.TIMESTAMP -> Unsafe.putLong(dest, reader.getTimestamp(col));
                case ColumnType.FLOAT -> Unsafe.putFloat(dest, reader.getFloat(col));
                case ColumnType.DOUBLE -> Unsafe.putDouble(dest, reader.getDouble(col));
                case ColumnType.IPv4 -> Unsafe.putInt(dest, reader.getIPv4(col));
                case ColumnType.GEOBYTE -> Unsafe.putByte(dest, reader.getGeoByte(col));
                case ColumnType.GEOSHORT -> Unsafe.putShort(dest, reader.getGeoShort(col));
                case ColumnType.GEOINT -> Unsafe.putInt(dest, reader.getGeoInt(col));
                case ColumnType.GEOLONG -> Unsafe.putLong(dest, reader.getGeoLong(col));
                // Lo first, then hi: the layout every fixed-size record reads a LONG128 from.
                case ColumnType.UUID -> {
                    Unsafe.putLong(dest, reader.getLong128Lo(col));
                    Unsafe.putLong(dest + Long.BYTES, reader.getLong128Hi(col));
                }
                case ColumnType.LONG256 -> {
                    final Long256 value = reader.getLong256A(col);
                    Unsafe.putLong(dest, value.getLong0());
                    Unsafe.putLong(dest + Long.BYTES, value.getLong1());
                    Unsafe.putLong(dest + Long.BYTES * 2, value.getLong2());
                    Unsafe.putLong(dest + Long.BYTES * 3, value.getLong3());
                }
                case ColumnType.DECIMAL8 -> Unsafe.putByte(dest, reader.getDecimal8(col));
                case ColumnType.DECIMAL16 -> Unsafe.putShort(dest, reader.getDecimal16(col));
                case ColumnType.DECIMAL32 -> Unsafe.putInt(dest, reader.getDecimal32(col));
                case ColumnType.DECIMAL64 -> Unsafe.putLong(dest, reader.getDecimal64(col));
                // The scale rides in the payload column's type, so the copy keeps raw words only.
                case ColumnType.DECIMAL128 -> {
                    reader.getDecimal128(col, reader.decimal128);
                    Unsafe.putLong(dest, reader.decimal128.getHigh());
                    Unsafe.putLong(dest + Long.BYTES, reader.decimal128.getLow());
                }
                case ColumnType.DECIMAL256 -> {
                    reader.getDecimal256(col, reader.decimal256);
                    Decimal256.put(reader.decimal256, dest);
                }
                default ->
                        throw new AssertionError("uncopyable hash join payload type: " + ColumnType.nameOf(payloadTypes[col]));
            }
        }
    }

    // Adopts the open cursor, and the tracker that the execution's copy is charged to.
    private void open0(PageFrameCursor frameCursor, RecordMetadata buildMetadata, @Nullable MemoryTracker memoryTracker) {
        assert this.frameCursor == null : "clear() the frames before opening them again";
        this.frameCursor = frameCursor;
        this.memoryTracker = memoryTracker;
        addressCache.of(buildMetadata, frameCursor);
    }

    private static final class BuildRecord extends PageFrameMemoryRecord {
        BuildRecord() {
            super(RECORD_A_LETTER);
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return super.getSymbolTable(columnIndex);
        }

    }

    /**
     * One probe's view of the build rows: payload column {@code i} reads build scan column
     * {@code payloadColumns[i]} of the row that {@link #position(long, long)} or
     * {@link #positionLocator(long)} selected. Its locator is the build row's frame index above its
     * row within the frame, in as few bits as the execution's largest frame needs, see
     * {@link #getMaxLocator()}, while it reads the columns where they live, and the copied row's
     * ordinal once the execution's copy is published.
     */
    private final class Reader implements HashJoinPayloadSource.Reader {
        // The flyweights that the var-size getters return for a native frame, one per var-size
        // payload column, and a second set for the B getters of STRING and VARCHAR; null for other
        // columns. A native frame's pages stay mapped until the execution ends, so the strings are
        // stable, as a page frame record's are over a native frame.
        private final ObjList<BorrowedArray> arrays = new ObjList<>();
        private final ObjList<DirectByteSequenceView> binaries = new ObjList<>();
        // The bytes of the Parquet decode cache that the reader's pool caches decoded row groups in.
        private final long cacheSize;
        // Scratch sinks of the copy pass, which reads the two wide decimals through a sink alone;
        // null for a payload without them.
        private final Decimal128 decimal128;
        private final Decimal256 decimal256;
        // Build scan columns that this reader's pool decodes from Parquet frames.
        private final IntHashSet decodeColumns;
        // Per-payload-column decode mask for narrowed probe readers, or null when the reader decodes
        // every payload column.
        @Nullable
        private final boolean[] decodedPayload;
        // One flyweight per LONG256 column over the copy, and a second set for getLong256B(), whose
        // contract is that it survives a getLong256A() on the same column; null for other columns.
        private final ObjList<Long256Impl> long256A = new ObjList<>();
        private final ObjList<Long256Impl> long256B = new ObjList<>();
        private final PageFrameMemoryPool pool;
        private final BuildRecord record = new BuildRecord();
        private final ObjList<DirectString> stringsA = new ObjList<>();
        private final ObjList<DirectString> stringsB = new ObjList<>();
        private final ObjList<Utf8SplitString> varcharsA = new ObjList<>();
        private final ObjList<Utf8SplitString> varcharsB = new ObjList<>();
        // Where the current frame's payload addresses start in the shared table.
        private int addressBase;
        // The copied row of the current match, or zero while the reader reads the columns where they live.
        private long copyRow;
        private int frameIndex = -1;
        // True while the current frame is native, so that getters read the shared address table.
        private boolean isDirect;
        // The current row's locator: its ordinal while the reader reads the copy, its id otherwise.
        private long locator;
        // The times the record bound to another frame; see getRecordBindCount().
        private long recordBindCount;
        // The frame the record is bound to; the record binds only for a read the table cannot serve.
        private int recordFrameIndex = -1;
        private long row;

        private Reader(long cacheSize, IntHashSet decodeColumns, @Nullable boolean[] decodedPayload) {
            assert decodedPayload == null || decodedPayload.length == payloadColumns.length;
            this.cacheSize = cacheSize;
            this.decodeColumns = decodeColumns;
            this.decodedPayload = decodedPayload;
            pool = new PageFrameMemoryPool(configuration, cacheSize);
            final int n = payloadTypes.length;
            long256A.setPos(n);
            long256B.setPos(n);
            arrays.setPos(n);
            binaries.setPos(n);
            stringsA.setPos(n);
            stringsB.setPos(n);
            varcharsA.setPos(n);
            varcharsB.setPos(n);
            boolean hasDecimal128 = false;
            boolean hasDecimal256 = false;
            for (int i = 0; i < n; i++) {
                switch (payloadTypes[i]) {
                    case ColumnType.LONG256 -> {
                        long256A.setQuick(i, new Long256Impl());
                        long256B.setQuick(i, new Long256Impl());
                    }
                    case ColumnType.DECIMAL128 -> hasDecimal128 = true;
                    case ColumnType.DECIMAL256 -> hasDecimal256 = true;
                    case ColumnType.STRING -> {
                        stringsA.setQuick(i, new DirectString(STABLE));
                        stringsB.setQuick(i, new DirectString(STABLE));
                    }
                    case ColumnType.VARCHAR -> {
                        varcharsA.setQuick(i, new Utf8SplitString(STABLE));
                        varcharsB.setQuick(i, new Utf8SplitString(STABLE));
                    }
                    case ColumnType.BINARY -> binaries.setQuick(i, new DirectByteSequenceView());
                    case ColumnType.ARRAY -> arrays.setQuick(i, new BorrowedArray());
                    default -> {
                    }
                }
            }
            decimal128 = hasDecimal128 ? new Decimal128() : null;
            decimal256 = hasDecimal256 ? new Decimal256() : null;
        }

        @Override
        public void close() {
            copyRow = 0;
            frameIndex = -1;
            recordFrameIndex = -1;
            isDirect = false;
            record.of(null);
            // The pool frees its decoded buffers and the rest of its native memory, and takes the next
            // execution's address cache in reopen(). clear() rather than close(): it keeps the closed
            // buffer shells, which hold no native memory, so that the next execution decodes into
            // them rather than allocating new ones on the heap for every row group.
            pool.clear();
        }

        @Override
        public ArrayView getArray(int col, int columnType) {
            assert decodedPayload == null || decodedPayload[col];
            if (isDirect) {
                // As a page frame record reads it: the aux page, absent for a column top, says NULL.
                final BorrowedArray array = arrays.getQuick(col);
                final int index = addressBase + col;
                final long auxAddress = payloadAuxAddresses.getQuick(index);
                if (auxAddress != 0) {
                    final long dataAddress = payloadAddresses.getQuick(index);
                    array.of(
                            columnType,
                            auxAddress,
                            auxAddress + payloadAuxSizes.getQuick(index),
                            dataAddress,
                            dataAddress + payloadSizes.getQuick(index),
                            row
                    );
                } else {
                    array.ofNull();
                }
                return array;
            }
            return record().getArray(payloadColumns[col], columnType);
        }

        @Override
        public BinarySequence getBin(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (isDirect) {
                final long address = varSizeValueAddress(col);
                if (address != 0) {
                    final long len = Unsafe.getLong(address);
                    return len != TableUtils.NULL_LEN ? binaries.getQuick(col).of(address + Long.BYTES, len) : null;
                }
                return NullMemoryCMR.INSTANCE.getBin(0);
            }
            return record().getBin(payloadColumns[col]);
        }

        @Override
        public long getBinLen(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (isDirect) {
                final long address = varSizeValueAddress(col);
                return address != 0 ? Unsafe.getLong(address) : NullMemoryCMR.INSTANCE.getBinLen(0);
            }
            return record().getBinLen(payloadColumns[col]);
        }

        @Override
        public boolean getBool(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getByte(copied(col)) == 1;
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getByte(address + row) == 1 : NullMemoryCMR.INSTANCE.getBool(0);
            }
            return record().getBool(payloadColumns[col]);
        }

        @Override
        public byte getByte(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getByte(copied(col));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getByte(address + row) : NullMemoryCMR.INSTANCE.getByte(0);
            }
            return record().getByte(payloadColumns[col]);
        }

        @Override
        public char getChar(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getChar(copied(col));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getChar(address + (row << 1)) : NullMemoryCMR.INSTANCE.getChar(0);
            }
            return record().getChar(payloadColumns[col]);
        }

        @Override
        public long getDate(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getLong(copied(col));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getLong(address + (row << 3)) : NullMemoryCMR.INSTANCE.getLong(0);
            }
            return record().getDate(payloadColumns[col]);
        }

        @Override
        public void getDecimal128(int col, Decimal128 sink) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                final long address = copied(col);
                sink.ofRaw(Unsafe.getLong(address), Unsafe.getLong(address + Long.BYTES));
                return;
            }
            record().getDecimal128(payloadColumns[col], sink);
        }

        @Override
        public short getDecimal16(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getShort(copied(col));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getShort(address + (row << 1)) : NullMemoryCMR.INSTANCE.getDecimal16(0);
            }
            return record().getDecimal16(payloadColumns[col]);
        }

        @Override
        public void getDecimal256(int col, Decimal256 sink) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                sink.ofRawAddress(copied(col));
                return;
            }
            record().getDecimal256(payloadColumns[col], sink);
        }

        @Override
        public int getDecimal32(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getInt(copied(col));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getInt(address + (row << 2)) : NullMemoryCMR.INSTANCE.getDecimal32(0);
            }
            return record().getDecimal32(payloadColumns[col]);
        }

        @Override
        public long getDecimal64(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getLong(copied(col));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getLong(address + (row << 3)) : NullMemoryCMR.INSTANCE.getDecimal64(0);
            }
            return record().getDecimal64(payloadColumns[col]);
        }

        @Override
        public byte getDecimal8(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getByte(copied(col));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getByte(address + row) : NullMemoryCMR.INSTANCE.getDecimal8(0);
            }
            return record().getDecimal8(payloadColumns[col]);
        }

        @Override
        public double getDouble(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getDouble(copied(col));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getDouble(address + (row << 3)) : NullMemoryCMR.INSTANCE.getDouble(0);
            }
            return record().getDouble(payloadColumns[col]);
        }

        @Override
        public float getFloat(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getFloat(copied(col));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getFloat(address + (row << 2)) : NullMemoryCMR.INSTANCE.getFloat(0);
            }
            return record().getFloat(payloadColumns[col]);
        }

        @Override
        public byte getGeoByte(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getByte(copied(col));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getByte(address + row) : GeoHashes.BYTE_NULL;
            }
            return record().getGeoByte(payloadColumns[col]);
        }

        @Override
        public int getGeoInt(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getInt(copied(col));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getInt(address + (row << 2)) : GeoHashes.INT_NULL;
            }
            return record().getGeoInt(payloadColumns[col]);
        }

        @Override
        public long getGeoLong(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getLong(copied(col));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getLong(address + (row << 3)) : GeoHashes.NULL;
            }
            return record().getGeoLong(payloadColumns[col]);
        }

        @Override
        public short getGeoShort(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getShort(copied(col));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getShort(address + (row << 1)) : GeoHashes.SHORT_NULL;
            }
            return record().getGeoShort(payloadColumns[col]);
        }

        @Override
        public int getIPv4(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getInt(copied(col));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getInt(address + (row << 2)) : NullMemoryCMR.INSTANCE.getIPv4(0);
            }
            return record().getIPv4(payloadColumns[col]);
        }

        @Override
        public int getInt(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getInt(copied(col));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getInt(address + (row << 2)) : NullMemoryCMR.INSTANCE.getInt(0);
            }
            return record().getInt(payloadColumns[col]);
        }

        @Override
        public long getLong(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getLong(copied(col));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getLong(address + (row << 3)) : NullMemoryCMR.INSTANCE.getLong(0);
            }
            return record().getLong(payloadColumns[col]);
        }

        @Override
        public long getLong128Hi(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getLong(copied(col) + Long.BYTES);
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getLong(address + (row << 4) + Long.BYTES) : NullMemoryCMR.INSTANCE.getLong128Hi();
            }
            return record().getLong128Hi(payloadColumns[col]);
        }

        @Override
        public long getLong128Lo(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getLong(copied(col));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getLong(address + (row << 4)) : NullMemoryCMR.INSTANCE.getLong128Lo();
            }
            return record().getLong128Lo(payloadColumns[col]);
        }

        @Override
        public void getLong256(int col, CharSink<?> sink) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                Numbers.appendLong256FromUnsafe(copied(col), sink);
                return;
            }
            record().getLong256(payloadColumns[col], sink);
        }

        @Override
        public Long256 getLong256A(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return copiedLong256(long256A, col);
            }
            return record().getLong256A(payloadColumns[col]);
        }

        @Override
        public Long256 getLong256B(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return copiedLong256(long256B, col);
            }
            return record().getLong256B(payloadColumns[col]);
        }

        @Override
        public short getShort(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getShort(copied(col));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getShort(address + (row << 1)) : NullMemoryCMR.INSTANCE.getShort(0);
            }
            return record().getShort(payloadColumns[col]);
        }

        @Override
        public CharSequence getStrA(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (isDirect) {
                return directStr(col, stringsA.getQuick(col));
            }
            return record().getStrA(payloadColumns[col]);
        }

        @Override
        public CharSequence getStrB(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (isDirect) {
                return directStr(col, stringsB.getQuick(col));
            }
            return record().getStrB(payloadColumns[col]);
        }

        @Override
        public int getStrLen(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (isDirect) {
                final long address = varSizeValueAddress(col);
                return address != 0 ? Unsafe.getInt(address) : NullMemoryCMR.INSTANCE.getStrLen(0);
            }
            return record().getStrLen(payloadColumns[col]);
        }

        @Override
        public CharSequence getSymA(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return record.getSymbolTable(payloadColumns[col]).valueOf(Unsafe.getInt(copied(col)));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? record.getSymbolTable(payloadColumns[col]).valueOf(Unsafe.getInt(address + (row << 2))) : null;
            }
            return record().getSymA(payloadColumns[col]);
        }

        @Override
        public CharSequence getSymB(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return record.getSymbolTable(payloadColumns[col]).valueBOf(Unsafe.getInt(copied(col)));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? record.getSymbolTable(payloadColumns[col]).valueBOf(Unsafe.getInt(address + (row << 2))) : null;
            }
            return record().getSymB(payloadColumns[col]);
        }

        @Override
        public SymbolTable getSymbolTable(int col) {
            assert decodedPayload == null || decodedPayload[col];
            return record.getSymbolTable(payloadColumns[col]);
        }

        @Override
        public long getTimestamp(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (copyRow != 0) {
                return Unsafe.getLong(copied(col));
            }
            if (isDirect) {
                final long address = payloadAddresses.getQuick(addressBase + col);
                return address != 0 ? Unsafe.getLong(address + (row << 3)) : NullMemoryCMR.INSTANCE.getLong(0);
            }
            return record().getTimestamp(payloadColumns[col]);
        }

        @Override
        public Utf8Sequence getVarcharA(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (isDirect) {
                return directVarchar(col, varcharsA.getQuick(col));
            }
            return record().getVarcharA(payloadColumns[col]);
        }

        @Override
        public Utf8Sequence getVarcharB(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (isDirect) {
                return directVarchar(col, varcharsB.getQuick(col));
            }
            return record().getVarcharB(payloadColumns[col]);
        }

        @Override
        public int getVarcharSize(int col) {
            assert decodedPayload == null || decodedPayload[col];
            if (isDirect) {
                final long auxAddress = payloadAuxAddresses.getQuick(addressBase + col);
                return auxAddress != 0 ? VarcharTypeDriver.getValueSize(auxAddress, row) : TableUtils.NULL_LEN;
            }
            return record().getVarcharSize(payloadColumns[col]);
        }

        @Override
        public long locator() {
            return locator;
        }

        @Override
        public SymbolTable newSymbolTable(int col) {
            return frameCursor.newSymbolTable(payloadColumns[col]);
        }

        @Override
        public void position(long rowIdAddress, long ordinal) {
            final long copy = copyAddress;
            if (copy != 0) {
                copyRow = copy + ordinal * copyRowSize;
                locator = ordinal;
                return;
            }
            positionRowId(Unsafe.getLong(rowIdAddress));
        }

        @Override
        public void positionLocator(long locator) {
            final long copy = copyAddress;
            if (copy != 0) {
                assert locator >= 0 && locator < copyRowCount;
                copyRow = copy + locator * copyRowSize;
                this.locator = locator;
                return;
            }
            final int rowBits = locatorRowBits;
            final int frameIndex = (int) (locator >>> rowBits);
            final long row = locator & ((1L << rowBits) - 1);
            // A row of a frame that loadFrames() walked for this execution.
            assert locator >= 0 && frameIndex < frameRowCounts.size() && row < frameRowCounts.getQuick(frameIndex);
            positionRow(frameIndex, row);
        }

        @Override
        public void reopen() {
            // Matches land on build rows in no particular order, so the pool caches for scattered access.
            reopen(ParquetDecodeHint.SCATTERED);
            // Symbol tables come from the build input, so this slot takes its own here, on the
            // owner, rather than on first use from a worker. Only pre-load symbol columns that
            // this reader decodes.
            for (int i = 0; i < payloadColumns.length; i++) {
                if (payloadSymbols[i] && (decodedPayload == null || decodedPayload[i])) {
                    record.getSymbolTable(payloadColumns[i]);
                }
            }
        }

        // The address of the length that starts a native frame's STRING or BINARY value at the current
        // row, which the aux page indexes; zero for a column top.
        private long varSizeValueAddress(int col) {
            final int index = addressBase + col;
            final long dataAddress = payloadAddresses.getQuick(index);
            if (dataAddress != 0) {
                return dataAddress + Unsafe.getLong(payloadAuxAddresses.getQuick(index) + (row << 3));
            }
            return 0;
        }

        // Positions the reader at a row of a frame, where its columns live.
        private void positionRow(int frameIndex, long row) {
            if (frameIndex != this.frameIndex) {
                this.frameIndex = frameIndex;
                addressBase = frameIndex * payloadColumns.length;
                isDirect = addressCache.getFrameFormat(frameIndex) == PartitionFormat.NATIVE
                        && addressCache.getPartitionFrameState(frameIndex) == 0;
            }
            this.row = row;
            locator = ((long) frameIndex << locatorRowBits) | row;
        }

        // Positions the reader at the build row with this id, where its columns live.
        private void positionRowId(long rowId) {
            positionRow(Rows.toPartitionIndex(rowId), Rows.toLocalRowID(rowId));
        }

        // Rebinds the reader to the current execution without taking symbol tables: the copy pass
        // copies a SYMBOL's key and never resolves it. The reader decodes decodeColumns alone, so
        // its pool skips unreferenced columns of a Parquet frame.
        private void reopen(ParquetDecodeHint hint) {
            copyRow = 0;
            frameIndex = -1;
            recordFrameIndex = -1;
            isDirect = false;
            pool.setMemoryTracker(memoryTracker);
            pool.of(addressCache, hint, decodeColumns);
            record.of(frameCursor);
        }

        // The address of payload column col in the current copied row.
        private long copied(int col) {
            return copyRow + copyOffsets[col];
        }

        // A native frame's STRING, as a page frame record reads it: NULL for a column top.
        @Nullable
        private CharSequence directStr(int col, DirectString view) {
            final long address = varSizeValueAddress(col);
            if (address != 0) {
                final int len = Unsafe.getInt(address);
                return len != TableUtils.NULL_LEN ? view.of(address + Vm.STRING_LENGTH_BYTES, len) : null;
            }
            return NullMemoryCMR.INSTANCE.getStrA(0);
        }

        // A native frame's VARCHAR, as a page frame record reads it: NULL for a column top.
        @Nullable
        private Utf8Sequence directVarchar(int col, Utf8SplitString view) {
            final int index = addressBase + col;
            final long auxAddress = payloadAuxAddresses.getQuick(index);
            if (auxAddress != 0) {
                final long dataAddress = payloadAddresses.getQuick(index);
                return VarcharTypeDriver.getSplitValue(
                        auxAddress,
                        auxAddress + payloadAuxSizes.getQuick(index),
                        dataAddress,
                        dataAddress + payloadSizes.getQuick(index),
                        row,
                        view
                );
            }
            return null;
        }

        private Long256 copiedLong256(ObjList<Long256Impl> flyweights, int col) {
            final Long256Impl value = flyweights.getQuick(col);
            final long address = copied(col);
            value.setAll(
                    Unsafe.getLong(address),
                    Unsafe.getLong(address + Long.BYTES),
                    Unsafe.getLong(address + Long.BYTES * 2),
                    Unsafe.getLong(address + Long.BYTES * 3)
            );
            return value;
        }

        // The record, bound to the current frame and row, for a read the address table cannot serve.
        // A reader over the copy never gets here: the copy holds every payload column.
        private PageFrameMemoryRecord record() {
            assert copyRow == 0;
            if (recordFrameIndex != frameIndex) {
                pool.navigateTo(frameIndex, record);
                recordFrameIndex = frameIndex;
                recordBindCount++;
            }
            record.setRowIndex(row);
            return record;
        }
    }
}
