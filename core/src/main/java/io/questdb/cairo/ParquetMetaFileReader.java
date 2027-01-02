/*******************************************************************************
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

package io.questdb.cairo;

import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.parquet.ParquetRowGroupSkipper;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * File reader for the _pm files, which are sidecar files for the `.parquet` format.
 * <p>
 * Implements {@link ParquetRowGroupSkipper} for filter-pushdown row group
 * pruning. The first native read ({@link #canSkipRowGroup},
 * {@link #getResolvedSeqTxn}, {@link #readPartitionMeta}, row-group decode
 * via {@link #getOrCreateNativeReaderPtr}) lazily allocates a native handle
 * that caches the {@code _pm} header and the resolved footer in parsed
 * form; the handle is reused across all subsequent native calls and freed
 * by {@link #clear()}.
 * <p>
 * <b>Ownership:</b> The reader does NOT own the underlying {@code _pm} mmap.
 * The caller mmaps the file (typically via {@link #openAndMapRO(FilesFacade, LPSZ, ParquetMetaFileReader)}
 * or its own {@link io.questdb.cairo.vm.api.MemoryCMR}), passes the address
 * to {@link #of(long, long)}, and is responsible for the matching
 * {@link FilesFacade#munmap}. {@link #clear()} only releases the lazily
 * allocated native handle and zeros the reader's fields; it does NOT
 * munmap.
 * <p>
 * <b>Lifecycle contract:</b> Callers MUST invoke {@link #clear()} BEFORE
 * munmapping the underlying {@code _pm} file. The native handle borrows
 * from the mmap and reading after unmap is undefined behaviour.
 * {@code ShowPartitionsRecordCursorFactory.closeParquetMeta()} is the
 * reference pattern: clear, then munmap.
 * <p>
 * <b>Thread safety:</b> Not thread-safe per instance. The lazy native
 * handle initialization is racy if two threads enter {@link #canSkipRowGroup}
 * concurrently. Each worker thread must hold its own reader instance.
 * <p>
 * Binary format (little-endian):
 * <pre>
 * HEADER (32 bytes fixed):
 *   [0]  PARQUET_META_FILE_SIZE  u64  (total committed file size; patched last as MVCC commit signal)
 *   [8]  FEATURE_FLAGS           u64
 *   [16] DESIGNATED_TS           i32
 *   [20] SORTING_COL_CNT         u32
 *   [24] COLUMN_COUNT            u32
 *   [28] RESERVED                u32
 *   [32..] column descriptors (32B each), sorting columns (4B each), name strings
 *   [..] header feature sections (if any feature flags set)
 *
 * ROW GROUP BLOCK (8-byte aligned, per row group):
 *   [0]  NUM_ROWS        u64
 *   [8..] column chunks (64B each), then optional out-of-line stats
 *
 * FOOTER (offset derived from trailer at PARQUET_META_FILE_SIZE - 4):
 *   [0]  PARQUET_FOOTER_OFFSET          u64
 *   [8]  PARQUET_FOOTER_LENGTH          u32
 *   [12] ROW_GROUP_COUNT                u32
 *   [16] UNUSED_BYTES                   u64
 *   [24] PREV_PARQUET_META_FILE_SIZE    u64  (0 if first snapshot; walk back via trailer at prev_size - 4)
 *   [32] FOOTER_FEATURE_FLAGS           u64  (per-footer flags; distinct from header FEATURE_FLAGS)
 *   [40..] row group entries (4B each, u32 block offset >> 3)
 *   [..]  feature sections (gated by header FEATURE_FLAGS or FOOTER_FEATURE_FLAGS)
 *   [..]  CRC32                         u32
 *   [..]  FOOTER_LENGTH                 u32  (total bytes from footer start through CRC)
 * </pre>
 * <p>
 * Callers shouldn't read the `_pm` file size from the filesystem (via {@code ff.length()} or similar) when another
 * writer might modify the file simultaneously. Instead, read the committed {@code PARQUET_META_FILE_SIZE} via
 * {@link #readParquetMetaFileSize(FilesFacade, LPSZ)}, map that many bytes, then call {@link #of(long, long)} passing the same size
 * as {@code parquetMetaFileSize}. The filesystem size may include bytes from an in-progress, unpublished append and is not a valid commit
 * boundary -- only {@code PARQUET_META_FILE_SIZE} is. You may also use {@link #openAndMapRO(FilesFacade, LPSZ, ParquetMetaFileReader)} to
 * open and map the file in one call. Note that after calling it, you need to call {@link #resolveFooter(long)} before accessing any
 * fields other than {@code addr} or {@code fileSize}.
 */
public class ParquetMetaFileReader implements ParquetRowGroupSkipper {

    // Physical type ordinals matching qdb-parquet-meta convert::physical_type_to_u8.
    public static final int PHYSICAL_TYPE_BOOLEAN = 0;
    public static final int PHYSICAL_TYPE_INT32 = 1;
    public static final int PHYSICAL_TYPE_INT64 = 2;
    public static final int PHYSICAL_TYPE_INT96 = 3;
    public static final int PHYSICAL_TYPE_FLOAT = 4;
    public static final int PHYSICAL_TYPE_DOUBLE = 5;
    public static final int PHYSICAL_TYPE_BYTE_ARRAY = 6;
    public static final int PHYSICAL_TYPE_FIXED_LEN_BYTE_ARRAY = 7;

    // No claim about dedup key order within equal designated timestamps; see getRowGroupDedupSortVersion.
    public static final long DEDUP_SORT_VERSION_UNSET = -1;
    // Minimum rows per page-aligned intra-row-group parallel slice in BATCH mode.
    public static final int DEFAULT_MIN_SLICE_ROWS = 65_536;
    public static final int HEADER_FIXED_SIZE = 32;
    // Header offsets (layout: parquet_meta_file_size(8) + feature_flags(8) + dts(4) + sorting(4) + col_count(4) + reserved(4))
    public static final int HEADER_PARQUET_META_FILE_SIZE_OFF = 0;
    // Row group block offsets are stored right-shifted by this amount
    private static final int BLOCK_ALIGNMENT_SHIFT = 3;
    private static final int COLUMN_CHUNK_BYTE_RANGE_START_OFF = 16;
    private static final int COLUMN_CHUNK_MAX_STAT_OFF = 56;
    private static final int COLUMN_CHUNK_MIN_STAT_OFF = 48;
    private static final int COLUMN_CHUNK_NULL_COUNT_OFF = 32;
    private static final int COLUMN_CHUNK_NUM_VALUES_OFF = 8;
    // Column chunk layout (64B per chunk, starting at row group block offset + 8)
    private static final int COLUMN_CHUNK_SIZE = 64;
    private static final int COLUMN_CHUNK_STAT_FLAGS_OFF = 2;
    private static final int COLUMN_CHUNK_STAT_SIZES_OFF = 3;
    private static final int COLUMN_CHUNK_TOTAL_COMPRESSED_OFF = 24;
    private static final int COLUMN_DESCRIPTOR_SIZE = 32;
    private static final int COL_DESC_FLAGS_OFF = 16;
    private static final int COL_DESC_FLAG_UNSIGNED_INT = 1 << 5;
    private static final int COL_DESC_MAX_REP_LEVEL_OFF = 29;
    private static final int COL_DESC_PHYSICAL_TYPE_OFF = 28;
    private static final long WRITTEN_BY_QUESTDB_FOOTER_FLAG = 1L << 3;
    // Reserved scratchpad entry ("DEDP") carrying per-row-group dedup sort metadata inside the
    // SCRATCHPAD footer section (bit 1), bound to (parquet_footer_offset, parquet_footer_length):
    // [u32 code="DEDP"][u32 len][u64 boundFooterOff][u32 boundFooterLen][u32 keyOffShifted; N][i64 version; N].
    // Storing it as the last scratchpad entry keeps INDEX_ROW_MAP (bit 32) immediately before CRC so
    // both 4.2.0-4.2.2 Rust forward walking and Java backward offset parsing locate INDEX_ROW_MAP cleanly.
    private static final int DEDUP_SORT_SCRATCHPAD_CODE = 0x4445_4450;
    private static final int DEDUP_SORT_SCRATCHPAD_HEADER_SIZE = Long.BYTES + Integer.BYTES;
    private static final int SCRATCHPAD_ENTRY_HEADER_SIZE = 2 * Integer.BYTES;
    private static final long SCRATCHPAD_FOOTER_FLAG = 1L << 1;
    // Column descriptor layout (32B each, starting at header offset 24)
    private static final int COL_DESC_COL_TYPE_OFF = 12;
    private static final int COL_DESC_ID_OFF = 8;
    private static final int COL_DESC_MAX_DEF_LEVEL_OFF = 30;
    private static final int COL_DESC_NAME_LENGTH_OFF = 24;
    private static final int COL_DESC_NAME_OFFSET_OFF = 0;
    private static final int FOOTER_FEATURE_FLAGS_OFF = 32;
    private static final int FOOTER_FIXED_SIZE = 40;
    private static final int FOOTER_PARQUET_FOOTER_LENGTH_OFF = 8;
    // Footer offsets (relative to footer start)
    private static final int FOOTER_PARQUET_FOOTER_OFFSET_OFF = 0;
    private static final int FOOTER_PREV_PARQUET_META_FILE_SIZE_OFF = 24;
    private static final int FOOTER_ROW_GROUP_COUNT_OFF = 12;
    // Footer trailer size (appended after CRC)
    private static final int FOOTER_TRAILER_SIZE = 4;
    private static final int FOOTER_UNUSED_BYTES_OFF = 16;
    private static final int HEADER_COLUMN_COUNT_OFF = 24;
    private static final int HEADER_DESIGNATED_TS_OFF = 16;
    private static final int HEADER_FEATURE_FLAGS_OFF = 8;
    private static final int HEADER_SORTING_COL_CNT_OFF = 20;
    // Required footer flag, section [u64 indexRowCount][u64 indexRowLo; rowGroupCount]. Bit 32 is the highest
    // known footer bit, so its section is the last one before the CRC.
    private static final long INDEX_ROW_MAP_FOOTER_FLAG = 1L << 32;
    // Feature flag bits 32-63 are required: unknown bits must cause rejection.
    private static final long OPTIONAL_FEATURE_MASK = 0x0000_0000_FFFF_FFFFL;
    // Trailing bytes after a parquet file's footer body: 4-byte footer length + 4-byte PAR1 magic.
    private static final int PARQUET_TRAILER_SIZE = 8;
    private static final long REQUIRED_FEATURE_MASK = 0xFFFF_FFFF_0000_0000L;
    // Each row group block starts with an 8-byte NUM_ROWS u64 prefix; column chunks follow.
    private static final int ROW_GROUP_BLOCK_HEADER_SIZE = 8;
    // Each row group entry in the footer is a 4-byte u32 (block offset >> BLOCK_ALIGNMENT_SHIFT).
    private static final int ROW_GROUP_ENTRY_SIZE = 4;
    // Header FEATURE_FLAGS bit (mirrors qdb-parquet-meta HeaderFeatureFlags::SORTING_IS_DTS_ASC_BIT):
    // when set, the explicit sorting array is omitted and the lone sort column is the ascending
    // designated timestamp.
    private static final long SORTING_IS_DTS_ASC_FEATURE_FLAG = 1L << 2;
    // Stat flag bits within the column chunk stat_flags byte at COLUMN_CHUNK_STAT_FLAGS_OFF.
    // Layout mirrors the Rust writer (see parquet_metadata::types::StatFlags):
    //   bit 0 MIN_PRESENT, bit 1 MIN_INLINED, bit 2 MIN_EXACT,
    //   bit 3 MAX_PRESENT, bit 4 MAX_INLINED, bit 5 MAX_EXACT,
    //   bit 6 DISTINCT_COUNT_PRESENT, bit 7 NULL_COUNT_PRESENT.
    // Reading the 8-byte inline stat at COLUMN_CHUNK_MIN_STAT_OFF / COLUMN_CHUNK_MAX_STAT_OFF is
    // only meaningful when both PRESENT and INLINED are set for that side.
    private static final int STAT_FLAG_MAX_EXACT = 1 << 5;
    private static final int STAT_FLAG_MAX_INLINED = 1 << 4;
    private static final int STAT_FLAG_MAX_PRESENT = 1 << 3;
    private static final int STAT_FLAG_MIN_EXACT = 1 << 2;
    private static final int STAT_FLAG_MIN_INLINED = 1 << 1;
    private static final int STAT_FLAG_MIN_PRESENT = 1;
    private static final int STAT_FLAG_NULL_COUNT_PRESENT = 1 << 7;
    private final DirectUtf8String flyweightColName = new DirectUtf8String();
    private long addr;
    // CRC32 verification result for the currently bound _pm mapping. Set
    // true after the verified parse on the first resolveFooter so
    // subsequent resolves skip re-verification. Reset by clear().
    private boolean checksumVerified;
    private int columnCount;
    // Lazily built because most readers never resolve stable ids. Published via a
    // volatile write once complete so concurrent readers sharing this metadata never
    // race on map construction or mutation.
    private volatile @Nullable IntIntHashMap columnIdToIndex;
    // The resolved footer's dedup sort version section, 0 when absent.
    private long dedupSortVersionsAddr;
    private long fileSize;
    private long footerAddr;
    // The resolved footer's index row map section, 0 for the identity map.
    private long indexRowMapAddr;
    // Committed _pm snapshot size the native handle was parsed at.
    // Meaningful only while nativeReaderPtr != 0.
    private long nativeReaderFileSize;
    // Native handle to a JniParquetMetaReader bound to one _pm snapshot.
    // Created by the verified parse on the first resolveFooter (latest
    // snapshot) or lazily by getOrCreateNativeReaderPtr (resolved
    // snapshot); invalidated when a resolve selects a different snapshot;
    // freed by clear().
    private volatile long nativeReaderPtr;
    // Lazily attached Arc<FilePageIndex> pointer shared across worker copies of this reader.
    // Retained via retainPageIndex0 in of(other), released via releasePageIndex0 in clear().
    private volatile long pageIndexPtr;
    private volatile boolean isPageIndexAttempted;
    // Committed _pm size of the MVCC snapshot whose footer resolveFooter
    // settled on. Equals fileSize when the latest footer is selected, and a
    // smaller value when the chain walk picks an older footer. Reset by
    // clear(). Lets seqTxn-by-version reads target the selected footer.
    private long resolvedFileSize;
    private int rowGroupCount;

    /**
     * Populates {@code out} with the Parquet column indexes corresponding to {@code columnIndexes},
     * falling back to each column's original writer index so columns altered via
     * {@code ALTER COLUMN TYPE} still resolve to their column chunks in older Parquet partitions.
     */
    public static void collectProjectedColumns(
            ParquetMetaFileReader pm,
            TableReaderMetadata readerMeta,
            IntList columnIndexes,
            DirectIntList out
    ) {
        out.clear();
        for (int i = 0, n = columnIndexes.size(); i < n; i++) {
            final int col = columnIndexes.getQuick(i);
            int pqCol = pm.getColumnIndexById(readerMeta.getWriterIndex(col));
            if (pqCol < 0) {
                pqCol = pm.getColumnIndexById(readerMeta.getColumnMetadata(col).getOriginalWriterIndex());
            }
            if (pqCol >= 0) {
                out.add(pqCol);
            }
        }
    }

    /**
     * Single-open helper: opens the {@code _pm} file once, reads the
     * committed {@code parquet_meta_file_size} at offset 0, mmaps the file
     * at that size, calls {@code reader.of(addr, size)}, and closes the fd
     * before returning. The mmap survives the fd close. This is a one-open
     * replacement for the {@link #readParquetMetaFileSize} plus
     * {@link TableUtils#mapRO} plus {@link #of} sequence, used on the
     * partition-scan path where the per-partition syscall count matters.
     * <p>
     * Returns the mmap address, or {@code 0} if the file is missing,
     * unreadable, or holds an implausible {@code parquet_meta_file_size}
     * (in which case the reader is left cleared via {@link #clear()}).
     * <p>
     * The caller owns the returned mapping. After use:
     * <ul>
     *   <li>capture {@link #getFileSize()} BEFORE calling {@link #clear()}
     *       (clear zeros the field);</li>
     *   <li>call {@link #clear()} to release the native handle and zero the
     *       reader's fields;</li>
     *   <li>call {@code ff.munmap(addr, size, MemoryTag.MMAP_PARQUET_METADATA_READER)}
     *       to release the mapping. {@code clear()} must run before munmap;
     *       the native handle borrows from the mapping.</li>
     * </ul>
     *
     * @param ff     files facade
     * @param path   path to the {@code _pm} file
     * @param reader reader to bind the mapping to
     * @return the mapping address, or {@code 0} if the file is missing/invalid
     * @throws CairoException if the header claims a size larger than the file
     */
    public static long openAndMapRO(FilesFacade ff, LPSZ path, ParquetMetaFileReader reader) {
        // The reader is left cleared on failure (no addr, no fileSize, no
        // native handle), so the caller can use the return value alone as
        // the success/failure signal without inspecting reader state.
        reader.clear();
        final long fd = ff.openRO(path);
        if (fd < 0) {
            return 0;
        }
        try {
            final long parquetMetaFileSize = ff.readNonNegativeLong(fd, 0);
            if (parquetMetaFileSize < HEADER_FIXED_SIZE + FOOTER_TRAILER_SIZE) {
                return 0;
            }
            // Reject header-claimed sizes that exceed the actual file length.
            // Mapping more bytes than the file holds and reading past EOF would
            // SIGBUS the JVM; corruption / partial write / stale-header bugs
            // must surface as a clear error rather than crash the process.
            final long actualFileSize = ff.length(fd);
            if (parquetMetaFileSize > actualFileSize) {
                throw CairoException.critical(0)
                        .put("invalid _pm parquet_meta_file_size exceeds file length [parquetMetaFileSize=")
                        .put(parquetMetaFileSize)
                        .put(", actualFileSize=").put(actualFileSize)
                        .put(", path=").put(path).put(']');
            }
            final long addr = TableUtils.mapRO(ff, fd, parquetMetaFileSize, MemoryTag.MMAP_PARQUET_METADATA_READER);
            try {
                reader.of(addr, parquetMetaFileSize);
            } catch (Throwable t) {
                ff.munmap(addr, parquetMetaFileSize, MemoryTag.MMAP_PARQUET_METADATA_READER);
                throw t;
            }
            return addr;
        } finally {
            ff.close(fd);
        }
    }

    /**
     * Reads the committed {@code PARQUET_META_FILE_SIZE} field from a {@code _pm} file
     * without mapping the whole file. Callers that manage their own mapping
     * (e.g. via {@link io.questdb.cairo.vm.api.MemoryCMR}) use this to size the
     * full mapping. Never calls {@code ff.length()} -- the filesystem size is
     * not a valid commit boundary.
     * <p>
     * Returns {@code -1} if the file is missing, unreadable, or the header
     * holds an implausible {@code parquet_meta_file_size} (too small to contain a
     * header + trailer). This mirrors {@link FilesFacade#length} semantics:
     * non-positive return means "can't be used", and callers use that as a
     * "regenerate" or "missing" signal with a plain {@code <= 0} check
     * instead of catching exceptions. Propagates unrecoverable errors
     * (e.g. native allocation failure) as-is.
     * <p>
     * Throws {@link CairoException} when the header-claimed size exceeds the
     * actual file length: callers would otherwise mmap past EOF and SIGBUS
     * the JVM on the first read of the trailing region.
     *
     * @param ff   files facade
     * @param path path to the {@code _pm} file
     * @return the committed {@code parquet_meta_file_size} stored in the header, or
     * {@code -1} if the file cannot be opened or yields an invalid value
     * @throws CairoException if the header claims a size larger than the file
     */
    public static long readParquetMetaFileSize(FilesFacade ff, LPSZ path) {
        final long fd = ff.openRO(path);
        if (fd < 0) {
            return -1;
        }
        try {
            final long parquetMetaFileSize = ff.readNonNegativeLong(fd, 0);
            if (parquetMetaFileSize < HEADER_FIXED_SIZE + FOOTER_TRAILER_SIZE) {
                return -1;
            }
            // Reject header-claimed sizes that exceed the actual file length.
            // Mapping more bytes than the file holds and reading past EOF would
            // SIGBUS the JVM; corruption / partial write / stale-header bugs
            // must surface as a clear error rather than crash the process.
            final long actualFileSize = ff.length(fd);
            if (parquetMetaFileSize > actualFileSize) {
                throw CairoException.critical(0)
                        .put("invalid _pm parquet_meta_file_size exceeds file length [parquetMetaFileSize=")
                        .put(parquetMetaFileSize)
                        .put(", actualFileSize=").put(actualFileSize)
                        .put(", path=").put(path).put(']');
            }
            return parquetMetaFileSize;
        } finally {
            ff.close(fd);
        }
    }

    @Override
    public boolean canSkipRowGroup(int rowGroupIndex, DirectLongList filters, long filterBufEnd) {
        assert filters.size() % ParquetRowGroupFilter.LONGS_PER_FILTER == 0;
        return canSkipRowGroupInMeta0(
                getOrCreateNativeReaderPtr(),
                rowGroupIndex,
                filters.getAddress(),
                (int) (filters.size() / ParquetRowGroupFilter.LONGS_PER_FILTER),
                filterBufEnd
        );
    }

    /**
     * Evaluates static {@code filters} and dynamic single-key runtime filters ({@code rfFilters}) against
     * {@code _pm} row-group statistics and inline Bloom filters.
     *
     * @return {@code -2} to keep the row group, {@code -1} when skipped by static {@code filters}, or
     * {@code rfIndex >= 0} when skipped by {@code rfFilters[rfIndex]}
     */
    public int canSkipRowGroupWithRf(
            int rowGroupIndex,
            @Nullable DirectLongList filters,
            long filterBufEnd,
            @Nullable DirectLongList rfFilters
    ) {
        final long filtersPtr = filters != null && filters.size() > 0 ? filters.getAddress() : 0;
        final int filterCount = filters != null && filters.size() > 0
                ? (int) (filters.size() / ParquetRowGroupFilter.LONGS_PER_FILTER)
                : 0;
        final long rfPtr = rfFilters != null && rfFilters.size() > 0 ? rfFilters.getAddress() : 0;
        final int rfCount = rfFilters != null && rfFilters.size() > 0 ? (int) (rfFilters.size() >>> 1) : 0;
        return canSkipRowGroupInMetaWithRf0(
                getOrCreateNativeReaderPtr(),
                rowGroupIndex,
                filtersPtr,
                filterCount,
                filterBufEnd,
                rfPtr,
                rfCount
        );
    }

    public void clear() {
        synchronized (this) {
            if (nativeReaderPtr != 0) {
                destroyNativeReader(nativeReaderPtr);
                nativeReaderPtr = 0;
                nativeReaderFileSize = 0;
            }
            if (pageIndexPtr != 0) {
                releasePageIndex0(pageIndexPtr);
                pageIndexPtr = 0;
            }
            isPageIndexAttempted = false;
        }
        this.addr = 0;
        this.fileSize = 0;
        this.resolvedFileSize = 0;
        this.footerAddr = 0;
        this.indexRowMapAddr = 0;
        this.dedupSortVersionsAddr = 0;
        this.columnCount = 0;
        this.columnIdToIndex = null;
        this.rowGroupCount = 0;
        this.checksumVerified = false;
    }

    /**
     * Appends to {@code out} the index row ranges {@code [lo, hi)} that partition rows {@code [rowLo, rowHi)} map to,
     * merging row groups whose index rows are contiguous.
     */
    public void collectIndexRowRanges(long rowLo, long rowHi, LongList out) {
        final int outLo = out.size();
        long rowGroupStartRow = 0;
        for (int i = 0; i < rowGroupCount && rowGroupStartRow < rowHi; i++) {
            final long rowGroupEndRow = rowGroupStartRow + getRowGroupSize(i);
            final long lo = Math.max(rowLo, rowGroupStartRow);
            final long hi = Math.min(rowHi, rowGroupEndRow);
            if (lo < hi) {
                final long shift = getRowGroupIndexRowLo(i, rowGroupStartRow) - rowGroupStartRow;
                final int n = out.size();
                if (n > outLo && out.getQuick(n - 1) == lo + shift) {
                    // Contiguous in index rows with the previous range: extend it.
                    out.setQuick(n - 1, hi + shift);
                } else {
                    out.add(lo + shift, hi + shift);
                }
            }
            rowGroupStartRow = rowGroupEndRow;
        }
    }

    /**
     * Lists row groups in index row order, the order an index build must add them in.
     */
    public void collectRowGroupsInIndexRowOrder(IntList rowGroupOrder, LongList rowGroupIndexRowLos) {
        rowGroupOrder.clear();
        rowGroupIndexRowLos.clear();
        long rowGroupStartRow = 0;
        boolean isSorted = true;
        for (int i = 0; i < rowGroupCount; i++) {
            final long indexRowLo = getRowGroupIndexRowLo(i, rowGroupStartRow);
            isSorted &= i == 0 || indexRowLo > rowGroupIndexRowLos.getQuick(i - 1);
            rowGroupIndexRowLos.add(indexRowLo);
            rowGroupOrder.add(i);
            rowGroupStartRow += getRowGroupSize(i);
        }
        if (!isSorted) {
            for (int i = 1; i < rowGroupCount; i++) {
                final int rowGroup = rowGroupOrder.getQuick(i);
                final long indexRowLo = rowGroupIndexRowLos.getQuick(rowGroup);
                int j = i - 1;
                while (j >= 0 && rowGroupIndexRowLos.getQuick(rowGroupOrder.getQuick(j)) > indexRowLo) {
                    rowGroupOrder.setQuick(j + 1, rowGroupOrder.getQuick(j));
                    j--;
                }
                rowGroupOrder.setQuick(j + 1, rowGroup);
            }
        }
    }

    public long getAddr() {
        return addr;
    }

    public long getChunkMaxStat(int rowGroupIndex, int columnIndex) {
        assert rowGroupIndex >= 0 && rowGroupIndex < rowGroupCount;
        assert columnIndex >= 0 && columnIndex < columnCount;
        long chunkAddr = columnChunkAddr(rowGroupIndex, columnIndex);
        assert (Unsafe.getByte(chunkAddr + COLUMN_CHUNK_STAT_FLAGS_OFF) & (STAT_FLAG_MAX_PRESENT | STAT_FLAG_MAX_INLINED))
                == (STAT_FLAG_MAX_PRESENT | STAT_FLAG_MAX_INLINED)
                : "max_stat absent or not inlined for row group " + rowGroupIndex + ", column " + columnIndex;
        return Unsafe.getLong(chunkAddr + COLUMN_CHUNK_MAX_STAT_OFF);
    }

    public long getChunkMinStat(int rowGroupIndex, int columnIndex) {
        assert rowGroupIndex >= 0 && rowGroupIndex < rowGroupCount;
        assert columnIndex >= 0 && columnIndex < columnCount;
        long chunkAddr = columnChunkAddr(rowGroupIndex, columnIndex);
        assert (Unsafe.getByte(chunkAddr + COLUMN_CHUNK_STAT_FLAGS_OFF) & (STAT_FLAG_MIN_PRESENT | STAT_FLAG_MIN_INLINED))
                == (STAT_FLAG_MIN_PRESENT | STAT_FLAG_MIN_INLINED)
                : "min_stat absent or not inlined for row group " + rowGroupIndex + ", column " + columnIndex;
        return Unsafe.getLong(chunkAddr + COLUMN_CHUNK_MIN_STAT_OFF);
    }

    public long getChunkNullCount(int rowGroupIndex, int columnIndex) {
        assert rowGroupIndex >= 0 && rowGroupIndex < rowGroupCount;
        assert columnIndex >= 0 && columnIndex < columnCount;
        long chunkAddr = columnChunkAddr(rowGroupIndex, columnIndex);
        assert (Unsafe.getByte(chunkAddr + COLUMN_CHUNK_STAT_FLAGS_OFF) & STAT_FLAG_NULL_COUNT_PRESENT) != 0
                : "null_count absent for row group " + rowGroupIndex + ", column " + columnIndex;
        return Unsafe.getLong(chunkAddr + COLUMN_CHUNK_NULL_COUNT_OFF);
    }

    /**
     * The byte of the Parquet file that the column chunk starts at, with its dictionary page if it has one.
     */
    public long getChunkOffset(int rowGroupIndex, int columnIndex) {
        assert rowGroupIndex >= 0 && rowGroupIndex < rowGroupCount;
        assert columnIndex >= 0 && columnIndex < columnCount;
        return Unsafe.getLong(columnChunkAddr(rowGroupIndex, columnIndex) + COLUMN_CHUNK_BYTE_RANGE_START_OFF);
    }

    /**
     * The bytes that the pages of the column chunk take in the Parquet file, with their headers.
     */
    public long getChunkSize(int rowGroupIndex, int columnIndex) {
        assert rowGroupIndex >= 0 && rowGroupIndex < rowGroupCount;
        assert columnIndex >= 0 && columnIndex < columnCount;
        return Unsafe.getLong(columnChunkAddr(rowGroupIndex, columnIndex) + COLUMN_CHUNK_TOTAL_COMPRESSED_OFF);
    }

    public int getChunkStatFlags(int rowGroupIndex, int columnIndex) {
        assert rowGroupIndex >= 0 && rowGroupIndex < rowGroupCount;
        assert columnIndex >= 0 && columnIndex < columnCount;
        return Unsafe.getByte(columnChunkAddr(rowGroupIndex, columnIndex) + COLUMN_CHUNK_STAT_FLAGS_OFF) & 0xFF;
    }

    public int getChunkMinStatSize(int rowGroupIndex, int columnIndex) {
        assert rowGroupIndex >= 0 && rowGroupIndex < rowGroupCount;
        assert columnIndex >= 0 && columnIndex < columnCount;
        return Unsafe.getByte(columnChunkAddr(rowGroupIndex, columnIndex) + COLUMN_CHUNK_STAT_SIZES_OFF) & 0x0F;
    }

    public int getChunkMaxStatSize(int rowGroupIndex, int columnIndex) {
        assert rowGroupIndex >= 0 && rowGroupIndex < rowGroupCount;
        assert columnIndex >= 0 && columnIndex < columnCount;
        return (Unsafe.getByte(columnChunkAddr(rowGroupIndex, columnIndex) + COLUMN_CHUNK_STAT_SIZES_OFF) >>> 4) & 0x0F;
    }

    public long getChunkNumValues(int rowGroupIndex, int columnIndex) {
        assert rowGroupIndex >= 0 && rowGroupIndex < rowGroupCount;
        assert columnIndex >= 0 && columnIndex < columnCount;
        return Unsafe.getLong(columnChunkAddr(rowGroupIndex, columnIndex) + COLUMN_CHUNK_NUM_VALUES_OFF);
    }

    public boolean hasExactInlinedMaxStat(int rowGroupIndex, int columnIndex) {
        final int required = STAT_FLAG_MAX_PRESENT | STAT_FLAG_MAX_INLINED | STAT_FLAG_MAX_EXACT;
        return (getChunkStatFlags(rowGroupIndex, columnIndex) & required) == required;
    }

    public boolean hasExactInlinedMinStat(int rowGroupIndex, int columnIndex) {
        final int required = STAT_FLAG_MIN_PRESENT | STAT_FLAG_MIN_INLINED | STAT_FLAG_MIN_EXACT;
        return (getChunkStatFlags(rowGroupIndex, columnIndex) & required) == required;
    }

    public boolean hasInlinedMaxStat(int rowGroupIndex, int columnIndex) {
        final int required = STAT_FLAG_MAX_PRESENT | STAT_FLAG_MAX_INLINED;
        return (getChunkStatFlags(rowGroupIndex, columnIndex) & required) == required;
    }

    public boolean hasInlinedMinStat(int rowGroupIndex, int columnIndex) {
        final int required = STAT_FLAG_MIN_PRESENT | STAT_FLAG_MIN_INLINED;
        return (getChunkStatFlags(rowGroupIndex, columnIndex) & required) == required;
    }

    boolean hasInlineMaxStat(int rowGroupIndex, int columnIndex) {
        return hasInlinedMaxStat(rowGroupIndex, columnIndex);
    }

    public int getColumnCount() {
        return columnCount;
    }

    public int getColumnId(int columnIndex) {
        return Unsafe.getInt(columnDescriptorAddr(columnIndex) + COL_DESC_ID_OFF);
    }

    /**
     * Finds a column by name (linear scan). Returns -1 if not found.
     */
    public int getColumnIndex(CharSequence name) {
        for (int i = 0; i < columnCount; i++) {
            if (Utf8s.equalsUtf16(name, getColumnName(i))) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Finds a column by its stable id (the table writer index). The first lookup
     * for a reader binding builds an id-to-dense-index map; subsequent lookups are
     * constant time. Mirrors
     * {@code PageFrameMemoryPool.buildColumnIdMap}: external Parquet files without
     * QuestDB field ids (all -1) fall back to positional indexing. Returns -1 if
     * no column matches. Unlike {@link #getColumnIndex(CharSequence)}, this stays
     * correct across column renames because the id never changes.
     */
    public int getColumnIndexById(int columnId) {
        if (columnId < 0 || columnCount == 0) {
            return -1;
        }
        IntIntHashMap map = columnIdToIndex;
        if (map == null) {
            map = buildColumnIdToIndex();
        }
        return map.get(columnId);
    }

    /**
     * Returns the parquet max definition level for the column. 0 means the field is
     * Required (no definition-level stream, pages carry no nulls); a positive value
     * means Optional. Legacy files (written before BYTE/SHORT/CHAR/SYMBOL became
     * Optional) carry 0 here for those columns, so callers use this to detect a
     * source file whose pages would be corrupt under a migrated Optional footer.
     */
    public int getColumnMaxDefLevel(int columnIndex) {
        return Unsafe.getByte(columnDescriptorAddr(columnIndex) + COL_DESC_MAX_DEF_LEVEL_OFF) & 0xFF;
    }

    public int getColumnMaxRepLevel(int columnIndex) {
        return Unsafe.getByte(columnDescriptorAddr(columnIndex) + COL_DESC_MAX_REP_LEVEL_OFF) & 0xFF;
    }

    public int getColumnPhysicalType(int columnIndex) {
        return Unsafe.getByte(columnDescriptorAddr(columnIndex) + COL_DESC_PHYSICAL_TYPE_OFF) & 0xFF;
    }

    public boolean isColumnUnsignedInt(int columnIndex) {
        return (Unsafe.getInt(columnDescriptorAddr(columnIndex) + COL_DESC_FLAGS_OFF) & COL_DESC_FLAG_UNSIGNED_INT) != 0;
    }

    public boolean isWrittenByQuestDB() {
        assert footerAddr != 0;
        return (Unsafe.getLong(footerAddr + FOOTER_FEATURE_FLAGS_OFF) & WRITTEN_BY_QUESTDB_FOOTER_FLAG) != 0;
    }

    /**
     * Returns the column name for the given column index as a flyweight
     * over the mmaped _pm data. The returned reference is reused across
     * calls — callers must not hold it past the next call.
     */
    public DirectUtf8String getColumnName(int columnIndex) {
        long descAddr = columnDescriptorAddr(columnIndex);
        long nameOffset = Unsafe.getLong(descAddr + COL_DESC_NAME_OFFSET_OFF);
        int nameLength = Unsafe.getInt(descAddr + COL_DESC_NAME_LENGTH_OFF);
        long nameAddr = addr + nameOffset;
        return flyweightColName.of(nameAddr, nameAddr + nameLength, true);
    }

    public int getColumnType(int columnIndex) {
        return Unsafe.getInt(columnDescriptorAddr(columnIndex) + COL_DESC_COL_TYPE_OFF);
    }

    /**
     * Returns the column index of the designated timestamp, or -1 if none.
     */
    public int getDesignatedTimestampColumnIndex() {
        return Unsafe.getInt(addr + HEADER_DESIGNATED_TS_OFF);
    }

    public long getFileSize() {
        return fileSize;
    }

    /**
     * Index rows the symbol indexes cover, dead rows included; see {@link #getRowGroupIndexRowLo(int, long)}.
     */
    public long getIndexRowCount() {
        return indexRowMapAddr != 0 ? Unsafe.getLong(indexRowMapAddr) : getPartitionRowCount();
    }

    /**
     * Returns the native reader handle, allocating it lazily when the
     * verified parse from {@link #resolveFooter(long)} was not retained.
     * The handle caches the parsed {@code _pm} header / footer / feature-flag
     * layout so repeated JNI calls (filter pruning, row-group decode, footer
     * field reads) avoid reparsing. It is bound to the snapshot the preceding
     * {@link #resolveFooter(long)} settled on — the native and Java sides
     * always describe the same footer — and a re-resolve that selects a
     * different snapshot invalidates it. Freed by {@link #clear()}.
     */
    public long getOrCreateNativeReaderPtr() {
        assert isOpen();
        long ptr = nativeReaderPtr;
        if (ptr == 0) {
            synchronized (this) {
                ptr = nativeReaderPtr;
                if (ptr == 0) {
                    ptr = createNativeReader(addr, resolvedFileSize, false);
                    nativeReaderFileSize = resolvedFileSize;
                    nativeReaderPtr = ptr;
                }
            }
        }
        return ptr;
    }

    /**
     * Derives the parquet file size from the _pm footer metadata.
     * parquetFileSize = PARQUET_FOOTER_OFFSET + PARQUET_FOOTER_LENGTH + PARQUET_TRAILER_SIZE
     * (4B parquet footer length field + 4B PAR1 magic)
     */
    public long getParquetFileSize() {
        long parquetFooterOffset = Unsafe.getLong(footerAddr + FOOTER_PARQUET_FOOTER_OFFSET_OFF);
        int parquetFooterLength = Unsafe.getInt(footerAddr + FOOTER_PARQUET_FOOTER_LENGTH_OFF);
        return parquetFooterOffset + Integer.toUnsignedLong(parquetFooterLength) + PARQUET_TRAILER_SIZE;
    }

    public long getParquetFooterLength() {
        return Integer.toUnsignedLong(Unsafe.getInt(footerAddr + FOOTER_PARQUET_FOOTER_LENGTH_OFF));
    }

    public long getParquetFooterOffset() {
        return Unsafe.getLong(footerAddr + FOOTER_PARQUET_FOOTER_OFFSET_OFF);
    }

    public long getPageIndexPtr() {
        return pageIndexPtr;
    }

    public boolean hasAttemptedPageIndex() {
        return isPageIndexAttempted;
    }

    @TestOnly
    public long getNativeReaderPtrForTest() {
        return nativeReaderPtr;
    }

    @TestOnly
    public boolean hasNativeReader() {
        return nativeReaderPtr != 0;
    }

    /**
     * Destroys the cached native reader handle while keeping the resolved Java-side
     * {@code _pm} metadata layout intact so cached prototype entries hold no idle
     * Rust reader allocations.
     */
    public void releaseNativeReader() {
        synchronized (this) {
            if (nativeReaderPtr != 0) {
                destroyNativeReader(nativeReaderPtr);
                nativeReaderPtr = 0;
                nativeReaderFileSize = 0;
            }
        }
    }

    public synchronized void attachPageIndex(long ptr) {
        if (pageIndexPtr != 0) {
            if (ptr != 0) {
                releasePageIndex0(ptr);
            }
            isPageIndexAttempted = true;
            return;
        }
        pageIndexPtr = ptr;
        isPageIndexAttempted = true;
    }

    public synchronized void markPageIndexAttempted() {
        isPageIndexAttempted = true;
    }

    /**
     * Retains and copies the attached {@code FilePageIndex} (and attempted flag) from {@code source}
     * into this reader if this reader does not already hold one. Returns {@code true} when this
     * reader newly receives a non-zero page index pointer.
     */
    public boolean copyPageIndexFrom(ParquetMetaFileReader source) {
        final long sharedPageIndex;
        final boolean isAttempted;
        synchronized (source) {
            sharedPageIndex = source.pageIndexPtr;
            isAttempted = source.isPageIndexAttempted;
            if (sharedPageIndex != 0) {
                retainPageIndex0(sharedPageIndex);
            }
        }
        if (!isAttempted) {
            assert sharedPageIndex == 0;
            return false;
        }
        synchronized (this) {
            if (this.pageIndexPtr != 0) {
                if (sharedPageIndex != 0) {
                    releasePageIndex0(sharedPageIndex);
                }
                this.isPageIndexAttempted = true;
                return false;
            }
            this.pageIndexPtr = sharedPageIndex;
            this.isPageIndexAttempted = true;
            return sharedPageIndex != 0;
        }
    }

    public long createPageIndexFromFooter(long allocator, long footerPtr, long footerLen) {
        if (!isOpen() || allocator == 0 || footerPtr == 0 || footerLen <= 0) {
            return 0;
        }
        return createPageIndexFromFooter0(allocator, footerPtr, footerLen, rowGroupCount, columnCount);
    }

    public int planRgIndexRanges(
            int rowGroupIndex,
            @Nullable DirectLongList filters,
            @Nullable DirectIntList offsetCols,
            long parquetFileSize,
            long gapBytes,
            DirectLongList outRanges
    ) {
        final long pi = pageIndexPtr;
        if (pi == 0) {
            outRanges.clear();
            return 0;
        }
        final long filtersPtr = filters != null && filters.size() > 0 ? filters.getAddress() : 0;
        final int filterCount = filters != null ? (int) (filters.size() / ParquetRowGroupFilter.LONGS_PER_FILTER) : 0;
        final long colsPtr = offsetCols != null && offsetCols.size() > 0 ? offsetCols.getAddress() : 0;
        final int colsCount = offsetCols != null ? (int) offsetCols.size() : 0;
        outRanges.clear();
        if (outRanges.getCapacity() < 16) {
            outRanges.ensureCapacity(16);
        }
        while (true) {
            final int maxRanges = (int) (outRanges.getCapacity() >>> 1);
            final int res = planRgIndexRanges0(
                    pi,
                    rowGroupIndex,
                    filtersPtr,
                    filterCount,
                    colsPtr,
                    colsCount,
                    parquetFileSize,
                    gapBytes,
                    outRanges.getAddress(),
                    maxRanges
            );
            if (res < 0) {
                final int needed = -res;
                outRanges.ensureCapacity(2L * needed);
                continue;
            }
            outRanges.setPos(2L * res);
            return res;
        }
    }

    public void loadRgOffsetIndexes(
            int rowGroupIndex,
            long parquetFileSize,
            DirectLongList bufMeta,
            int bufCount,
            @Nullable DirectIntList cols
    ) {
        final long pi = pageIndexPtr;
        if (pi == 0 || bufCount <= 0 || cols == null || cols.size() == 0) {
            return;
        }
        loadRgOffsetIndexes0(
                pi,
                getOrCreateNativeReaderPtr(),
                rowGroupIndex,
                parquetFileSize,
                bufMeta.getAddress(),
                bufCount,
                cols.getAddress(),
                (int) cols.size()
        );
    }

    /**
     * Evaluates page-level pruning for {@code rowGroupIndex}. Returns {@code -1} when all rows survive
     * (or page indexes are absent), {@code 0} when the entire row group is pruned, or {@code N > 0}
     * with {@code N} surviving {@code (rowLo, rowHi)} pairs written into {@code outRanges}.
     */
    public int pruneRowGroupPages(
            int rowGroupIndex,
            long parquetFileSize,
            long filePtr,
            @Nullable DirectLongList bufMeta,
            int bufCount,
            DirectLongList filters,
            long filterBufEnd,
            DirectLongList outRanges
    ) {
        return pruneRowGroupPagesWithRf(
                rowGroupIndex,
                parquetFileSize,
                filePtr,
                bufMeta,
                bufCount,
                filters,
                filterBufEnd,
                null,
                null,
                outRanges
        );
    }

    /**
     * Evaluates page-level pruning for {@code rowGroupIndex} using static {@code filters} and/or dynamic
     * {@code rfFilters} ({@code [parquetColIdx | (qdbColType << 32), rfHandle]} pairs). Writes per-RF
     * {@code [prunedPages, totalPages]} pairs into {@code outRfStats} when {@code rfFilters} is non-empty.
     */
    public int pruneRowGroupPagesWithRf(
            int rowGroupIndex,
            long parquetFileSize,
            long filePtr,
            @Nullable DirectLongList bufMeta,
            int bufCount,
            @Nullable DirectLongList filters,
            long filterBufEnd,
            @Nullable DirectLongList rfFilters,
            @Nullable DirectLongList outRfStats,
            DirectLongList outRanges
    ) {
        final long pi = pageIndexPtr;
        final int filterCount = filters != null && filters.size() > 0
                ? (int) (filters.size() / ParquetRowGroupFilter.LONGS_PER_FILTER)
                : 0;
        final int rfFilterCount = rfFilters != null && rfFilters.size() > 0
                ? (int) (rfFilters.size() >>> 1)
                : 0;
        if (outRfStats != null) {
            outRfStats.clear();
        }
        if (pi == 0 || (filterCount == 0 && rfFilterCount == 0)) {
            return -1;
        }
        assert filters == null || filters.size() % ParquetRowGroupFilter.LONGS_PER_FILTER == 0;
        assert rfFilters == null || (rfFilters.size() & 1L) == 0;
        final long bufMetaPtr = bufMeta != null && bufCount > 0 ? bufMeta.getAddress() : 0;
        final long filtersPtr = filterCount > 0 ? filters.getAddress() : 0;
        final long rfFiltersPtr = rfFilterCount > 0 ? rfFilters.getAddress() : 0;
        long outRfStatsPtr = 0;
        if (rfFilterCount > 0) {
            assert outRfStats != null;
            outRfStats.ensureCapacity(2L * rfFilterCount);
            outRfStatsPtr = outRfStats.getAddress();
        }
        outRanges.clear();
        if (outRanges.getCapacity() < 16) {
            outRanges.ensureCapacity(16);
        }
        while (true) {
            final int maxRanges = (int) (outRanges.getCapacity() >>> 1);
            final int res = pruneRowGroupPagesInMetaWithRf0(
                    getOrCreateNativeReaderPtr(),
                    pi,
                    rowGroupIndex,
                    parquetFileSize,
                    filePtr,
                    bufMetaPtr,
                    bufCount,
                    filtersPtr,
                    filterCount,
                    filterBufEnd,
                    rfFiltersPtr,
                    rfFilterCount,
                    outRfStatsPtr,
                    outRanges.getAddress(),
                    maxRanges
            );
            if (res < -1) {
                final int needed = -(res + 2);
                outRanges.ensureCapacity(2L * needed);
                continue;
            }
            if (rfFilterCount > 0 && outRfStats != null) {
                outRfStats.setPos(2L * rfFilterCount);
            }
            if (res > 0) {
                outRanges.setPos(2L * res);
            }
            return res;
        }
    }

    /**
     * Computes page-boundary-aligned intra-row-group slices over {@code [rowLo, rowHi)}.
     * Writes {@code N} {@code (lo, hi)} pairs into {@code outRanges} and returns {@code N}.
     */
    public int computeRgPageSlices(
            int rowGroupIndex,
            long parquetFileSize,
            long filePtr,
            @Nullable DirectIntList projectedCols,
            int rowLo,
            int rowHi,
            int targetSlices,
            int minSliceRows,
            DirectLongList outRanges
    ) {
        outRanges.clear();
        if (rowLo >= rowHi) {
            return 0;
        }
        final long pi = pageIndexPtr;
        if (pi == 0 || targetSlices <= 1 || minSliceRows <= 0) {
            outRanges.add(rowLo);
            outRanges.add(rowHi);
            return 1;
        }
        final long colsPtr = projectedCols != null && projectedCols.size() > 0 ? projectedCols.getAddress() : 0;
        final int colsCount = projectedCols != null ? (int) projectedCols.size() : 0;
        if (outRanges.getCapacity() < 16) {
            outRanges.ensureCapacity(16);
        }
        while (true) {
            final int maxRanges = (int) (outRanges.getCapacity() >>> 1);
            final int res = computeRgPageSlicesInMeta0(
                    getOrCreateNativeReaderPtr(),
                    pi,
                    rowGroupIndex,
                    parquetFileSize,
                    filePtr,
                    colsPtr,
                    colsCount,
                    rowLo,
                    rowHi,
                    targetSlices,
                    minSliceRows,
                    outRanges.getAddress(),
                    maxRanges
            );
            if (res < 0) {
                final int needed = -res;
                outRanges.ensureCapacity(2L * needed);
                continue;
            }
            outRanges.setPos(2L * res);
            return res;
        }
    }

    /**
     * Returns the total number of rows across all row groups, summed on
     * demand. Cost is O(rowGroupCount); called on the parquet attach path
     * only. Requires {@link #resolveFooter(long)} to have run first.
     */
    public long getPartitionRowCount() {
        long total = 0;
        for (int i = 0; i < rowGroupCount; i++) {
            total += Unsafe.getLong(rowGroupBlockAddr(i));
        }
        return total;
    }

    /**
     * Returns the committed {@code _pm} size of the footer {@link #resolveFooter}
     * settled on -- the committed head {@code N}. It drives the in-place-update
     * parse anchor and differs from {@link #getFileSize()} (the mapped / header
     * size) once a dead footer is present. Returns {@code 0} before
     * {@link #resolveFooter} has run.
     */
    public long getResolvedFileSize() {
        return resolvedFileSize;
    }

    /**
     * Reads the seqTxn from the currently resolved footer (the snapshot selected by the
     * preceding resolveFooter call), a field read off the cached native reader. Returns
     * -1 when that footer carries no seqTxn. Caller must hold an open, resolved reader
     * (isOpen()).
     */
    public long getResolvedSeqTxn() {
        return readSeqTxn0(getOrCreateNativeReaderPtr());
    }

    /**
     * Returns the compressed byte size of the row group's column chunks (pages with
     * headers), excluding column/offset indexes and bloom filters. O(columnCount).
     *
     * @param rowGroupIndex zero-based row group index
     * @return compressed byte size of the row group's column chunks
     */
    public long getRowGroupCompressedSize(int rowGroupIndex) {
        assert rowGroupIndex >= 0 && rowGroupIndex < rowGroupCount;
        long total = 0;
        for (int c = 0; c < columnCount; c++) {
            total += Unsafe.getLong(columnChunkAddr(rowGroupIndex, c) + COLUMN_CHUNK_TOTAL_COMPRESSED_OFF);
        }
        return total;
    }

    public int getRowGroupCount() {
        return rowGroupCount;
    }

    /**
     * The table dedup version ({@code _meta} offset 64) whose keys sort the row group's rows within each
     * designated timestamp, in column id order with WAL apply's physical comparisons; {@link #DEDUP_SORT_VERSION_UNSET}
     * when the footer makes no such claim. Compare with the table's current dedup version before relying on it.
     */
    public long getRowGroupDedupSortVersion(int rowGroupIndex) {
        assert rowGroupIndex >= 0 && rowGroupIndex < rowGroupCount;
        if (dedupSortVersionsAddr == 0) {
            return DEDUP_SORT_VERSION_UNSET;
        }
        return Unsafe.getLong(dedupSortVersionsAddr + (long) rowGroupIndex * Long.BYTES);
    }

    /**
     * Index row the symbol indexes store for a row group's first row; {@code rowGroupStartRow} under identity.
     */
    public long getRowGroupIndexRowLo(int rowGroupIndex, long rowGroupStartRow) {
        assert rowGroupIndex >= 0 && rowGroupIndex < rowGroupCount;
        if (indexRowMapAddr == 0) {
            return rowGroupStartRow;
        }
        return Unsafe.getLong(indexRowMapAddr + Long.BYTES + (long) rowGroupIndex * Long.BYTES);
    }

    /**
     * Returns the maximum timestamp from the specified row group's column chunk.
     * Reads the inline max_stat (i64) at offset 56 within the column chunk.
     * <p>
     * Assumes the column chunk has both {@code MAX_PRESENT} and {@code MAX_INLINED}
     * bits set in its {@code stat_flags} byte. The designated-timestamp column is
     * always written this way by the QuestDB writer, so this is an invariant. The
     * assertion catches any violation in tests / CI (runs with {@code -ea}) without
     * imposing branch overhead in production.
     *
     * @param rowGroupIndex        zero-based row group index
     * @param timestampColumnIndex column index of the designated timestamp
     * @return max timestamp value (epoch micros)
     */
    public long getRowGroupMaxTimestamp(int rowGroupIndex, int timestampColumnIndex) {
        assert rowGroupIndex >= 0 && rowGroupIndex < rowGroupCount;
        assert timestampColumnIndex >= 0 && timestampColumnIndex < columnCount;
        long chunkAddr = columnChunkAddr(rowGroupIndex, timestampColumnIndex);
        assert (Unsafe.getByte(chunkAddr + COLUMN_CHUNK_STAT_FLAGS_OFF) & (STAT_FLAG_MAX_PRESENT | STAT_FLAG_MAX_INLINED))
                == (STAT_FLAG_MAX_PRESENT | STAT_FLAG_MAX_INLINED)
                : "max_stat absent or not inlined for row group " + rowGroupIndex + ", column " + timestampColumnIndex;
        return Unsafe.getLong(chunkAddr + COLUMN_CHUNK_MAX_STAT_OFF);
    }

    /**
     * Returns the minimum timestamp from the specified row group's column chunk.
     * Reads the inline min_stat (i64) at offset 48 within the column chunk.
     * <p>
     * Assumes the column chunk has both {@code MIN_PRESENT} and {@code MIN_INLINED}
     * bits set in its {@code stat_flags} byte. The designated-timestamp column is
     * always written this way by the QuestDB writer, so this is an invariant. The
     * assertion catches any violation in tests / CI (runs with {@code -ea}) without
     * imposing branch overhead in production.
     *
     * @param rowGroupIndex        zero-based row group index
     * @param timestampColumnIndex column index of the designated timestamp
     * @return min timestamp value (epoch micros)
     */
    public long getRowGroupMinTimestamp(int rowGroupIndex, int timestampColumnIndex) {
        assert rowGroupIndex >= 0 && rowGroupIndex < rowGroupCount;
        assert timestampColumnIndex >= 0 && timestampColumnIndex < columnCount;
        long chunkAddr = columnChunkAddr(rowGroupIndex, timestampColumnIndex);
        assert (Unsafe.getByte(chunkAddr + COLUMN_CHUNK_STAT_FLAGS_OFF) & (STAT_FLAG_MIN_PRESENT | STAT_FLAG_MIN_INLINED))
                == (STAT_FLAG_MIN_PRESENT | STAT_FLAG_MIN_INLINED)
                : "min_stat absent or not inlined for row group " + rowGroupIndex + ", column " + timestampColumnIndex;
        return Unsafe.getLong(chunkAddr + COLUMN_CHUNK_MIN_STAT_OFF);
    }

    /**
     * Returns the number of rows in the specified row group.
     *
     * @param rowGroupIndex zero-based row group index
     * @return NUM_ROWS (u64) from the row group block header
     */
    public long getRowGroupSize(int rowGroupIndex) {
        assert rowGroupIndex >= 0 && rowGroupIndex < rowGroupCount;
        return Unsafe.getLong(rowGroupBlockAddr(rowGroupIndex));
    }

    /**
     * Effective number of sorting columns. The {@code SORTING_IS_DTS_ASC} flag
     * omits the explicit array and means a single sort column (the ascending
     * designated timestamp).
     */
    @TestOnly
    public int getSortingColumnCount() {
        if ((Unsafe.getLong(addr + HEADER_FEATURE_FLAGS_OFF) & SORTING_IS_DTS_ASC_FEATURE_FLAG) != 0) {
            return 1;
        }
        return Unsafe.getInt(addr + HEADER_SORTING_COL_CNT_OFF);
    }

    /**
     * Dense parquet column position of the sort key at {@code sortingColumnIndex}
     * (the designated timestamp under {@code SORTING_IS_DTS_ASC}, else the explicit
     * array). {@code sortingColumnIndex} must be in {@code [0, getSortingColumnCount())};
     * the assertion guards the unchecked native read on the explicit-array branch.
     */
    @TestOnly
    public int getSortingColumnIndex(int sortingColumnIndex) {
        assert sortingColumnIndex >= 0 && sortingColumnIndex < getSortingColumnCount();
        if ((Unsafe.getLong(addr + HEADER_FEATURE_FLAGS_OFF) & SORTING_IS_DTS_ASC_FEATURE_FLAG) != 0) {
            return getDesignatedTimestampColumnIndex();
        }
        final long sortingArrayAddr = addr + HEADER_FIXED_SIZE + (long) columnCount * COLUMN_DESCRIPTOR_SIZE;
        return Unsafe.getInt(sortingArrayAddr + (long) sortingColumnIndex * Integer.BYTES);
    }

    /**
     * Returns the accumulated dead bytes in the parquet file tracked by the _pm footer.
     */
    public long getUnusedBytes() {
        return Unsafe.getLong(footerAddr + FOOTER_UNUSED_BYTES_OFF);
    }

    public boolean hasChunkNullCount(int rowGroupIndex, int columnIndex) {
        return (getChunkStatFlags(rowGroupIndex, columnIndex) & STAT_FLAG_NULL_COUNT_PRESENT) != 0;
    }

    public boolean hasChunkNulls(int columnIndex) {
        for (int rowGroupIndex = 0; rowGroupIndex < rowGroupCount; rowGroupIndex++) {
            if (hasChunkNullCount(rowGroupIndex, columnIndex) && getChunkNullCount(rowGroupIndex, columnIndex) > 0) {
                return true;
            }
        }
        return false;
    }

    public boolean hasIndexRowMap() {
        return indexRowMapAddr != 0;
    }

    public boolean hasNoChunkNulls(int columnIndex) {
        for (int rowGroupIndex = 0; rowGroupIndex < rowGroupCount; rowGroupIndex++) {
            if (!hasChunkNullCount(rowGroupIndex, columnIndex) || getChunkNullCount(rowGroupIndex, columnIndex) > 0) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the column holds a non-NULL value inside the column top {@code columnTop} - rows {@code [0, columnTop)}
     * - judged from the row group null counts alone. Answers false when it cannot tell: for a REQUIRED column (it has no NULLs, so a column top region
     * reads as values) and for row groups without a null count.
     */
    public boolean hasNonNullValuesInsideColumnTop(int columnIndex, long columnTop) {
        if (getColumnMaxDefLevel(columnIndex) == 0) {
            return false;
        }
        long rowGroupLo = 0;
        for (int rowGroup = 0; rowGroup < rowGroupCount && rowGroupLo < columnTop; rowGroup++) {
            final long rowGroupSize = getRowGroupSize(rowGroup);
            final long rowGroupHi = rowGroupLo + rowGroupSize;
            if (hasChunkNullCount(rowGroup, columnIndex)) {
                final long nonNullCount = rowGroupSize - getChunkNullCount(rowGroup, columnIndex);
                // only the row group's rows past the column top may hold values
                if (nonNullCount > Math.max(0, rowGroupHi - columnTop)) {
                    return true;
                }
            }
            rowGroupLo = rowGroupHi;
        }
        return false;
    }

    public boolean isOpen() {
        return addr != 0 && footerAddr != 0;
    }

    /**
     * Returns whether row groups {@code [rowGroupLo, rowGroupHi]} are collectively in the dedup key order of
     * {@code dedupSortVersion}: every row group claims {@code dedupSortVersion}, and at every boundary between
     * adjacent row groups whose timestamps are not strictly separated, both row groups store sortable boundary
     * keys in {@code _pm} with {@code prev.lastKey <= next.firstKey}.
     */
    public boolean isRowGroupRangeDedupKeyOrdered(int rowGroupLo, int rowGroupHi, long dedupSortVersion) {
        assert rowGroupLo >= 0 && rowGroupLo <= rowGroupHi && rowGroupHi < rowGroupCount;
        if (dedupSortVersion == DEDUP_SORT_VERSION_UNSET || dedupSortVersionsAddr == 0) {
            return false;
        }
        for (int rg = rowGroupLo; rg <= rowGroupHi; rg++) {
            if (getRowGroupDedupSortVersion(rg) != dedupSortVersion) {
                return false;
            }
        }
        if (rowGroupLo == rowGroupHi) {
            return true;
        }
        return isRowGroupRangeDedupKeyOrdered0(getOrCreateNativeReaderPtr(), rowGroupLo, rowGroupHi, dedupSortVersion);
    }

    /**
     * Binds the reader to a {@code _pm} file already mmapped at its committed
     * size. Pure setter: stores {@code addr} and {@code parquetMetaFileSize}
     * after a sanity check, clears any prior state, and returns. Does not
     * walk the MVCC chain and does not validate the footer.
     * <p>
     * Callers must follow with {@link #resolveFooter(long)} before using any
     * accessor other than {@link #getAddr()} / {@link #getFileSize()};
     * {@link #isOpen()} stays {@code false} until the footer is resolved.
     *
     * @param addr                base address of the mmaped {@code _pm}
     *                            file
     * @param parquetMetaFileSize size the caller mapped with; must equal
     *                            the committed {@code PARQUET_META_FILE_SIZE}
     *                            observed at map time
     * @throws CairoException if {@code parquetMetaFileSize} is too small to
     *                        contain a header + trailer
     */
    public void of(long addr, long parquetMetaFileSize) {
        clear();
        // Reject a null mapping address up front. Subsequent Unsafe reads
        // would dereference offsets from a null base pointer (e.g.
        // resolveFooter reads addr + currentSize - 4) and SIGSEGV the
        // JVM. Callers that pass addr == 0 typically forgot to check
        // openAndMapRO's return code.
        if (addr == 0) {
            throw CairoException.critical(0)
                    .put("invalid _pm mapping address [addr=0]");
        }
        if (parquetMetaFileSize < HEADER_FIXED_SIZE + FOOTER_TRAILER_SIZE) {
            throw CairoException.critical(0)
                    .put("invalid _pm parquet_meta_file_size [parquetMetaFileSize=").put(parquetMetaFileSize).put(']');
        }
        this.addr = addr;
        this.fileSize = parquetMetaFileSize;
    }

    /**
     * Shallow-copies the resolved state of {@code other} into this reader
     * without re-walking the MVCC chain or re-validating the layout. The
     * underlying mmap is NOT copied — this reader borrows the same
     * {@code addr} and must not outlive the mapping {@code other} points
     * at. When {@code other} already holds a cached native handle or page
     * index, both are retained via reference counting (freed independently
     * by {@link #clear()}).
     *
     * @param other a reader whose state has already been resolved via
     *              {@link #resolveFooter(long)}
     */
    public void of(ParquetMetaFileReader other) {
        clear();
        this.addr = other.addr;
        this.fileSize = other.fileSize;
        this.resolvedFileSize = other.resolvedFileSize;
        this.footerAddr = other.footerAddr;
        this.indexRowMapAddr = other.indexRowMapAddr;
        this.dedupSortVersionsAddr = other.dedupSortVersionsAddr;
        this.columnCount = other.columnCount;
        this.columnIdToIndex = other.columnIdToIndex;
        this.rowGroupCount = other.rowGroupCount;
        this.checksumVerified = other.checksumVerified;
        final long sharedPageIndex;
        final boolean attempted;
        final long sharedNativeReader;
        final long sharedNativeReaderFileSize;
        synchronized (other) {
            sharedPageIndex = other.pageIndexPtr;
            attempted = other.isPageIndexAttempted;
            if (sharedPageIndex != 0) {
                retainPageIndex0(sharedPageIndex);
            }
            sharedNativeReader = other.nativeReaderPtr;
            sharedNativeReaderFileSize = other.nativeReaderFileSize;
            if (sharedNativeReader != 0) {
                retainNativeReader(sharedNativeReader);
            }
        }
        synchronized (this) {
            this.pageIndexPtr = sharedPageIndex;
            this.isPageIndexAttempted = attempted;
            this.nativeReaderPtr = sharedNativeReader;
            this.nativeReaderFileSize = sharedNativeReaderFileSize;
        }
    }

    /**
     * Writes two longs into a 16-byte buffer at {@code destAddr}: the
     * resolved footer's row count and the partition squash tracker. The
     * squash tracker is {@code -1} when its feature bit is absent.
     * Enterprise callers use this to retrieve both values in one JNI round
     * trip. Caller must hold an open, resolved reader (isOpen()).
     *
     * @param destAddr address of a 16-byte buffer to receive the two longs
     * @throws CairoException on malformed {@code _pm} data
     */
    public void readPartitionMeta(long destAddr) {
        readPartitionMeta0(getOrCreateNativeReaderPtr(), destAddr);
    }

    /**
     * Resolves the footer whose derived parquet size equals
     * {@code parquetFileSize} by walking the MVCC chain back from the mapped
     * tail, then validates it and populates {@code footerAddr},
     * {@code columnCount} and {@code rowGroupCount}. Call after
     * {@link #of(long, long)}.
     * <p>
     * Matching on the committed size (the {@code data.parquet} length, mirrored
     * in {@code _txn} field 3) skips any orphaned dead footer a rolled-back
     * in-place update left past the committed head: the {@code _pm} is no longer
     * truncated, so the physically-last footer can be such an orphan. Pass the
     * committed size, never the raw mapped size. To deliberately take the
     * physically-last footer, use {@link #resolveLastFooter()}.
     *
     * @param parquetFileSize the committed parquet file size, used as MVCC token
     * @return false if no matching footer was found
     * @throws CairoException if the format is unsupported or corrupt
     */
    public boolean resolveFooter(long parquetFileSize) {
        final long addr = this.addr;
        // Walk the MVCC chain back from the mapped tail: each step reads the
        // trailer at currentSize-4 for the footer length, derives the footer,
        // and compares its parquet size to the target; on a mismatch it follows
        // prev_parquet_meta_file_size. The chain stays short -- O3PartitionJob
        // rewrites the whole _pm once unused bytes pass the configured ratio
        // (default 50%) or byte cap (default 1 GB).
        long currentSize = this.fileSize;
        while (true) {
            long currentFooterLength = Integer.toUnsignedLong(
                    Unsafe.getInt(addr + currentSize - FOOTER_TRAILER_SIZE));
            long currentOffset = currentSize - FOOTER_TRAILER_SIZE - currentFooterLength;
            checkFooterOffset(currentOffset, currentFooterLength, currentSize);

            long currentAddr = addr + currentOffset;
            long pqFooterOffset = Unsafe.getLong(currentAddr + FOOTER_PARQUET_FOOTER_OFFSET_OFF);
            int pqFooterLength = Unsafe.getInt(currentAddr + FOOTER_PARQUET_FOOTER_LENGTH_OFF);
            long derivedPqSize = pqFooterOffset + Integer.toUnsignedLong(pqFooterLength) + PARQUET_TRAILER_SIZE;
            if (derivedPqSize == parquetFileSize) {
                return validateAndCommitFooter(currentSize, currentOffset, currentFooterLength);
            }
            long prevSize = Unsafe.getLong(currentAddr + FOOTER_PREV_PARQUET_META_FILE_SIZE_OFF);
            // prevSize must hold at least a header + trailer; the next step reads
            // its trailer at addr + prevSize - FOOTER_TRAILER_SIZE.
            if (prevSize < HEADER_FIXED_SIZE + FOOTER_TRAILER_SIZE || prevSize >= currentSize) {
                return false;
            }
            currentSize = prevSize;
        }
    }

    /**
     * Resolves the physically-last footer (its trailer sits at the mapped tail),
     * bypassing MVCC matching, then validates and commits it exactly as
     * {@link #resolveFooter(long)} does. Use only when no committed parquet size
     * is available to match on and no rolled-back in-place update can have left
     * an orphaned dead footer at the tail -- e.g. a freshly staged or read-only
     * {@code _pm}. Otherwise prefer {@link #resolveFooter(long)}.
     *
     * @return true once the footer is resolved (throws rather than returning false)
     * @throws CairoException if the format is unsupported or corrupt
     */
    public boolean resolveLastFooter() {
        return resolveLastFooter(true);
    }

    /**
     * Resolves an explicitly selected metadata prefix, with optional CRC verification.
     */
    public boolean resolveLastFooter(boolean isVerifyChecksum) {
        final long addr = this.addr;
        final long currentSize = this.fileSize;
        final long currentFooterLength = Integer.toUnsignedLong(
                Unsafe.getInt(addr + currentSize - FOOTER_TRAILER_SIZE));
        final long currentOffset = currentSize - FOOTER_TRAILER_SIZE - currentFooterLength;
        checkFooterOffset(currentOffset, currentFooterLength, currentSize);
        return validateAndCommitFooter(currentSize, currentOffset, currentFooterLength, isVerifyChecksum);
    }

    private static native int computeRgPageSlicesInMeta0(
            long pmReaderPtr,
            long pageIndexPtr,
            int rowGroupIndex,
            long fileSize,
            long filePtr,
            long projectedColsPtr,
            int projectedColsCount,
            int rowLo,
            int rowHi,
            int targetSlices,
            int minSliceRows,
            long outRangesPtr,
            int outMaxRanges
    );

    private static native long createPageIndexFromFooter0(
            long allocator,
            long footerPtr,
            long footerLen,
            int rowGroupCount,
            int columnCount
    );

    private static native void loadRgOffsetIndexes0(
            long pageIndexPtr,
            long pmReaderPtr,
            int rowGroupIndex,
            long fileSize,
            long bufMetaPtr,
            int bufCount,
            long colsPtr,
            int colsCount
    );

    private static native int planRgIndexRanges0(
            long pageIndexPtr,
            int rowGroupIndex,
            long filtersPtr,
            int filterCount,
            long offsetColsPtr,
            int offsetColsCount,
            long fileSize,
            long gapBytes,
            long outRangesPtr,
            int outMaxRanges
    );

    private static native int pruneRowGroupPagesInMetaWithRf0(
            long pmReaderPtr,
            long pageIndexPtr,
            int rowGroupIndex,
            long fileSize,
            long filePtr,
            long bufMetaPtr,
            int bufCount,
            long filtersPtr,
            int filterCount,
            long filterBufEnd,
            long rfFiltersPtr,
            int rfFilterCount,
            long outRfStatsPtr,
            long outRangesPtr,
            int outMaxRanges
    );

    private static native void releasePageIndex0(long pageIndexPtr);

    private static native void retainPageIndex0(long pageIndexPtr);

    private static native boolean canSkipRowGroupInMeta0(
            long ptr,
            int rowGroupIndex,
            long filtersPtr,
            int filterCount,
            long filterBufEnd
    );

    /**
     * Parses {@code [addr, addr + fileSize)} and returns the cached native
     * reader handle. With {@code verifyChecksum} set, also verifies the
     * footer CRC32 before returning, so the once-per-open verification's
     * parse is kept rather than discarded.
     */
    private static native long createNativeReader(long addr, long fileSize, boolean verifyChecksum);

    private static native void destroyNativeReader(long ptr);

    private static native void retainNativeReader(long ptr);

    private static native boolean isRowGroupRangeDedupKeyOrdered0(
            long ptr,
            int rowGroupLo,
            int rowGroupHi,
            long dedupSortVersion
    );

    private static native void readPartitionMeta0(long ptr, long destAddr);

    private static native int canSkipRowGroupInMetaWithRf0(
            long ptr,
            int rowGroupIndex,
            long filtersPtr,
            int filterCount,
            long filterBufEnd,
            long rfFiltersPtr,
            int rfFilterCount
    );

    /**
     * Returns the {@code seqTxn} of the footer the cached native reader is
     * bound to, or {@code -1} when that footer carries none. A field read
     * off the parsed footer; no reparse.
     */
    private static native long readSeqTxn0(long ptr);

    private void checkFooterOffset(long currentOffset, long currentFooterLength, long currentSize) {
        // Bound the footer within currentSize -- the chain step's committed size,
        // not the mapping size: an intermediate footer owns only its own bytes,
        // and FOOTER_FIXED_SIZE covers the fixed-field reads that follow.
        if (currentOffset < HEADER_FIXED_SIZE
                || currentOffset + FOOTER_FIXED_SIZE > currentSize) {
            throw CairoException.critical(0)
                    .put("invalid _pm footer offset [footerLength=").put(currentFooterLength)
                    .put(", parquetMetaFileSize=").put(currentSize)
                    .put(']');
        }
    }

    /**
     * Computes the absolute memory address of a column chunk within a row group block.
     * Column chunks start after the row group block header (NUM_ROWS) and are 64 bytes each.
     */
    private long columnChunkAddr(int rowGroupIndex, int columnIndex) {
        return rowGroupBlockAddr(rowGroupIndex) + ROW_GROUP_BLOCK_HEADER_SIZE + (long) columnIndex * COLUMN_CHUNK_SIZE;
    }

    /**
     * Computes the absolute memory address of a column descriptor in the header.
     * Descriptors start at offset 32 (after fixed header) and are 32 bytes each.
     */
    private long columnDescriptorAddr(int columnIndex) {
        assert columnIndex >= 0 && columnIndex < columnCount;
        return addr + HEADER_FIXED_SIZE + (long) columnIndex * COLUMN_DESCRIPTOR_SIZE;
    }

    /**
     * Computes the absolute memory address of a row group block.
     * Reads the footer entry for the given row group index and applies the {@code <<3} shift.
     */
    private long rowGroupBlockAddr(int rowGroupIndex) {
        long entryAddr = footerAddr + FOOTER_FIXED_SIZE + (long) rowGroupIndex * ROW_GROUP_ENTRY_SIZE;
        int stored = Unsafe.getInt(entryAddr);
        return addr + (Integer.toUnsignedLong(stored) << BLOCK_ALIGNMENT_SHIFT);
    }

    /**
     * Validates the footer located at {@code currentOffset} (whose committed
     * head is {@code currentSize}) and, on success, commits {@code footerAddr},
     * {@code columnCount}, {@code rowGroupCount} and {@code resolvedFileSize}.
     * Shared by {@link #resolveFooter(long)} and {@link #resolveLastFooter()}.
     */
    private boolean validateAndCommitFooter(long currentSize, long currentOffset, long currentFooterLength) {
        return validateAndCommitFooter(currentSize, currentOffset, currentFooterLength, true);
    }

    private boolean validateAndCommitFooter(long currentSize, long currentOffset, long currentFooterLength, boolean isVerifyChecksum) {
        final long addr = this.addr;
        final long parquetMetaFileSize = this.fileSize;

        // CRC-verify the resolved footer (keyed on currentSize) before trusting
        // its bytes: the physically-last footer can be an orphaned rolled-back
        // one, so only the resolved footer is guaranteed committed. The native
        // reader locates its footer from the trailer at the passed size, so it
        // must be parsed at currentSize, never the raw mapped header size --
        // otherwise it verifies and binds to the dead footer at the tail. The
        // parse is retained as the handle (createNativeReader throws on a
        // mismatch or bad file); callers clear this reader before re-resolving.
        if (isVerifyChecksum && !checksumVerified) {
            synchronized (this) {
                assert nativeReaderPtr == 0; // of()/clear() reset the handle with the flag
                final long ptr = createNativeReader(addr, currentSize, true);
                nativeReaderFileSize = currentSize;
                nativeReaderPtr = ptr;
            }
            checksumVerified = true;
        }

        // Validate into locals and assign fields only at the end, so a failure
        // leaves isOpen()==false (no double-munmap in a caller's catch block).
        // Read columnCount/rowGroupCount as u32: a negative signed value would
        // make the descriptor-size arithmetic negative and slip past the bounds.
        long footerAddr = addr + currentOffset;
        long columnCountLong = Integer.toUnsignedLong(Unsafe.getInt(addr + HEADER_COLUMN_COUNT_OFF));
        if (columnCountLong > Integer.MAX_VALUE) {
            throw CairoException.critical(0)
                    .put("invalid _pm columnCount [count=").put(columnCountLong)
                    .put(", parquetMetaFileSize=").put(parquetMetaFileSize)
                    .put(']');
        }
        int columnCount = (int) columnCountLong;
        long headerEndOffset = HEADER_FIXED_SIZE + columnCountLong * COLUMN_DESCRIPTOR_SIZE;
        if (headerEndOffset > parquetMetaFileSize) {
            throw CairoException.critical(0)
                    .put("invalid _pm columnCount [count=").put(columnCount)
                    .put(", parquetMetaFileSize=").put(parquetMetaFileSize)
                    .put(']');
        }
        long rowGroupCountLong = Integer.toUnsignedLong(Unsafe.getInt(footerAddr + FOOTER_ROW_GROUP_COUNT_OFF));
        if (rowGroupCountLong > Integer.MAX_VALUE) {
            throw CairoException.critical(0)
                    .put("invalid _pm rowGroupCount [count=").put(rowGroupCountLong)
                    .put(", footerOffset=").put(currentOffset)
                    .put(", parquetMetaFileSize=").put(parquetMetaFileSize)
                    .put(']');
        }
        int rowGroupCount = (int) rowGroupCountLong;
        final long baseFooterLength = FOOTER_FIXED_SIZE + rowGroupCountLong * ROW_GROUP_ENTRY_SIZE + Integer.BYTES;
        if (currentOffset + baseFooterLength > parquetMetaFileSize) {
            throw CairoException.critical(0)
                    .put("invalid _pm footer length [rowGroupCount=").put(rowGroupCount)
                    .put(", footerOffset=").put(currentOffset)
                    .put(", parquetMetaFileSize=").put(parquetMetaFileSize)
                    .put(']');
        }
        // Designated timestamp index must be -1 (unset) or a valid column index;
        // any other value would alias unrelated columns downstream.
        int dtsIndex = Unsafe.getInt(addr + HEADER_DESIGNATED_TS_OFF);
        if (dtsIndex < -1 || dtsIndex >= columnCount) {
            throw CairoException.critical(0)
                    .put("invalid _pm designated timestamp column index [dtsIndex=").put(dtsIndex)
                    .put(", columnCount=").put(columnCount)
                    .put(']');
        }
        long featureFlags = Unsafe.getLong(addr + HEADER_FEATURE_FLAGS_OFF);
        long unknownRequired = featureFlags & REQUIRED_FEATURE_MASK;
        if (unknownRequired != 0) {
            throw CairoException.critical(0)
                    .put("unsupported required _pm feature flags [flags=0x")
                    .put(Long.toHexString(unknownRequired))
                    .put(']');
        }
        if ((featureFlags & SORTING_IS_DTS_ASC_FEATURE_FLAG) == 0) {
            long sortingColumnCountLong = Integer.toUnsignedLong(Unsafe.getInt(addr + HEADER_SORTING_COL_CNT_OFF));
            if (headerEndOffset + sortingColumnCountLong * Integer.BYTES > parquetMetaFileSize) {
                throw CairoException.critical(0)
                        .put("invalid _pm sorting column count [count=").put(sortingColumnCountLong)
                        .put(", parquetMetaFileSize=").put(parquetMetaFileSize)
                        .put(']');
            }
        }
        long footerFeatureFlags = Unsafe.getLong(footerAddr + FOOTER_FEATURE_FLAGS_OFF);
        long unknownRequiredFooter = footerFeatureFlags & REQUIRED_FEATURE_MASK & ~INDEX_ROW_MAP_FOOTER_FLAG;
        if (unknownRequiredFooter != 0) {
            throw CairoException.critical(0)
                    .put("unsupported required _pm footer feature flags [flags=0x")
                    .put(Long.toHexString(unknownRequiredFooter))
                    .put(']');
        }

        // Cross-check the footer's actual length against its base size: extra
        // bytes with no optional feature flag (header or footer) to justify them
        // signal corruption. baseFooterLength already includes the trailing CRC.
        final boolean hasIndexRowMap = (footerFeatureFlags & INDEX_ROW_MAP_FOOTER_FLAG) != 0;
        final long indexRowMapSize = hasIndexRowMap ? Long.BYTES + rowGroupCountLong * Long.BYTES : 0;
        long knownOptionalFeatureFlags = featureFlags & OPTIONAL_FEATURE_MASK;
        long knownOptionalFooterFeatureFlags = footerFeatureFlags & OPTIONAL_FEATURE_MASK;
        final long expectedFooterLength = baseFooterLength + indexRowMapSize;
        if (knownOptionalFeatureFlags == 0
                && knownOptionalFooterFeatureFlags == 0
                && currentFooterLength != expectedFooterLength) {
            throw CairoException.critical(0)
                    .put("unexpected _pm footer feature bytes [expected=").put(expectedFooterLength)
                    .put(", actual=").put(currentFooterLength)
                    .put(']');
        }
        // INDEX_ROW_MAP (bit 32) sits last immediately before the CRC; when present, the reserved
        // DEDUP_SORT_SCRATCHPAD_CODE entry sits at the end of the SCRATCHPAD section right before it.
        final long entriesEndOffset = currentOffset + FOOTER_FIXED_SIZE + rowGroupCountLong * ROW_GROUP_ENTRY_SIZE;
        long indexRowMapAddr = 0;
        if (hasIndexRowMap) {
            final long indexRowMapOffset = currentOffset + currentFooterLength - Integer.BYTES - indexRowMapSize;
            if (indexRowMapOffset < entriesEndOffset) {
                throw CairoException.critical(0)
                        .put("invalid _pm index row map [rowGroupCount=").put(rowGroupCount)
                        .put(", footerOffset=").put(currentOffset)
                        .put(", footerLength=").put(currentFooterLength)
                        .put(']');
            }
            indexRowMapAddr = addr + indexRowMapOffset;
        }
        long dedupSortVersionsAddr = 0;
        if ((footerFeatureFlags & SCRATCHPAD_FOOTER_FLAG) != 0) {
            final long dedupSortKeyOffsetsSize = rowGroupCountLong * Integer.BYTES;
            final long dedupSortVersionsSize = rowGroupCountLong * Long.BYTES;
            final long entryContentLen = DEDUP_SORT_SCRATCHPAD_HEADER_SIZE + dedupSortKeyOffsetsSize + dedupSortVersionsSize;
            final long entryOffset = currentOffset + currentFooterLength - Integer.BYTES - indexRowMapSize
                    - SCRATCHPAD_ENTRY_HEADER_SIZE - entryContentLen;
            if (entryOffset >= entriesEndOffset + Integer.BYTES) {
                final long entryAddr = addr + entryOffset;
                if (Unsafe.getInt(entryAddr) == DEDUP_SORT_SCRATCHPAD_CODE
                        && Integer.toUnsignedLong(Unsafe.getInt(entryAddr + Integer.BYTES)) == entryContentLen
                        && Unsafe.getLong(entryAddr + SCRATCHPAD_ENTRY_HEADER_SIZE) == Unsafe.getLong(footerAddr + FOOTER_PARQUET_FOOTER_OFFSET_OFF)
                        && Unsafe.getInt(entryAddr + SCRATCHPAD_ENTRY_HEADER_SIZE + Long.BYTES) == Unsafe.getInt(footerAddr + FOOTER_PARQUET_FOOTER_LENGTH_OFF)) {
                    dedupSortVersionsAddr = entryAddr + SCRATCHPAD_ENTRY_HEADER_SIZE + DEDUP_SORT_SCRATCHPAD_HEADER_SIZE + dedupSortKeyOffsetsSize;
                }
            }
        }

        long minBlockSize = ROW_GROUP_BLOCK_HEADER_SIZE + (long) columnCount * COLUMN_CHUNK_SIZE;
        for (int i = 0; i < rowGroupCount; i++) {
            long entryAddr = footerAddr + FOOTER_FIXED_SIZE + (long) i * ROW_GROUP_ENTRY_SIZE;
            int stored = Unsafe.getInt(entryAddr);
            long blockOffset = Integer.toUnsignedLong(stored) << BLOCK_ALIGNMENT_SHIFT;
            if (blockOffset + minBlockSize > parquetMetaFileSize) {
                throw CairoException.critical(0)
                        .put("invalid _pm row group block offset [rowGroup=").put(i)
                        .put(", offset=").put(blockOffset)
                        .put(", parquetMetaFileSize=").put(parquetMetaFileSize)
                        .put(']');
            }
        }

        if (indexRowMapAddr != 0) {
            final long indexRowCount = Unsafe.getLong(indexRowMapAddr);
            for (int i = 0; i < rowGroupCount; i++) {
                final long entryAddr = footerAddr + FOOTER_FIXED_SIZE + (long) i * ROW_GROUP_ENTRY_SIZE;
                final long blockOffset = Integer.toUnsignedLong(Unsafe.getInt(entryAddr)) << BLOCK_ALIGNMENT_SHIFT;
                final long rowGroupRows = Unsafe.getLong(addr + blockOffset);
                final long indexRowLo = Unsafe.getLong(indexRowMapAddr + Long.BYTES + (long) i * Long.BYTES);
                if (indexRowLo < 0 || rowGroupRows < 0 || indexRowLo > indexRowCount - rowGroupRows) {
                    throw CairoException.critical(0)
                            .put("invalid _pm index row map entry [rowGroup=").put(i)
                            .put(", indexRowLo=").put(indexRowLo)
                            .put(", rowGroupRows=").put(rowGroupRows)
                            .put(", indexRowCount=").put(indexRowCount)
                            .put(']');
                }
            }
        }

        // Validate column-name pointers: an unchecked (nameOffset, nameLength)
        // would let getColumnName build a flyweight over arbitrary memory.
        // Compare length against the remaining space to avoid offset+length wrap.
        for (int i = 0; i < columnCount; i++) {
            long descAddr = addr + HEADER_FIXED_SIZE + (long) i * COLUMN_DESCRIPTOR_SIZE;
            long nameOffset = Unsafe.getLong(descAddr + COL_DESC_NAME_OFFSET_OFF);
            long nameLength = Integer.toUnsignedLong(Unsafe.getInt(descAddr + COL_DESC_NAME_LENGTH_OFF));
            if (nameOffset < headerEndOffset
                    || nameOffset > parquetMetaFileSize
                    || nameLength > parquetMetaFileSize - nameOffset) {
                throw CairoException.critical(0)
                        .put("invalid _pm column name pointer [columnIndex=").put(i)
                        .put(", nameOffset=").put(nameOffset)
                        .put(", nameLength=").put(nameLength)
                        .put(", headerEndOffset=").put(headerEndOffset)
                        .put(", parquetMetaFileSize=").put(parquetMetaFileSize)
                        .put(']');
            }
        }

        // All validations passed — commit state. The native handle parses one
        // snapshot; when the walk settled on a different one — an older
        // footer than the verified-parse handle, or a re-resolve that picked
        // another version — it must not keep serving the old parse.
        synchronized (this) {
            if (nativeReaderPtr != 0 && nativeReaderFileSize != currentSize) {
                destroyNativeReader(nativeReaderPtr);
                nativeReaderPtr = 0;
                nativeReaderFileSize = 0;
            }
            if (this.footerAddr != footerAddr) {
                if (pageIndexPtr != 0) {
                    releasePageIndex0(pageIndexPtr);
                    pageIndexPtr = 0;
                }
                isPageIndexAttempted = false;
            }
        }
        this.footerAddr = footerAddr;
        this.indexRowMapAddr = indexRowMapAddr;
        this.dedupSortVersionsAddr = dedupSortVersionsAddr;
        this.resolvedFileSize = currentSize;
        this.columnCount = columnCount;
        this.columnIdToIndex = null;
        this.rowGroupCount = rowGroupCount;
        return true;
    }

    private IntIntHashMap buildColumnIdToIndex() {
        final int count = columnCount;
        final IntIntHashMap map = new IntIntHashMap(count);
        for (int i = 0; i < count; i++) {
            final int id = getColumnId(i);
            final int effectiveId = id < 0 ? i : id;
            final int keyIndex = map.keyIndex(effectiveId);
            if (keyIndex >= 0) {
                // Preserve the old linear scan's first-match behavior for a
                // malformed footer containing duplicate field ids.
                map.putAt(keyIndex, effectiveId, i);
            }
        }
        columnIdToIndex = map;
        return map;
    }

    static {
        Os.init();
    }
}
