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

package io.questdb.cairo.wal;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.cairo.vm.MemoryFCRImpl;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMR;
import io.questdb.cairo.vm.api.MemoryCR;
import io.questdb.griffin.SqlException;
import io.questdb.std.BinarySequence;
import io.questdb.std.Chars;
import io.questdb.std.Decimals;
import io.questdb.std.DirectByteSequenceView;
import io.questdb.std.LongList;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Numbers;
import io.questdb.std.ObjectPool;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

import static io.questdb.cairo.wal.WalTxnType.*;
import static io.questdb.cairo.wal.WalUtils.*;

public class WalEventCursor {
    public static final long END_OF_EVENTS = -1L;
    private static final int DEDUP_MODE_OFFSET = Byte.BYTES;
    private static final int REPLACE_RANGE_HI_OFFSET = DEDUP_MODE_OFFSET + Long.BYTES;
    private static final int REPLACE_RANGE_LO_OFFSET = REPLACE_RANGE_HI_OFFSET + Long.BYTES;
    private static final int REPLACE_RANGE_EXTRA_OFFSET = REPLACE_RANGE_LO_OFFSET + Long.BYTES;
    private static final int DEDUP_FOOTER_SIZE = REPLACE_RANGE_EXTRA_OFFSET;
    private final DataInfo dataInfo = new DataInfo();
    private final MemoryCMR fileEventMem;
    private final LiveViewDataInfo lvDataInfo = new LiveViewDataInfo();
    private final MatViewDataInfo mvDataInfo = new MatViewDataInfo();
    private final MatViewDefinitionInfo mvDefinitionInfo = new MatViewDefinitionInfo();
    private final MatViewInvalidationInfo mvInvalidationInfo = new MatViewInvalidationInfo();
    private final MemoryFCRImpl payloadMem = new MemoryFCRImpl();
    private final RemoteDataInfo remoteDataInfo = new RemoteDataInfo();
    private final SqlInfo sqlInfo = new SqlInfo();
    private final UnknownInfo unknownInfo = new UnknownInfo();
    private final ViewDefinitionInfo viewDefinitionInfo = new ViewDefinitionInfo();
    private MemoryCR eventMem;
    // whether the current record is one of a type this version does not know, read with unknownInfo
    private boolean isUnknownRecord;
    // whether a record of any type this version does not know reads as unknown, see setUnknownTypeAccepted()
    private boolean isUnknownTypeAccepted;
    private long memSize;
    private long nextOffset = Integer.BYTES;
    private long offset = Integer.BYTES; // skip wal meta version
    private long txn = END_OF_EVENTS;
    private byte type = NONE;

    public WalEventCursor(MemoryCMR eventMem) {
        this.fileEventMem = eventMem;
        this.eventMem = eventMem;
    }

    public void drain() {
        long o = offset;
        while (true) {
            if (memSize >= o + Integer.BYTES) {
                final int value = eventMem.getInt(o);
                o += Integer.BYTES;
                if (value == SymbolMapDiffImpl.END_OF_SYMBOL_ENTRIES) {
                    offset = o;
                    break;
                }

                final int strLength = eventMem.getStrLen(o);
                final long storageLength = Vm.getStorageLength(strLength);
                o += storageLength;
            } else {
                throw CairoException.critical(0).put("WAL event file is too small, size=").put(memSize)
                        .put(", required=").put(o + Integer.BYTES);
            }
        }
    }

    public DataInfo getDataInfo() {
        if (!WalTxnType.isDataType(type)) {
            throw CairoException.critical(CairoException.ILLEGAL_OPERATION).put("WAL event type is not DATA, type=").put(type);
        }
        switch (type) {
            case DATA:
                return dataInfo;
            case MAT_VIEW_DATA:
                return mvDataInfo;
            case LIVE_VIEW_DATA:
                return lvDataInfo;
            case REMOTE_DATA:
                return remoteDataInfo;
            default:
                throw CairoException.critical(CairoException.ILLEGAL_OPERATION).put("unexpected WAL data type=").put(type);
        }
    }

    public LiveViewDataInfo getLiveViewDataInfo() {
        if (type != LIVE_VIEW_DATA) {
            throw CairoException.critical(CairoException.ILLEGAL_OPERATION).put("WAL event type is not LIVE_VIEW_DATA, type=").put(type);
        }
        return lvDataInfo;
    }

    public MatViewDataInfo getMatViewDataInfo() {
        if (type != MAT_VIEW_DATA) {
            throw CairoException.critical(CairoException.ILLEGAL_OPERATION).put("WAL event type is not MAT_VIEW_DATA, type=").put(type);
        }
        return mvDataInfo;
    }

    public MatViewDefinitionInfo getMatViewDefinitionInfo() {
        if (type != MAT_VIEW_DEFINITION) {
            throw CairoException.critical(CairoException.ILLEGAL_OPERATION).put("WAL event type is not MAT_VIEW_DEFINITION, type=").put(type);
        }
        return mvDefinitionInfo;
    }

    public MatViewInvalidationInfo getMatViewInvalidationInfo() {
        if (type != MAT_VIEW_INVALIDATE) {
            throw CairoException.critical(CairoException.ILLEGAL_OPERATION).put("WAL event type is not MAT_VIEW_INVALIDATION, type=").put(type);
        }
        return mvInvalidationInfo;
    }

    public RemoteDataInfo getRemoteDataInfo() {
        if (type != REMOTE_DATA) {
            throw CairoException.critical(CairoException.ILLEGAL_OPERATION).put("WAL event type is not REMOTE_DATA, type=").put(type);
        }
        return remoteDataInfo;
    }

    public SqlInfo readSqlPayload(long addr, long size) {
        if (size < 0) {
            throw CairoException.critical(CairoException.METADATA_VALIDATION)
                    .put("corrupt WAL SQL payload, size is negative [size=").put(size).put(']');
        }
        payloadMem.of(addr, size);
        eventMem = payloadMem;
        offset = 0;
        nextOffset = size;
        memSize = size;
        txn = END_OF_EVENTS;
        type = SQL;
        isUnknownRecord = false;
        sqlInfo.read();
        return sqlInfo;
    }

    public SqlInfo getSqlInfo() {
        if (type != SQL) {
            throw CairoException.critical(CairoException.ILLEGAL_OPERATION).put("WAL event type is not SQL, type=").put(type);
        }
        return sqlInfo;
    }

    public long getTxn() {
        return txn;
    }

    public byte getType() {
        return type;
    }

    public UnknownInfo getUnknownInfo() {
        if (!isUnknownRecord) {
            throw CairoException.critical(CairoException.ILLEGAL_OPERATION).put("WAL event type is not unknown, type=").put(type);
        }
        return unknownInfo;
    }

    public ViewDefinitionInfo getViewDefinitionInfo() {
        if (type != VIEW_DEFINITION) {
            throw CairoException.critical(CairoException.ILLEGAL_OPERATION).put("WAL event type is not VIEW_DEFINITION, type=").put(type);
        }
        return viewDefinitionInfo;
    }

    public boolean hasNext() {
        offset = nextOffset;
        int length = readInt();
        if (length < 1) {
            // EOF
            return false;
        }
        nextOffset = length + nextOffset;

        if (memSize < nextOffset + Integer.BYTES) {
            fileEventMem.extend(nextOffset + Integer.BYTES);
            memSize = fileEventMem.size();
        }
        txn = readLong();
        if (txn == END_OF_EVENTS) {
            return false;
        }
        readRecord();
        return true;
    }

    public void reset() {
        eventMem = fileEventMem;
        memSize = fileEventMem.size();
        nextOffset = WALE_HEADER_SIZE; // skip wal meta version
        txn = END_OF_EVENTS;
        type = WalTxnType.NONE;
        isUnknownRecord = false;
    }

    /**
     * Positions the cursor so the next {@link #hasNext()} reads the record at
     * {@code resumeOffset}, which must be a value previously returned by
     * {@link #resumeOffset()} for this segment's event file. Extends the mapping to
     * cover that offset first, because a fresh {@code WalEventReader.of(path, -1)}
     * maps only the header. Used by {@link WalReader} to fold only newly-appended
     * events into the symbol maps across same-segment rebinds, since WAL event files
     * are append-only (new records overwrite the trailing end-of-events marker).
     */
    void resumeFrom(long resumeOffset) {
        eventMem = fileEventMem;
        fileEventMem.extend(resumeOffset + Integer.BYTES);
        memSize = fileEventMem.size();
        nextOffset = resumeOffset;
        txn = END_OF_EVENTS;
        type = WalTxnType.NONE;
        isUnknownRecord = false;
    }

    /**
     * The offset the next {@link #hasNext()} would read from. After a walk stops at
     * the trailing end-of-events marker this is the marker's position - exactly where
     * the next appended record lands - so it is a valid resume point for a later
     * {@link #resumeFrom(long)}.
     */
    long resumeOffset() {
        return nextOffset;
    }

    private void checkMemSize(long requiredBytes) {
        if (memSize < offset + requiredBytes) {
            throw CairoException.critical(0).put("WAL event file is too small, size=").put(memSize)
                    .put(", required=").put(offset + requiredBytes);
        }
    }

    private ArrayView readArray(BorrowedArray array) {
        checkMemSize(Long.BYTES);
        long totalSize = eventMem.getLong(offset);
        if (totalSize < 0) {
            totalSize = 0;
        }
        checkMemSize(totalSize + Long.BYTES);
        eventMem.getArray(offset, array);
        offset += Long.BYTES + totalSize;
        return array;
    }

    private BinarySequence readBin(DirectByteSequenceView view) {
        checkMemSize(Long.BYTES);
        final long binLength = eventMem.getBinLen(offset);
        checkMemSize(binLength);
        view.of((DirectByteSequenceView) eventMem.getBin(offset));
        offset += binLength + Long.BYTES;
        return view;
    }

    private boolean readBool() {
        checkMemSize(Byte.BYTES);
        final boolean value = eventMem.getBool(offset);
        offset += Byte.BYTES;
        return value;
    }

    private byte readByte() {
        checkMemSize(Byte.BYTES);
        final byte value = eventMem.getByte(offset);
        offset += Byte.BYTES;
        return value;
    }

    private char readChar() {
        checkMemSize(Character.BYTES);
        final char value = eventMem.getChar(offset);
        offset += Character.BYTES;
        return value;
    }

    /**
     * Reads a decimal of the given type and binds it, either by index when {@code name} is null, or by name.
     * Stored values are sign-extended to 256 bits, stored nulls are turned back into the 256-bit null.
     */
    private void readDecimal(BindVariableService bindVariableService, int index, CharSequence name, int type) throws SqlException {
        long hh = Decimals.DECIMAL256_HH_NULL;
        long hl = Decimals.DECIMAL256_HL_NULL;
        long lh = Decimals.DECIMAL256_LH_NULL;
        long ll = Decimals.DECIMAL256_LL_NULL;
        switch (ColumnType.tagOf(type)) {
            case ColumnType.DECIMAL8: {
                final byte value = readByte();
                if (value != Decimals.DECIMAL8_NULL) {
                    hh = hl = lh = value < 0 ? -1 : 0;
                    ll = value;
                }
                break;
            }
            case ColumnType.DECIMAL16: {
                final short value = readShort();
                if (value != Decimals.DECIMAL16_NULL) {
                    hh = hl = lh = value < 0 ? -1 : 0;
                    ll = value;
                }
                break;
            }
            case ColumnType.DECIMAL32: {
                final int value = readInt();
                if (value != Decimals.DECIMAL32_NULL) {
                    hh = hl = lh = value < 0 ? -1 : 0;
                    ll = value;
                }
                break;
            }
            case ColumnType.DECIMAL64: {
                final long value = readLong();
                if (value != Decimals.DECIMAL64_NULL) {
                    hh = hl = lh = value < 0 ? -1 : 0;
                    ll = value;
                }
                break;
            }
            case ColumnType.DECIMAL128: {
                final long hi = readLong();
                final long lo = readLong();
                if (hi != Decimals.DECIMAL128_HI_NULL || lo != Decimals.DECIMAL128_LO_NULL) {
                    hh = hl = hi < 0 ? -1 : 0;
                    lh = hi;
                    ll = lo;
                }
                break;
            }
            case ColumnType.DECIMAL256:
                hh = readLong();
                hl = readLong();
                lh = readLong();
                ll = readLong();
                break;
            default:
                throw new UnsupportedOperationException("unsupported column type: " + ColumnType.nameOf(type));
        }
        if (name != null) {
            bindVariableService.setDecimal(name, hh, hl, lh, ll, type);
        } else {
            bindVariableService.setDecimal(index, hh, hl, lh, ll, type);
        }
    }

    private double readDouble() {
        checkMemSize(Double.BYTES);
        final double value = eventMem.getDouble(offset);
        offset += Double.BYTES;
        return value;
    }

    private float readFloat() {
        checkMemSize(Float.BYTES);
        final float value = eventMem.getFloat(offset);
        offset += Float.BYTES;
        return value;
    }

    private int readInt() {
        checkMemSize(Integer.BYTES);
        final int value = eventMem.getInt(offset);
        offset += Integer.BYTES;
        return value;
    }

    private long readLong() {
        checkMemSize(Long.BYTES);
        final long value = eventMem.getLong(offset);
        offset += Long.BYTES;
        return value;
    }

    private void readRecord() {
        type = readByte();
        isUnknownRecord = false;
        switch (type) {
            case DATA:
                dataInfo.read();
                break;
            case MAT_VIEW_DATA:
                mvDataInfo.read();
                break;
            case LIVE_VIEW_DATA:
                lvDataInfo.read();
                break;
            case REMOTE_DATA:
                remoteDataInfo.read();
                break;
            case SQL:
                sqlInfo.read();
                break;
            case TRUNCATE:
                break;
            case MAT_VIEW_INVALIDATE:
                mvInvalidationInfo.read();
                break;
            case MAT_VIEW_DEFINITION:
                mvDefinitionInfo.read();
                break;
            case VIEW_DEFINITION:
                viewDefinitionInfo.read();
                break;
            default:
                // Only the reserved downstream range 64..127 is a valid unknown payload, unless
                // the WAL may hold events of a later version; any other unhandled byte is a
                // corrupt record, not a custom event.
                if (!WalTxnType.isDownstreamType(type) && !(isUnknownTypeAccepted && type > NONE)) {
                    throw CairoException.critical(CairoException.METADATA_VALIDATION).put("Unsupported WAL event type: ").put(type);
                }
                isUnknownRecord = true;
                unknownInfo.read();
                break;
        }
    }

    private short readShort() {
        checkMemSize(Short.BYTES);
        final short value = eventMem.getShort(offset);
        offset += Short.BYTES;
        return value;
    }

    private CharSequence readStr() {
        checkMemSize(Integer.BYTES);
        final int strLength = eventMem.getStrLen(offset);
        final long storageLength = strLength > 0 ? Vm.getStorageLength(strLength) : Integer.BYTES;

        checkMemSize(storageLength);
        final CharSequence value = strLength >= 0 ? eventMem.getStrA(offset) : null;
        offset += storageLength;
        return value;
    }

    private long readStrOffset() {
        checkMemSize(Integer.BYTES);
        final int strLength = eventMem.getStrLen(offset);
        final long storageLength = strLength > 0 ? Vm.getStorageLength(strLength) : Integer.BYTES;

        checkMemSize(storageLength);
        offset += storageLength;
        return offset - storageLength;
    }

    private Utf8Sequence readVarchar() {
        Utf8Sequence seq = VarcharTypeDriver.getPlainValue(eventMem, offset);
        if (seq == null) {
            offset += Integer.BYTES;
            return null;
        } else {
            offset += seq.size() + Integer.BYTES;
            return seq;
        }
    }

    void openOffset(long offset) {
        reset();
        if (offset > 0) {
            this.offset = offset;
            int size = readInt();
            this.nextOffset = offset + size;
            this.txn = readLong();
            this.memSize = eventMem.size();

            readRecord();
        }
    }

    SymbolMapDiff readNextSymbolMapDiff(SymbolMapDiffImpl symbolMapDiff) {
        final int columnIndex = readInt();
        if (columnIndex == SymbolMapDiffImpl.END_OF_SYMBOL_DIFFS) {
            return null;
        }
        final boolean nullFlag = readBool();
        final int cleanTableSymbolCount = readInt();
        final int size = readInt();

        symbolMapDiff.of(columnIndex, cleanTableSymbolCount, size, nullFlag);
        return symbolMapDiff;
    }

    SymbolMapDiffImpl.Entry readNextSymbolMapDiffEntry(SymbolMapDiffImpl.Entry entry) {
        final int key = readInt();
        if (key == SymbolMapDiffImpl.END_OF_SYMBOL_ENTRIES) {
            entry.clear();
            return null;
        }
        final long symbolOffset = readStrOffset();
        entry.of(key, symbolOffset, eventMem);
        return entry;
    }

    /**
     * Whether a record of a type this version does not know, below the downstream range too,
     * reads as an unknown event rather than as a corrupt record: the WAL of a table that another
     * database writes may hold events of its later version.
     */
    void setUnknownTypeAccepted(boolean isUnknownTypeAccepted) {
        this.isUnknownTypeAccepted = isUnknownTypeAccepted;
    }

    public class DataInfo implements SymbolMapDiffCursor {
        private final SymbolMapDiffImpl symbolMapDiff = new SymbolMapDiffImpl(WalEventCursor.this);
        // extra field, for now used only in mat views
        protected long replaceRangeExtra;
        private byte dedupMode;
        private long endRowID;
        private long maxTimestamp;
        private long minTimestamp;
        private boolean outOfOrder;
        private long replaceRangeTsHi;
        private long replaceRangeTsLow;
        private long startRowID;

        public byte getDedupMode() {
            return dedupMode;
        }

        public long getEndRowID() {
            return endRowID;
        }

        public long getMaxTimestamp() {
            return maxTimestamp;
        }

        public long getMinTimestamp() {
            return minTimestamp;
        }

        public long getReplaceRangeTsHi() {
            return replaceRangeTsHi;
        }

        public long getReplaceRangeTsLow() {
            return replaceRangeTsLow;
        }

        public long getStartRowID() {
            return startRowID;
        }

        public boolean isOutOfOrder() {
            return outOfOrder;
        }

        @Override
        public SymbolMapDiff nextSymbolMapDiff() {
            return readNextSymbolMapDiff(symbolMapDiff);
        }

        protected void read() {
            startRowID = readLong();
            endRowID = readLong();
            minTimestamp = readLong();
            maxTimestamp = readLong();
            outOfOrder = readBool();

            // Read the footer that may contains replace range timestamps and dedup mode
            // The footer is not written when the dedup mode is default
            // Format:
            // [replaceRangeTsLow:long, replaceRangeTsHi:long, dedupMode:byte]
            // Length of this footer is 2 * Long.BYTES + Byte.BYTES
            dedupMode = WAL_DEDUP_MODE_DEFAULT;
            replaceRangeTsLow = 0;
            replaceRangeTsHi = 0;

            if (nextOffset - offset >= Integer.BYTES + DEDUP_FOOTER_SIZE) {
                // This is big enough to contain the footer.
                // But it can be still populated with symbol map values instead of the footer.
                // Check that the last symbol map diff entry contains the END of symbol diffs marker.

                // Read column index before the footer.
                int symbolColIndex = eventMem.getInt(nextOffset - (Integer.BYTES + DEDUP_FOOTER_SIZE));

                if (symbolColIndex == SymbolMapDiffImpl.END_OF_SYMBOL_DIFFS) {
                    dedupMode = eventMem.getByte(nextOffset - DEDUP_MODE_OFFSET);
                    if (dedupMode >= 0 && dedupMode <= WAL_DEDUP_MODE_MAX) {
                        replaceRangeExtra = eventMem.getLong(nextOffset - REPLACE_RANGE_EXTRA_OFFSET);
                        replaceRangeTsLow = eventMem.getLong(nextOffset - REPLACE_RANGE_LO_OFFSET);
                        replaceRangeTsHi = eventMem.getLong(nextOffset - REPLACE_RANGE_HI_OFFSET);
                    } else {
                        // This WAL record does not have dedup mode recognised, clean unrecognised mode value
                        dedupMode = WAL_DEDUP_MODE_DEFAULT;
                    }
                }
            }
        }
    }

    public class LiveViewDataInfo extends DataInfo {
        private long maxBaseSeqTxnInBlock;

        public long getMaxBaseSeqTxnInBlock() {
            return maxBaseSeqTxnInBlock;
        }

        @Override
        protected void read() {
            super.read();
            // The single LV-specific extra field; symbol map diffs follow.
            maxBaseSeqTxnInBlock = readLong();
        }
    }

    public class MatViewDataInfo extends DataInfo {
        private long lastRefreshBaseTableTxn;
        private long lastRefreshTimestampUs;

        public long getLastPeriodHi() {
            return replaceRangeExtra;
        }

        public long getLastRefreshBaseTableTxn() {
            return lastRefreshBaseTableTxn;
        }

        public long getLastRefreshTimestampUs() {
            return lastRefreshTimestampUs;
        }

        @Override
        protected void read() {
            super.read();
            // read the extra fields in the fixed part
            // symbol map will start after this
            lastRefreshBaseTableTxn = readLong();
            lastRefreshTimestampUs = readLong();
        }
    }

    /**
     * The event of {@code ALTER MATERIALIZED VIEW ... AS}: the view's base table name, which the statement validated
     * against, its SQL text, whether the statement changed the base table, and the id and column structure version of
     * the base table that the statement validated against.
     */
    public class MatViewDefinitionInfo {
        private final StringSink baseTableName = new StringSink();
        private final StringSink matViewSql = new StringSink();
        private long baseStructureVersion;
        private int baseTableId;
        private boolean isBaseTableChange;

        /**
         * Returns the column structure version of the base table that the statement read before it validated the SQL:
         * the statement's validation saw at least the base column changes up to it.
         */
        public long getBaseStructureVersion() {
            return baseStructureVersion;
        }

        public int getBaseTableId() {
            return baseTableId;
        }

        public CharSequence getBaseTableName() {
            return baseTableName;
        }

        public CharSequence getMatViewSql() {
            return matViewSql;
        }

        public boolean isBaseTableChange() {
            return isBaseTableChange;
        }

        private void read() {
            baseTableName.clear();
            baseTableName.put(readStr());
            matViewSql.clear();
            matViewSql.put(readStr());
            isBaseTableChange = readBool();
            baseTableId = readInt();
            baseStructureVersion = readLong();
        }
    }

    public class MatViewInvalidationInfo {
        private final StringSink backlogLostReason = new StringSink();
        private final StringSink error = new StringSink();
        private final LongList refreshIntervals = new LongList();
        private int baseTableId;
        private boolean hasBacklogLostReason;
        private boolean invalid;
        private long lastPeriodHi;
        private long lastRefreshBaseTableTxn;
        private long lastRefreshTimestampUs;
        private long refreshIntervalsBaseTxn;

        /**
         * Returns the id of the base table that the refresh position and the cached intervals belong to, or
         * {@link MatViewState#BASE_TABLE_ID_UNKNOWN} when the event carries none, as an event that a previous
         * version wrote.
         */
        public int getBaseTableId() {
            return baseTableId;
        }

        /**
         * Returns the cause of a lost backlog that the event carries, or null when the view's backlog is tracked, the
         * view is valid, or the event predates the marker.
         */
        public @Nullable CharSequence getBacklogLostReason() {
            return hasBacklogLostReason ? backlogLostReason : null;
        }

        public CharSequence getInvalidationReason() {
            return error;
        }

        public long getLastPeriodHi() {
            return lastPeriodHi;
        }

        public long getLastRefreshBaseTableTxn() {
            return lastRefreshBaseTableTxn;
        }

        public long getLastRefreshTimestampUs() {
            return lastRefreshTimestampUs;
        }

        public LongList getRefreshIntervals() {
            return refreshIntervals;
        }

        public long getRefreshIntervalsBaseTxn() {
            return refreshIntervalsBaseTxn;
        }

        public boolean isInvalid() {
            return invalid;
        }

        private void read() {
            lastRefreshBaseTableTxn = readLong();
            lastRefreshTimestampUs = readLong();
            invalid = readBool();
            error.clear();
            error.put(readStr());

            if (nextOffset - offset >= Long.BYTES) {
                lastPeriodHi = readLong();
            } else {
                lastPeriodHi = Numbers.LONG_NULL;
            }

            refreshIntervals.clear();
            if (nextOffset - offset >= Long.BYTES + Integer.BYTES) {
                refreshIntervalsBaseTxn = readLong();
                final int intervalsLen = readInt();
                for (int i = 0; i < intervalsLen; i++) {
                    refreshIntervals.add(readLong());
                }
            } else {
                refreshIntervalsBaseTxn = -1;
            }

            if (nextOffset - offset >= Integer.BYTES) {
                baseTableId = readInt();
            } else {
                baseTableId = MatViewState.BASE_TABLE_ID_UNKNOWN;
            }

            // The backlog-lost marker follows the id; an event written before the marker existed ends at the id.
            backlogLostReason.clear();
            hasBacklogLostReason = false;
            if (nextOffset - offset >= Integer.BYTES) {
                final CharSequence reason = readStr();
                if (reason != null) {
                    backlogLostReason.put(reason);
                    hasBacklogLostReason = true;
                }
            }
        }
    }

    public class RemoteDataInfo extends DataInfo {
        private long sourceCommitTs;
        private long sourceEpoch;
        private long sourceTxn;

        public long getSourceCommitTs() {
            return sourceCommitTs;
        }

        public long getSourceEpoch() {
            return sourceEpoch;
        }

        public long getSourceTxn() {
            return sourceTxn;
        }

        @Override
        protected void read() {
            super.read();
            sourceTxn = readLong();
            sourceEpoch = readLong();
            sourceCommitTs = readLong();
        }
    }

    public class SqlInfo {
        private final ObjectPool<BorrowedArray> arrayViewPool = new ObjectPool<>(BorrowedArray::new, 1);
        private final ObjectPool<DirectByteSequenceView> byteViewPool = new ObjectPool<>(DirectByteSequenceView::new, 1);
        private final StringSink sql = new StringSink();
        private int cmdType;
        private long rawPayloadAddr;
        private long rawPayloadSize;
        private long rndSeed0;
        private long rndSeed1;

        public int getCmdType() {
            return cmdType;
        }

        public long getRawPayloadAddr() {
            return rawPayloadAddr;
        }

        public long getRawPayloadSize() {
            return rawPayloadSize;
        }

        public long getRndSeed0() {
            return rndSeed0;
        }

        public long getRndSeed1() {
            return rndSeed1;
        }

        public CharSequence getSql() {
            return sql;
        }

        public void populateBindVariableService(BindVariableService bindVariableService) {
            bindVariableService.clear();
            try {
                populateIndexedVariables(bindVariableService);
                populateNamedVariables(bindVariableService);
            } catch (SqlException e) {
                throw CairoException.critical(0).put(e.getMessage());
            }
        }

        private void populateIndexedVariables(BindVariableService bindVariableService) throws SqlException {
            final int count = readInt();
            for (int i = 0; i < count; i++) {
                final int type = readInt();
                switch (ColumnType.tagOf(type)) {
                    case ColumnType.BOOLEAN:
                        bindVariableService.setBoolean(i, readBool());
                        break;
                    case ColumnType.BYTE:
                        bindVariableService.setByte(i, readByte());
                        break;
                    case ColumnType.SHORT:
                        bindVariableService.setShort(i, readShort());
                        break;
                    case ColumnType.CHAR:
                        bindVariableService.setChar(i, readChar());
                        break;
                    case ColumnType.INT:
                    case ColumnType.IPv4:
                        bindVariableService.setInt(i, readInt());
                        break;
                    case ColumnType.FLOAT:
                        bindVariableService.setFloat(i, readFloat());
                        break;
                    case ColumnType.LONG:
                    case ColumnType.DATE:
                    case ColumnType.TIMESTAMP:
                        bindVariableService.setLong(i, readLong());
                        break;
                    case ColumnType.DOUBLE:
                        bindVariableService.setDouble(i, readDouble());
                        break;
                    case ColumnType.STRING:
                        bindVariableService.setStr(i, readStr());
                        break;
                    case ColumnType.VARCHAR:
                        bindVariableService.setVarchar(i, readVarchar());
                        break;
                    case ColumnType.BINARY:
                        bindVariableService.setBin(i, readBin(byteViewPool.next()));
                        break;
                    case ColumnType.GEOBYTE:
                        bindVariableService.setGeoHash(i, readByte(), type);
                        break;
                    case ColumnType.GEOSHORT:
                        bindVariableService.setGeoHash(i, readShort(), type);
                        break;
                    case ColumnType.GEOINT:
                        bindVariableService.setGeoHash(i, readInt(), type);
                        break;
                    case ColumnType.GEOLONG:
                        bindVariableService.setGeoHash(i, readLong(), type);
                        break;
                    case ColumnType.UUID:
                        bindVariableService.setUuid(i, readLong(), readLong());
                        break;
                    case ColumnType.ARRAY: {
                        // Multiple arrayView objects might be bind to variables, and in `ArrayBindVariable`,
                        // arrayView does not clone its meta information, so `arrayViewPool` is needed.
                        // Same as `setBin`
                        bindVariableService.define(i, type, 0);
                        final ArrayView array = readArray(arrayViewPool.next());
                        if (!array.isNull()) {
                            bindVariableService.setArray(i, array);
                        }
                        break;
                    }
                    case ColumnType.DECIMAL8:
                    case ColumnType.DECIMAL16:
                    case ColumnType.DECIMAL32:
                    case ColumnType.DECIMAL64:
                    case ColumnType.DECIMAL128:
                    case ColumnType.DECIMAL256:
                        readDecimal(bindVariableService, i, null, type);
                        break;
                    default:
                        throw new UnsupportedOperationException("unsupported column type: " + ColumnType.nameOf(type));
                }
            }
        }

        private void populateNamedVariables(BindVariableService bindVariableService) throws SqlException {
            final int count = readInt();
            for (int i = 0; i < count; i++) {
                // garbage, string intern?
                final CharSequence name = Chars.toString(readStr());
                final int type = readInt();
                switch (ColumnType.tagOf(type)) {
                    case ColumnType.BOOLEAN:
                        bindVariableService.setBoolean(name, readBool());
                        break;
                    case ColumnType.BYTE:
                        bindVariableService.setByte(name, readByte());
                        break;
                    case ColumnType.SHORT:
                        bindVariableService.setShort(name, readShort());
                        break;
                    case ColumnType.CHAR:
                        bindVariableService.setChar(name, readChar());
                        break;
                    case ColumnType.INT:
                    case ColumnType.IPv4:
                        bindVariableService.setInt(name, readInt());
                        break;
                    case ColumnType.FLOAT:
                        bindVariableService.setFloat(name, readFloat());
                        break;
                    case ColumnType.LONG:
                    case ColumnType.DATE:
                    case ColumnType.TIMESTAMP:
                        bindVariableService.setLong(name, readLong());
                        break;
                    case ColumnType.DOUBLE:
                        bindVariableService.setDouble(name, readDouble());
                        break;
                    case ColumnType.STRING:
                        bindVariableService.setStr(name, readStr());
                        break;
                    case ColumnType.VARCHAR:
                        bindVariableService.setVarchar(name, readVarchar());
                        break;
                    case ColumnType.BINARY:
                        bindVariableService.setBin(name, readBin(byteViewPool.next()));
                        break;
                    case ColumnType.GEOBYTE:
                        bindVariableService.setGeoHash(name, readByte(), type);
                        break;
                    case ColumnType.GEOSHORT:
                        bindVariableService.setGeoHash(name, readShort(), type);
                        break;
                    case ColumnType.GEOINT:
                        bindVariableService.setGeoHash(name, readInt(), type);
                        break;
                    case ColumnType.GEOLONG:
                        bindVariableService.setGeoHash(name, readLong(), type);
                        break;
                    case ColumnType.UUID:
                        bindVariableService.setUuid(name, readLong(), readLong());
                        break;
                    case ColumnType.DECIMAL8:
                    case ColumnType.DECIMAL16:
                    case ColumnType.DECIMAL32:
                    case ColumnType.DECIMAL64:
                    case ColumnType.DECIMAL128:
                    case ColumnType.DECIMAL256:
                        readDecimal(bindVariableService, -1, name, type);
                        break;
                    default:
                        throw new UnsupportedOperationException("unsupported column type: " + ColumnType.nameOf(type));
                }
            }
        }

        private void read() {
            if (nextOffset < offset) {
                throw CairoException.critical(CairoException.METADATA_VALIDATION)
                        .put("corrupt WAL SQL event frame, payload size is negative [offset=").put(offset)
                        .put(", nextOffset=").put(nextOffset).put(']');
            }
            rawPayloadSize = nextOffset - offset;
            checkMemSize(rawPayloadSize);
            rawPayloadAddr = rawPayloadSize > 0 ? eventMem.addressOf(offset) : 0;
            cmdType = readInt();
            sql.clear();
            sql.put(readStr());
            rndSeed0 = readLong();
            rndSeed1 = readLong();
            arrayViewPool.clear();
            byteViewPool.clear();
        }
    }

    public class UnknownInfo {
        private long payloadAddr;
        private long payloadSize;

        public long getPayloadAddr() {
            return payloadAddr;
        }

        public long getPayloadSize() {
            return payloadSize;
        }

        public byte getType() {
            return type;
        }

        private void read() {
            if (nextOffset < offset) {
                throw CairoException.critical(CairoException.METADATA_VALIDATION)
                        .put("corrupt WAL event frame, payload size is negative [offset=").put(offset)
                        .put(", nextOffset=").put(nextOffset).put(']');
            }
            payloadSize = nextOffset - offset;
            checkMemSize(payloadSize);
            payloadAddr = eventMem.addressOf(offset);
            offset = nextOffset;
        }
    }

    public class ViewDefinitionInfo {
        private final StringSink sink = new StringSink();
        private final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> viewDependencies = new LowerCaseCharSequenceObjHashMap<>();
        private int formatVersion;
        private String viewSql;

        // the format version of the definition, see ViewDefinition.getFormatVersion()
        public int getFormatVersion() {
            return formatVersion;
        }

        public LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> getViewDependencies() {
            return viewDependencies;
        }

        public String getViewSql() {
            return viewSql;
        }

        private void read() {
            viewSql = readString();

            viewDependencies.clear();
            final int numOfDependencies = readInt();
            for (int i = 0; i < numOfDependencies; i++) {
                final String tableName = readString();
                final int numOfColumns = readInt();
                final LowerCaseCharSequenceHashSet columns = new LowerCaseCharSequenceHashSet();
                for (int j = 0; j < numOfColumns; j++) {
                    columns.add(readString());
                }
                // table and column names have to be string objects,
                // they will be used in the view definition
                viewDependencies.put(tableName, columns);
            }
            // an event an earlier release wrote, or one of the initial version, ends here, see
            // WalEventWriter.appendViewDefinition()
            formatVersion = nextOffset - offset >= Integer.BYTES ? readInt() : ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION_INITIAL;
        }

        private String readString() {
            sink.clear();
            return sink.put(readStr()).toString();
        }
    }
}
