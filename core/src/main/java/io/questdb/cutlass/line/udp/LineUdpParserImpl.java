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

package io.questdb.cutlass.line.udp;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableStructure;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.Chars;
import io.questdb.std.Hash;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.datetime.Clock;
import io.questdb.std.str.Path;
import io.questdb.std.str.Sinkable;

import java.io.Closeable;
import java.util.concurrent.locks.Lock;

import static io.questdb.cairo.TableUtils.TABLE_DOES_NOT_EXIST;
import static io.questdb.cairo.TableUtils.TABLE_EXISTS;
import static io.questdb.cutlass.line.LineUtils.from;

public class LineUdpParserImpl implements LineUdpParser, Closeable {
    private final static Log LOG = LogFactory.getLog(LineUdpParserImpl.class);
    private static final String DESIGNATED_TIMESTAMP_NAME = "timestamp"; // the name a table this parser creates gives it
    private static final FieldNameParser NOOP_FIELD_NAME = (_, _) -> {
    };
    private static final FieldValueParser NOOP_FIELD_VALUE = (_, _) -> {
    };
    private static final LineEndParser NOOP_LINE_END = _ -> {
    };
    private static final String WRITER_LOCK_REASON = "ilpUdp";
    private final boolean autoCreateNewColumns;
    private final boolean autoCreateNewTables;
    private final Clock clock;
    private final LongList columnIndexAndType = new LongList();
    private final LongList columnLines = new LongList(); // the number of the line that last set each column of an existing table
    private final LongList columnNameType = new LongList();
    private final LongList columnValues = new LongList();
    private final CharSequenceObjHashMap<TableWriter> commitList = new CharSequenceObjHashMap<>();
    private final CairoConfiguration configuration;
    private final MemoryMARW ddlMem = Vm.getCMARWInstance();
    private final short defaultFloatColumnType;
    private final short defaultIntegerColumnType;
    private final CairoEngine engine;
    private final IntList valueTypeByColIdx = new IntList(); // what getValueType() made of each value; putValue reads the spelling from it
    private final FieldValueParser MY_NEW_TAG_VALUE = this::parseTagValueNewTable;
    private final ColumnNameSet newTableNames = new ColumnNameSet(); // the names the line that creates a table has kept
    private final Path path = new Path();
    private final TableStructureAdapter tableStructureAdapter = new TableStructureAdapter();
    private final byte timestampUnit;
    private final LineUdpReceiverConfiguration udpConfiguration;
    private final boolean useLegacyStringDefault;
    private final CharSequenceObjHashMap<CacheEntry> writerCache = new CharSequenceObjHashMap<>();
    // state
    // cache entry index is always a negative value
    private int cacheEntryIndex = Integer.MIN_VALUE;
    private int columnIndex;
    private long columnName;
    private int columnType;
    private long currentLine = 1; // numbers the lines from 1, so that no column starts out set by the current one
    private boolean isNewTableValueSkipped; // the line that creates a table named a column again, so its value is dropped
    private RecordMetadata metadata;
    private final FieldNameParser MY_FIELD_NAME = this::parseFieldName;
    private FieldNameParser onFieldName;
    private FieldValueParser onFieldValue;
    private LineEndParser onLineEnd;
    private FieldValueParser onTagValue;
    private final FieldNameParser MY_NEW_FIELD_NAME = this::parseFieldNameNewTable;
    private final FieldValueParser MY_NEW_FIELD_VALUE = this::parseFieldValueNewTable;
    private long tableName;
    private TableToken tableToken;
    private TimestampDriver timestampDriver;
    private TableWriter writer;
    private final LineEndParser MY_LINE_END = this::appendRow;
    private final LineEndParser MY_NEW_LINE_END = this::createTableAndAppendRow;
    private final FieldValueParser MY_TAG_VALUE = this::parseTagValue;
    private final FieldValueParser MY_FIELD_VALUE = this::parseFieldValue;

    public LineUdpParserImpl(
            CairoEngine engine,
            LineUdpReceiverConfiguration udpConfiguration
    ) {
        this.configuration = engine.getConfiguration();
        this.clock = configuration.getMicrosecondClock();
        this.engine = engine;
        this.udpConfiguration = udpConfiguration;
        this.timestampUnit = udpConfiguration.getTimestampUnit();

        this.defaultFloatColumnType = udpConfiguration.getDefaultColumnTypeForFloat();
        this.defaultIntegerColumnType = udpConfiguration.getDefaultColumnTypeForInteger();
        this.useLegacyStringDefault = udpConfiguration.isUseLegacyStringDefault();

        this.autoCreateNewTables = udpConfiguration.getAutoCreateNewTables();
        this.autoCreateNewColumns = udpConfiguration.getAutoCreateNewColumns();
    }

    @Override
    public void close() {
        Misc.free(path);
        Misc.free(ddlMem);
        for (int i = 0, n = writerCache.size(); i < n; i++) {
            Misc.free(writerCache.valueQuick(i).writer);
        }
    }

    public void commitAll() {
        // Cheap idle early-out: an iteration with nothing buffered (no cached writer and an empty
        // commit list) has nothing to flush, so skip the global role-switch lock acquire entirely.
        // The UDP receive loop calls commitAll() on every iteration including idle ones; without
        // this short-circuit each idle tick would contend the engine-wide role-switch lock for no
        // work.
        if (writer == null && commitList.size() == 0 && writerCache.size() == 0) {
            return;
        }
        // Cheap early-out: a node already read-only before we try to acquire the lock has nothing to
        // flush. It must still release the cached writers (see releaseWriterCache): they hold the
        // "ilpUdp" writer lock for the receiver's lifetime, and a held writer keeps the demote drain
        // counting it as busy forever, so the demote can never finish. This is NOT the authoritative
        // refusal -- the in-lock re-check below is.
        if (engine.isReadOnlyMode()) {
            releaseWriterCache();
            return;
        }
        // Hold the role-switch READ lock across the authoritative re-check and the actual
        // commits, matching the TCP TableUpdateDetails discipline. The role-flip path in
        // EntCairoEngine acquires the WRITE side of this lock around the REPLICA flag publish, so
        // either the flip runs first (we see REPLICA on the in-lock re-check and skip the flush) or
        // we run first (we flush as PRIMARY and the flip's write acquire waits for this read hold).
        // This closes the window where a node demoted mid-ingest would otherwise flush a cached
        // writer to a read-only replica, while other commit paths share the read side concurrently.
        if (!engine.tryAcquireRoleSwitchPrimaryWriteLock()) {
            releaseWriterCache();
            return;
        }
        final Lock lock = engine.getRoleSwitchReadLock();
        try {
            if (engine.isReadOnlyMode()) {
                releaseWriterCache();
                return;
            }
            if (writer != null) {
                writer.commit();
            }
            for (int i = 0, n = commitList.size(); i < n; i++) {
                //noinspection resource
                commitList.valueQuick(i).commit();
            }
        } finally {
            commitList.clear();
            lock.unlock();
        }
    }

    @Override
    public void onError(int position, int state, int code) {
        clearState();
    }

    @Override
    public void onEvent(CachedCharSequence token, int eventType, CharSequenceCache cache) {
        switch (eventType) {
            case EVT_MEASUREMENT:
                int wrtIndex = writerCache.keyIndex(token);
                // this condition relies on the fact that this.cacheEntryIndex is always negative
                // which indicates that entry is in cache
                if (wrtIndex == this.cacheEntryIndex) {
                    // same table as from last line?
                    // make sure we append it in case it was in "create" mode
                    if (writer != null) {
                        switchModeToAppend();
                    } else {
                        initCacheEntry(token, writerCache.valueAtQuick(wrtIndex));
                    }
                } else {
                    switchTable(token, wrtIndex);
                }
                break;
            case EVT_FIELD_NAME:
            case EVT_TAG_NAME:
                onFieldName.parse(token, cache);
                break;
            case EVT_TAG_VALUE:
                onTagValue.parse(token, cache);
                break;
            case EVT_FIELD_VALUE:
                onFieldValue.parse(token, cache);
                break;
            case EVT_TIMESTAMP:
                columnValues.add(token.getCacheAddress());
                valueTypeByColIdx.add(ColumnType.TIMESTAMP);
                break;
            default:
                break;
        }
    }

    @Override
    public void onLineEnd(CharSequenceCache cache) {
        try {
            onLineEnd.parse(cache);
        } catch (CairoException e) {
            LOG.error().$((Sinkable) e).$();
        }
        clearState();
    }

    private void appendFirstRowAndCacheWriter(CharSequenceCache cache) {
        TableWriter writer = engine.getWriter(tableToken, WRITER_LOCK_REASON);
        this.writer = writer;
        this.timestampDriver = ColumnType.getTimestampDriver(writer.getTimestampType());
        this.metadata = writer.getMetadata();
        writerCache.valueAtQuick(cacheEntryIndex).writer = writer;

        final int columnCount = columnNameType.size() / 2;
        final TableWriter.Row row = createNewRow(cache, columnCount);
        if (row == null) {
            return;
        }

        for (int i = 0; i < columnCount; i++) {
            LineUdpParserSupport.putValue(
                    row,
                    (int) columnNameType.getQuick(i * 2 + 1),
                    valueTypeByColIdx.getQuick(i),
                    i,
                    cache.get(columnValues.getQuick(i))
            );
        }
        row.append();
    }

    private void appendRow(CharSequenceCache cache) {
        final int columnCount = columnIndexAndType.size();
        final TableWriter.Row row = createNewRow(cache, columnCount);
        if (row == null) {
            return;
        }

        for (int i = 0; i < columnCount; i++) {
            final long value = columnIndexAndType.getQuick(i);
            LineUdpParserSupport.putValue(
                    row,
                    Numbers.decodeHighInt(value),
                    valueTypeByColIdx.getQuick(i),
                    Numbers.decodeLowInt(value),
                    cache.get(columnValues.getQuick(i))
            );
        }
        row.append();
    }

    private void cacheWriter(CacheEntry entry, CachedCharSequence tableName, TableToken tableToken) {
        if (tableToken != null && tableToken.isView()) {
            throw CairoException.nonCritical()
                    .put("cannot modify view [view=")
                    .put(tableToken.getTableName())
                    .put(']');
        }
        if (tableToken != null && tableToken.isMatView()) {
            throw CairoException.nonCritical()
                    .put("cannot modify materialized view [view=")
                    .put(tableToken.getTableName())
                    .put(']');
        }
        // Re-checked here, not only on first resolve: an entry left in state 1 by a failed
        // cacheWriter re-resolves the token, and the table may since have been re-created as WAL.
        if (tableToken != null && tableToken.isWal()) {
            rejectWalTable(entry, tableToken);
            return;
        }
        try {
            entry.writer = engine.getWriter(tableToken, WRITER_LOCK_REASON);
            this.tableToken = tableToken;
            this.tableName = tableName.getCacheAddress();
            createState(entry);
            LOG.info().$("cached writer [name=").$safe(tableName).$(']').$();
        } catch (CairoException ex) {
            LOG.error().$((Sinkable) ex).$();
            switchModeToSkipLine();
        }
    }

    private void clearState() {
        columnNameType.clear();
        columnIndexAndType.clear();
        valueTypeByColIdx.clear();
        columnValues.clear();
        currentLine++;
        isNewTableValueSkipped = false;
    }

    private TableWriter.Row createNewRow(CharSequenceCache cache, int columnCount) {
        final int valueCount = columnValues.size();
        if (columnCount == valueCount) {
            return writer.newRow(clock.getTicks());
        } else {
            try {
                return writer.newRow(from(timestampDriver, Numbers.parseLong(cache.get(columnValues.getQuick(valueCount - 1))), timestampUnit));
            } catch (NumericException e) {
                LOG.error().$("invalid timestamp: ").$safe(cache.get(columnValues.getQuick(valueCount - 1))).$();
                return null;
            }
        }
    }

    private void createState(CacheEntry entry) {
        writer = entry.writer;
        timestampDriver = ColumnType.getTimestampDriver(writer.getTimestampType());
        metadata = writer.getMetadata();
        switchModeToAppend();
    }

    private void createTableAndAppendRow(CharSequenceCache cache) {
        for (int i = 0, n = columnNameType.size() / 2; i < n; i++) {
            final int valueType = (int) columnNameType.getQuick(2 * i + 1);
            final CharSequence value = cache.get(columnValues.getQuick(i));
            columnNameType.setQuick(2 * i + 1, LineUdpParserSupport.getNewColumnType(value, valueType, defaultFloatColumnType));
        }
        final Lock lock = engine.acquireWriteFence();
        try {
            tableToken = engine.createTable(
                    AllowAllSecurityContext.INSTANCE,
                    ddlMem,
                    path,
                    true,
                    tableStructureAdapter.of(cache),
                    false,
                    TableUtils.TABLE_KIND_REGULAR_TABLE
            );
        } finally {
            lock.unlock();
        }
        // The adapter always creates a non-WAL table, but createTable() is IF NOT EXISTS: if another
        // path created the table as WAL in the meantime, this is that table's token.
        if (tableToken.isWal()) {
            rejectWalTable(writerCache.valueAtQuick(cacheEntryIndex), tableToken);
            return;
        }
        appendFirstRowAndCacheWriter(cache);
    }

    private void initCacheEntry(CachedCharSequence token, CacheEntry entry) {
        TableToken tableToken = engine.getTableTokenIfExists(token);
        switch (entry.state) {
            case 0:
                int exists = engine.getTableStatus(path, tableToken);
                switch (exists) {
                    case TABLE_EXISTS:
                        // A mat view with a REFRESH LIMIT accepts direct backfill into its frozen
                        // zone, so it is the one non-TABLE kind this gate lets through.
                        if (tableToken != null && tableToken.getType() != TableToken.Type.TABLE
                                && !engine.isBackfillableMatView(tableToken)) {
                            throw CairoException.nonCritical()
                                    .put("cannot modify ").put(tableToken.getType().keyword()).put(" [view=")
                                    .put(tableToken.getTableName())
                                    .put(']');
                        }
                        entry.state = 1;
                        cacheWriter(entry, token, tableToken);
                        break;
                    case TABLE_DOES_NOT_EXIST:
                        if (!autoCreateNewTables) {
                            throw CairoException.nonCritical()
                                    .put("table does not exist, creating new tables is disabled [table=").put(token)
                                    .put(']');
                        }
                        if (!autoCreateNewColumns) {
                            throw CairoException.nonCritical()
                                    .put("table does not exist, cannot create table, creating new columns is disabled [table=").put(token)
                                    .put(']');
                        }
                        tableName = token.getCacheAddress();
                        if (onLineEnd != MY_NEW_LINE_END) {
                            onLineEnd = MY_NEW_LINE_END;
                            onFieldName = MY_NEW_FIELD_NAME;
                            onFieldValue = MY_NEW_FIELD_VALUE;
                            onTagValue = MY_NEW_TAG_VALUE;
                        }
                        break;
                    default:
                        entry.state = 3;
                        switchModeToSkipLine();
                        break;
                }
                break;
            case 1:
                cacheWriter(entry, token, tableToken);
                break;
            default:
                switchModeToSkipLine();
                break;
        }
    }

    // whether the current line has set the column already; marks it set by the current line
    private boolean isColumnSetByLine(int columnIndex) {
        if (columnIndex < columnLines.size() && columnLines.getQuick(columnIndex) == currentLine) {
            return true;
        }
        columnLines.extendAndSet(columnIndex, currentLine);
        return false;
    }

    private void parseFieldName(CachedCharSequence token, CharSequenceCache cache) {
        columnIndex = metadata.getColumnIndexQuiet(token);
        if (columnIndex > -1) {
            columnType = metadata.getColumnType(columnIndex);
        }

        if (columnIndex < 0 || columnType < 0) {
            prepareNewColumn(token);
        }
    }

    private void parseFieldNameNewTable(CachedCharSequence token, CharSequenceCache cache) {
        if (!TableUtils.isValidColumnName(token, udpConfiguration.getMaxFileNameLength())) {
            LOG.error().$("invalid column name [columnName=").$safe(token).I$();
            switchModeToSkipLine();
            return;
        }
        if (Chars.equalsIgnoreCase(token, DESIGNATED_TIMESTAMP_NAME) || !newTableNames.add(token, cache, currentLine)) {
            // the line names a column again, or names the designated timestamp: keep the first value, as
            // for a table that exists
            isNewTableValueSkipped = true;
            return;
        }
        columnNameType.add(token.getCacheAddress());
    }

    private void parseFieldValue(CachedCharSequence value, CharSequenceCache cache) {
        int valueType = LineUdpParserSupport.getValueType(value, defaultFloatColumnType, defaultIntegerColumnType, useLegacyStringDefault);
        if (valueType == ColumnType.UNDEFINED) {
            switchModeToSkipLine();
        } else {
            parseValue(value, valueType, cache, true);
        }
    }

    private void parseFieldValueNewTable(CachedCharSequence value, CharSequenceCache cache) {
        int valueType = LineUdpParserSupport.getValueType(value, defaultFloatColumnType, defaultIntegerColumnType, useLegacyStringDefault);
        // cannot create a col of type null, but the empty value of a column named again is dropped anyway
        if (valueType == ColumnType.UNDEFINED || (valueType == ColumnType.NULL && !isNewTableValueSkipped)) {
            switchModeToSkipLine();
        } else {
            parseValueNewTable(value, valueType);
        }
    }

    private void parseTagValue(CachedCharSequence value, CharSequenceCache cache) {
        parseValue(value, ColumnType.SYMBOL, cache, false);
    }

    private void parseTagValueNewTable(CachedCharSequence value, CharSequenceCache cache) {
        parseValueNewTable(value, ColumnType.SYMBOL);
    }

    private void parseValue(CachedCharSequence value, int valueType, CharSequenceCache cache, boolean isForField) {
        assert valueType > ColumnType.UNDEFINED;
        if (columnType > ColumnType.UNDEFINED) {
            if (columnIndex == metadata.getTimestampIndex() || isColumnSetByLine(columnIndex)) {
                // a row takes one value per column, the first, as with ILP over TCP; a field named like the
                // designated timestamp is dropped as well, since the line's own timestamp sets that column,
                // where ILP over TCP takes the field as the row timestamp
                return;
            }
            boolean valid;
            if (valueType != ColumnType.NULL) {
                final int valueTypeTag = ColumnType.tagOf(valueType);
                final int columnTypeTag = ColumnType.tagOf(columnType);
                valid = switch (valueTypeTag) {
                    case ColumnType.LONG -> columnTypeTag == ColumnType.LONG
                            || columnTypeTag == ColumnType.INT
                            || columnTypeTag == ColumnType.SHORT
                            || columnTypeTag == ColumnType.BYTE
                            || columnTypeTag == ColumnType.TIMESTAMP
                            || columnTypeTag == ColumnType.DATE;
                    case ColumnType.INT -> columnTypeTag == ColumnType.INT
                            || columnTypeTag == ColumnType.SHORT
                            || columnTypeTag == ColumnType.BYTE;
                    case ColumnType.SHORT -> columnTypeTag == ColumnType.SHORT
                            || columnTypeTag == ColumnType.BYTE;
                    case ColumnType.BYTE -> columnTypeTag == ColumnType.BYTE;
                    case ColumnType.BOOLEAN -> columnTypeTag == ColumnType.BOOLEAN;
                    // the same conversions as ILP over TCP gives a quoted string; a geohash column is
                    // recognised by its type tag, since other types keep their own data in the bits a
                    // geohash type uses
                    case ColumnType.STRING, ColumnType.VARCHAR -> columnTypeTag == ColumnType.STRING ||
                            columnTypeTag == ColumnType.VARCHAR ||
                            columnTypeTag == ColumnType.CHAR ||
                            columnTypeTag == ColumnType.IPv4 ||
                            columnTypeTag == ColumnType.SYMBOL ||
                            columnTypeTag == ColumnType.UUID ||
                            ColumnType.isDecimalType(columnTypeTag) ||
                            isForField && ColumnType.isGeoType(columnTypeTag);
                    // a number goes into a SYMBOL column as its text, as over TCP
                    case ColumnType.DOUBLE -> columnTypeTag == ColumnType.DOUBLE
                            || columnTypeTag == ColumnType.FLOAT
                            || columnTypeTag == ColumnType.SYMBOL
                            || ColumnType.isDecimalType(columnTypeTag);
                    case ColumnType.FLOAT -> columnTypeTag == ColumnType.FLOAT
                            || columnTypeTag == ColumnType.SYMBOL
                            || ColumnType.isDecimalType(columnTypeTag);
                    case ColumnType.SYMBOL -> columnTypeTag == ColumnType.SYMBOL;
                    case ColumnType.LONG256 -> columnTypeTag == ColumnType.LONG256;
                    case ColumnType.TIMESTAMP -> columnTypeTag == ColumnType.TIMESTAMP;
                    default -> false;
                };
            } else {
                valid = true; // null is valid, the storage value is assigned later
            }
            if (valid) {
                columnIndexAndType.add(Numbers.encodeLowHighInts(columnIndex, columnType));
                columnValues.add(value.getCacheAddress());
                valueTypeByColIdx.add(valueType);
            } else {
                LOG.error().$("mismatched column and value types [table=").$(writer.getTableToken())
                        .$(", column=").$safe(metadata.getColumnName(columnIndex))
                        .$(", columnType=").$safe(ColumnType.nameOf(columnType))
                        .$(", valueType=").$safe(ColumnType.nameOf(valueType))
                        .$(']').$();
                switchModeToSkipLine();
            }
        } else {
            CharSequence colNameAsChars = cache.get(columnName);
            if (autoCreateNewColumns && TableUtils.isValidColumnName(colNameAsChars, udpConfiguration.getMaxFileNameLength())) {
                final int newColumnType = LineUdpParserSupport.getNewColumnType(value, valueType, defaultFloatColumnType);
                // Using AllowAllSecurityContext, currently there is no authentication on the UDP interface
                writer.addColumn(colNameAsChars, newColumnType, AllowAllSecurityContext.INSTANCE);
                // Writer index can be different from column count, it keeps deleted columns in metadata
                int columnIndex = writer.getColumnIndex(colNameAsChars);
                // a new column, so the line cannot have set it; this marks it for a repeat further on
                isColumnSetByLine(columnIndex);
                columnIndexAndType.add(Numbers.encodeLowHighInts(columnIndex, newColumnType));
                columnValues.add(value.getCacheAddress());
                valueTypeByColIdx.add(valueType);
            } else if (!autoCreateNewColumns) {
                throw CairoException.nonCritical()
                        .put("column does not exist, creating new columns is disabled [table=").put(writer.getTableToken().getTableName())
                        .put(", columnName=").put(colNameAsChars)
                        .put(']');
            } else {
                LOG.error().$("invalid column name [table=").$(writer.getTableToken())
                        .$(", columnName=").$safe(colNameAsChars)
                        .$(']').$();
                switchModeToSkipLine();
            }
        }
    }

    private void parseValueNewTable(CachedCharSequence value, int valueType) {
        if (isNewTableValueSkipped) {
            isNewTableValueSkipped = false;
            return;
        }
        columnNameType.add(valueType);
        columnValues.add(value.getCacheAddress());
        valueTypeByColIdx.add(valueType);
    }

    private void prepareNewColumn(CachedCharSequence token) {
        columnName = token.getCacheAddress();
        columnType = ColumnType.UNDEFINED;
    }

    /**
     * ILP over UDP writes through a TableWriter directly, bypassing the WAL, the sequencer and
     * replication, so it must never write a WAL table. The rejection is logged as critical once per
     * cache entry; the entry is parked in the skip state, so every later line for the table is
     * dropped without flooding the log at datagram rate.
     */
    private void rejectWalTable(CacheEntry entry, TableToken tableToken) {
        entry.state = 3;
        switchModeToSkipLine();
        LOG.critical().$("ILP over UDP cannot write to a WAL table, the table's rows will be dropped; ")
                .$("use ILP over TCP/HTTP, or convert the table to non-WAL [table=").$(tableToken)
                .I$();
    }

    /**
     * Releases every cached writer on the read-only (demoting) branch, mirroring ILP-TCP's
     * closeNoLock. The parser caches a TableWriter per table under the "ilpUdp" lock for the
     * receiver's lifetime; that lock is correctly NOT classified as an internal lock reason, so
     * getBusyWriterCount() counts each cached writer as a busy client. If the read-only branch only
     * cleared commitList (as it did before), the writers stayed pinned and the demote drain could
     * never settle -- the demote was refused forever and buffered rows were dropped with the writers
     * still held. Rolling back and freeing each writer back to the pool clears the busy count so the
     * demote can complete; clearing writerCache and resetting the active state lets the parser keep
     * running -- a later tick that arrives while still read-only simply re-runs the read-only branch
     * with an empty cache (no NPE), and onEvent/switchTable lazily re-cache on the next PRIMARY tick.
     */
    private void releaseWriterCache() {
        for (int i = 0, n = writerCache.size(); i < n; i++) {
            final TableWriter cachedWriter = writerCache.valueQuick(i).writer;
            if (cachedWriter != null) {
                try {
                    cachedWriter.rollback();
                } catch (Throwable th) {
                    // The pool also rolls back on return; log and keep freeing the rest so a single
                    // distressed writer cannot leave the others pinned.
                    LOG.error().$("could not roll back cached udp writer, releasing anyway [table=")
                            .$(cachedWriter.getTableToken()).$(", ex=").$(th).I$();
                }
                Misc.free(cachedWriter);
            }
        }
        LOG.info().$("released cached udp writers on read-only branch [count=").$(writerCache.size()).I$();
        writerCache.clear();
        commitList.clear();
        writer = null;
        metadata = null;
        timestampDriver = null;
        cacheEntryIndex = Integer.MIN_VALUE;
    }

    private void switchModeToAppend() {
        if (onLineEnd != MY_LINE_END) {
            onLineEnd = MY_LINE_END;
            onFieldName = MY_FIELD_NAME;
            onFieldValue = MY_FIELD_VALUE;
            onTagValue = MY_TAG_VALUE;
        }
    }

    private void switchModeToSkipLine() {
        if (onFieldValue != NOOP_FIELD_VALUE) {
            onFieldValue = NOOP_FIELD_VALUE;
            onFieldName = NOOP_FIELD_NAME;
            onTagValue = NOOP_FIELD_VALUE;
            onLineEnd = NOOP_LINE_END;
        }
    }

    private void switchTable(CachedCharSequence tableName, int entryIndex) {
        if (this.cacheEntryIndex != Integer.MIN_VALUE) {
            // add previous writer to commit list
            CacheEntry e = writerCache.valueAtQuick(cacheEntryIndex);
            if (e.writer != null) {
                if (Chars.equals(tableName, e.writer.getTableToken().getTableName())) {
                    commitList.put(e.writer.getTableToken().getTableName(), e.writer);
                } else {
                    // Cannot happen except with WAL table rename and out of date TableWriter.tableToken.
                    commitList.put(Chars.toString(tableName), e.writer);
                }
            }
        }

        CacheEntry entry;
        if (entryIndex < 0) {
            entry = writerCache.valueAtQuick(entryIndex);
        } else {
            entry = new CacheEntry();
            writerCache.putAt(entryIndex, Chars.toString(tableName), entry);
            // adjust writer map index to negative, which indicates that entry exists
            entryIndex = -entryIndex - 1;
        }

        this.cacheEntryIndex = entryIndex;
        // The previous table's writer, if any, is on the commit list now. Drop it as the current
        // writer: if the new table is skipped (WAL, view, wrong type) no createState() replaces it,
        // and onEvent() would take the stale writer as "this table is cached" on the next line of
        // the new table and append that line to the previous table.
        this.writer = null;
        this.metadata = null;

        if (entry.writer == null) {
            // The previous table's writer is on the commit list. A table left without a writer must not take the
            // same-table shortcut into it on its next line.
            writer = null;
            initCacheEntry(tableName, entry);
        } else {
            createState(entry);
        }
    }

    @FunctionalInterface
    private interface FieldNameParser {
        void parse(CachedCharSequence name, CharSequenceCache cache);
    }

    @FunctionalInterface
    private interface FieldValueParser {
        void parse(CachedCharSequence value, CharSequenceCache cache);
    }

    @FunctionalInterface
    private interface LineEndParser {
        void parse(CharSequenceCache cache);
    }

    private static class CacheEntry {
        private int state = 0;
        private TableWriter writer;
    }

    // The names the line that creates a table has kept, to find a name the line repeats without comparing it
    // with every kept name. The set keeps a name as its cache address, an offset into the lexer's buffer, which
    // holds the current line only, and matches names ignoring case, as the table's column names do. A slot an
    // earlier line filled reads as free, so each line starts with an empty set and nothing has to clear it.
    private static class ColumnNameSet {
        private static final int INITIAL_CAPACITY = 16;
        private long[] addresses = new long[INITIAL_CAPACITY];
        private int[] hashes = new int[INITIAL_CAPACITY];
        private long line; // the line whose names the set holds
        private long[] lines = new long[INITIAL_CAPACITY]; // the line that filled each slot
        private int mask = INITIAL_CAPACITY - 1;
        private int size;

        // adds the name unless the line has added it already; returns whether it added the name
        boolean add(CachedCharSequence name, CharSequenceCache cache, long currentLine) {
            if (currentLine != line) {
                line = currentLine;
                size = 0;
            }
            final int hash = Chars.lowerCaseHashCode(name);
            int slot = Hash.spread(hash) & mask;
            while (lines[slot] == line) {
                if (hashes[slot] == hash && Chars.equalsIgnoreCase(name, cache.get(addresses[slot]))) {
                    return false;
                }
                slot = (slot + 1) & mask;
            }
            addresses[slot] = name.getCacheAddress();
            hashes[slot] = hash;
            lines[slot] = line;
            if (++size >= lines.length >> 1) {
                grow();
            }
            return true;
        }

        private void grow() {
            final long[] oldAddresses = addresses;
            final int[] oldHashes = hashes;
            final long[] oldLines = lines;
            final int capacity = oldLines.length << 1;
            addresses = new long[capacity];
            hashes = new int[capacity];
            lines = new long[capacity];
            mask = capacity - 1;
            for (int i = 0, n = oldLines.length; i < n; i++) {
                if (oldLines[i] == line) {
                    int slot = Hash.spread(oldHashes[i]) & mask;
                    while (lines[slot] == line) {
                        slot = (slot + 1) & mask;
                    }
                    addresses[slot] = oldAddresses[i];
                    hashes[slot] = oldHashes[i];
                    lines[slot] = line;
                }
            }
        }
    }

    private class TableStructureAdapter implements TableStructure {
        private CharSequenceCache cache;
        private int columnCount;
        private int timestampIndex;

        @Override
        public int getColumnCount() {
            return columnCount;
        }

        @Override
        public CharSequence getColumnName(int columnIndex) {
            if (columnIndex == getTimestampIndex()) {
                return DESIGNATED_TIMESTAMP_NAME;
            }
            CharSequence colName = cache.get(columnNameType.getQuick(columnIndex * 2));
            if (TableUtils.isValidColumnName(colName, configuration.getMaxFileNameLength())) {
                return colName;
            }
            throw CairoException.nonCritical().put("column name contains invalid characters [colName=").put(colName).put(']');
        }

        @Override
        public int getColumnType(int columnIndex) {
            if (columnIndex == getTimestampIndex()) {
                return ColumnType.TIMESTAMP_MICRO;
            }
            return (int) columnNameType.getQuick(columnIndex * 2 + 1);
        }

        @Override
        public int getIndexBlockCapacity(int columnIndex) {
            return 0;
        }

        @Override
        public int getMaxUncommittedRows() {
            return configuration.getMaxUncommittedRows();
        }

        @Override
        public long getO3MaxLag() {
            return configuration.getO3MaxLag();
        }

        @Override
        public int getPartitionBy() {
            return udpConfiguration.getDefaultPartitionBy();
        }

        @Override
        public boolean getSymbolCacheFlag(int columnIndex) {
            return configuration.getDefaultSymbolCacheFlag();
        }

        @Override
        public int getSymbolCapacity(int columnIndex) {
            return configuration.getDefaultSymbolCapacity();
        }

        @Override
        public CharSequence getTableName() {
            return cache.get(tableName);
        }

        @Override
        public int getTimestampIndex() {
            return timestampIndex;
        }

        @Override
        public boolean isDedupKey(int columnIndex) {
            return false;
        }

        @Override
        public byte getIndexType(int columnIndex) {
            return IndexType.NONE;
        }

        @Override
        public boolean isWalEnabled() {
            // ILP over UDP writes through a TableWriter, which cannot write a WAL table.
            return false;
        }

        TableStructureAdapter of(CharSequenceCache cache) {
            this.cache = cache;
            this.timestampIndex = columnNameType.size() / 2;
            this.columnCount = timestampIndex + 1;
            return this;
        }
    }
}
