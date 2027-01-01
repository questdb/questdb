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

package io.questdb.cutlass.line.tcp;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnarRowAppender;
import io.questdb.cairo.CommitFailedException;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cutlass.qwp.protocol.QwpArrayColumnCursor;
import io.questdb.cutlass.qwp.protocol.QwpBooleanColumnCursor;
import io.questdb.cutlass.qwp.protocol.QwpColumnCursor;
import io.questdb.cutlass.qwp.protocol.QwpColumnDef;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.protocol.QwpDecimalColumnCursor;
import io.questdb.cutlass.qwp.protocol.QwpFixedWidthColumnCursor;
import io.questdb.cutlass.qwp.protocol.QwpGeoHashColumnCursor;
import io.questdb.cutlass.qwp.protocol.QwpNullBitmap;
import io.questdb.cutlass.qwp.protocol.QwpParseException;
import io.questdb.cutlass.qwp.protocol.QwpStringColumnCursor;
import io.questdb.cutlass.qwp.protocol.QwpSymbolColumnCursor;
import io.questdb.cutlass.qwp.protocol.QwpTableBlockCursor;
import io.questdb.cutlass.qwp.protocol.QwpTimestampColumnCursor;
import io.questdb.std.Decimals;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.cutlass.qwp.protocol.QwpConstants.*;

/**
 * Appends decoded QWP v1 table blocks to WAL.
 * <p>
 * This class handles the conversion from QWP v1 columnar format to QuestDB's
 * WAL row-based format. It supports:
 * <ul>
 *   <li>All QWP v1 column types</li>
 *   <li>Nullable columns</li>
 *   <li>Auto column creation</li>
 *   <li>Timestamp column handling</li>
 * </ul>
 */
public class QwpWalAppender implements QuietCloseable {

    private final boolean autoCreateNewColumns;
    private final int maxFileNameLength;
    private final int maxMetadataChangeRetries;

    // Optional symbol ID cache for performance optimization
    // Maps clientSymbolId → tableSymbolId to avoid string lookups
    private ConnectionSymbolCache symbolCache;

    /**
     * Creates a new WAL appender.
     *
     * @param autoCreateNewColumns whether to auto-create columns that don't exist
     * @param maxFileNameLength    maximum column name length
     */
    public QwpWalAppender(boolean autoCreateNewColumns, int maxFileNameLength, int maxMetadataChangeRetries) {
        this.autoCreateNewColumns = autoCreateNewColumns;
        this.maxFileNameLength = maxFileNameLength;
        this.maxMetadataChangeRetries = maxMetadataChangeRetries;
    }

    /**
     * Maps a QWP v1 type code to QuestDB column type.
     *
     * @param qwpType QWP v1 type code
     * @return QuestDB column type
     */
    public static int mapQwpTypeToQuestDB(int qwpType) {
        return switch (qwpType) {
            case TYPE_BOOLEAN -> ColumnType.BOOLEAN;
            case TYPE_BYTE -> ColumnType.BYTE;
            case TYPE_SHORT -> ColumnType.SHORT;
            case TYPE_CHAR -> ColumnType.CHAR;
            case TYPE_INT -> ColumnType.INT;
            case TYPE_IPV4 -> ColumnType.IPv4;
            case TYPE_LONG -> ColumnType.LONG;
            case TYPE_FLOAT -> ColumnType.FLOAT;
            case TYPE_DOUBLE -> ColumnType.DOUBLE;
            case TYPE_VARCHAR -> ColumnType.VARCHAR;
            case TYPE_BINARY -> ColumnType.BINARY;
            case TYPE_SYMBOL -> ColumnType.SYMBOL;
            case TYPE_TIMESTAMP -> ColumnType.TIMESTAMP;
            case TYPE_TIMESTAMP_NANOS -> ColumnType.TIMESTAMP_NANO;
            case TYPE_DATE -> ColumnType.DATE;
            case TYPE_UUID -> ColumnType.UUID;
            case TYPE_LONG256 -> ColumnType.LONG256;
            case TYPE_GEOHASH -> ColumnType.GEOLONG; // Default to GEOLONG, precision handled separately
            case TYPE_DOUBLE_ARRAY -> ColumnType.encodeArrayTypeWithWeakDims(ColumnType.DOUBLE, false);
            case TYPE_LONG_ARRAY ->
                    throw CairoException.schemaMismatch().put("long arrays are not supported, only double arrays");
            case TYPE_DECIMAL64 -> ColumnType.DECIMAL64;
            case TYPE_DECIMAL128 -> ColumnType.DECIMAL128;
            case TYPE_DECIMAL256 -> ColumnType.DECIMAL256;
            default -> throw CairoException.nonCritical().put("unknown QWP v1 type: ").put(qwpType);
        };
    }

    /**
     * Appends a table block using the streaming cursor API (zero-allocation).
     * <p>
     * This method processes the table block row-by-row using flyweight cursors,
     * avoiding intermediate object allocations on the hot path.
     *
     * @param securityContext security context for authorization
     * @param tableBlock      streaming table block cursor
     * @param tud             table update details
     * @throws CommitFailedException if commit fails
     * @throws QwpParseException     if parsing fails during cursor iteration
     */
    public void appendToWalStreaming(
            SecurityContext securityContext,
            QwpTableBlockCursor tableBlock,
            WalTableUpdateDetails tud
    ) throws CommitFailedException, QwpParseException {
        appendToWalStreaming(securityContext, tableBlock, tud, true, false);
    }

    /**
     * {@link #appendToWalStreaming(SecurityContext, QwpTableBlockCursor, WalTableUpdateDetails)}
     * with column creation optionally refused.
     *
     * @return false when {@code isColumnCreationAllowed} is false and the block names a
     * column the writer does not have; nothing is appended then
     */
    public boolean appendToWalStreaming(
            SecurityContext securityContext,
            QwpTableBlockCursor tableBlock,
            WalTableUpdateDetails tud,
            boolean isColumnCreationAllowed
    ) throws CommitFailedException, QwpParseException {
        return appendToWalStreaming(securityContext, tableBlock, tud, isColumnCreationAllowed, false);
    }

    public boolean appendToWalStreaming(
            SecurityContext securityContext,
            QwpTableBlockCursor tableBlock,
            WalTableUpdateDetails tud,
            boolean isColumnCreationAllowed,
            boolean closesTransaction
    ) throws CommitFailedException, QwpParseException {
        for (int retryCount = 0; !tud.isDropped(); retryCount++) {
            try {
                return appendToWalStreaming0(securityContext, tableBlock, tud, isColumnCreationAllowed, closesTransaction);
            } catch (MetadataChangedException e) {
                // Each retry finds at least one more of the block's new columns in a Delta table that others also change.
                if (retryCount == maxMetadataChangeRetries + (tud.getWriter().getTableToken().isDelta() ? tableBlock.getColumnCount() : 0)) {
                    throw CairoException.nonCritical().put("metadata changed too many times during WAL append");
                }
                tableBlock.resetRowIteration();
            }
        }
        return true;
    }

    @Override
    public void close() {
        // No resources to clean up - columnar path uses the ColumnarRowAppender's own resources
    }

    /**
     * True when Phase 1 last mapped exactly this schema object onto existing columns of
     * this table's writer, and the writer's metadata version has not changed since:
     * appending such a block skips Phase 1.
     */
    @TestOnly
    public boolean isSchemaSettled(ObjList<QwpColumnDef> schema, WalTableUpdateDetails tud) {
        final ColumnMapping mapping = tud.getQwpColumnMapping();
        return mapping != null && mapping.isResolvedFor(schema, tud.getWriter().getMetadataVersion());
    }

    /**
     * Sets the symbol cache to use for optimizing symbol lookups.
     * <p>
     * When set, the appender will cache clientSymbolId → tableSymbolId mappings
     * to avoid repeated string lookups for frequently used symbols.
     *
     * @param symbolCache the connection-level symbol cache, or null to disable caching
     */
    public void setSymbolCache(ConnectionSymbolCache symbolCache) {
        this.symbolCache = symbolCache;
    }

    // Adds a column that a block names and the table's writer lacks, and returns its index. Adding the column catches
    // the writer up with the table's structure, and a RENAME TABLE among the changes it replays would rebind the
    // writer to the renamed table, where this block and the later blocks for the old name would commit. So a table
    // that the lookup found renamed gets no catch-up, as QwpTudCache.applyPendingStructureChanges() gives it none,
    // unless a RENAME back to its name has landed since. A RENAME that lands after the lookup, and that the add
    // replays, refuses the block before its rows reach the writer; the table's next lookup discards its entry. Both
    // refusals are retriable: a WebSocket client replays the frame on a new connection, whose lookup resolves the
    // table's name afresh. Each replayed RENAME gives the writer a new token, so the checks compare tokens by value,
    // as the sequencer does at commit: a table renamed away and back has an equal token, and keeps the block.
    private static int addColumn(
            SecurityContext securityContext,
            WalTableUpdateDetails tud,
            TableWriterAPI writer,
            TableRecordMetadata metadata,
            String columnName,
            int columnType
    ) {
        final TableToken tableToken = writer.getTableToken();
        if (tud.isRenamedAtLookup() && tud.isRenamed()) {
            throw tableRenamedException(tableToken);
        }
        final int columnIndex;
        try {
            columnIndex = addColumn0(securityContext, writer, metadata, columnName, columnType);
        } catch (CairoException e) {
            if (!tableToken.equals(writer.getTableToken())) {
                throw tableRenamedException(tableToken);
            }
            throw e;
        }
        if (!tableToken.equals(writer.getTableToken())) {
            throw tableRenamedException(tableToken);
        }
        return columnIndex;
    }

    // Another connection may have added the column since the table lookup caught the writer up with the table's
    // structure. addColumn() catches the writer up itself, but a refusal ahead of it does not, so a refused add
    // catches the writer up and stands only when the column is still missing, as QwpTudCache serves a refused
    // connection the table another connection has just created.
    private static int addColumn0(
            SecurityContext securityContext,
            TableWriterAPI writer,
            TableRecordMetadata metadata,
            String columnName,
            int columnType
    ) {
        try {
            securityContext.authorizeAlterTableAddColumn(writer.getTableToken());
            // Checked ahead of addColumn(): the column commits before the DDL listener grants it to this owner,
            // so a refusal there would leave the column behind.
            securityContext.authorizeAutoCreateOwner();
        } catch (CairoException e) {
            // a read-only node refuses whatever the table's structure, and its writer is left as it is
            if (e.isReadOnlyAccessRefusal()) {
                throw e;
            }
            writer.refreshMetadata();
            final int columnIndex = writer.getMetadata().getColumnIndexQuiet(columnName);
            if (columnIndex < 0) {
                throw e;
            }
            return columnIndex;
        }
        try {
            writer.addColumn(columnName, columnType, securityContext);
        } catch (CairoException e) {
            final int columnIndex = metadata.getColumnIndexQuiet(columnName);
            if (columnIndex < 0) {
                throw e;
            }
            return columnIndex;
        }
        return metadata.getColumnIndexQuiet(columnName);
    }

    /**
     * Creates a CairoException for unsupported type coercions.
     */
    private static CairoException coercionNotSupportedException(
            byte qwpType, int columnType, QwpTableBlockCursor tableBlock, int col
    ) {
        return CairoException.schemaMismatch()
                .put("type coercion from ")
                .put(QwpConstants.getTypeName(qwpType))
                .put(" to ")
                .put(ColumnType.nameOf(columnType))
                .put(" is not supported [column=")
                .put(tableBlock.getColumnDef(col).getName())
                .put(']');
    }

    private static CairoException geoHashPrecisionMismatchException(
            int columnType, int wireBits, QwpTableBlockCursor tableBlock, int col
    ) {
        return CairoException.schemaMismatch()
                .put("GeoHash precision mismatch [column=")
                .put(tableBlock.getColumnDef(col).getName())
                .put(", columnType=")
                .put(ColumnType.nameOf(columnType))
                .put(", wireBits=")
                .put(wireBits)
                .put(']');
    }

    private static int getArrayBatchDimensionality(
            QwpArrayColumnCursor cursor,
            int rowCount,
            QwpTableBlockCursor tableBlock,
            int colIndex
    ) {
        int batchDims = -1;
        cursor.resetRowPosition();
        for (int row = 0; row < rowCount; row++) {
            cursor.advanceRow();
            if (cursor.isNull()) {
                continue;
            }

            final int rowDims = cursor.getNDims();
            if (batchDims == -1) {
                batchDims = rowDims;
            } else if (batchDims != rowDims) {
                throw CairoException.schemaMismatch()
                        .put("array dimensionality mismatch in QWP batch [column=")
                        .put(tableBlock.getColumnDef(colIndex).getName())
                        .put(", expectedDims=")
                        .put(batchDims)
                        .put(", actualDims=")
                        .put(rowDims)
                        .put(']');
            }
        }
        cursor.resetRowPosition();
        return batchDims;
    }

    /**
     * Returns true when {@code qwpType} can write directly into a designated timestamp column.
     * Accepts only 8-byte timestamp wire types and legacy {@code TYPE_LONG}, matching the
     * 8-byte stride that {@link ColumnarRowAppender#putTimestampColumn} reads.
     */
    private static boolean isDesignatedTimestampWireType(byte qwpType) {
        return qwpType == TYPE_TIMESTAMP || qwpType == TYPE_TIMESTAMP_NANOS || qwpType == TYPE_LONG;
    }

    /**
     * Checks whether a fixed-width wire type can be coerced to the target column type.
     * Only types within the same family are allowed (e.g., integer↔integer, float↔float),
     * plus integer→float/double cross-family coercion.
     * Other cross-family coercions (e.g., UUID→SHORT) are rejected to prevent silent data corruption.
     * <p>
     * TYPE_IPV4 is intentionally absent from every arm. The IPv4 column type has its
     * own dedicated arm in {@code appendToWalColumnar} that accepts TYPE_IPV4 and
     * TYPE_INT sources (the latter as a legacy-client migration path with NULL
     * sentinel translation). The reverse direction -- TYPE_IPV4 wire into a BYTE /
     * SHORT / INT / LONG column -- is deliberately rejected: while the wire layout
     * is bit-identical to TYPE_INT, the two NULL sentinels disagree (INT_NULL =
     * Integer.MIN_VALUE, IPv4_NULL = 0). A valid IPv4 address with bit pattern
     * Integer.MIN_VALUE (i.e. 128.0.0.0) would land as INT_NULL on the integer side
     * and surface as SQL NULL on read -- a valid IP silently turning into NULL is
     * a worse surprise than rejecting the coercion. Clients that hold int bits and
     * want to ingest into an IPv4 column should send TYPE_INT and rely on the
     * IPv4-arm migration path; nothing supports the reverse direction.
     */
    private static boolean isFixedTypeCoercionAllowed(byte qwpType, int columnType) {
        int colTag = ColumnType.tagOf(columnType);
        return switch (qwpType) {
            case TYPE_BYTE, TYPE_SHORT, TYPE_INT, TYPE_LONG -> colTag == ColumnType.BYTE
                    || colTag == ColumnType.SHORT || colTag == ColumnType.INT || colTag == ColumnType.LONG
                    || colTag == ColumnType.FLOAT || colTag == ColumnType.DOUBLE
                    || colTag == ColumnType.DATE;
            case TYPE_FLOAT, TYPE_DOUBLE -> colTag == ColumnType.BYTE
                    || colTag == ColumnType.SHORT || colTag == ColumnType.INT || colTag == ColumnType.LONG
                    || colTag == ColumnType.FLOAT || colTag == ColumnType.DOUBLE;
            case TYPE_UUID -> colTag == ColumnType.UUID;
            case TYPE_DATE -> colTag == ColumnType.DATE;
            case TYPE_LONG256 -> colTag == ColumnType.LONG256;
            default -> false;
        };
    }

    /**
     * Checks whether the QWP wire type is a floating-point type (FLOAT, DOUBLE).
     */
    private static boolean isFloatWireType(byte qwpType) {
        return qwpType == TYPE_FLOAT || qwpType == TYPE_DOUBLE;
    }

    /**
     * Checks whether the QWP wire type is an integer type (BYTE, SHORT, INT, LONG).
     */
    private static boolean isIntegerWireType(byte qwpType) {
        return qwpType == TYPE_BYTE || qwpType == TYPE_SHORT
                || qwpType == TYPE_INT || qwpType == TYPE_LONG;
    }

    /**
     * Maps a QWP v1 type code to QuestDB column type, folding per-column metadata
     * (decimal scale, geohash bit precision) from the cursor when needed.
     *
     * @param qwpType    QWP v1 type code
     * @param tableBlock table block cursor positioned on the column
     * @param colIndex   column index
     * @return QuestDB column type, or {@link ColumnType#UNDEFINED} if cursor metadata is out of range
     * or a decimal column has no value in this block to take its scale from
     * @throws CairoException a schema mismatch, if a decimal block's scale exceeds the precision of its type
     */
    public static int mapQwpTypeToQuestDB(int qwpType, QwpTableBlockCursor tableBlock, int colIndex) {
        switch (qwpType) {
            case TYPE_DECIMAL64, TYPE_DECIMAL128, TYPE_DECIMAL256 -> {
                QwpDecimalColumnCursor decimalCursor = tableBlock.getDecimalColumn(colIndex);
                // Clients send a placeholder scale while a column holds only
                // NULLs, so only a block with a value can set the column's scale.
                if (!decimalCursor.hasValues()) {
                    return ColumnType.UNDEFINED;
                }
                int tag = mapQwpTypeToQuestDB(qwpType);
                int precision = Decimals.getDecimalTagPrecision(tag);
                int scale = decimalCursor.getScale() & 0xFF;
                // The scale counts fractional digits, so it cannot exceed the
                // digits the type holds. SQL rejects such a column type too.
                if (scale > precision) {
                    throw CairoException.schemaMismatch()
                            .put("decimal scale exceeds ")
                            .put(QwpConstants.getTypeName((byte) qwpType))
                            .put(" precision [column=")
                            .put(tableBlock.getColumnDef(colIndex).getName())
                            .put(", scale=")
                            .put(scale)
                            .put(", maxScale=")
                            .put(precision)
                            .put(']');
                }
                return ColumnType.getDecimalType(tag, precision, scale);
            }
            case TYPE_GEOHASH -> {
                int bits = tableBlock.getGeoHashColumn(colIndex).getPrecision();
                if (bits < ColumnType.GEOBYTE_MIN_BITS || bits > ColumnType.GEOLONG_MAX_BITS) {
                    return ColumnType.UNDEFINED;
                }
                return ColumnType.getGeoHashTypeWithBits(bits);
            }
            default -> {
                return mapQwpTypeToQuestDB(qwpType);
            }
        }
    }

    private static boolean shouldDeferMissingColumnCreation(byte qwpType, int columnType) {
        return switch (qwpType) {
            case TYPE_DOUBLE_ARRAY -> ColumnType.decodeWeakArrayDimensionality(columnType) == -1;
            // mapQwpTypeToQuestDB() leaves an all-NULL decimal column undefined
            case TYPE_DECIMAL64, TYPE_DECIMAL128, TYPE_DECIMAL256 -> columnType == ColumnType.UNDEFINED;
            default -> false;
        };
    }

    // The retriable refusal of a block for a table renamed since the connection cached its writer, the same that
    // QwpTudCache gives a lookup whose catch-up replays a RENAME.
    private static CairoException tableRenamedException(TableToken tableToken) {
        return CairoException.nonCritical()
                .put("table is being renamed, cannot ingest [table=")
                .put(tableToken.getTableName())
                .put(']');
    }

    /**
     * Creates a CairoException for type mismatches.
     */
    private static CairoException typeMismatchException(
            byte qwpType, int columnType, QwpTableBlockCursor tableBlock, int col
    ) {
        return CairoException.schemaMismatch()
                .put("cannot write ")
                .put(QwpConstants.getTypeName(qwpType))
                .put(" to column [column=")
                .put(tableBlock.getColumnDef(col).getName())
                .put(", type=")
                .put(ColumnType.nameOf(columnType))
                .put(']');
    }

    private static void validateArrayColumnType(
            CharSequence columnName,
            int columnType,
            int batchDims
    ) {
        if (batchDims < 1 || !ColumnType.isArray(columnType)) {
            return;
        }

        final short elemType = ColumnType.decodeArrayElementType(columnType);
        final int strongType = ColumnType.encodeArrayType(elemType, batchDims, false);
        final int existingDims = ColumnType.decodeWeakArrayDimensionality(columnType);
        assert existingDims != -1 : "weak array dimensionality must not be persisted";
        if (existingDims != batchDims) {
            throw CairoException.schemaMismatch()
                    .put("array dimensionality mismatch [column=")
                    .put(columnName)
                    .put(", expected=")
                    .put(ColumnType.nameOf(columnType))
                    .put(", actual=")
                    .put(ColumnType.nameOf(strongType))
                    .put(']');
        }
    }

    /**
     * Appends a table block using the columnar API for optimized bulk writes.
     * <p>
     * This method processes entire columns at once rather than row-by-row,
     * enabling direct memory copies for compatible column types.
     *
     * @param tableBlock             streaming table block cursor
     * @param walWriter              the WAL writer
     * @param mapping                the block's columns resolved onto the writer's
     * @param timestampColumnInBlock index of designated timestamp in block, or -1
     * @param columnCount            number of columns
     * @param rowCount               number of rows
     * @param tud                    table update details
     */
    private void appendToWalColumnar(
            QwpTableBlockCursor tableBlock,
            TableWriterAPI walWriter,
            ColumnarRowAppender appender,
            ColumnMapping mapping,
            int timestampColumnInBlock,
            int columnCount,
            int rowCount,
            TableUpdateDetails tud,
            long metadataVersion,
            TableRecordMetadata expectedMetadata,
            boolean closesTransaction
    ) throws QwpParseException, CommitFailedException, MetadataChangedException {
        final int[] columnIndexMap = mapping.columnIndexMap;
        final int[] columnTypeMap = mapping.columnTypeMap;
        final byte[] qwpTypes = mapping.qwpTypes;
        appender.beginColumnarWrite(rowCount);

        try {
            // beginColumnarWrite may trigger a segment roll if the WAL writer
            // detects a pending ALTER TABLE. Re-check metadata version to avoid
            // writing with stale column types (e.g., SYMBOL after conversion to VARCHAR).
            if (walWriter.getMetadataVersion() != metadataVersion || walWriter.getMetadata() != expectedMetadata) {
                appender.cancelColumnarWrite();
                throw MetadataChangedException.INSTANCE;
            }
            long minTimestamp = Long.MAX_VALUE;
            long maxTimestamp = Long.MIN_VALUE;
            boolean outOfOrder = false;
            long prevTimestamp = Long.MIN_VALUE;

            // Determine timestamp precision conversion before first pass
            // This ensures min/max/outOfOrder are computed in the same units as stored values
            boolean needsNanosToMicros = false;
            boolean needsMicrosToNanos = false;
            if (timestampColumnInBlock >= 0) {
                byte tsQwpType = qwpTypes[timestampColumnInBlock];
                int tsColumnType = columnTypeMap[timestampColumnInBlock];
                boolean wireIsNanos = (tsQwpType == TYPE_TIMESTAMP_NANOS);
                boolean columnIsNanos = (tsColumnType == ColumnType.TIMESTAMP_NANO);
                boolean wireIsMicros = (tsQwpType == TYPE_TIMESTAMP);
                boolean columnIsMicros = (tsColumnType == ColumnType.TIMESTAMP);
                needsNanosToMicros = wireIsNanos && columnIsMicros;
                needsMicrosToNanos = wireIsMicros && columnIsNanos;
            }

            // First pass: determine min/max timestamps (in column precision, not wire precision)
            // serverTimestamp is used for null designated timestamps (atNow rows in mixed batches)
            long serverTimestamp = Numbers.LONG_NULL;
            if (timestampColumnInBlock >= 0) {
                boolean hasNullTimestamps = false;
                QwpColumnCursor tsCursor = tableBlock.getColumn(timestampColumnInBlock);
                if (tsCursor instanceof QwpTimestampColumnCursor realTsCursor) {
                    realTsCursor.resetRowPosition();
                    for (int row = 0; row < rowCount; row++) {
                        realTsCursor.advanceRow();
                        if (!realTsCursor.isNull()) {
                            long ts = realTsCursor.getTimestamp();
                            // Apply same precision conversion that will be applied during write
                            if (needsNanosToMicros) {
                                ts = ts / 1000;
                            } else if (needsMicrosToNanos) {
                                if (ts > Long.MAX_VALUE / 1000 || ts < Long.MIN_VALUE / 1000) {
                                    throw CairoException.schemaMismatch()
                                            .put("timestamp overflow converting micros to nanos: ").put(ts);
                                }
                                ts = ts * 1000;
                            }
                            if (ts < minTimestamp) minTimestamp = ts;
                            if (ts > maxTimestamp) maxTimestamp = ts;
                            if (ts < prevTimestamp) outOfOrder = true;
                            prevTimestamp = ts;
                        } else {
                            hasNullTimestamps = true;
                        }
                    }
                    realTsCursor.resetRowPosition();
                } else {
                    assert qwpTypes[timestampColumnInBlock] == TYPE_LONG
                            && tsCursor instanceof QwpFixedWidthColumnCursor fixed
                            && fixed.getValueSize() == Long.BYTES
                            : "unexpected designated timestamp wire type: " + qwpTypes[timestampColumnInBlock];
                    QwpFixedWidthColumnCursor fixedTsCursor = (QwpFixedWidthColumnCursor) tsCursor;
                    // Match putTimestampColumn: only bitmap-null rows receive serverTimestamp;
                    // an explicit Long.MIN_VALUE without a null bitmap fails bounds validation in Pass 2.
                    long nullBitmapAddress = fixedTsCursor.getNullBitmapAddress();
                    long valuesAddress = fixedTsCursor.getValuesAddress();
                    int valueIdx = 0;
                    for (int row = 0; row < rowCount; row++) {
                        if (nullBitmapAddress != 0 && QwpNullBitmap.isNull(nullBitmapAddress, row)) {
                            hasNullTimestamps = true;
                        } else {
                            long ts = Unsafe.getLong(valuesAddress + (long) valueIdx * Long.BYTES);
                            valueIdx++;
                            if (ts < minTimestamp) minTimestamp = ts;
                            if (ts > maxTimestamp) maxTimestamp = ts;
                            if (ts < prevTimestamp) outOfOrder = true;
                            prevTimestamp = ts;
                        }
                    }
                }
                // Assign server time for null designated timestamps (mixed at/atNow batches)
                if (hasNullTimestamps) {
                    serverTimestamp = tud.getTimestampDriver().getTicks();
                    boolean hasExplicitTimestamps = minTimestamp != Long.MAX_VALUE;
                    if (serverTimestamp < minTimestamp) minTimestamp = serverTimestamp;
                    if (serverTimestamp > maxTimestamp) maxTimestamp = serverTimestamp;
                    if (hasExplicitTimestamps) {
                        // Mixed explicit and server-assigned timestamps are interleaved
                        // in row order, so the effective sequence is almost certainly
                        // out of order (server time is typically much later than the
                        // explicit timestamps).
                        outOfOrder = true;
                    }
                }
            } else {
                // No designated timestamp in block - all rows get the same server-assigned timestamp.
                long now = tud.getTimestampDriver().getTicks();
                minTimestamp = maxTimestamp = now;
                serverTimestamp = now;
            }

            if (walWriter.getUncommittedRowCount() == 0) {
                // Only the last block of a commit frame can prove the whole next transaction's order.
                // A block in a deferred group never makes that claim.
                walWriter.setBatchOrdered(closesTransaction && !outOfOrder);
            }

            // Write each column
            for (int col = 0; col < columnCount; col++) {
                int columnIndex = columnIndexMap[col];
                if (columnIndex < 0) {
                    continue;
                }
                int columnType = columnTypeMap[col];
                byte qwpType = qwpTypes[col];
                QwpColumnCursor cursor = tableBlock.getColumn(col);

                if (col == timestampColumnInBlock) {
                    // Designated timestamp column
                    if (cursor instanceof QwpTimestampColumnCursor tsCursor) {
                        // Check for precision mismatch
                        boolean wireIsNanos = (qwpType == TYPE_TIMESTAMP_NANOS);
                        boolean columnIsNanos = (columnType == ColumnType.TIMESTAMP_NANO);
                        if (wireIsNanos != columnIsNanos || !tsCursor.supportsDirectAccess()) {
                            // Precision mismatch or Gorilla-encoded - must iterate with conversion
                            appender.putTimestampColumnWithConversion(columnIndex, tsCursor, rowCount,
                                    qwpType, columnType, true, serverTimestamp);
                        } else {
                            // Direct access, no conversion needed
                            appender.putTimestampColumn(columnIndex, tsCursor.getValuesAddress(),
                                    tsCursor.getValueCount(), tsCursor.getNullBitmapAddress(),
                                    rowCount, serverTimestamp);
                        }
                    } else {
                        assert qwpType == TYPE_LONG
                                && cursor instanceof QwpFixedWidthColumnCursor fixed
                                && fixed.getValueSize() == Long.BYTES
                                : "unexpected designated timestamp wire type: " + qwpType;
                        QwpFixedWidthColumnCursor fixedCursor = (QwpFixedWidthColumnCursor) cursor;
                        appender.putTimestampColumn(columnIndex, fixedCursor.getValuesAddress(),
                                fixedCursor.getValueCount(), fixedCursor.getNullBitmapAddress(),
                                rowCount, serverTimestamp);
                    }
                    continue;
                }

                // Regular columns
                switch (ColumnType.tagOf(columnType)) {
                    case ColumnType.IPv4 -> {
                        // IPv4 wire is 4 LE bytes, identical to INT. QuestDB stores IPv4 as
                        // a 4-byte int column with the bit pattern 0 reserved as NULL, so a
                        // direct copy plus the standard null bitmap is correct for TYPE_IPV4
                        // sources.
                        //
                        // TYPE_INT is also accepted as a legacy-client migration path, but the
                        // two types disagree on the NULL bit pattern (INT_NULL = MIN_VALUE
                        // vs IPv4_NULL = 0). Route TYPE_INT through putIntToIPv4Column so the
                        // per-row sentinel translation fires; the fast-path memcpy in
                        // putFixedColumn would otherwise land MIN_VALUE verbatim and the value
                        // would read back as 128.0.0.0 instead of NULL.
                        //
                        // Route TYPE_VARCHAR through putStringToIPv4Column for strict dotted-quad text conversion
                        // (live ALTER COLUMN TYPE IPV4 from VARCHAR/STRING and legacy string writes).
                        // Reject TYPE_BINARY explicitly because it shares QwpStringColumnCursor's wire layout.
                        //
                        // The reverse direction (TYPE_IPV4 wire into a BYTE/SHORT/INT/LONG
                        // column) is intentionally not symmetric -- see the Javadoc on
                        // isFixedTypeCoercionAllowed for the NULL-sentinel reasoning.
                        if (cursor instanceof QwpFixedWidthColumnCursor fixedCursor
                                && (qwpType == TYPE_IPV4 || qwpType == TYPE_INT)
                                && fixedCursor.getValueSize() == 4) {
                            if (qwpType == TYPE_INT) {
                                appender.putIntToIPv4Column(columnIndex, fixedCursor, rowCount);
                            } else {
                                appender.putFixedColumn(columnIndex, fixedCursor.getValuesAddress(),
                                        fixedCursor.getValueCount(), fixedCursor.getValueSize(),
                                        fixedCursor.getNullBitmapAddress(), rowCount);
                            }
                        } else if (cursor instanceof QwpStringColumnCursor strCursor
                                && qwpType == TYPE_VARCHAR) {
                            appender.putStringToIPv4Column(columnIndex, strCursor, rowCount);
                        } else {
                            throw coercionNotSupportedException(qwpType, columnType, tableBlock, col);
                        }
                    }
                    case ColumnType.BOOLEAN -> {
                        if (cursor instanceof QwpBooleanColumnCursor boolCursor) {
                            appender.putBooleanColumn(columnIndex, boolCursor, rowCount);
                        } else if (cursor instanceof QwpStringColumnCursor strCursor) {
                            appender.putStringToBooleanColumn(columnIndex, strCursor, rowCount);
                        } else {
                            throw typeMismatchException(qwpType, columnType, tableBlock, col);
                        }
                    }
                    case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG,
                         ColumnType.FLOAT, ColumnType.DOUBLE,
                         ColumnType.DATE,
                         ColumnType.UUID, ColumnType.LONG256,
                         ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG -> {
                        switch (cursor) {
                            case QwpGeoHashColumnCursor geoHashCursor -> {
                                if (!ColumnType.isGeoHash(columnType)) {
                                    throw typeMismatchException(qwpType, columnType, tableBlock, col);
                                }
                                int wireBits = geoHashCursor.getPrecision();
                                if (wireBits != ColumnType.getGeoHashBits(columnType)) {
                                    throw geoHashPrecisionMismatchException(columnType, wireBits, tableBlock, col);
                                }
                                appender.putGeoHashColumn(columnIndex, geoHashCursor, rowCount, columnType);
                            }
                            case QwpFixedWidthColumnCursor fixedCursor -> {
                                if (!isFixedTypeCoercionAllowed(qwpType, columnType)) {
                                    throw coercionNotSupportedException(qwpType, columnType, tableBlock, col);
                                }
                                int wireSize = fixedCursor.getValueSize();
                                int columnSize = ColumnType.sizeOf(columnType);
                                int colTag = ColumnType.tagOf(columnType);
                                boolean isIntegerWire = isIntegerWireType(qwpType);
                                boolean isFloatWire = isFloatWireType(qwpType);
                                boolean isFloatTarget = colTag == ColumnType.FLOAT || colTag == ColumnType.DOUBLE;
                                boolean isIntegerTarget = colTag == ColumnType.BYTE || colTag == ColumnType.SHORT
                                        || colTag == ColumnType.INT || colTag == ColumnType.LONG;
                                if (isIntegerWire && (isFloatTarget || wireSize != columnSize)) {
                                    // Integer → float/double, integer widening (INT → LONG), or
                                    // integer narrowing with overflow check (INT → BYTE, INT → SHORT)
                                    appender.putIntegerToNumericColumn(columnIndex, fixedCursor, rowCount, columnType);
                                } else if (isFloatWire && (isIntegerTarget || wireSize != columnSize)) {
                                    // Float → integer (with whole-number + range check),
                                    // float widening (FLOAT → DOUBLE), or
                                    // float narrowing (DOUBLE → FLOAT)
                                    appender.putFloatToNumericColumn(columnIndex, fixedCursor, rowCount, columnType);
                                } else if (wireSize == columnSize || columnSize <= 0) {
                                    appender.putFixedColumn(columnIndex, fixedCursor.getValuesAddress(),
                                            fixedCursor.getValueCount(), fixedCursor.getValueSize(),
                                            fixedCursor.getNullBitmapAddress(), rowCount);
                                } else {
                                    throw coercionNotSupportedException(qwpType, columnType, tableBlock, col);
                                }
                            }
                            case QwpBooleanColumnCursor boolCursor -> {
                                int colTag = ColumnType.tagOf(columnType);
                                if (colTag == ColumnType.BYTE || colTag == ColumnType.SHORT
                                        || colTag == ColumnType.INT || colTag == ColumnType.LONG
                                        || colTag == ColumnType.FLOAT || colTag == ColumnType.DOUBLE) {
                                    appender.putBooleanToNumericColumn(columnIndex, boolCursor, rowCount, columnType);
                                } else {
                                    throw typeMismatchException(qwpType, columnType, tableBlock, col);
                                }
                            }
                            case QwpStringColumnCursor strCursor -> {
                                int colTag = ColumnType.tagOf(columnType);
                                switch (colTag) {
                                    case ColumnType.UUID ->
                                            appender.putStringToUuidColumn(columnIndex, strCursor, rowCount);
                                    case ColumnType.LONG256 ->
                                            appender.putStringToLong256Column(columnIndex, strCursor, rowCount);
                                    case ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT,
                                         ColumnType.GEOLONG ->
                                            appender.putStringToGeoHashColumn(columnIndex, strCursor, rowCount, columnType);
                                    default ->
                                            appender.putStringToNumericColumn(columnIndex, strCursor, rowCount, columnType);
                                }
                            }
                            case QwpTimestampColumnCursor tsCursor -> {
                                if (ColumnType.tagOf(columnType) == ColumnType.DATE) {
                                    appender.putTimestampToDateColumn(columnIndex, tsCursor, rowCount, qwpType);
                                } else {
                                    throw typeMismatchException(qwpType, columnType, tableBlock, col);
                                }
                            }
                            case QwpDecimalColumnCursor decCursor -> {
                                int colTag = ColumnType.tagOf(columnType);
                                if (colTag == ColumnType.FLOAT || colTag == ColumnType.DOUBLE) {
                                    appender.putDecimalToFloatColumn(columnIndex, decCursor, rowCount, columnType);
                                } else {
                                    throw typeMismatchException(qwpType, columnType, tableBlock, col);
                                }
                            }
                            case null, default -> throw typeMismatchException(qwpType, columnType, tableBlock, col);
                        }
                    }
                    case ColumnType.TIMESTAMP -> {
                        // Non-designated timestamp (handles both micros and nanos precision via tagOf)
                        switch (cursor) {
                            case QwpTimestampColumnCursor tsCursor -> {
                                // Check for precision mismatch
                                boolean wireIsNanos = (qwpType == TYPE_TIMESTAMP_NANOS);
                                boolean columnIsNanos = (columnType == ColumnType.TIMESTAMP_NANO);
                                if (wireIsNanos != columnIsNanos || !tsCursor.supportsDirectAccess()) {
                                    // Precision mismatch or Gorilla-encoded - must iterate with conversion
                                    appender.putTimestampColumnWithConversion(columnIndex, tsCursor, rowCount,
                                            qwpType, columnType, false, Numbers.LONG_NULL);
                                } else {
                                    // Direct access, no conversion needed
                                    appender.putFixedColumn(columnIndex, tsCursor.getValuesAddress(),
                                            tsCursor.getValueCount(), 8, tsCursor.getNullBitmapAddress(), rowCount);
                                }
                            }
                            case QwpFixedWidthColumnCursor fixedCursor -> {
                                if (isIntegerWireType(qwpType)) {
                                    // Integer → timestamp: raw epoch offset
                                    appender.putIntegerToNumericColumn(columnIndex, fixedCursor, rowCount, columnType);
                                } else if (qwpType == TYPE_DATE) {
                                    appender.putDateToTimestampColumn(columnIndex, fixedCursor, rowCount, columnType);
                                } else {
                                    throw coercionNotSupportedException(qwpType, columnType, tableBlock, col);
                                }
                            }
                            case QwpStringColumnCursor strCursor ->
                                    appender.putStringToTimestampColumn(columnIndex, strCursor, rowCount, columnType);
                            case null, default -> throw typeMismatchException(qwpType, columnType, tableBlock, col);
                        }
                    }
                    case ColumnType.CHAR -> {
                        // Same reasoning as the VARCHAR arm below: TYPE_BINARY
                        // bytes must not silently land in a text-typed column
                        // (the QwpStringColumnCursor branch would treat the
                        // first byte(s) as a CHAR otherwise).
                        if (qwpType == TYPE_BINARY) {
                            throw coercionNotSupportedException(qwpType, columnType, tableBlock, col);
                        }
                        if (cursor instanceof QwpStringColumnCursor strCursor) {
                            appender.putCharColumn(columnIndex, strCursor, rowCount);
                        } else if (cursor instanceof QwpFixedWidthColumnCursor fixedCursor
                                && qwpType == TYPE_CHAR) {
                            // TYPE_CHAR wire (2 bytes) → CHAR column (2 bytes): direct copy
                            appender.putFixedColumn(columnIndex, fixedCursor.getValuesAddress(),
                                    fixedCursor.getValueCount(), fixedCursor.getValueSize(),
                                    fixedCursor.getNullBitmapAddress(), rowCount);
                        } else {
                            throw typeMismatchException(qwpType, columnType, tableBlock, col);
                        }
                    }
                    case ColumnType.BINARY -> {
                        // BINARY accepts opaque byte payloads only -- TYPE_BINARY on the wire,
                        // or TYPE_VARCHAR if the client routed bytes through the string layout
                        // (the two share an identical offset+bytes encoding). Any other source
                        // cursor would mean reinterpreting numeric or structured data as raw
                        // bytes, which is almost always a user error, so reject it.
                        if (cursor instanceof QwpStringColumnCursor strCursor
                                && (qwpType == TYPE_BINARY || qwpType == TYPE_VARCHAR)) {
                            appender.putBinaryColumn(columnIndex, strCursor, rowCount);
                        } else {
                            throw coercionNotSupportedException(qwpType, columnType, tableBlock, col);
                        }
                    }
                    case ColumnType.VARCHAR -> {
                        // The BINARY arm above accepts both TYPE_BINARY and
                        // TYPE_VARCHAR sources because their wire layouts match.
                        // The reverse -- TYPE_BINARY into a VARCHAR target --
                        // must be rejected: raw opaque bytes (possibly non-UTF-8)
                        // landing in a column QuestDB treats as UTF-8 silently
                        // breaks the VARCHAR invariant. Without this guard, the
                        // QwpStringColumnCursor arm below pattern-matches by
                        // class only and routes BINARY bytes through
                        // putVarcharColumn unchecked.
                        if (qwpType == TYPE_BINARY) {
                            throw coercionNotSupportedException(qwpType, columnType, tableBlock, col);
                        }
                        switch (cursor) {
                            case QwpStringColumnCursor strCursor ->
                                    appender.putVarcharColumn(columnIndex, strCursor, rowCount);
                            case QwpBooleanColumnCursor boolCursor ->
                                    appender.putBooleanToVarcharColumn(columnIndex, boolCursor, rowCount);
                            case QwpTimestampColumnCursor tsCursor ->
                                    appender.putTimestampToVarcharColumn(columnIndex, tsCursor, rowCount, qwpType);
                            case QwpGeoHashColumnCursor geoCursor ->
                                    appender.putGeoHashToVarcharColumn(columnIndex, geoCursor, rowCount);
                            case QwpDecimalColumnCursor decCursor ->
                                    appender.putDecimalToVarcharColumn(columnIndex, decCursor, rowCount);
                            case QwpSymbolColumnCursor symCursor ->
                                    appender.putSymbolToVarcharColumn(columnIndex, symCursor, rowCount);
                            case QwpFixedWidthColumnCursor fixedCursor -> {
                                if (isIntegerWireType(qwpType)) {
                                    appender.putFixedToVarcharColumn(columnIndex, fixedCursor, rowCount);
                                } else if (isFloatWireType(qwpType)) {
                                    appender.putFloatToVarcharColumn(columnIndex, fixedCursor, rowCount);
                                } else {
                                    appender.putFixedOtherToVarcharColumn(columnIndex, fixedCursor, rowCount, qwpType);
                                }
                            }
                            case null, default -> throw typeMismatchException(qwpType, columnType, tableBlock, col);
                        }
                    }
                    case ColumnType.STRING -> {
                        // Symmetric to the VARCHAR guard above: TYPE_BINARY
                        // bytes (possibly non-UTF-8) must not be reinterpreted
                        // as text by putStringColumn, which feeds them through
                        // Utf8s.directUtf8ToUtf16.
                        if (qwpType == TYPE_BINARY) {
                            throw coercionNotSupportedException(qwpType, columnType, tableBlock, col);
                        }
                        switch (cursor) {
                            case QwpStringColumnCursor strCursor ->
                                    appender.putStringColumn(columnIndex, strCursor, rowCount);
                            case QwpBooleanColumnCursor boolCursor ->
                                    appender.putBooleanToStringColumn(columnIndex, boolCursor, rowCount);
                            case QwpTimestampColumnCursor tsCursor ->
                                    appender.putTimestampToStringColumn(columnIndex, tsCursor, rowCount, qwpType);
                            case QwpGeoHashColumnCursor geoCursor ->
                                    appender.putGeoHashToStringColumn(columnIndex, geoCursor, rowCount);
                            case QwpDecimalColumnCursor decCursor ->
                                    appender.putDecimalToStringColumn(columnIndex, decCursor, rowCount);
                            case QwpSymbolColumnCursor symCursor ->
                                    appender.putSymbolToStringColumn(columnIndex, symCursor, rowCount);
                            case QwpFixedWidthColumnCursor fixedCursor -> {
                                if (isIntegerWireType(qwpType)) {
                                    appender.putFixedToStringColumn(columnIndex, fixedCursor, rowCount);
                                } else if (isFloatWireType(qwpType)) {
                                    appender.putFloatToStringColumn(columnIndex, fixedCursor, rowCount);
                                } else {
                                    appender.putFixedOtherToStringColumn(columnIndex, fixedCursor, rowCount, qwpType);
                                }
                            }
                            case null, default -> throw typeMismatchException(qwpType, columnType, tableBlock, col);
                        }
                    }
                    case ColumnType.SYMBOL -> {
                        // Symmetric to the VARCHAR guard above: TYPE_BINARY
                        // bytes (possibly non-UTF-8) must not be interned as a
                        // symbol via putStringToSymbolColumn.
                        if (qwpType == TYPE_BINARY) {
                            throw coercionNotSupportedException(qwpType, columnType, tableBlock, col);
                        }
                        switch (cursor) {
                            case QwpSymbolColumnCursor symCursor -> {
                                if (symbolCache != null && symCursor.isDeltaMode()) {
                                    long tableId = tud.getTableToken().getTableId();
                                    int initialSymbolCount = walWriter.getSymbolCountWatermark(columnIndex);
                                    appender.putSymbolColumn(
                                            columnIndex,
                                            symCursor,
                                            rowCount,
                                            symbolCache,
                                            tableId,
                                            initialSymbolCount
                                    );
                                } else {
                                    appender.putSymbolColumn(columnIndex, symCursor, rowCount);
                                }
                            }
                            case QwpFixedWidthColumnCursor fixedCursor -> {
                                if (isIntegerWireType(qwpType)) {
                                    appender.putFixedToSymbolColumn(columnIndex, fixedCursor, rowCount);
                                } else if (isFloatWireType(qwpType)) {
                                    appender.putFloatToSymbolColumn(columnIndex, fixedCursor, rowCount);
                                } else {
                                    throw typeMismatchException(qwpType, columnType, tableBlock, col);
                                }
                            }
                            case QwpStringColumnCursor strCursor ->
                                    appender.putStringToSymbolColumn(columnIndex, strCursor, rowCount);
                            case null, default -> throw typeMismatchException(qwpType, columnType, tableBlock, col);
                        }
                    }
                    case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32 -> {
                        switch (cursor) {
                            case QwpDecimalColumnCursor decCursor ->
                                    appender.putDecimalToSmallDecimalColumn(columnIndex, decCursor, rowCount, columnType);
                            case QwpFixedWidthColumnCursor fixedCursor -> {
                                if (isFloatWireType(qwpType)) {
                                    appender.putFloatToDecimalColumn(columnIndex, fixedCursor, rowCount, columnType);
                                } else if (isIntegerWireType(qwpType)) {
                                    appender.putFixedToSmallDecimalColumn(columnIndex, fixedCursor, rowCount, columnType);
                                } else {
                                    throw typeMismatchException(qwpType, columnType, tableBlock, col);
                                }
                            }
                            case QwpStringColumnCursor strCursor ->
                                    appender.putStringToDecimalColumn(columnIndex, strCursor, rowCount, columnType);
                            case null, default -> throw typeMismatchException(qwpType, columnType, tableBlock, col);
                        }
                    }
                    case ColumnType.DECIMAL64 -> {
                        switch (cursor) {
                            case QwpDecimalColumnCursor decCursor ->
                                    appender.putDecimal64Column(columnIndex, decCursor, rowCount, columnType);
                            case QwpFixedWidthColumnCursor fixedCursor -> {
                                if (isFloatWireType(qwpType)) {
                                    appender.putFloatToDecimalColumn(columnIndex, fixedCursor, rowCount, columnType);
                                } else if (isIntegerWireType(qwpType)) {
                                    appender.putFixedToDecimal64Column(columnIndex, fixedCursor, rowCount, columnType);
                                } else {
                                    throw typeMismatchException(qwpType, columnType, tableBlock, col);
                                }
                            }
                            case QwpStringColumnCursor strCursor ->
                                    appender.putStringToDecimalColumn(columnIndex, strCursor, rowCount, columnType);
                            case null, default -> throw typeMismatchException(qwpType, columnType, tableBlock, col);
                        }
                    }
                    case ColumnType.DECIMAL128 -> {
                        switch (cursor) {
                            case QwpDecimalColumnCursor decCursor ->
                                    appender.putDecimal128Column(columnIndex, decCursor, rowCount, columnType);
                            case QwpFixedWidthColumnCursor fixedCursor -> {
                                if (isFloatWireType(qwpType)) {
                                    appender.putFloatToDecimalColumn(columnIndex, fixedCursor, rowCount, columnType);
                                } else if (isIntegerWireType(qwpType)) {
                                    appender.putFixedToDecimal128Column(columnIndex, fixedCursor, rowCount, columnType);
                                } else {
                                    throw typeMismatchException(qwpType, columnType, tableBlock, col);
                                }
                            }
                            case QwpStringColumnCursor strCursor ->
                                    appender.putStringToDecimalColumn(columnIndex, strCursor, rowCount, columnType);
                            case null, default -> throw typeMismatchException(qwpType, columnType, tableBlock, col);
                        }
                    }
                    case ColumnType.DECIMAL256 -> {
                        switch (cursor) {
                            case QwpDecimalColumnCursor decCursor ->
                                    appender.putDecimal256Column(columnIndex, decCursor, rowCount, columnType);
                            case QwpFixedWidthColumnCursor fixedCursor -> {
                                if (isFloatWireType(qwpType)) {
                                    appender.putFloatToDecimalColumn(columnIndex, fixedCursor, rowCount, columnType);
                                } else if (isIntegerWireType(qwpType)) {
                                    appender.putFixedToDecimal256Column(columnIndex, fixedCursor, rowCount, columnType);
                                } else {
                                    throw typeMismatchException(qwpType, columnType, tableBlock, col);
                                }
                            }
                            case QwpStringColumnCursor strCursor ->
                                    appender.putStringToDecimalColumn(columnIndex, strCursor, rowCount, columnType);
                            case null, default -> throw typeMismatchException(qwpType, columnType, tableBlock, col);
                        }
                    }
                    default -> {
                        // Handle array types
                        if (ColumnType.isArray(columnType)) {
                            if (cursor instanceof QwpArrayColumnCursor arrCursor) {
                                appender.putArrayColumn(columnIndex, arrCursor, rowCount, columnType);
                            } else {
                                throw typeMismatchException(qwpType, columnType, tableBlock, col);
                            }
                        } else {
                            // Unsupported column type - this should not happen as all types are handled
                            throw CairoException.nonCritical()
                                    .put("unsupported column type for columnar write: ")
                                    .put(ColumnType.nameOf(columnType));
                        }
                    }
                }
            }

            // Write server-assigned timestamp if not in block (atNow case)
            if (timestampColumnInBlock < 0) {
                int timestampIndex = walWriter.getMetadata().getTimestampIndex();
                if (timestampIndex >= 0) {
                    appender.putServerAssignedTimestamp(rowCount, serverTimestamp);
                }
            }

            if (walWriter.getTableToken().isMatView()) {
                // The view's commit refuses rows outside its frozen zone. Refusing the block as it appends keeps that
                // refusal from coming after other tables of the frame or batch committed. Runs what the commit runs,
                // the insert authorization, then the check, and only once every value of the block passed its own
                // checks. A row without a timestamp takes the server's time, which lies past every floor of the frozen
                // zone by at least the REFRESH LIMIT, at every replay: its refusal is permanent, while the check's
                // refusal of the client's timestamps can pass a later replay, once the boundary moves on.
                tud.authorizeCommit();
                if (serverTimestamp != Numbers.LONG_NULL) {
                    throw CairoException.schemaMismatch()
                            .put("backfill row without a designated timestamp takes the server's time, which falls in or past")
                            .put(" the managed zone of materialized view [view=").put(tud.getTableNameUtf16())
                            .put(']');
                }
                walWriter.validateUserRows(minTimestamp, maxTimestamp);
            }
            appender.endColumnarWrite(minTimestamp, maxTimestamp, outOfOrder);
            tud.commitIfMaxUncommittedRowsCountReached();
        } catch (Throwable t) {
            appender.cancelColumnarWrite();
            // A concurrent ALTER TABLE (e.g., ALTER COLUMN TYPE) can change metadata
            // mid-write, causing failures like "symbol map reader is not available"
            // when a SYMBOL column has been converted to VARCHAR. Detect this by
            // comparing the metadata version and retry with fresh metadata.
            if (walWriter.getMetadataVersion() != metadataVersion) {
                throw MetadataChangedException.INSTANCE;
            }
            throw t;
        }
    }

    private boolean appendToWalStreaming0(
            SecurityContext securityContext,
            QwpTableBlockCursor tableBlock,
            WalTableUpdateDetails tud,
            boolean isColumnCreationAllowed,
            boolean closesTransaction
    ) throws CommitFailedException, MetadataChangedException, QwpParseException {
        int columnCount = tableBlock.getColumnCount();
        int rowCount = tableBlock.getRowCount();

        if (rowCount == 0) {
            return true;
        }

        ColumnMapping mapping = tud.getQwpColumnMapping();
        if (mapping == null) {
            mapping = new ColumnMapping();
            tud.setQwpColumnMapping(mapping);
        }

        TableWriterAPI writer = tud.getWriter();
        if (writer == null) {
            throw CairoException.nonCritical()
                    .put("writer is null for table [table=")
                    .put(tud.getTableNameUtf16())
                    .put(']');
        }
        // A held WAL handle may adopt dense Delta metadata without changing the schema version.
        final ColumnarRowAppender appender = writer.getColumnarRowAppender();
        TableRecordMetadata metadata = writer.getMetadata();
        int timestampIndex = metadata.getTimestampIndex();
        long metadataVersion = writer.getMetadataVersion();

        final ObjList<QwpColumnDef> schema = tableBlock.getSchema();
        // Array columns check their dimensions against each block's data, so a schema
        // with one goes through Phase 1 every time.
        if (!mapping.hasArrayColumn && mapping.isResolvedFor(schema, metadataVersion)) {
            appendToWalColumnar(
                    tableBlock,
                    writer,
                    appender,
                    mapping,
                    mapping.timestampColumnInBlock,
                    columnCount,
                    rowCount,
                    tud,
                    metadataVersion,
                    metadata,
                    closesTransaction
            );
            return true;
        }
        mapping.schema = null;
        mapping.ensureCapacity(columnCount);
        final int[] columnIndexMap = mapping.columnIndexMap;
        final int[] columnTypeMap = mapping.columnTypeMap;
        final byte[] qwpTypes = mapping.qwpTypes;
        // A deferred missing column (-1) is created later, so it leaves the schema unresolved.
        boolean isResolved = schema != null;
        boolean hasArrayColumn = false;

        // Validate any named designated timestamp column before addColumn() mutates the table.
        for (int i = 0; i < columnCount; i++) {
            QwpColumnDef colDef = tableBlock.getColumnDef(i);
            int columnWriterIndex = metadata.getColumnIndexQuiet(colDef.getName());
            if (columnWriterIndex >= 0 && columnWriterIndex == timestampIndex) {
                byte colType = colDef.getTypeCode();
                if (!isDesignatedTimestampWireType(colType)) {
                    throw coercionNotSupportedException(colType, metadata.getColumnType(timestampIndex), tableBlock, i);
                }
            }
        }

        // Phase 1: Resolve column indices and create missing columns
        int timestampColumnInBlock = -1;
        for (int i = 0; i < columnCount; i++) {
            QwpColumnDef colDef = tableBlock.getColumnDef(i);
            String columnName = colDef.getName();
            byte colType = colDef.getTypeCode();
            qwpTypes[i] = colType;

            int columnWriterIndex;
            final int batchDims = colType == TYPE_DOUBLE_ARRAY
                    ? getArrayBatchDimensionality(
                    tableBlock.getArrayColumn(i),
                    rowCount,
                    tableBlock,
                    i
            )
                    : Integer.MIN_VALUE;

            if (columnName.isEmpty() && (colType == TYPE_TIMESTAMP || colType == TYPE_TIMESTAMP_NANOS)) {
                if (timestampIndex < 0) {
                    throw CairoException.schemaMismatch()
                            .put("designated timestamp provided but table has no designated timestamp [table=")
                            .put(tud.getTableNameUtf16())
                            .put(']');
                }
                columnWriterIndex = timestampIndex;
            } else {
                columnWriterIndex = metadata.getColumnIndexQuiet(columnName);

                if (columnWriterIndex < 0) {
                    if (!isColumnCreationAllowed) {
                        return false;
                    }
                    if (autoCreateNewColumns && TableUtils.isValidColumnName(columnName, maxFileNameLength)) {
                        if (writer.getTableToken().isMatView()) {
                            // A backfill into a materialized view writes the view's columns. The view's columns
                            // change only through ALTER MATERIALIZED VIEW, which checks the change against the view's
                            // SQL. The refusal repeats under byte-identical replay.
                            throw CairoException.schemaMismatch()
                                    .put("materialized view has no such column, add it with ALTER MATERIALIZED VIEW ... ADD COLUMN [table=")
                                    .put(tud.getTableNameUtf16())
                                    .put(", column=")
                                    .put(columnName)
                                    .put(']');
                        }
                        final int newColumnType;
                        if (colType == TYPE_DOUBLE_ARRAY) {
                            newColumnType = batchDims > 0
                                    ? ColumnType.encodeArrayType(ColumnType.DOUBLE, batchDims)
                                    : ColumnType.encodeArrayTypeWithWeakDims(ColumnType.DOUBLE, false);
                        } else {
                            newColumnType = mapQwpTypeToQuestDB(colDef.getTypeCode(), tableBlock, i);
                        }
                        if (shouldDeferMissingColumnCreation(colType, newColumnType)) {
                            columnWriterIndex = -1;
                        } else {
                            columnWriterIndex = addColumn(securityContext, tud, writer, metadata, columnName, newColumnType);
                        }
                    } else if (!autoCreateNewColumns) {
                        throw CairoException.schemaMismatch()
                                .put("new columns not allowed [table=")
                                .put(tud.getTableNameUtf16())
                                .put(", column=")
                                .put(columnName)
                                .put(']');
                    } else {
                        throw CairoException.schemaMismatch()
                                .put("invalid column name [table=")
                                .put(tud.getTableNameUtf16())
                                .put(", column=")
                                .put(columnName)
                                .put(']');
                    }
                }
            }

            if (columnWriterIndex >= 0 && columnWriterIndex == timestampIndex) {
                if (timestampColumnInBlock >= 0) {
                    throw CairoException.schemaMismatch()
                            .put("multiple QWP columns resolve to the same table column [table=")
                            .put(tud.getTableNameUtf16())
                            .put(", column=")
                            .put(metadata.getColumnName(columnWriterIndex))
                            .put(']');
                }
                timestampColumnInBlock = i;
            }

            int columnType = columnWriterIndex >= 0 ? metadata.getColumnType(columnWriterIndex) : ColumnType.UNDEFINED;
            if (colType == TYPE_DOUBLE_ARRAY && ColumnType.isArray(columnType)) {
                validateArrayColumnType(columnName, columnType, batchDims);
            }
            columnIndexMap[i] = columnWriterIndex;
            columnTypeMap[i] = columnType;
            isResolved &= columnWriterIndex >= 0;
            hasArrayColumn |= colType == TYPE_DOUBLE_ARRAY;
        }

        // A concurrent ALTER TABLE (e.g., ALTER COLUMN TYPE) can change the
        // writer's metadata version during Phase 1's addColumn calls. When that
        // happens, column types resolved earlier in the loop are stale.
        if (writer.getMetadataVersion() != metadataVersion) {
            throw MetadataChangedException.INSTANCE;
        }
        if (isResolved) {
            mapping.schema = schema;
            mapping.metadataVersion = metadataVersion;
            mapping.timestampColumnInBlock = timestampColumnInBlock;
            mapping.hasArrayColumn = hasArrayColumn;
        }

        // Phase 2: use the writer's columnar capability with the same wire coercions.
        appendToWalColumnar(tableBlock, writer, writer.getColumnarRowAppender(), mapping, timestampColumnInBlock, columnCount, rowCount, tud, metadataVersion, metadata, closesTransaction);
        return true;
    }

    /**
     * Phase 1's result for one table: where each column of a block goes in the
     * table's writer. Each table keeps its own on its {@link WalTableUpdateDetails},
     * so a connection that interleaves frames of several tables resolves each
     * table's columns once, not at every switch between tables.
     * <p>
     * The mapping arrays describe the block Phase 1 last resolved. {@link #schema}
     * and {@link #metadataVersion} say what they were resolved for, and are set only
     * when every column mapped onto an existing writer column. The block cursor hands
     * back the same schema list for a byte-identical schema section of the same table,
     * and the same list at the same metadata version of the table's writer resolves
     * the same way. A table's writer stays the same for the life of its
     * {@link WalTableUpdateDetails}, which holds the mapping. Phase 1 is the only
     * writer of the mapping arrays and clears {@link #schema} first.
     */
    static final class ColumnMapping {
        int[] columnIndexMap = new int[16];  // Maps QWP column index to QuestDB column index
        int[] columnTypeMap = new int[16];   // QuestDB column types
        boolean hasArrayColumn;
        long metadataVersion = -1;
        byte[] qwpTypes = new byte[16];      // QWP type codes for conversion
        ObjList<QwpColumnDef> schema;
        int timestampColumnInBlock;

        void ensureCapacity(int columnCount) {
            if (columnIndexMap.length < columnCount) {
                columnIndexMap = new int[columnCount];
                columnTypeMap = new int[columnCount];
                qwpTypes = new byte[columnCount];
            }
        }

        // Whether Phase 1 can be skipped for this block. A parsed block always has a schema,
        // and an unresolved mapping has none.
        boolean isResolvedFor(ObjList<QwpColumnDef> schema, long metadataVersion) {
            assert schema != null;
            return schema == this.schema && metadataVersion == this.metadataVersion;
        }
    }
}
