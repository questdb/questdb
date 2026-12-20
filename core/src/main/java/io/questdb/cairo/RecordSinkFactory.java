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

package io.questdb.cairo;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.BitSet;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.ex.BytecodeException;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class RecordSinkFactory {
    // Default bytecode size limit. Methods larger than 8KB may not be fully optimized
    // by C2 and cannot be inlined, causing significant performance degradation.
    // This matches the threshold used in RecordToRowCopierUtils.
    public static final int DEFAULT_METHOD_SIZE_LIMIT = 8000;
    // Sink type constants for configuration (matching RecordToRowCopierUtils pattern)
    public static final int SINK_TYPE_CHUNKED = 2;  // Force chunked bytecode sink
    public static final int SINK_TYPE_LOOPING = 3;  // Force loop-based sink
    public static final int SINK_TYPE_SINGLE_METHOD = 1;   // Force single-method bytecode sink
    // Bytecode size estimate for standard column types: aload + aload + iconst + invokeInterface x2
    // 1 + 1 + 2 + 5 + 5 = 14 bytes
    private static final int BASE_BYTECODE_PER_COLUMN = 14;
    // Target size for each chunk, leaving buffer below 8KB limit
    private static final int CHUNK_TARGET_SIZE = 6000;
    private static final int FIELD_POOL_OFFSET = 3;
    // 125^-1 mod 2^64, for exact division of 1000 * m = 8 * (125 * m) by 1000
    private static final long INV_125_MOD_2_64 = 0x1cac083126e978d5L;
    private static final Log LOG = LogFactory.getLog(RecordSinkFactory.class);
    // Bounds of TIMESTAMP (micros) values that fit into signed 64-bit TIMESTAMP_NS (nanos)
    private static final long MAX_MICRO_FOR_NANO = Long.MAX_VALUE / 1000L;
    private static final long MIN_MICRO_FOR_NANO = Long.MIN_VALUE / 1000L;
    // Disjoint 8-byte sentinels outside [MIN_MICRO_FOR_NANO, MAX_MICRO_FOR_NANO] and != LONG_NULL:
    // an out-of-range TIMESTAMP never matches any TIMESTAMP_NS, and a sub-microsecond TIMESTAMP_NS
    // never matches any TIMESTAMP.
    private static final long MIXED_TIMESTAMP_MICRO_OOR_SENTINEL = Long.MAX_VALUE;
    private static final long MIXED_TIMESTAMP_MICRO_SPAN = MAX_MICRO_FOR_NANO - MIN_MICRO_FOR_NANO;
    private static final long MIXED_TIMESTAMP_NANO_FRAC_SENTINEL = Long.MAX_VALUE - 1L;

    /**
     * Encodes a TIMESTAMP (micros) value into an 8-byte canonical microsecond join key for mixed
     * TIMESTAMP/TIMESTAMP_NS comparisons, matching {@link #encodeNanosForMixedKey(long)}.
     * In-range values ([1677-09-21..2262-04-11]) stay as exact micros, NULL stays LONG_NULL,
     * and out-of-range values map to a sentinel disjoint from every encoded TIMESTAMP_NS key.
     */
    public static long encodeMicrosForMixedKey(long micros) {
        if (Long.compareUnsigned(micros - MIN_MICRO_FOR_NANO, MIXED_TIMESTAMP_MICRO_SPAN) <= 0) {
            return micros;
        }
        return micros == Numbers.LONG_NULL ? Numbers.LONG_NULL : MIXED_TIMESTAMP_MICRO_OOR_SENTINEL;
    }

    /**
     * Encodes a TIMESTAMP_NS (nanos) value into an 8-byte canonical microsecond join key for mixed
     * TIMESTAMP/TIMESTAMP_NS comparisons, matching {@link #encodeMicrosForMixedKey(long)}.
     * Exact multiples of 1000 ns map to their exact microsecond value, NULL stays LONG_NULL, and
     * sub-microsecond values map to a sentinel disjoint from every encoded TIMESTAMP key.
     */
    public static long encodeNanosForMixedKey(long nanos) {
        if ((nanos & 7L) == 0) {
            // 1000 = 8 * 125. For k = nanos >> 3 in [-2^60, 2^60 - 1], q = (k * 125^-1) mod 2^64
            // lies in [MIN_MICRO_FOR_NANO, MAX_MICRO_FOR_NANO] iff 125 * q == k over Z (and
            // nanos != LONG_NULL, since 125 does not divide -2^60).
            final long micros = (nanos >> 3) * INV_125_MOD_2_64;
            if (Long.compareUnsigned(micros - MIN_MICRO_FOR_NANO, MIXED_TIMESTAMP_MICRO_SPAN) <= 0) {
                return micros;
            }
            if (nanos == Numbers.LONG_NULL) {
                return Numbers.LONG_NULL;
            }
        }
        return MIXED_TIMESTAMP_NANO_FRAC_SENTINEL;
    }

    /**
     * Phase 2: Creates a RecordSink instance from a class generated by getInstanceClass().
     * If clazz is null, creates a LoopingRecordSink instead.
     * <p>
     * This overload is distinguished from other getInstance() methods by taking a Class as the
     * first parameter (from Phase 1) instead of a BytecodeAssembler.
     *
     * @param clazz                 the generated class, or null to create LoopingRecordSink
     * @param columnTypes           column types for LoopingRecordSink (ignored if clazz is not null)
     * @param columnFilter          column filter for LoopingRecordSink (ignored if clazz is not null)
     * @param keyFunctions          optional key functions
     * @param skewIndex             optional skew index for LoopingRecordSink (ignored if clazz is not null)
     * @param writeSymbolAsString   flags for LoopingRecordSink (ignored if clazz is not null)
     * @param writeStringAsVarchar  flags for LoopingRecordSink (ignored if clazz is not null)
     * @param writeTimestampAsNanos flags for LoopingRecordSink (ignored if clazz is not null)
     */
    public static RecordSink getInstance(
            @Nullable Class<RecordSink> clazz,
            ColumnTypes columnTypes,
            ColumnFilter columnFilter,
            @Nullable ObjList<Function> keyFunctions,
            @Nullable IntList skewIndex,
            @Nullable BitSet writeSymbolAsString,
            @Nullable BitSet writeStringAsVarchar,
            @Nullable BitSet writeTimestampAsNanos
    ) {
        if (clazz == null) {
            // Create LoopingRecordSink
            LoopingRecordSink sink = new LoopingRecordSink(
                    columnTypes,
                    columnFilter,
                    skewIndex,
                    writeSymbolAsString,
                    writeStringAsVarchar,
                    writeTimestampAsNanos
            );
            if (keyFunctions != null) {
                sink.setFunctions(keyFunctions);
            }
            return sink;
        }
        return createSinkFromClass(clazz, columnFilter, keyFunctions);
    }

    public static RecordSink getInstance(
            @NotNull CairoConfiguration configuration,
            @NotNull BytecodeAssembler asm,
            ColumnTypes columnTypes,
            @Transient @NotNull ColumnFilter columnFilter,
            @Nullable BitSet writeSymbolAsString
    ) {
        return getInstance(
                configuration,
                asm,
                columnTypes,
                columnFilter,
                null,
                null,
                writeSymbolAsString,
                null,
                null
        );
    }

    public static RecordSink getInstance(
            @NotNull CairoConfiguration configuration,
            @NotNull BytecodeAssembler asm,
            ColumnTypes columnTypes,
            @Transient @NotNull ColumnFilter columnFilter,
            @Nullable BitSet writeSymbolAsString,
            @Nullable BitSet writeStringAsVarchar,
            @Nullable BitSet writeTimestampAsNanos
    ) {
        return getInstance(
                configuration,
                asm,
                columnTypes,
                columnFilter,
                null,
                null,
                writeSymbolAsString,
                writeStringAsVarchar,
                writeTimestampAsNanos
        );
    }

    public static RecordSink getInstance(
            @NotNull CairoConfiguration configuration,
            @NotNull BytecodeAssembler asm,
            ColumnTypes columnTypes,
            @Transient @NotNull ColumnFilter columnFilter,
            @Nullable ObjList<Function> keyFunctions,
            @Nullable BitSet writeSymbolAsString
    ) {
        return getInstance(
                configuration,
                asm,
                columnTypes,
                columnFilter,
                keyFunctions,
                null,
                writeSymbolAsString,
                null,
                null
        );
    }

    public static RecordSink getInstance(
            @NotNull CairoConfiguration configuration,
            @NotNull BytecodeAssembler asm,
            ColumnTypes columnTypes,
            @Transient @NotNull ColumnFilter columnFilter,
            @Nullable ObjList<Function> keyFunctions,
            @Transient @Nullable IntList skewIndex,
            @Nullable BitSet writeSymbolAsString,
            @Nullable BitSet writeStringAsVarchar
    ) {
        return getInstance(
                configuration,
                asm,
                columnTypes,
                columnFilter,
                keyFunctions,
                skewIndex,
                writeSymbolAsString,
                writeStringAsVarchar,
                null
        );
    }

    public static RecordSink getInstance(
            @NotNull CairoConfiguration configuration,
            @NotNull BytecodeAssembler asm,
            ColumnTypes columnTypes,
            @Transient @NotNull ColumnFilter columnFilter,
            @Nullable ObjList<Function> keyFunctions,
            @Transient @Nullable IntList skewIndex,
            @Nullable BitSet writeSymbolAsString,
            @Nullable BitSet writeStringAsVarchar,
            @Nullable BitSet writeTimestampAsNanos
    ) {
        return getInstance(
                configuration,
                asm,
                columnTypes,
                columnFilter,
                keyFunctions,
                skewIndex,
                writeSymbolAsString,
                writeStringAsVarchar,
                writeTimestampAsNanos,
                DEFAULT_METHOD_SIZE_LIMIT
        );
    }

    public static RecordSink getInstance(
            @NotNull CairoConfiguration configuration,
            @NotNull BytecodeAssembler asm,
            ColumnTypes columnTypes,
            @Transient @NotNull ColumnFilter columnFilter
    ) {
        return getInstance(
                configuration,
                asm,
                columnTypes,
                columnFilter,
                null,
                null,
                null,
                null,
                null
        );
    }

    /**
     * Creates a RecordSink using the most appropriate implementation:
     * 1. Single-method bytecode generation (fastest) if under methodSizeLimit
     * 2. Chunked bytecode generation if chunkedEnabled and above limit
     * 3. LoopingRecordSink as final fallback
     * <p>
     * The sink type can be forced via configuration.getCopierType() for testing.
     * <p>
     * This is a convenience method that combines Phase 1 (getInstanceClass) and Phase 2 (getInstance from class).
     *
     * @param configuration   Cairo configuration (provides copierType and chunkedEnabled settings)
     * @param methodSizeLimit bytecode size limit per method (default 8000), for testing
     */
    public static RecordSink getInstance(
            @NotNull CairoConfiguration configuration,
            @NotNull BytecodeAssembler asm,
            ColumnTypes columnTypes,
            @Transient @NotNull ColumnFilter columnFilter,
            @Nullable ObjList<Function> keyFunctions,
            @Transient @Nullable IntList skewIndex,
            @Nullable BitSet writeSymbolAsString,
            @Nullable BitSet writeStringAsVarchar,
            @Nullable BitSet writeTimestampAsNanos,
            int methodSizeLimit
    ) {
        // Phase 1: Get the class (or null for looping)
        Class<RecordSink> clazz = getInstanceClass(
                configuration,
                asm,
                columnTypes,
                columnFilter,
                keyFunctions,
                skewIndex,
                writeSymbolAsString,
                writeStringAsVarchar,
                writeTimestampAsNanos,
                methodSizeLimit
        );

        // Phase 2: Create the sink from the class (or looping if null)
        return getInstance(
                clazz,
                columnTypes,
                columnFilter,
                keyFunctions,
                skewIndex,
                writeSymbolAsString,
                writeStringAsVarchar,
                writeTimestampAsNanos
        );
    }

    /**
     * Phase 1: Simplified version with default method size limit.
     */
    @Nullable
    public static Class<RecordSink> getInstanceClass(
            @NotNull CairoConfiguration configuration,
            @NotNull BytecodeAssembler asm,
            ColumnTypes columnTypes,
            @Transient @NotNull ColumnFilter columnFilter,
            @Nullable ObjList<Function> keyFunctions,
            @Transient @Nullable IntList skewIndex,
            @Nullable BitSet writeSymbolAsString,
            @Nullable BitSet writeStringAsVarchar,
            @Nullable BitSet writeTimestampAsNanos
    ) {
        return getInstanceClass(
                configuration,
                asm,
                columnTypes,
                columnFilter,
                keyFunctions,
                skewIndex,
                writeSymbolAsString,
                writeStringAsVarchar,
                writeTimestampAsNanos,
                DEFAULT_METHOD_SIZE_LIMIT
        );
    }

    /**
     * Legacy method: Returns the single-method generated class.
     * Does not support chunking or looping fallback.
     * Used when creating per-worker sinks for parallel GROUP BY.
     *
     * @deprecated Use {@link #getInstanceClass(CairoConfiguration, BytecodeAssembler, ColumnTypes, ColumnFilter, ObjList, IntList, BitSet, BitSet, BitSet, int)}
     * instead.
     */
    public static Class<RecordSink> getInstanceClass(
            @NotNull BytecodeAssembler asm,
            @Transient ColumnTypes columnTypes,
            @Transient @NotNull ColumnFilter columnFilter,
            @Transient @Nullable ObjList<Function> keyFunctions,
            @Nullable BitSet writeSymbolAsString
    ) {
        return getSingleInstanceClass(
                asm,
                columnTypes,
                columnFilter,
                keyFunctions,
                null,
                writeSymbolAsString,
                null,
                null
        );
    }

    /**
     * Phase 1: Returns the generated class for creating RecordSink instances.
     * Returns null if LoopingRecordSink should be used (based on configuration and schema size).
     * <p>
     * Use {@link #getInstance(Class, ColumnTypes, ColumnFilter, ObjList, IntList, BitSet, BitSet, BitSet)}
     * to create an instance from the returned class (or LoopingRecordSink if null).
     *
     * @param configuration   Cairo configuration (provides copierType and chunkedEnabled settings)
     * @param methodSizeLimit bytecode size limit per method (default 8000)
     * @return the generated class, or null if LoopingRecordSink should be used
     */
    @Nullable
    public static Class<RecordSink> getInstanceClass(
            @NotNull CairoConfiguration configuration,
            @NotNull BytecodeAssembler asm,
            ColumnTypes columnTypes,
            @Transient @NotNull ColumnFilter columnFilter,
            @Nullable ObjList<Function> keyFunctions,
            @Transient @Nullable IntList skewIndex,
            @Nullable BitSet writeSymbolAsString,
            @Nullable BitSet writeStringAsVarchar,
            @Nullable BitSet writeTimestampAsNanos,
            int methodSizeLimit
    ) {
        int copierType = configuration.getCopierType();
        if (copierType == SINK_TYPE_LOOPING) {
            return null;
        }
        // BytecodeAssembler.iconst() encodes constants via sipush (signed 16-bit); guard here
        // so wide indices or 3D+ ARRAY column types fall back to LoopingRecordSink even under -da.
        if (!hasOnlyShortConstants(columnTypes, columnFilter, keyFunctions, skewIndex)) {
            if (copierType == SINK_TYPE_SINGLE_METHOD) {
                throw BytecodeException.INSTANCE;
            }
            return null;
        }

        // Handle forced sink types (for testing)
        switch (copierType) {
            case SINK_TYPE_SINGLE_METHOD:
                return getSingleInstanceClass(
                        asm,
                        columnTypes,
                        columnFilter,
                        keyFunctions,
                        skewIndex,
                        writeSymbolAsString,
                        writeStringAsVarchar,
                        writeTimestampAsNanos
                );
            case SINK_TYPE_CHUNKED:
                Class<RecordSink> chunkedClass = getChunkedInstanceClassOrNull(
                        asm,
                        columnTypes,
                        columnFilter,
                        keyFunctions,
                        skewIndex,
                        writeSymbolAsString,
                        writeStringAsVarchar,
                        writeTimestampAsNanos,
                        methodSizeLimit
                );
                if (chunkedClass != null) {
                    return chunkedClass;
                }
                // Fall through to null (looping) if chunked fails
                LOG.info().$("forced chunked sink generation failed, falling back to looping sink [columnCount=").$(columnFilter.getColumnCount()).I$();
                return null;
        }

        // Default: auto-select based on bytecode size
        int estimatedSize = estimateBytecodeSize(columnTypes, columnFilter, keyFunctions);

        // Path 1: Small schema - use single-method approach
        if (estimatedSize <= methodSizeLimit) {
            return getSingleInstanceClass(
                    asm,
                    columnTypes,
                    columnFilter,
                    keyFunctions,
                    skewIndex,
                    writeSymbolAsString,
                    writeStringAsVarchar,
                    writeTimestampAsNanos
            );
        }

        // Path 2: Large schema with chunking enabled
        if (configuration.isCopierChunkedEnabled()) {
            Class<RecordSink> chunkedClass = getChunkedInstanceClassOrNull(
                    asm,
                    columnTypes,
                    columnFilter,
                    keyFunctions,
                    skewIndex,
                    writeSymbolAsString,
                    writeStringAsVarchar,
                    writeTimestampAsNanos,
                    methodSizeLimit
            );
            if (chunkedClass != null) {
                return chunkedClass;
            }
            // Fall through to null (looping) if chunking failed
            LOG.info().$("chunked sink generation failed, falling back to looping sink [columnCount=").$(columnFilter.getColumnCount())
                    .$(", estimatedBytecodeSize=").$(estimatedSize)
                    .I$();
        }

        // Path 3: Return null to signal LoopingRecordSink should be used
        return null;
    }

    /**
     * Reports whether the sinks a record sink writes into, map keys and row copies, hold a column of this type: every
     * type the sink writes but RECORD, which those sinks skip, so two records would compare equal and a copy would
     * lose the value. Mirrors the switch in getSingleInstanceClass() - keep in sync. A planner keys a map or copies
     * rows only on types it accepts, rather than hit the switch's throwing default.
     */
    public static boolean isSupportedColumnType(int columnType) {
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT,
                 ColumnType.IPv4, ColumnType.SYMBOL, ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP,
                 ColumnType.FLOAT, ColumnType.DOUBLE, ColumnType.STRING, ColumnType.VARCHAR, ColumnType.BINARY,
                 ColumnType.LONG256, ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG,
                 ColumnType.LONG128, ColumnType.UUID, ColumnType.INTERVAL, ColumnType.ARRAY, ColumnType.DECIMAL8,
                 ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64, ColumnType.DECIMAL128,
                 ColumnType.DECIMAL256, ColumnType.NULL -> true;
            default -> false;
        };
    }

    /**
     * Reports whether getInstance() builds a sink over a column of this type: every type whose values the sinks hold,
     * see {@link #isSupportedColumnType}, and RECORD, whose value they skip. A copy of rows with a RECORD column holds
     * none of its values, so only a copy that receives no rows keeps it.
     */
    public static boolean isWritableColumnType(int columnType) {
        return isSupportedColumnType(columnType) || ColumnType.tagOf(columnType) == ColumnType.RECORD;
    }

    /**
     * Compares a TIMESTAMP (micros) and a TIMESTAMP_NS (nanos) for exact equality without
     * wrapping or throwing on out-of-range TIMESTAMP values. NULL equals NULL.
     */
    public static boolean microsEqualsNanos(long micros, long nanos) {
        if (micros == Numbers.LONG_NULL) {
            return nanos == Numbers.LONG_NULL;
        }
        if (micros < MIN_MICRO_FOR_NANO || micros > MAX_MICRO_FOR_NANO) {
            return false;
        }
        return micros * 1000L == nanos;
    }

    /**
     * Calculates chunk boundaries for splitting columns across multiple methods.
     * Returns an IntList where boundaries[i] to boundaries[i+1] defines chunk i.
     */
    private static IntList calculateChunkBoundaries(
            ColumnTypes columnTypes,
            ColumnFilter columnFilter
    ) {
        IntList boundaries = new IntList();
        boundaries.add(0);

        int currentSize = 0;
        int n = columnFilter.getColumnCount();

        for (int i = 0; i < n; i++) {
            int index = columnFilter.getColumnIndex(i);
            int factor = columnFilter.getIndexFactor(index);

            int colSize;
            if (factor < 0) {
                // Skip columns generate: aload + iconst + invokeInterface = ~9 bytes
                colSize = 9;
            } else {
                index = index * factor - 1;
                int type = columnTypes.getColumnType(index);
                colSize = estimateColumnBytecodeSize(type);
            }

            if (currentSize + colSize > CHUNK_TARGET_SIZE && currentSize > 0) {
                boundaries.add(i);
                currentSize = colSize;
            } else {
                currentSize += colSize;
            }
        }

        boundaries.add(n);
        return boundaries;
    }

    /**
     * void RecordSink()
     * <p>
     * sets up decimal128/decimal256 instances if required, equivalent to:
     * void RecordSink() {
     * decimal128 = new Decimal128();
     * decimal256 = new Decimal256();
     * }
     */
    private static void compileConstructor(
            BytecodeAssembler asm,
            int superInitMethodIndex,
            int decimal128FieldIndex,
            int decimal128ClassIndex,
            int decimal128CtorIndex,
            int decimal256FieldIndex,
            int decimal256ClassIndex,
            int decimal256CtorIndex
    ) {
        // constructor method entry
        asm.startMethod(asm.getDefaultConstructorNameIndex(), asm.getDefaultConstructorDescIndex(), 3, 1);
        // code
        asm.aload(0);
        asm.invokespecial(superInitMethodIndex);

        // decimal128 = new Decimal128();
        if (decimal128FieldIndex != -1) {
            // stack: []
            asm.aload(0);
            // stack: [this]
            asm.new_(decimal128ClassIndex);
            // stack: [this, decimal128]
            asm.dup();
            // stack: [this, decimal128, decimal128]
            asm.invokespecial(decimal128CtorIndex);
            // stack: [this, decimal128]
            asm.putfield(decimal128FieldIndex);
            // stack: []
        }

        // decimal256 = new Decimal256();
        if (decimal256FieldIndex != -1) {
            // stack: []
            asm.aload(0);
            // stack: [this]
            asm.new_(decimal256ClassIndex);
            // stack: [this, decimal256]
            asm.dup();
            // stack: [this, decimal256, decimal256]
            asm.invokespecial(decimal256CtorIndex);
            // stack: [this, decimal256]
            asm.putfield(decimal256FieldIndex);
            // stack: []
        }

        asm.return_();
        asm.endMethodCode();
        // exceptions
        asm.putShort(0);
        // attribute count
        asm.putShort(0);
        asm.endMethod();
    }

    /**
     * Computes the page-frame column index of the only key column when the
     * sink represents a single raw column reference, or -1 otherwise. Used by
     * the keyed GROUP BY batched dispatch path to skip the sink and read keys
     * directly from page-frame memory.
     * <p>
     * SqlCodeGenerator/GroupByUtils route raw column references through
     * {@code columnFilter} and only put virtual (computed) functions into
     * {@code keyFunctions}, so a single raw column key always shows up as
     * {@code columnFilter.getColumnCount() == 1} with no key functions.
     */
    private static int computeDirectColumnIndex(
            @Nullable ColumnFilter columnFilter,
            @Nullable ObjList<Function> keyFunctions
    ) {
        if ((keyFunctions == null || keyFunctions.size() == 0) && columnFilter != null && columnFilter.getColumnCount() == 1) {
            return columnFilter.getColumnIndexFactored(0);
        }
        return -1;
    }

    /**
     * Creates an instance of a record sink class previously generated via getInstanceClass().
     * This legacy method only works with non-null classes (does not support looping fallback).
     */
    private static RecordSink createSinkFromClass(
            Class<RecordSink> clazz,
            ColumnFilter columnFilter,
            @Nullable ObjList<Function> keyFunctions
    ) {
        try {
            final RecordSink sink = clazz.getDeclaredConstructor().newInstance();
            if (keyFunctions != null) {
                sink.setFunctions(keyFunctions);
            }
            if (sink instanceof BaseRecordSink baseRecordSink) {
                baseRecordSink.setDirectColumnIndex(computeDirectColumnIndex(columnFilter, keyFunctions));
            }
            return sink;
        } catch (Exception e) {
            LOG.critical().$("could not create an instance of RecordSink, cause: ").$(e).$();
            throw BytecodeException.INSTANCE;
        }
    }

    /**
     * Estimates the bytecode size for the copy method.
     */
    private static int estimateBytecodeSize(
            ColumnTypes columnTypes,
            ColumnFilter columnFilter,
            @Nullable ObjList<Function> keyFunctions
    ) {
        int total = 0;

        // Estimate bytecode for column copying
        for (int i = 0, n = columnFilter.getColumnCount(); i < n; i++) {
            int index = columnFilter.getColumnIndex(i);
            int factor = columnFilter.getIndexFactor(index);

            if (factor < 0) {
                // Skip columns generate: aload + iconst + invokeInterface = ~9 bytes
                total += 9;
                continue;
            }

            index = index * factor - 1;
            int type = columnTypes.getColumnType(index);
            total += estimateColumnBytecodeSize(type);
        }

        // Estimate bytecode for function keys
        if (keyFunctions != null) {
            for (int i = 0, n = keyFunctions.size(); i < n; i++) {
                int type = keyFunctions.getQuick(i).getType();
                total += estimateColumnBytecodeSize(type);
            }
        }

        return total;
    }

    /**
     * Estimates the bytecode size for copying a single column.
     * Bytecode sizes per instruction (approximate):
     * - aload: 1 byte
     * - iconst: 1-3 bytes (depends on value)
     * - invokeInterface: 5 bytes
     * - getfield: 3 bytes
     * - dup_x2: 1 byte
     * - invokestatic: 3 bytes
     */
    private static int estimateColumnBytecodeSize(int type) {
        int tag = ColumnType.tagOf(type);

        return switch (tag) {
            case ColumnType.UUID, ColumnType.LONG128 ->
                // aload + (aload + iconst + invokeInterface) x2 + invokeInterface
                // 1 + (1+2+5)*2 + 5 = 22 bytes
                    22;
            case ColumnType.DECIMAL128, ColumnType.DECIMAL256 ->
                // aload + aload + iconst + aload + getfield + dup_x2 + invokeInterface x2
                // 1+1+2+1+3+1+5+5 = 19 bytes
                    19;
            case ColumnType.ARRAY ->
                // aload + aload + iconst + iconst(type) + invokeInterface x2
                // 1+1+2+3+5+5 = 17 bytes (extra iconst for array type)
                    17;
            case ColumnType.NULL ->
                // No bytecode generated
                    0;
            default ->
                // Standard pattern: aload + aload + iconst + invokeInterface x2
                // 1+1+2+5+5 = 14 bytes
                    BASE_BYTECODE_PER_COLUMN;
        };
    }

    /**
     * Sets function keys to the respective fields.
     * Generates bytecode equivalent of the following Java code:
     * <pre>
     *  public void setFunctions(ObjList<Function> keyFunctions) {
     *      this.f1 = keyFunctions.get(0);
     *      this.f2 = keyFunctions.get(1);
     *      // ...
     *  }
     * </pre>
     */
    private static void generateSetFunctions(
            BytecodeAssembler asm,
            int functionSize,
            int firstFieldIndex,
            int setFunctionsIndex,
            int setFunctionsSigIndex,
            int getIndex
    ) {
        asm.startMethod(setFunctionsIndex, setFunctionsSigIndex, 3, 3);
        for (int i = 0; i < functionSize; i++) {
            asm.aload(0);
            asm.aload(1);
            asm.iconst(i);
            asm.invokeVirtual(getIndex);
            asm.putfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
        }
        asm.return_();
        asm.endMethodCode();
        // exceptions
        asm.putShort(0);
        // attributes
        asm.putShort(0);
        asm.endMethod();
    }

    /**
     * Generates the step past a column the sink does not copy, i.e. a negative entry in
     * the column filter. The step consumes exactly the space {@link RecordChain} lays out
     * for the column: its bytes in the fixed-size area, or its slot among the var-size
     * column offsets. Anything less shifts every column that follows into the wrong place.
     */
    private static void generateSkip(BytecodeAssembler asm, int type, int wSkip, int wSkipVarSize) {
        if (ColumnType.isVarSize(type)) {
            asm.aload(2);
            asm.invokeInterface(wSkipVarSize, 0);
            return;
        }
        final int size = ColumnType.sizeOf(type);
        if (size > 0) {
            asm.aload(2);
            asm.iconst(size);
            asm.invokeInterface(wSkip, 1);
        }
    }

    /**
     * Generates a chunked RecordSink class with multiple private methods for column copying.
     * Returns null if any chunk exceeds the method size limit.
     */
    private static Class<RecordSink> getChunkedInstanceClass(
            BytecodeAssembler asm,
            ColumnTypes columnTypes,
            @NotNull ColumnFilter columnFilter,
            @Nullable ObjList<Function> keyFunctions,
            @Nullable IntList skewIndex,
            @Nullable BitSet writeSymbolAsString,
            @Nullable BitSet writeStringAsVarchar,
            @Nullable BitSet writeTimestampAsNanos,
            IntList boundaries,
            int methodSizeLimit
    ) {
        int numChunks = boundaries.size() - 1;

        asm.init(RecordSink.class);
        asm.setupPool();
        final int thisClassIndex = asm.poolClass(asm.poolUtf8("io/questdb/cairo/chunkedsink"));
        final int superClassIndex = asm.poolClass(BaseRecordSink.class);
        final int superInitMethodIndex = asm.poolMethod(superClassIndex, asm.getDefaultConstructorSigIndex());

        // Pool all method references (same as single-method approach)
        final int rGetInt = asm.poolInterfaceMethod(Record.class, "getInt", "(I)I");
        final int rGetIPv4 = asm.poolInterfaceMethod(Record.class, "getIPv4", "(I)I");
        final int rGetGeoInt = asm.poolInterfaceMethod(Record.class, "getGeoInt", "(I)I");
        final int rGetLong = asm.poolInterfaceMethod(Record.class, "getLong", "(I)J");
        final int rGetGeoLong = asm.poolInterfaceMethod(Record.class, "getGeoLong", "(I)J");
        final int rGetLong256 = asm.poolInterfaceMethod(Record.class, "getLong256A", "(I)Lio/questdb/std/Long256;");
        final int rGetLong128Lo = asm.poolInterfaceMethod(Record.class, "getLong128Lo", "(I)J");
        final int rGetLong128Hi = asm.poolInterfaceMethod(Record.class, "getLong128Hi", "(I)J");
        final int rGetDate = asm.poolInterfaceMethod(Record.class, "getDate", "(I)J");
        final int rGetTimestamp = asm.poolInterfaceMethod(Record.class, "getTimestamp", "(I)J");
        final int rGetByte = asm.poolInterfaceMethod(Record.class, "getByte", "(I)B");
        final int rGetGeoByte = asm.poolInterfaceMethod(Record.class, "getGeoByte", "(I)B");
        final int rGetShort = asm.poolInterfaceMethod(Record.class, "getShort", "(I)S");
        final int rGetGeoShort = asm.poolInterfaceMethod(Record.class, "getGeoShort", "(I)S");
        final int rGetChar = asm.poolInterfaceMethod(Record.class, "getChar", "(I)C");
        final int rGetBool = asm.poolInterfaceMethod(Record.class, "getBool", "(I)Z");
        final int rGetFloat = asm.poolInterfaceMethod(Record.class, "getFloat", "(I)F");
        final int rGetDouble = asm.poolInterfaceMethod(Record.class, "getDouble", "(I)D");
        final int rGetStr = asm.poolInterfaceMethod(Record.class, "getStrA", "(I)Ljava/lang/CharSequence;");
        final int rGetVarchar = asm.poolInterfaceMethod(Record.class, "getVarcharA", "(I)Lio/questdb/std/str/Utf8Sequence;");
        final int rGetSym = asm.poolInterfaceMethod(Record.class, "getSymA", "(I)Ljava/lang/CharSequence;");
        final int rGetBin = asm.poolInterfaceMethod(Record.class, "getBin", "(I)Lio/questdb/std/BinarySequence;");
        final int rGetRecord = asm.poolInterfaceMethod(Record.class, "getRecord", "(I)Lio/questdb/cairo/sql/Record;");
        final int rGetInterval = asm.poolInterfaceMethod(Record.class, "getInterval", "(I)Lio/questdb/std/Interval;");
        final int rGetArray = asm.poolInterfaceMethod(Record.class, "getArray", "(II)Lio/questdb/cairo/arr/ArrayView;");
        final int rGetDecimal8 = asm.poolInterfaceMethod(Record.class, "getDecimal8", "(I)B");
        final int rGetDecimal16 = asm.poolInterfaceMethod(Record.class, "getDecimal16", "(I)S");
        final int rGetDecimal32 = asm.poolInterfaceMethod(Record.class, "getDecimal32", "(I)I");
        final int rGetDecimal64 = asm.poolInterfaceMethod(Record.class, "getDecimal64", "(I)J");
        final int rGetDecimal128 = asm.poolInterfaceMethod(Record.class, "getDecimal128", "(ILio/questdb/std/Decimal128;)V");
        final int rGetDecimal256 = asm.poolInterfaceMethod(Record.class, "getDecimal256", "(ILio/questdb/std/Decimal256;)V");

        final int fGetInt = asm.poolInterfaceMethod(Function.class, "getInt", "(Lio/questdb/cairo/sql/Record;)I");
        final int fGetIPv4 = asm.poolInterfaceMethod(Function.class, "getIPv4", "(Lio/questdb/cairo/sql/Record;)I");
        final int fGetGeoInt = asm.poolInterfaceMethod(Function.class, "getGeoInt", "(Lio/questdb/cairo/sql/Record;)I");
        final int fGetLong = asm.poolInterfaceMethod(Function.class, "getLong", "(Lio/questdb/cairo/sql/Record;)J");
        final int fGetGeoLong = asm.poolInterfaceMethod(Function.class, "getGeoLong", "(Lio/questdb/cairo/sql/Record;)J");
        final int fGetLong256 = asm.poolInterfaceMethod(Function.class, "getLong256A", "(Lio/questdb/cairo/sql/Record;)Lio/questdb/std/Long256;");
        final int fGetLong128Lo = asm.poolInterfaceMethod(Function.class, "getLong128Lo", "(Lio/questdb/cairo/sql/Record;)J");
        final int fGetLong128Hi = asm.poolInterfaceMethod(Function.class, "getLong128Hi", "(Lio/questdb/cairo/sql/Record;)J");
        final int fGetDate = asm.poolInterfaceMethod(Function.class, "getDate", "(Lio/questdb/cairo/sql/Record;)J");
        final int fGetTimestamp = asm.poolInterfaceMethod(Function.class, "getTimestamp", "(Lio/questdb/cairo/sql/Record;)J");
        final int fGetByte = asm.poolInterfaceMethod(Function.class, "getByte", "(Lio/questdb/cairo/sql/Record;)B");
        final int fGetGeoByte = asm.poolInterfaceMethod(Function.class, "getGeoByte", "(Lio/questdb/cairo/sql/Record;)B");
        final int fGetShort = asm.poolInterfaceMethod(Function.class, "getShort", "(Lio/questdb/cairo/sql/Record;)S");
        final int fGetGeoShort = asm.poolInterfaceMethod(Function.class, "getGeoShort", "(Lio/questdb/cairo/sql/Record;)S");
        final int fGetChar = asm.poolInterfaceMethod(Function.class, "getChar", "(Lio/questdb/cairo/sql/Record;)C");
        final int fGetBool = asm.poolInterfaceMethod(Function.class, "getBool", "(Lio/questdb/cairo/sql/Record;)Z");
        final int fGetFloat = asm.poolInterfaceMethod(Function.class, "getFloat", "(Lio/questdb/cairo/sql/Record;)F");
        final int fGetDouble = asm.poolInterfaceMethod(Function.class, "getDouble", "(Lio/questdb/cairo/sql/Record;)D");
        final int fGetStr = asm.poolInterfaceMethod(Function.class, "getStrA", "(Lio/questdb/cairo/sql/Record;)Ljava/lang/CharSequence;");
        final int fGetVarchar = asm.poolInterfaceMethod(Function.class, "getVarcharA", "(Lio/questdb/cairo/sql/Record;)Lio/questdb/std/str/Utf8Sequence;");
        final int fGetSym = asm.poolInterfaceMethod(Function.class, "getSymbol", "(Lio/questdb/cairo/sql/Record;)Ljava/lang/CharSequence;");
        final int fGetBin = asm.poolInterfaceMethod(Function.class, "getBin", "(Lio/questdb/cairo/sql/Record;)Lio/questdb/std/BinarySequence;");
        final int fGetInterval = asm.poolInterfaceMethod(Function.class, "getInterval", "(Lio/questdb/cairo/sql/Record;)Lio/questdb/std/Interval;");
        final int fGetArray = asm.poolInterfaceMethod(Function.class, "getArray", "(Lio/questdb/cairo/sql/Record;)Lio/questdb/cairo/arr/ArrayView;");
        final int fGetDecimal8 = asm.poolInterfaceMethod(Function.class, "getDecimal8", "(Lio/questdb/cairo/sql/Record;)B");
        final int fGetDecimal16 = asm.poolInterfaceMethod(Function.class, "getDecimal16", "(Lio/questdb/cairo/sql/Record;)S");
        final int fGetDecimal32 = asm.poolInterfaceMethod(Function.class, "getDecimal32", "(Lio/questdb/cairo/sql/Record;)I");
        final int fGetDecimal64 = asm.poolInterfaceMethod(Function.class, "getDecimal64", "(Lio/questdb/cairo/sql/Record;)J");
        final int fGetDecimal128 = asm.poolInterfaceMethod(Function.class, "getDecimal128", "(Lio/questdb/cairo/sql/Record;Lio/questdb/std/Decimal128;)V");
        final int fGetDecimal256 = asm.poolInterfaceMethod(Function.class, "getDecimal256", "(Lio/questdb/cairo/sql/Record;Lio/questdb/std/Decimal256;)V");

        final int wSkip = asm.poolInterfaceMethod(RecordSinkSPI.class, "skip", "(I)V");
        final int wSkipVarSize = asm.poolInterfaceMethod(RecordSinkSPI.class, "skipVarSize", "()V");
        final int wPutInt = asm.poolInterfaceMethod(RecordSinkSPI.class, "putInt", "(I)V");
        final int wPutIPv4 = asm.poolInterfaceMethod(RecordSinkSPI.class, "putIPv4", "(I)V");
        final int wPutLong = asm.poolInterfaceMethod(RecordSinkSPI.class, "putLong", "(J)V");
        final int wPutLong256 = asm.poolInterfaceMethod(RecordSinkSPI.class, "putLong256", "(Lio/questdb/std/Long256;)V");
        final int wPutLong128 = asm.poolInterfaceMethod(RecordSinkSPI.class, "putLong128", "(JJ)V");
        final int wPutByte = asm.poolInterfaceMethod(RecordSinkSPI.class, "putByte", "(B)V");
        final int wPutShort = asm.poolInterfaceMethod(RecordSinkSPI.class, "putShort", "(S)V");
        final int wPutChar = asm.poolInterfaceMethod(RecordSinkSPI.class, "putChar", "(C)V");
        final int wPutBool = asm.poolInterfaceMethod(RecordSinkSPI.class, "putBool", "(Z)V");
        final int wPutFloat = asm.poolInterfaceMethod(RecordSinkSPI.class, "putFloat", "(F)V");
        final int wPutDouble = asm.poolInterfaceMethod(RecordSinkSPI.class, "putDouble", "(D)V");
        final int wPutStr = asm.poolInterfaceMethod(RecordSinkSPI.class, "putStr", "(Ljava/lang/CharSequence;)V");
        final int wPutVarchar = asm.poolInterfaceMethod(RecordSinkSPI.class, "putVarchar", "(Lio/questdb/std/str/Utf8Sequence;)V");
        final int wPutStrAsVarchar = asm.poolInterfaceMethod(RecordSinkSPI.class, "putVarchar", "(Ljava/lang/CharSequence;)V");
        final int wPutDate = asm.poolInterfaceMethod(RecordSinkSPI.class, "putDate", "(J)V");
        final int wPutTimestamp = asm.poolInterfaceMethod(RecordSinkSPI.class, "putTimestamp", "(J)V");
        final int wPutBin = asm.poolInterfaceMethod(RecordSinkSPI.class, "putBin", "(Lio/questdb/std/BinarySequence;)V");
        final int wPutRecord = asm.poolInterfaceMethod(RecordSinkSPI.class, "putRecord", "(Lio/questdb/cairo/sql/Record;)V");
        final int wPutInterval = asm.poolInterfaceMethod(RecordSinkSPI.class, "putInterval", "(Lio/questdb/std/Interval;)V");
        final int wPutArray = asm.poolInterfaceMethod(RecordSinkSPI.class, "putArray", "(Lio/questdb/cairo/arr/ArrayView;)V");
        final int wPutDecimal128 = asm.poolInterfaceMethod(RecordSinkSPI.class, "putDecimal128", "(Lio/questdb/std/Decimal128;)V");
        final int wPutDecimal256 = asm.poolInterfaceMethod(RecordSinkSPI.class, "putDecimal256", "(Lio/questdb/std/Decimal256;)V");

        final int encodeMicrosForMixedKeyIndex = asm.poolMethod(RecordSinkFactory.class, "encodeMicrosForMixedKey", "(J)J");
        final int encodeNanosForMixedKeyIndex = asm.poolMethod(RecordSinkFactory.class, "encodeNanosForMixedKey", "(J)J");
        final int copyNameIndex = asm.poolUtf8("copy");
        final int copySigIndex = asm.poolUtf8("(Lio/questdb/cairo/sql/Record;Lio/questdb/cairo/RecordSinkSPI;)V");
        final int setFunctionsIndex = asm.poolUtf8("setFunctions");
        final int setFunctionsSigIndex = asm.poolUtf8("(Lio/questdb/std/ObjList;)V");

        final int getIndex = asm.poolMethod(ObjList.class, "get", "(I)Ljava/lang/Object;");

        final int typeIndex = asm.poolUtf8("Lio/questdb/cairo/sql/Function;");
        final int functionSize = keyFunctions != null ? keyFunctions.size() : 0;

        // Pool sub-method names and references
        int[] subMethodNameIndices = new int[numChunks];
        int[] subMethodRefIndices = new int[numChunks];
        for (int chunk = 0; chunk < numChunks; chunk++) {
            subMethodNameIndices[chunk] = asm.poolUtf8().putAscii("copy").put(chunk).$();
            int nameAndType = asm.poolNameAndType(subMethodNameIndices[chunk], copySigIndex);
            subMethodRefIndices[chunk] = asm.poolMethod(thisClassIndex, nameAndType);
        }

        // Pool function fields
        int firstFieldNameIndex = 0;
        int firstFieldIndex = 0;
        for (int i = 0; i < functionSize; i++) {
            int fieldNameIndex = asm.poolUtf8().putAscii("f").put(i).$();
            int nameAndType = asm.poolNameAndType(fieldNameIndex, typeIndex);
            int fieldIndex = asm.poolField(thisClassIndex, nameAndType);
            if (i == 0) {
                firstFieldNameIndex = fieldNameIndex;
                firstFieldIndex = fieldIndex;
            }
        }

        var r = poolDecimalFields(asm, thisClassIndex, columnFilter, columnTypes, keyFunctions);
        int decimal128FieldIndex = Numbers.decodeLowInt(r);
        int decimal128ClassIndex = -1;
        int decimal128CtorIndex = -1;
        if (decimal128FieldIndex >= 0) {
            decimal128ClassIndex = asm.poolClass(Decimal128.class);
            decimal128CtorIndex = asm.poolMethod(decimal128ClassIndex, asm.getDefaultConstructorSigIndex());
        }

        int decimal256FieldIndex = Numbers.decodeHighInt(r);
        int decimal256ClassIndex = -1;
        int decimal256CtorIndex = -1;
        if (decimal256FieldIndex >= 0) {
            decimal256ClassIndex = asm.poolClass(Decimal256.class);
            decimal256CtorIndex = asm.poolMethod(decimal256ClassIndex, asm.getDefaultConstructorSigIndex());
        }

        asm.finishPool();
        asm.defineClass(thisClassIndex, superClassIndex);
        // The RecordSink interface is inherited from BaseRecordSink; no extra interfaces required.
        asm.interfaceCount(0);

        // Fields
        asm.fieldCount(functionSize + (decimal128FieldIndex >= 0 ? 1 : 0) + (decimal256FieldIndex >= 0 ? 1 : 0));
        for (int i = 0; i < functionSize; i++) {
            asm.defineField(firstFieldNameIndex + (i * FIELD_POOL_OFFSET), typeIndex);
        }
        if (decimal128FieldIndex >= 0) {
            asm.defineField(asm.poolUtf8("decimal128"), asm.poolUtf8("Lio/questdb/std/Decimal128;"));
        }
        if (decimal256FieldIndex >= 0) {
            asm.defineField(asm.poolUtf8("decimal256"), asm.poolUtf8("Lio/questdb/std/Decimal256;"));
        }

        // Methods: constructor + copy + setFunctions + numChunks sub-methods
        asm.methodCount(3 + numChunks);

        // Constructor
        compileConstructor(asm, superInitMethodIndex, decimal128FieldIndex, decimal128ClassIndex, decimal128CtorIndex,
                decimal256FieldIndex, decimal256ClassIndex, decimal256CtorIndex);

        // Main copy method - just calls sub-methods, then copies the key functions.
        // maxStack 5: the LONG128/UUID key-function arm holds spi, lo (2 slots), function and
        // record before it calls getLong128Hi().
        asm.startMethod(copyNameIndex, copySigIndex, 5, 3);
        for (int chunk = 0; chunk < numChunks; chunk++) {
            asm.aload(0);  // this
            asm.aload(1);  // record
            asm.aload(2);  // spi
            asm.invokeVirtual(subMethodRefIndices[chunk]);
        }
        // Handle keyFunctions in the main method (after all chunks)
        if (functionSize > 0) {
            int functionSize1 = keyFunctions.size();
            for (int i = 0; i < functionSize1; i++) {
                final Function func = keyFunctions.getQuick(i);
                final int type = func.getType();

                switch (ColumnType.tagOf(type)) {
                    case ColumnType.INT:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetInt, 1);
                        asm.invokeInterface(wPutInt, 1);
                        break;
                    case ColumnType.IPv4:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetIPv4, 1);
                        asm.invokeInterface(wPutIPv4, 1);
                        break;
                    case ColumnType.SYMBOL:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetSym, 1);
                        asm.invokeInterface(wPutStr, 1);
                        break;
                    case ColumnType.LONG:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetLong, 1);
                        asm.invokeInterface(wPutLong, 2);
                        break;
                    case ColumnType.DATE:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetDate, 1);
                        asm.invokeInterface(wPutDate, 2);
                        break;
                    case ColumnType.TIMESTAMP:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetTimestamp, 1);
                        asm.invokeInterface(wPutTimestamp, 2);
                        break;
                    case ColumnType.BYTE:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetByte, 1);
                        asm.invokeInterface(wPutByte, 1);
                        break;
                    case ColumnType.SHORT:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetShort, 1);
                        asm.invokeInterface(wPutShort, 1);
                        break;
                    case ColumnType.CHAR:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetChar, 1);
                        asm.invokeInterface(wPutChar, 1);
                        break;
                    case ColumnType.BOOLEAN:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetBool, 1);
                        asm.invokeInterface(wPutBool, 1);
                        break;
                    case ColumnType.FLOAT:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetFloat, 1);
                        asm.invokeInterface(wPutFloat, 1);
                        break;
                    case ColumnType.DOUBLE:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetDouble, 1);
                        asm.invokeInterface(wPutDouble, 2);
                        break;
                    case ColumnType.STRING:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetStr, 1);
                        asm.invokeInterface(wPutStr, 1);
                        break;
                    case ColumnType.VARCHAR:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetVarchar, 1);
                        asm.invokeInterface(wPutVarchar, 1);
                        break;
                    case ColumnType.BINARY:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetBin, 1);
                        asm.invokeInterface(wPutBin, 1);
                        break;
                    case ColumnType.LONG256:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetLong256, 1);
                        asm.invokeInterface(wPutLong256, 1);
                        break;
                    case ColumnType.LONG128:
                    case ColumnType.UUID:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetLong128Lo, 1);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetLong128Hi, 1);
                        asm.invokeInterface(wPutLong128, 4);
                        break;
                    case ColumnType.INTERVAL:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetInterval, 1);
                        asm.invokeInterface(wPutInterval, 1);
                        break;
                    case ColumnType.ARRAY:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetArray, 1);
                        asm.invokeInterface(wPutArray, 1);
                        break;
                    case ColumnType.GEOBYTE:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetGeoByte, 1);
                        asm.invokeInterface(wPutByte, 1);
                        break;
                    case ColumnType.GEOSHORT:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetGeoShort, 1);
                        asm.invokeInterface(wPutShort, 1);
                        break;
                    case ColumnType.GEOINT:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetGeoInt, 1);
                        asm.invokeInterface(wPutInt, 1);
                        break;
                    case ColumnType.GEOLONG:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetGeoLong, 1);
                        asm.invokeInterface(wPutLong, 2);
                        break;
                    case ColumnType.DECIMAL8:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetDecimal8, 1);
                        asm.invokeInterface(wPutByte, 1);
                        break;
                    case ColumnType.DECIMAL16:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetDecimal16, 1);
                        asm.invokeInterface(wPutShort, 1);
                        break;
                    case ColumnType.DECIMAL32:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetDecimal32, 1);
                        asm.invokeInterface(wPutInt, 1);
                        break;
                    case ColumnType.DECIMAL64:
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.invokeInterface(fGetDecimal64, 1);
                        asm.invokeInterface(wPutLong, 2);
                        break;
                    case ColumnType.DECIMAL128:
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.aload(0);
                        asm.getfield(decimal128FieldIndex);
                        asm.invokeInterface(fGetDecimal128, 2);
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(decimal128FieldIndex);
                        asm.invokeInterface(wPutDecimal128, 1);
                        break;
                    case ColumnType.DECIMAL256:
                        asm.aload(0);
                        asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                        asm.aload(1);
                        asm.aload(0);
                        asm.getfield(decimal256FieldIndex);
                        asm.invokeInterface(fGetDecimal256, 2);
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(decimal256FieldIndex);
                        asm.invokeInterface(wPutDecimal256, 1);
                        break;
                    default:
                        break;
                }
            }
        }
        asm.return_();
        asm.endMethodCode();
        asm.putShort(0);  // exceptions
        asm.putShort(0);  // attributes
        asm.endMethod();

        // Generate each sub-method
        for (int chunk = 0; chunk < numChunks; chunk++) {
            int startCol = boundaries.get(chunk);
            int endCol = boundaries.get(chunk + 1);

            asm.startPrivateMethod(subMethodNameIndices[chunk], copySigIndex, 7, 5);

            // Generate column copy bytecode for this chunk
            for (int i = startCol; i < endCol; i++) {
                int index = columnFilter.getColumnIndex(i);
                final int factor = columnFilter.getIndexFactor(index);
                index = (index * factor - 1);
                final int type = columnTypes.getColumnType(index);

                if (factor < 0) {
                    generateSkip(asm, type, wSkip, wSkipVarSize);
                    continue;
                }

                final boolean symAsString = writeSymbolAsString != null && writeSymbolAsString.get(index);
                final boolean strAsVarchar = writeStringAsVarchar != null && writeStringAsVarchar.get(index);
                final boolean timestampAsNanos = writeTimestampAsNanos != null && writeTimestampAsNanos.get(index);

                int skewedIdx = getSkewedIndex(index, skewIndex);

                switch (factor * ColumnType.tagOf(type)) {
                    case ColumnType.INT:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetInt, 1);
                        asm.invokeInterface(wPutInt, 1);
                        break;
                    case ColumnType.IPv4:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetIPv4, 1);
                        asm.invokeInterface(wPutIPv4, 1);
                        break;
                    case ColumnType.SYMBOL:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        if (symAsString) {
                            asm.invokeInterface(rGetSym, 1);
                            if (strAsVarchar) {
                                asm.invokeInterface(wPutStrAsVarchar, 1);
                            } else {
                                asm.invokeInterface(wPutStr, 1);
                            }
                        } else {
                            asm.invokeInterface(rGetInt, 1);
                            asm.invokeInterface(wPutInt, 1);
                        }
                        break;
                    case ColumnType.LONG:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetLong, 1);
                        asm.invokeInterface(wPutLong, 2);
                        break;
                    case ColumnType.DATE:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetDate, 1);
                        asm.invokeInterface(wPutDate, 2);
                        break;
                    case ColumnType.TIMESTAMP:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetTimestamp, 1);
                        if (timestampAsNanos) {
                            asm.invokeStatic(ColumnType.isTimestampNano(type) ? encodeNanosForMixedKeyIndex : encodeMicrosForMixedKeyIndex);
                        }
                        asm.invokeInterface(wPutTimestamp, 2);
                        break;
                    case ColumnType.BYTE:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetByte, 1);
                        asm.invokeInterface(wPutByte, 1);
                        break;
                    case ColumnType.SHORT:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetShort, 1);
                        asm.invokeInterface(wPutShort, 1);
                        break;
                    case ColumnType.CHAR:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetChar, 1);
                        asm.invokeInterface(wPutChar, 1);
                        break;
                    case ColumnType.BOOLEAN:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetBool, 1);
                        asm.invokeInterface(wPutBool, 1);
                        break;
                    case ColumnType.FLOAT:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetFloat, 1);
                        asm.invokeInterface(wPutFloat, 1);
                        break;
                    case ColumnType.DOUBLE:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetDouble, 1);
                        asm.invokeInterface(wPutDouble, 2);
                        break;
                    case ColumnType.STRING:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetStr, 1);
                        if (strAsVarchar) {
                            asm.invokeInterface(wPutStrAsVarchar, 1);
                        } else {
                            asm.invokeInterface(wPutStr, 1);
                        }
                        break;
                    case ColumnType.VARCHAR:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetVarchar, 1);
                        asm.invokeInterface(wPutVarchar, 1);
                        break;
                    case ColumnType.BINARY:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetBin, 1);
                        asm.invokeInterface(wPutBin, 1);
                        break;
                    case ColumnType.LONG256:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetLong256, 1);
                        asm.invokeInterface(wPutLong256, 1);
                        break;
                    case ColumnType.RECORD:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetRecord, 1);
                        asm.invokeInterface(wPutRecord, 1);
                        break;
                    case ColumnType.GEOBYTE:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetGeoByte, 1);
                        asm.invokeInterface(wPutByte, 1);
                        break;
                    case ColumnType.GEOSHORT:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetGeoShort, 1);
                        asm.invokeInterface(wPutShort, 1);
                        break;
                    case ColumnType.GEOINT:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetGeoInt, 1);
                        asm.invokeInterface(wPutInt, 1);
                        break;
                    case ColumnType.GEOLONG:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetGeoLong, 1);
                        asm.invokeInterface(wPutLong, 2);
                        break;
                    case ColumnType.LONG128:
                    case ColumnType.UUID:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetLong128Lo, 1);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetLong128Hi, 1);
                        asm.invokeInterface(wPutLong128, 4);
                        break;
                    case ColumnType.INTERVAL:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetInterval, 1);
                        asm.invokeInterface(wPutInterval, 1);
                        break;
                    case ColumnType.DECIMAL8:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetDecimal8, 1);
                        asm.invokeInterface(wPutByte, 1);
                        break;
                    case ColumnType.DECIMAL16:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetDecimal16, 1);
                        asm.invokeInterface(wPutShort, 1);
                        break;
                    case ColumnType.DECIMAL32:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetDecimal32, 1);
                        asm.invokeInterface(wPutInt, 1);
                        break;
                    case ColumnType.DECIMAL64:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.invokeInterface(rGetDecimal64, 1);
                        asm.invokeInterface(wPutLong, 2);
                        break;
                    case ColumnType.DECIMAL128:
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.aload(0);
                        asm.getfield(decimal128FieldIndex);
                        asm.invokeInterface(rGetDecimal128, 2);
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(decimal128FieldIndex);
                        asm.invokeInterface(wPutDecimal128, 1);
                        break;
                    case ColumnType.DECIMAL256:
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.aload(0);
                        asm.getfield(decimal256FieldIndex);
                        asm.invokeInterface(rGetDecimal256, 2);
                        asm.aload(2);
                        asm.aload(0);
                        asm.getfield(decimal256FieldIndex);
                        asm.invokeInterface(wPutDecimal256, 1);
                        break;
                    case ColumnType.ARRAY:
                        asm.aload(2);
                        asm.aload(1);
                        asm.iconst(skewedIdx);
                        asm.iconst(type * factor);
                        asm.invokeInterface(rGetArray, 2);
                        asm.invokeInterface(wPutArray, 1);
                        break;
                    case ColumnType.NULL:
                        break; // ignore
                    default:
                        throw new IllegalArgumentException("Unexpected column type: " + ColumnType.nameOf(type));
                }
            }

            asm.return_();
            asm.endMethodCode();

            // Validate chunk size
            int chunkSize = asm.getMethodCodeSize();
            if (chunkSize > methodSizeLimit) {
                // Estimation was wrong, return null to fall back to looping
                return null;
            }

            asm.putShort(0);  // exceptions
            asm.putShort(0);  // attributes
            asm.endMethod();
        }

        // setFunctions method
        generateSetFunctions(asm, functionSize, firstFieldIndex, setFunctionsIndex, setFunctionsSigIndex, getIndex);

        // Class attributes
        asm.putShort(0);

        return asm.loadClass();
    }

    /**
     * Returns a chunked RecordSink class with multiple private methods for columns.
     * If only 1 chunk is needed, falls back to single-sink class (faster than looping).
     * Returns null if bytecode generation fails, signaling that LoopingRecordSink should be used.
     */
    @Nullable
    private static Class<RecordSink> getChunkedInstanceClassOrNull(
            BytecodeAssembler asm,
            ColumnTypes columnTypes,
            @NotNull ColumnFilter columnFilter,
            @Nullable ObjList<Function> keyFunctions,
            @Nullable IntList skewIndex,
            @Nullable BitSet writeSymbolAsString,
            @Nullable BitSet writeStringAsVarchar,
            @Nullable BitSet writeTimestampAsNanos,
            int methodSizeLimit
    ) {
        IntList boundaries = calculateChunkBoundaries(columnTypes, columnFilter);
        int numChunks = boundaries.size() - 1;

        // If only one chunk needed, use single-sink (faster than chunked or looping)
        if (numChunks <= 1) {
            try {
                return getSingleInstanceClass(
                        asm,
                        columnTypes,
                        columnFilter,
                        keyFunctions,
                        skewIndex,
                        writeSymbolAsString,
                        writeStringAsVarchar,
                        writeTimestampAsNanos
                );
            } catch (BytecodeException e) {
                // Single-sink generation failed, signal to use looping
                return null;
            }
        }

        try {
            return getChunkedInstanceClass(
                    asm,
                    columnTypes,
                    columnFilter,
                    keyFunctions,
                    skewIndex,
                    writeSymbolAsString,
                    writeStringAsVarchar,
                    writeTimestampAsNanos,
                    boundaries,
                    methodSizeLimit
            );
        } catch (BytecodeException e) {
            // Chunking failed, signal to use looping
            return null;
        }
    }

    private static Class<RecordSink> getSingleInstanceClass(
            @NotNull BytecodeAssembler asm,
            @Transient ColumnTypes columnTypes,
            @Transient @NotNull ColumnFilter columnFilter,
            @Transient @Nullable ObjList<Function> keyFunctions,
            @Transient @Nullable IntList skewIndex,
            @Nullable BitSet writeSymbolAsString,
            @Nullable BitSet writeStringAsVarchar,
            @Nullable BitSet writeTimestampAsNanos
    ) {
        asm.init(RecordSink.class);
        asm.setupPool();
        final int thisClassIndex = asm.poolClass(asm.poolUtf8("io/questdb/cairo/sink"));
        final int superClassIndex = asm.poolClass(BaseRecordSink.class);
        final int superInitMethodIndex = asm.poolMethod(superClassIndex, asm.getDefaultConstructorSigIndex());

        final int rGetInt = asm.poolInterfaceMethod(Record.class, "getInt", "(I)I");
        final int rGetIPv4 = asm.poolInterfaceMethod(Record.class, "getIPv4", "(I)I");
        final int rGetGeoInt = asm.poolInterfaceMethod(Record.class, "getGeoInt", "(I)I");
        final int rGetLong = asm.poolInterfaceMethod(Record.class, "getLong", "(I)J");
        final int rGetGeoLong = asm.poolInterfaceMethod(Record.class, "getGeoLong", "(I)J");
        final int rGetLong256 = asm.poolInterfaceMethod(Record.class, "getLong256A", "(I)Lio/questdb/std/Long256;");
        final int rGetLong128Lo = asm.poolInterfaceMethod(Record.class, "getLong128Lo", "(I)J");
        final int rGetLong128Hi = asm.poolInterfaceMethod(Record.class, "getLong128Hi", "(I)J");
        final int rGetDate = asm.poolInterfaceMethod(Record.class, "getDate", "(I)J");
        final int rGetTimestamp = asm.poolInterfaceMethod(Record.class, "getTimestamp", "(I)J");
        final int rGetByte = asm.poolInterfaceMethod(Record.class, "getByte", "(I)B");
        final int rGetGeoByte = asm.poolInterfaceMethod(Record.class, "getGeoByte", "(I)B");
        final int rGetShort = asm.poolInterfaceMethod(Record.class, "getShort", "(I)S");
        final int rGetGeoShort = asm.poolInterfaceMethod(Record.class, "getGeoShort", "(I)S");
        final int rGetChar = asm.poolInterfaceMethod(Record.class, "getChar", "(I)C");
        final int rGetBool = asm.poolInterfaceMethod(Record.class, "getBool", "(I)Z");
        final int rGetFloat = asm.poolInterfaceMethod(Record.class, "getFloat", "(I)F");
        final int rGetDouble = asm.poolInterfaceMethod(Record.class, "getDouble", "(I)D");
        final int rGetStr = asm.poolInterfaceMethod(Record.class, "getStrA", "(I)Ljava/lang/CharSequence;");
        final int rGetVarchar = asm.poolInterfaceMethod(Record.class, "getVarcharA", "(I)Lio/questdb/std/str/Utf8Sequence;");
        final int rGetSym = asm.poolInterfaceMethod(Record.class, "getSymA", "(I)Ljava/lang/CharSequence;");
        final int rGetBin = asm.poolInterfaceMethod(Record.class, "getBin", "(I)Lio/questdb/std/BinarySequence;");
        final int rGetRecord = asm.poolInterfaceMethod(Record.class, "getRecord", "(I)Lio/questdb/cairo/sql/Record;");
        final int rGetInterval = asm.poolInterfaceMethod(Record.class, "getInterval", "(I)Lio/questdb/std/Interval;");
        final int rGetArray = asm.poolInterfaceMethod(Record.class, "getArray", "(II)Lio/questdb/cairo/arr/ArrayView;");
        final int rGetDecimal8 = asm.poolInterfaceMethod(Record.class, "getDecimal8", "(I)B");
        final int rGetDecimal16 = asm.poolInterfaceMethod(Record.class, "getDecimal16", "(I)S");
        final int rGetDecimal32 = asm.poolInterfaceMethod(Record.class, "getDecimal32", "(I)I");
        final int rGetDecimal64 = asm.poolInterfaceMethod(Record.class, "getDecimal64", "(I)J");
        final int rGetDecimal128 = asm.poolInterfaceMethod(Record.class, "getDecimal128", "(ILio/questdb/std/Decimal128;)V");
        final int rGetDecimal256 = asm.poolInterfaceMethod(Record.class, "getDecimal256", "(ILio/questdb/std/Decimal256;)V");

        final int fGetInt = asm.poolInterfaceMethod(Function.class, "getInt", "(Lio/questdb/cairo/sql/Record;)I");
        final int fGetIPv4 = asm.poolInterfaceMethod(Function.class, "getIPv4", "(Lio/questdb/cairo/sql/Record;)I");
        final int fGetGeoInt = asm.poolInterfaceMethod(Function.class, "getGeoInt", "(Lio/questdb/cairo/sql/Record;)I");
        final int fGetLong = asm.poolInterfaceMethod(Function.class, "getLong", "(Lio/questdb/cairo/sql/Record;)J");
        final int fGetGeoLong = asm.poolInterfaceMethod(Function.class, "getGeoLong", "(Lio/questdb/cairo/sql/Record;)J");
        final int fGetLong256 = asm.poolInterfaceMethod(Function.class, "getLong256A", "(Lio/questdb/cairo/sql/Record;)Lio/questdb/std/Long256;");
        final int fGetLong128Lo = asm.poolInterfaceMethod(Function.class, "getLong128Lo", "(Lio/questdb/cairo/sql/Record;)J");
        final int fGetLong128Hi = asm.poolInterfaceMethod(Function.class, "getLong128Hi", "(Lio/questdb/cairo/sql/Record;)J");
        final int fGetDate = asm.poolInterfaceMethod(Function.class, "getDate", "(Lio/questdb/cairo/sql/Record;)J");
        final int fGetTimestamp = asm.poolInterfaceMethod(Function.class, "getTimestamp", "(Lio/questdb/cairo/sql/Record;)J");
        final int fGetByte = asm.poolInterfaceMethod(Function.class, "getByte", "(Lio/questdb/cairo/sql/Record;)B");
        final int fGetGeoByte = asm.poolInterfaceMethod(Function.class, "getGeoByte", "(Lio/questdb/cairo/sql/Record;)B");
        final int fGetShort = asm.poolInterfaceMethod(Function.class, "getShort", "(Lio/questdb/cairo/sql/Record;)S");
        final int fGetGeoShort = asm.poolInterfaceMethod(Function.class, "getGeoShort", "(Lio/questdb/cairo/sql/Record;)S");
        final int fGetChar = asm.poolInterfaceMethod(Function.class, "getChar", "(Lio/questdb/cairo/sql/Record;)C");
        final int fGetBool = asm.poolInterfaceMethod(Function.class, "getBool", "(Lio/questdb/cairo/sql/Record;)Z");
        final int fGetFloat = asm.poolInterfaceMethod(Function.class, "getFloat", "(Lio/questdb/cairo/sql/Record;)F");
        final int fGetDouble = asm.poolInterfaceMethod(Function.class, "getDouble", "(Lio/questdb/cairo/sql/Record;)D");
        final int fGetStr = asm.poolInterfaceMethod(Function.class, "getStrA", "(Lio/questdb/cairo/sql/Record;)Ljava/lang/CharSequence;");
        final int fGetVarchar = asm.poolInterfaceMethod(Function.class, "getVarcharA", "(Lio/questdb/cairo/sql/Record;)Lio/questdb/std/str/Utf8Sequence;");
        final int fGetSym = asm.poolInterfaceMethod(Function.class, "getSymbol", "(Lio/questdb/cairo/sql/Record;)Ljava/lang/CharSequence;");
        final int fGetBin = asm.poolInterfaceMethod(Function.class, "getBin", "(Lio/questdb/cairo/sql/Record;)Lio/questdb/std/BinarySequence;");
        final int fGetRecord = asm.poolInterfaceMethod(Function.class, "getRecord", "(Lio/questdb/cairo/sql/Record;)Lio/questdb/cairo/sql/Record;");
        final int fGetInterval = asm.poolInterfaceMethod(Function.class, "getInterval", "(Lio/questdb/cairo/sql/Record;)Lio/questdb/std/Interval;");
        final int fGetArray = asm.poolInterfaceMethod(Function.class, "getArray", "(Lio/questdb/cairo/sql/Record;)Lio/questdb/cairo/arr/ArrayView;");
        final int fGetDecimal8 = asm.poolInterfaceMethod(Function.class, "getDecimal8", "(Lio/questdb/cairo/sql/Record;)B");
        final int fGetDecimal16 = asm.poolInterfaceMethod(Function.class, "getDecimal16", "(Lio/questdb/cairo/sql/Record;)S");
        final int fGetDecimal32 = asm.poolInterfaceMethod(Function.class, "getDecimal32", "(Lio/questdb/cairo/sql/Record;)I");
        final int fGetDecimal64 = asm.poolInterfaceMethod(Function.class, "getDecimal64", "(Lio/questdb/cairo/sql/Record;)J");
        final int fGetDecimal128 = asm.poolInterfaceMethod(Function.class, "getDecimal128", "(Lio/questdb/cairo/sql/Record;Lio/questdb/std/Decimal128;)V");
        final int fGetDecimal256 = asm.poolInterfaceMethod(Function.class, "getDecimal256", "(Lio/questdb/cairo/sql/Record;Lio/questdb/std/Decimal256;)V");

        final int wSkip = asm.poolInterfaceMethod(RecordSinkSPI.class, "skip", "(I)V");
        final int wSkipVarSize = asm.poolInterfaceMethod(RecordSinkSPI.class, "skipVarSize", "()V");
        final int wPutInt = asm.poolInterfaceMethod(RecordSinkSPI.class, "putInt", "(I)V");
        final int wPutIPv4 = asm.poolInterfaceMethod(RecordSinkSPI.class, "putIPv4", "(I)V");
        final int wPutLong = asm.poolInterfaceMethod(RecordSinkSPI.class, "putLong", "(J)V");
        final int wPutLong256 = asm.poolInterfaceMethod(RecordSinkSPI.class, "putLong256", "(Lio/questdb/std/Long256;)V");
        final int wPutLong128 = asm.poolInterfaceMethod(RecordSinkSPI.class, "putLong128", "(JJ)V");
        final int wPutByte = asm.poolInterfaceMethod(RecordSinkSPI.class, "putByte", "(B)V");
        final int wPutShort = asm.poolInterfaceMethod(RecordSinkSPI.class, "putShort", "(S)V");
        final int wPutChar = asm.poolInterfaceMethod(RecordSinkSPI.class, "putChar", "(C)V");
        final int wPutBool = asm.poolInterfaceMethod(RecordSinkSPI.class, "putBool", "(Z)V");
        final int wPutFloat = asm.poolInterfaceMethod(RecordSinkSPI.class, "putFloat", "(F)V");
        final int wPutDouble = asm.poolInterfaceMethod(RecordSinkSPI.class, "putDouble", "(D)V");
        final int wPutStr = asm.poolInterfaceMethod(RecordSinkSPI.class, "putStr", "(Ljava/lang/CharSequence;)V");
        final int wPutVarchar = asm.poolInterfaceMethod(RecordSinkSPI.class, "putVarchar", "(Lio/questdb/std/str/Utf8Sequence;)V");
        final int wPutStrAsVarchar = asm.poolInterfaceMethod(RecordSinkSPI.class, "putVarchar", "(Ljava/lang/CharSequence;)V");
        final int wPutDate = asm.poolInterfaceMethod(RecordSinkSPI.class, "putDate", "(J)V");
        final int wPutTimestamp = asm.poolInterfaceMethod(RecordSinkSPI.class, "putTimestamp", "(J)V");
        final int wPutBin = asm.poolInterfaceMethod(RecordSinkSPI.class, "putBin", "(Lio/questdb/std/BinarySequence;)V");
        final int wPutRecord = asm.poolInterfaceMethod(RecordSinkSPI.class, "putRecord", "(Lio/questdb/cairo/sql/Record;)V");
        final int wPutInterval = asm.poolInterfaceMethod(RecordSinkSPI.class, "putInterval", "(Lio/questdb/std/Interval;)V");
        final int wPutArray = asm.poolInterfaceMethod(RecordSinkSPI.class, "putArray", "(Lio/questdb/cairo/arr/ArrayView;)V");
        final int wPutDecimal128 = asm.poolInterfaceMethod(RecordSinkSPI.class, "putDecimal128", "(Lio/questdb/std/Decimal128;)V");
        final int wPutDecimal256 = asm.poolInterfaceMethod(RecordSinkSPI.class, "putDecimal256", "(Lio/questdb/std/Decimal256;)V");

        final int encodeMicrosForMixedKeyIndex = asm.poolMethod(RecordSinkFactory.class, "encodeMicrosForMixedKey", "(J)J");
        final int encodeNanosForMixedKeyIndex = asm.poolMethod(RecordSinkFactory.class, "encodeNanosForMixedKey", "(J)J");
        final int copyNameIndex = asm.poolUtf8("copy");
        final int copySigIndex = asm.poolUtf8("(Lio/questdb/cairo/sql/Record;Lio/questdb/cairo/RecordSinkSPI;)V");
        final int setFunctionsIndex = asm.poolUtf8("setFunctions");
        final int setFunctionsSigIndex = asm.poolUtf8("(Lio/questdb/std/ObjList;)V");

        final int getIndex = asm.poolMethod(ObjList.class, "get", "(I)Ljava/lang/Object;");

        final int typeIndex = asm.poolUtf8("Lio/questdb/cairo/sql/Function;");
        final int functionSize = keyFunctions != null ? keyFunctions.size() : 0;

        int firstFieldNameIndex = 0;
        int firstFieldIndex = 0;
        for (int i = 0; i < functionSize; i++) {
            // if you change pool calls then you will likely need to change the FIELD_POOL_OFFSET constant
            int fieldNameIndex = asm.poolUtf8().putAscii("f").put(i).$();
            int nameAndType = asm.poolNameAndType(fieldNameIndex, typeIndex);
            int fieldIndex = asm.poolField(thisClassIndex, nameAndType);
            if (i == 0) {
                firstFieldNameIndex = fieldNameIndex;
                firstFieldIndex = fieldIndex;
            }
        }

        var r = poolDecimalFields(asm, thisClassIndex, columnFilter, columnTypes, keyFunctions);
        int decimal128FieldIndex = Numbers.decodeLowInt(r);
        int decimal128ClassIndex = -1;
        int decimal128CtorIndex = -1;
        if (decimal128FieldIndex >= 0) {
            decimal128ClassIndex = asm.poolClass(Decimal128.class);
            decimal128CtorIndex = asm.poolMethod(decimal128ClassIndex, asm.getDefaultConstructorSigIndex());
        }

        int decimal256FieldIndex = Numbers.decodeHighInt(r);
        int decimal256ClassIndex = -1;
        int decimal256CtorIndex = -1;
        if (decimal256FieldIndex >= 0) {
            decimal256ClassIndex = asm.poolClass(Decimal256.class);
            decimal256CtorIndex = asm.poolMethod(decimal256ClassIndex, asm.getDefaultConstructorSigIndex());
        }

        asm.finishPool();
        asm.defineClass(thisClassIndex, superClassIndex);
        // The RecordSink interface is inherited from BaseRecordSink; no extra interfaces required.
        asm.interfaceCount(0);

        //#region fields
        asm.fieldCount(functionSize + (decimal128FieldIndex >= 0 ? 1 : 0) + (decimal256FieldIndex >= 0 ? 1 : 0));
        for (int i = 0; i < functionSize; i++) {
            asm.defineField(firstFieldNameIndex + (i * FIELD_POOL_OFFSET), typeIndex);
        }
        if (decimal128FieldIndex >= 0) {
            asm.defineField(asm.poolUtf8("decimal128"), asm.poolUtf8("Lio/questdb/std/Decimal128;"));
        }
        if (decimal256FieldIndex >= 0) {
            asm.defineField(asm.poolUtf8("decimal256"), asm.poolUtf8("Lio/questdb/std/Decimal256;"));
        }
        //#endregion fields

        asm.methodCount(3);
        compileConstructor(
                asm,
                superInitMethodIndex,
                decimal128FieldIndex,
                decimal128ClassIndex,
                decimal128CtorIndex,
                decimal256FieldIndex,
                decimal256ClassIndex,
                decimal256CtorIndex
        );

        asm.startMethod(copyNameIndex, copySigIndex, 7, 5);

        for (int i = 0, n = columnFilter.getColumnCount(); i < n; i++) {
            int index = columnFilter.getColumnIndex(i);
            final int factor = columnFilter.getIndexFactor(index);
            index = (index * factor - 1);
            final int type = columnTypes.getColumnType(index);

            if (factor < 0) {
                generateSkip(asm, type, wSkip, wSkipVarSize);
                continue;
            }
            final boolean symAsString = writeSymbolAsString != null && writeSymbolAsString.get(index);
            final boolean strAsVarchar = writeStringAsVarchar != null && writeStringAsVarchar.get(index);
            final boolean timestampAsNanos = writeTimestampAsNanos != null && writeTimestampAsNanos.get(index);
            int skewedIndex;
            switch (factor * ColumnType.tagOf(type)) {
                case ColumnType.INT:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetInt, 1);
                    asm.invokeInterface(wPutInt, 1);
                    break;
                case ColumnType.IPv4:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetIPv4, 1);
                    asm.invokeInterface(wPutIPv4, 1);
                    break;
                case ColumnType.SYMBOL:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    if (symAsString) {
                        asm.invokeInterface(rGetSym, 1);
                        if (strAsVarchar) {
                            asm.invokeInterface(wPutStrAsVarchar, 1);
                        } else {
                            asm.invokeInterface(wPutStr, 1);
                        }
                    } else {
                        asm.invokeInterface(rGetInt, 1);
                        asm.invokeInterface(wPutInt, 1);
                    }
                    break;
                case ColumnType.LONG:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetLong, 1);
                    asm.invokeInterface(wPutLong, 2);
                    break;
                case ColumnType.DATE:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetDate, 1);
                    asm.invokeInterface(wPutDate, 2);
                    break;
                case ColumnType.TIMESTAMP:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetTimestamp, 1);
                    if (timestampAsNanos) {
                        asm.invokeStatic(ColumnType.isTimestampNano(type) ? encodeNanosForMixedKeyIndex : encodeMicrosForMixedKeyIndex);
                    }
                    asm.invokeInterface(wPutTimestamp, 2);
                    break;
                case ColumnType.BYTE:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetByte, 1);
                    asm.invokeInterface(wPutByte, 1);
                    break;
                case ColumnType.SHORT:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetShort, 1);
                    asm.invokeInterface(wPutShort, 1);
                    break;
                case ColumnType.CHAR:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetChar, 1);
                    asm.invokeInterface(wPutChar, 1);
                    break;
                case ColumnType.BOOLEAN:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetBool, 1);
                    asm.invokeInterface(wPutBool, 1);
                    break;
                case ColumnType.FLOAT:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetFloat, 1);
                    asm.invokeInterface(wPutFloat, 1);
                    break;
                case ColumnType.DOUBLE:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetDouble, 1);
                    asm.invokeInterface(wPutDouble, 2);
                    break;
                case ColumnType.STRING:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetStr, 1);
                    if (strAsVarchar) {
                        asm.invokeInterface(wPutStrAsVarchar, 1);
                    } else {
                        asm.invokeInterface(wPutStr, 1);
                    }
                    break;
                case ColumnType.VARCHAR:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetVarchar, 1);
                    asm.invokeInterface(wPutVarchar, 1);
                    break;
                case ColumnType.BINARY:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetBin, 1);
                    asm.invokeInterface(wPutBin, 1);
                    break;
                case ColumnType.LONG256:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetLong256, 1);
                    asm.invokeInterface(wPutLong256, 1);
                    break;
                case ColumnType.RECORD:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetRecord, 1);
                    asm.invokeInterface(wPutRecord, 1);
                    break;
                case ColumnType.GEOBYTE:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetGeoByte, 1);
                    asm.invokeInterface(wPutByte, 1);
                    break;
                case ColumnType.GEOSHORT:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetGeoShort, 1);
                    asm.invokeInterface(wPutShort, 1);
                    break;
                case ColumnType.GEOINT:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetGeoInt, 1);
                    asm.invokeInterface(wPutInt, 1);
                    break;
                case ColumnType.GEOLONG:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetGeoLong, 1);
                    asm.invokeInterface(wPutLong, 2);
                    break;
                case ColumnType.LONG128:
                    // fall though
                case ColumnType.UUID:
                    // The below bytecode is an equivalent of the following Java code:
                    //   w.putLong128(r.getLong128Lo(idx), r.getLong128Hi(idx)); // idx is the column index

                    skewedIndex = getSkewedIndex(index, skewIndex);
                    asm.aload(2);

                    asm.aload(1);
                    asm.iconst(skewedIndex);
                    asm.invokeInterface(rGetLong128Lo, 1);

                    asm.aload(1);
                    asm.iconst(skewedIndex);
                    asm.invokeInterface(rGetLong128Hi, 1);

                    asm.invokeInterface(wPutLong128, 4);
                    break;
                case ColumnType.INTERVAL:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetInterval, 1);
                    asm.invokeInterface(wPutInterval, 1);
                    break;
                case ColumnType.ARRAY:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.iconst(type * factor);
                    asm.invokeInterface(rGetArray, 2);
                    asm.invokeInterface(wPutArray, 1);
                    break;
                case ColumnType.DECIMAL8:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetDecimal8, 1);
                    asm.invokeInterface(wPutByte, 1);
                    break;
                case ColumnType.DECIMAL16:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetDecimal16, 1);
                    asm.invokeInterface(wPutShort, 1);
                    break;
                case ColumnType.DECIMAL32:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetDecimal32, 1);
                    asm.invokeInterface(wPutInt, 1);
                    break;
                case ColumnType.DECIMAL64:
                    asm.aload(2);
                    asm.aload(1);
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    asm.invokeInterface(rGetDecimal64, 1);
                    asm.invokeInterface(wPutLong, 2);
                    break;
                case ColumnType.DECIMAL128:
                    // stack: []
                    asm.aload(2);
                    // stack: [recordSinkSpi]
                    asm.aload(1);
                    // stack: [recordSinkSpi, record]
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    // stack: [recordSinkSpi, record, index]
                    asm.aload(0);
                    // stack: [recordSinkSpi, record, index, this]
                    asm.getfield(decimal128FieldIndex);
                    // stack: [recordSinkSpi, record, index, decimal128]
                    asm.dup_x2();
                    // stack: [recordSinkSpi, decimal128, record, index, decimal128]
                    asm.invokeInterface(rGetDecimal128, 2);
                    // stack: [recordSinkSpi, decimal128]
                    asm.invokeInterface(wPutDecimal128, 1);
                    // stack: []
                    break;
                case ColumnType.DECIMAL256:
                    // stack: []
                    asm.aload(2);
                    // stack: [recordSinkSpi]
                    asm.aload(1);
                    // stack: [recordSinkSpi, record]
                    asm.iconst(getSkewedIndex(index, skewIndex));
                    // stack: [recordSinkSpi, record, index]
                    asm.aload(0);
                    // stack: [recordSinkSpi, record, index, this]
                    asm.getfield(decimal256FieldIndex);
                    // stack: [recordSinkSpi, record, index, decimal256]
                    asm.dup_x2();
                    // stack: [recordSinkSpi, decimal256, record, index, decimal256]
                    asm.invokeInterface(rGetDecimal256, 2);
                    // stack: [recordSinkSpi, decimal256]
                    asm.invokeInterface(wPutDecimal256, 1);
                    // stack: []
                    break;
                case ColumnType.NULL:
                    break; // ignore
                default:
                    throw new IllegalArgumentException("Unexpected column type: " + ColumnType.nameOf(type));
            }
        }

        // Next, we write all function keys to the sink.
        // The keys are stored in f1, f2, ..., fN fields.
        // Generates bytecode equivalent of the following Java code:
        //   w.putInt(f1.getInt(r));
        //   w.putStr(f2.getStr(r));
        //   ...
        for (int i = 0; i < functionSize; i++) {
            final Function func = keyFunctions.getQuick(i);
            final int type = func.getType();

            switch (ColumnType.tagOf(type)) {
                case ColumnType.INT:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetInt, 1);
                    asm.invokeInterface(wPutInt, 1);
                    break;
                case ColumnType.IPv4:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetIPv4, 1);
                    asm.invokeInterface(wPutIPv4, 1);
                    break;
                case ColumnType.SYMBOL:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetSym, 1);
                    asm.invokeInterface(wPutStr, 1);
                    break;
                case ColumnType.LONG:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetLong, 1);
                    asm.invokeInterface(wPutLong, 2);
                    break;
                case ColumnType.DATE:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetDate, 1);
                    asm.invokeInterface(wPutDate, 2);
                    break;
                case ColumnType.TIMESTAMP:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetTimestamp, 1);
                    asm.invokeInterface(wPutTimestamp, 2);
                    break;
                case ColumnType.BYTE:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetByte, 1);
                    asm.invokeInterface(wPutByte, 1);
                    break;
                case ColumnType.SHORT:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetShort, 1);
                    asm.invokeInterface(wPutShort, 1);
                    break;
                case ColumnType.CHAR:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetChar, 1);
                    asm.invokeInterface(wPutChar, 1);
                    break;
                case ColumnType.BOOLEAN:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetBool, 1);
                    asm.invokeInterface(wPutBool, 1);
                    break;
                case ColumnType.FLOAT:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetFloat, 1);
                    asm.invokeInterface(wPutFloat, 1);
                    break;
                case ColumnType.DOUBLE:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetDouble, 1);
                    asm.invokeInterface(wPutDouble, 2);
                    break;
                case ColumnType.STRING:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetStr, 1);
                    asm.invokeInterface(wPutStr, 1);
                    break;
                case ColumnType.VARCHAR:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetVarchar, 1);
                    asm.invokeInterface(wPutVarchar, 1);
                    break;
                case ColumnType.BINARY:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetBin, 1);
                    asm.invokeInterface(wPutBin, 1);
                    break;
                case ColumnType.LONG256:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetLong256, 1);
                    asm.invokeInterface(wPutLong256, 1);
                    break;
                case ColumnType.RECORD:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetRecord, 1);
                    asm.invokeInterface(wPutRecord, 1);
                    break;
                case ColumnType.GEOBYTE:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetGeoByte, 1);
                    asm.invokeInterface(wPutByte, 1);
                    break;
                case ColumnType.GEOSHORT:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetGeoShort, 1);
                    asm.invokeInterface(wPutShort, 1);
                    break;
                case ColumnType.GEOINT:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetGeoInt, 1);
                    asm.invokeInterface(wPutInt, 1);
                    break;
                case ColumnType.GEOLONG:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetGeoLong, 1);
                    asm.invokeInterface(wPutLong, 2);
                    break;
                case ColumnType.LONG128:
                    // fall though
                case ColumnType.UUID:
                    // The below bytecode is an equivalent of the following Java code:
                    //   w.putLong128(fN.getLong128Lo(r), fN.getLong128Hi(r)); // fN is the function key field

                    asm.aload(2);

                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetLong128Lo, 1);

                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetLong128Hi, 1);

                    asm.invokeInterface(wPutLong128, 4);
                    break;
                case ColumnType.INTERVAL:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetInterval, 1);
                    asm.invokeInterface(wPutInterval, 1);
                    break;
                case ColumnType.ARRAY:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetArray, 1);
                    asm.invokeInterface(wPutArray, 1);
                    break;
                case ColumnType.DECIMAL8:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetDecimal8, 1);
                    asm.invokeInterface(wPutByte, 1);
                    break;
                case ColumnType.DECIMAL16:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetDecimal16, 1);
                    asm.invokeInterface(wPutShort, 1);
                    break;
                case ColumnType.DECIMAL32:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetDecimal32, 1);
                    asm.invokeInterface(wPutInt, 1);
                    break;
                case ColumnType.DECIMAL64:
                    asm.aload(2);
                    asm.aload(0);
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    asm.aload(1);
                    asm.invokeInterface(fGetDecimal64, 1);
                    asm.invokeInterface(wPutLong, 2);
                    break;
                case ColumnType.DECIMAL128:
                    // fX.getDecimal128(record, decimal128)
                    // w.putDecimal128(decimal128)
                    // stack: []
                    asm.aload(2);
                    // stack: [recordSinkSpi]
                    asm.aload(0);
                    // stack: [recordSinkSpi, recordSink]
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    // stack: [recordSinkSpi, function]
                    asm.aload(1);
                    // stack: [recordSinkSpi, function, record]
                    asm.aload(0);
                    // stack: [recordSinkSpi, function, record, this]
                    asm.getfield(decimal128FieldIndex);
                    // stack: [recordSinkSpi, function, record, decimal128]
                    asm.dup_x2();
                    // stack: [recordSinkSpi, decimal128, function, record, decimal128]
                    asm.invokeInterface(fGetDecimal128, 2);
                    // stack: [recordSinkSpi, decimal128]
                    asm.invokeInterface(wPutDecimal128, 1);
                    // stack: []
                    break;
                case ColumnType.DECIMAL256:
                    // stack: []
                    asm.aload(2);
                    // stack: [recordSinkSpi]
                    asm.aload(0);
                    // stack: [recordSinkSpi, recordSink]
                    asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
                    // stack: [recordSinkSpi, function]
                    asm.aload(1);
                    // stack: [recordSinkSpi, function, record]
                    asm.aload(0);
                    // stack: [recordSinkSpi, function, record, this]
                    asm.getfield(decimal256FieldIndex);
                    // stack: [recordSinkSpi, function, record, decimal256]
                    asm.dup_x2();
                    // stack: [recordSinkSpi, decimal256, function, record, decimal256]
                    asm.invokeInterface(fGetDecimal256, 2);
                    // stack: [recordSinkSpi, decimal256]
                    asm.invokeInterface(wPutDecimal256, 1);
                    // stack: []
                    break;
                case ColumnType.NULL:
                    break; // ignore
                default:
                    throw new IllegalArgumentException("Unexpected function type: " + ColumnType.nameOf(type));
            }
        }

        asm.return_();
        asm.endMethodCode();

        // exceptions
        asm.putShort(0);

        // we have to add stack map table as branch target
        // jvm requires it

        // attributes: 0 (void, no stack verification)
        asm.putShort(0);

        asm.endMethod();

        generateSetFunctions(asm, functionSize, firstFieldIndex, setFunctionsIndex, setFunctionsSigIndex, getIndex);

        // class attribute count
        asm.putShort(0);

        return asm.loadClass();
    }

    private static int getSkewedIndex(int src, @Transient @Nullable IntList skewIndex) {
        if (skewIndex == null) {
            return src;
        }
        return skewIndex.getQuick(src);
    }

    private static boolean hasOnlyShortConstants(
            ColumnTypes columnTypes,
            @Transient @NotNull ColumnFilter columnFilter,
            @Nullable ObjList<Function> keyFunctions,
            @Transient @Nullable IntList skewIndex
    ) {
        if (keyFunctions != null && keyFunctions.size() - 1 > Short.MAX_VALUE) {
            return false;
        }
        for (int i = 0, n = columnFilter.getColumnCount(); i < n; i++) {
            final int rawIndex = columnFilter.getColumnIndex(i);
            final int factor = columnFilter.getIndexFactor(rawIndex);
            if (factor < 0) {
                continue;
            }
            final int index = rawIndex * factor - 1;
            final int type = columnTypes.getColumnType(index);
            final int tag = ColumnType.tagOf(type);
            if (tag == ColumnType.NULL) {
                continue;
            }
            final int skewedIdx = getSkewedIndex(index, skewIndex);
            if ((short) skewedIdx != skewedIdx) {
                return false;
            }
            if (tag == ColumnType.ARRAY && (short) type != type) {
                return false;
            }
        }
        return true;
    }

    /**
     * Detects whether decimalFields are required and if so, defines them and return their respective indices.
     *
     * @return the indices of the Decimal128 and Decimal256 fields (low/high ints). Or -1 if they aren't required.
     */
    private static long poolDecimalFields(
            BytecodeAssembler asm,
            int thisClassIndex,
            ColumnFilter columnFilter,
            ColumnTypes columnTypes,
            ObjList<Function> keyFunctions
    ) {
        boolean decimal128Required = false;
        boolean decimal256Required = false;

        for (int i = 0, n = columnFilter.getColumnCount(); i < n && (!decimal128Required || !decimal256Required); i++) {
            int index = columnFilter.getColumnIndex(i);
            final int factor = columnFilter.getIndexFactor(index);
            index = (index * factor - 1);
            final int type = columnTypes.getColumnType(index);

            if (factor < 0) {
                int size = ColumnType.sizeOf(type);

                // skip n-bytes
                if (size > 0) {
                    continue;
                }
            }
            final int tag = ColumnType.tagOf(type);
            decimal128Required |= tag == ColumnType.DECIMAL128;
            decimal256Required |= tag == ColumnType.DECIMAL256;
        }

        int functionSize = keyFunctions != null ? keyFunctions.size() : 0;
        for (int i = 0; i < functionSize && (!decimal128Required || !decimal256Required); i++) {
            final Function func = keyFunctions.getQuick(i);
            final int type = func.getType();
            final int tag = ColumnType.tagOf(type);
            decimal128Required |= tag == ColumnType.DECIMAL128;
            decimal256Required |= tag == ColumnType.DECIMAL256;
        }

        int decimal128FieldIndex = -1;
        if (decimal128Required) {
            decimal128FieldIndex = asm.poolField(
                    thisClassIndex,
                    asm.poolNameAndType(asm.poolUtf8("decimal128"), asm.poolUtf8("Lio/questdb/std/Decimal128;"))
            );
        }

        int decimal256FieldIndex = -1;
        if (decimal256Required) {
            decimal256FieldIndex = asm.poolField(
                    thisClassIndex,
                    asm.poolNameAndType(asm.poolUtf8("decimal256"), asm.poolUtf8("Lio/questdb/std/Decimal256;"))
            );
        }

        return Numbers.encodeLowHighInts(decimal128FieldIndex, decimal256FieldIndex);
    }

    /**
     * Common base class for {@link RecordSink} implementations created by
     * {@link RecordSinkFactory}, including bytecode-generated sinks. Tracks an
     * optional direct-column index that lets the keyed GROUP BY batched
     * dispatch path skip the sink and read the key directly from page-frame
     * memory.
     */
    public abstract static class BaseRecordSink implements RecordSink {
        private int directColumnIndex = -1;

        @Override
        public final int getDirectColumnIndex() {
            return directColumnIndex;
        }

        public final void setDirectColumnIndex(int directColumnIndex) {
            this.directColumnIndex = directColumnIndex;
        }
    }
}
