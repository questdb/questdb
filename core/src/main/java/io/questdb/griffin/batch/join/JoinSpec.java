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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.expr.NativeRun;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeJoins;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.NullKeyMatch;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * What a join step does, of which one side is the build: its rows are kept, by their keys if there are any, and the rows
 * of the other side, the probing one, look them up. A plan has one, or two when each execution chooses its build.
 * <p>
 * The columns of a joined row are those of the master followed by those of the slave, as both sides deliver them.
 */
public final class JoinSpec {
    /**
     * In {@code output}: tells whether the row has a master row. The rows without one are those of a slave that nothing
     * matched.
     */
    public static final int HAS_MASTER = -1;
    /**
     * In {@code output}: the number of the build row, see {@link BuildRowNumbers}, or no value where the kernel
     * numbers no rows.
     */
    public static final int ROW_NUMBER = -2;
    private final RecordMetadata build;
    private final int extension;
    private final boolean isCounting;
    private final boolean isMasterBuilt;
    private final boolean isOrdered;
    private final boolean isSummary;
    private final JoinKeyColumns keys;
    private final JoinKind kind;
    private final RecordMetadata master;
    private final int nativeKind;
    private final @Nullable NullKeyMatch nullKeyMatch;
    // tells what the numbers of the build rows lead to, or null when no GROUP BY can use them
    private final @Nullable BuildRowNumbers.Build numbered;
    // by key of the GROUP BY that groups by the numbers: its place among the columns that the kernel keeps
    private final IntList numberedColumns = new IntList();
    // by column of the output: the joined column, HAS_MASTER or ROW_NUMBER
    private final IntList output;
    private final int pairedColumn;
    private final @Nullable PairColumns pairs;
    // by column of the output: its place in the rows of the kernel, which has the columns of the probing side first,
    // HAS_MASTER or ROW_NUMBER
    private final IntList places;
    private final RecordMetadata probe;
    private final RecordMetadata slave;
    // the columns of the build that the kernel keeps, those of the output first, of which the last wait for the numbers
    private final IntList stored = new IntList();
    private final int storedOutputCount;
    private final int unnumberedCount;

    /**
     * {@code nullKeyMatch}: the rows that the residual reads that decides which rows have no match, or null when the
     * keys do. {@code pairs}: the pairs that the residual tests, or null without one. {@code output}: the joined column
     * of each column of the output, {@link #HAS_MASTER} or {@link #ROW_NUMBER}. {@code numbered}: the build for a GROUP
     * BY that may read its rows by their numbers, or null. {@code pairedColumn}: the BOOLEAN column of the master
     * without which a row has no match in a join without keys, or -1. {@code isSummary}: the residual compares one
     * column of the build, of which the least and the greatest value of each key tell the outcome. {@code isCounting}:
     * the consumer reads the number of the rows alone. {@code isOrdered}: the output keeps the order of the probing
     * rows.
     */
    public JoinSpec(
            JoinKind kind,
            @Nullable NullKeyMatch nullKeyMatch,
            boolean isMasterBuilt,
            RecordMetadata master,
            RecordMetadata slave,
            JoinKeyColumns keys,
            @Nullable PairColumns pairs,
            IntList output,
            @Nullable BuildRowNumbers.Build numbered,
            int pairedColumn,
            boolean isSummary,
            boolean isCounting,
            boolean isOrdered
    ) {
        assert pairedColumn < 0 || !isMasterBuilt && keys.size() == 0;
        assert !isCounting || output.size() == 0 && pairs == null;
        assert !isOrdered || pairedColumn < 0;
        this.kind = kind;
        this.nullKeyMatch = nullKeyMatch;
        this.isMasterBuilt = isMasterBuilt;
        this.master = master;
        this.slave = slave;
        this.build = isMasterBuilt ? master : slave;
        this.probe = isMasterBuilt ? slave : master;
        this.keys = keys;
        this.pairs = pairs;
        this.output = output;
        this.numbered = numbered;
        this.pairedColumn = pairedColumn;
        this.isSummary = isSummary;
        this.isCounting = isCounting;
        this.isOrdered = isOrdered;
        this.nativeKind = nativeKind(kind, isMasterBuilt);
        this.extension = extension(nullKeyMatch, isMasterBuilt);
        final BuildRowNumbers.Side side = numbered != null ? numbered.getSide(isMasterBuilt) : null;
        if (side != null) {
            for (int i = 0, n = output.size(); i < n; i++) {
                final int column = output.getQuick(i);
                if (column >= 0 && isBuildColumn(column) && !side.isUnread(sideColumn(column))) {
                    store(sideColumn(column));
                }
            }
        }
        final int readCount = stored.size();
        this.places = new IntList(output.size());
        for (int i = 0, n = output.size(); i < n; i++) {
            final int column = output.getQuick(i);
            if (column < 0) {
                places.add(column);
            } else {
                places.add(isBuildColumn(column) ? probe.getColumnCount() + store(sideColumn(column)) : sideColumn(column));
            }
        }
        this.storedOutputCount = stored.size();
        this.unnumberedCount = side != null ? readCount : storedOutputCount;
        for (int i = 0, n = pairs != null ? pairs.getColumnCount() : 0; i < n; i++) {
            if (isBuildColumn(pairs.getColumn(i))) {
                store(sideColumn(pairs.getColumn(i)));
            }
        }
        for (int i = 0, n = side != null ? side.getKeyColumns().size() : 0; i < n; i++) {
            numberedColumns.add(store(side.getKeyColumns().getQuick(i)));
        }
    }

    private static int extension(@Nullable NullKeyMatch match, boolean isMasterBuilt) {
        return match == null ? NativeJoins.EXTENSION_BY_KEYS : switch (match) {
            case PER_MASTER_ROW -> isMasterBuilt ? NativeJoins.EXTENSION_BY_BUILD : NativeJoins.EXTENSION_BY_PROBE;
            case PER_PAIR -> NativeJoins.EXTENSION_BY_BOTH;
            case PER_SLAVE_ROW -> isMasterBuilt ? NativeJoins.EXTENSION_BY_PROBE : NativeJoins.EXTENSION_BY_BUILD;
        };
    }

    private static int nativeKind(JoinKind kind, boolean isMasterBuilt) {
        return switch (kind) {
            case CROSS, INNER, OUTER_CROSS -> NativeJoins.KIND_INNER;
            case LEFT_OUTER, OUTER_LEFT -> isMasterBuilt ? NativeJoins.KIND_RIGHT : NativeJoins.KIND_LEFT;
            case RIGHT_OUTER -> isMasterBuilt ? NativeJoins.KIND_LEFT : NativeJoins.KIND_RIGHT;
            case FULL_OUTER -> NativeJoins.KIND_FULL;
            case SEMI -> isMasterBuilt ? NativeJoins.KIND_BUILD_SEMI : NativeJoins.KIND_SEMI;
            case ANTI -> isMasterBuilt ? NativeJoins.KIND_BUILD_ANTI : NativeJoins.KIND_ANTI;
            case ASOF, LT, SPLICE, UNNEST -> throw new IllegalArgumentException(kind.name());
        };
    }

    /**
     * Whether the build has the joined column {@code joinedColumn}.
     */
    boolean isBuildColumn(int joinedColumn) {
        return isMasterBuilt == joinedColumn < master.getColumnCount();
    }

    /**
     * The place in its side of a joined column.
     */
    int sideColumn(int joinedColumn) {
        return joinedColumn < master.getColumnCount() ? joinedColumn : joinedColumn - master.getColumnCount();
    }

    /**
     * The place among the columns that the kernel keeps of column {@code column} of the build.
     */
    private int store(int column) {
        final int index = stored.indexOf(column, 0, stored.size());
        if (index >= 0) {
            return index;
        }
        stored.add(column);
        return stored.size() - 1;
    }

    /**
     * Makes the specification for the kernel, which the caller destroys, see {@link NativeJoins#destroySpec}.
     */
    long createNative() {
        final int keyCount = keys.size();
        final int pairColumnCount = pairs != null ? pairs.getColumnCount() : 0;
        final long keysOffset = NativeJoins.SPEC_SIZE;
        final long storedOffset = keysOffset + keys.byteSize();
        final long residualOffset = storedOffset + NativeColumns.columnsSize(stored.size());
        final long outputOffset = residualOffset + (long) pairColumnCount * NativeJoins.PAIR_COLUMN_SIZE;
        final long size = outputOffset + (long) storedOutputCount * Integer.BYTES;
        final long address = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        try {
            keys.write(address + keysOffset, isMasterBuilt);
            NativeColumns.putValueColumns(address + storedOffset, build, stored);
            int summaryColumn = -1;
            for (int i = 0; i < pairColumnCount; i++) {
                final int joinedColumn = pairs.getColumn(i);
                final boolean isBuild = isBuildColumn(joinedColumn);
                final int column = isBuild ? store(sideColumn(joinedColumn)) : sideColumn(joinedColumn);
                final long pairColumn = address + residualOffset + (long) i * NativeJoins.PAIR_COLUMN_SIZE;
                Unsafe.putInt(pairColumn + NativeJoins.PAIR_COLUMN_IS_BUILD_OFFSET, isBuild ? 1 : 0);
                Unsafe.putInt(pairColumn + NativeJoins.PAIR_COLUMN_INDEX_OFFSET, column);
                summaryColumn = isBuild ? column : summaryColumn;
            }
            for (int i = 0; i < storedOutputCount; i++) {
                Unsafe.putInt(address + outputOffset + (long) i * Integer.BYTES, i);
            }
            Unsafe.putInt(address + NativeJoins.SPEC_KIND_OFFSET, nativeKind);
            Unsafe.putInt(address + NativeJoins.SPEC_EXTENSION_OFFSET, extension);
            Unsafe.putInt(address + NativeJoins.SPEC_IS_MARKED_OFFSET, 0);
            Unsafe.putInt(address + NativeJoins.SPEC_IS_COUNTING_OFFSET, isCounting ? 1 : 0);
            Unsafe.putLong(address + NativeJoins.SPEC_KEYS_OFFSET, address + keysOffset);
            Unsafe.putLong(address + NativeJoins.SPEC_KEY_COUNT_OFFSET, keyCount);
            Unsafe.putLong(address + NativeJoins.SPEC_STORED_OFFSET, address + storedOffset);
            Unsafe.putLong(address + NativeJoins.SPEC_STORED_COUNT_OFFSET, stored.size());
            Unsafe.putLong(address + NativeJoins.SPEC_OUTPUT_OFFSET, address + outputOffset);
            Unsafe.putLong(address + NativeJoins.SPEC_OUTPUT_COUNT_OFFSET, isNumbered() ? unnumberedCount : storedOutputCount);
            Unsafe.putLong(address + NativeJoins.SPEC_RESIDUAL_OFFSET, address + residualOffset);
            Unsafe.putLong(address + NativeJoins.SPEC_RESIDUAL_COUNT_OFFSET, pairs != null ? pairColumnCount : -1);
            Unsafe.putLong(address + NativeJoins.SPEC_PAIRED_OFFSET, pairedColumn);
            Unsafe.putLong(address + NativeJoins.SPEC_EXTREMES_OFFSET, isSummary ? summaryColumn : -1);
            Unsafe.putLong(address + NativeJoins.SPEC_IS_ORDERED_OFFSET, isOrdered && keyCount == 0 ? 1 : 0);
            Unsafe.putLong(address + NativeJoins.SPEC_DEFERRED_OFFSET, address + outputOffset + (long) unnumberedCount * Integer.BYTES);
            Unsafe.putLong(address + NativeJoins.SPEC_DEFERRED_COUNT_OFFSET, isNumbered() ? storedOutputCount - unnumberedCount : -1);
            Unsafe.putLong(address + NativeJoins.SPEC_NUMBERS_NEAR_KEYS_OFFSET, isNumbered() && !numbered.getSide(isMasterBuilt).isJoinKey() ? 1 : 0);
            return NativeJoins.createSpec(address, Unsafe.getNativeAllocator(MemoryTag.NATIVE_QUERY_PROGRAM));
        } finally {
            Unsafe.free(address, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * The rows of the build, as its side delivers them.
     */
    RecordMetadata getBuild() {
        return build;
    }

    public int getColumnCount() {
        return places.size();
    }

    int getExtension() {
        return extension;
    }

    @Nullable PairColumns getPairs() {
        return pairs;
    }

    /**
     * The place of column {@code index} of the output in the rows of the kernel, which has the columns of the probing side
     * first and those that it keeps of the build behind them, then the number of the build row. {@link #HAS_MASTER}, or
     * {@link #ROW_NUMBER} for a number that the kernel does not tell.
     */
    public int getPlace(int index) {
        final int place = places.getQuick(index);
        return place == ROW_NUMBER && isNumbered() ? probe.getColumnCount() + storedOutputCount : place;
    }

    /**
     * The rows of the probing side, as it delivers them.
     */
    public RecordMetadata getProbe() {
        return probe;
    }

    /**
     * The place in the probing side of column {@code index} of the output, or -1 for any other column.
     */
    public int getProbeColumn(int index) {
        final int place = places.getQuick(index);
        return place < probe.getColumnCount() ? Math.max(place, -1) : -1;
    }

    /**
     * The place in the build of column {@code index} of the output, or -1 for any other column.
     */
    int getBuildColumn(int index) {
        final int place = places.getQuick(index) - probe.getColumnCount();
        return place >= 0 ? stored.getQuick(place) : -1;
    }

    /**
     * By key of the GROUP BY that groups by the numbers of the build rows, its place among the columns that the kernel keeps,
     * see {@link NativeJoins#createNumberedReader}.
     */
    IntList getNumberedColumns() {
        return numberedColumns;
    }

    /**
     * The bytes that the kernel keeps of a row of the build besides those of its texts.
     */
    long getRowBytes() {
        // the key columns are kept once
        long bytes = 0;
        for (int i = 0, n = keys.size(); i < n; i++) {
            bytes += columnBytes(keys.getType(i));
        }
        for (int i = 0, n = stored.size(); i < n; i++) {
            bytes += columnBytes(build.getColumnType(stored.getQuick(i)));
        }
        return bytes;
    }

    /**
     * Whether the kernel keeps values of variable size of the build.
     */
    boolean hasTexts() {
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (ColumnType.isVarSize(keys.getType(i))) {
                return true;
            }
        }
        for (int i = 0, n = stored.size(); i < n; i++) {
            if (ColumnType.isVarSize(build.getColumnType(stored.getQuick(i)))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the output tells which rows have a master row, see {@link #HAS_MASTER}.
     */
    public boolean isMarking() {
        return output.contains(HAS_MASTER);
    }

    /**
     * Whether the join only counts its rows.
     */
    boolean isCounting() {
        return isCounting;
    }

    int getBuildKeyColumn(int index) {
        return isMasterBuilt ? keys.getLeftColumn(index) : keys.getRightColumn(index);
    }

    int getKeyCount() {
        return keys.size();
    }

    int getKeyType(int index) {
        return keys.getType(index);
    }

    public boolean isKeyed() {
        return keys.size() > 0;
    }

    boolean isMasterBuilt() {
        return isMasterBuilt;
    }

    /**
     * Whether the output has the numbers of the build rows, where each key has one.
     */
    boolean isNumbered() {
        return numberedColumns.size() > 0 && numbered.isTaken();
    }

    /**
     * Whether the join returns nothing while its build has no row.
     */
    boolean needsBuildRows() {
        return pairedColumn < 0 && switch (nativeKind) {
            case NativeJoins.KIND_LEFT, NativeJoins.KIND_FULL, NativeJoins.KIND_ANTI -> false;
            default -> true;
        };
    }

    /**
     * Whether each pair of a master and a slave row is a row of the output, so that the rows of the sides tell their
     * number.
     */
    public boolean isCartesian() {
        return keys.size() == 0 && pairs == null && pairedColumn < 0 && !kind.isFiltering();
    }

    /**
     * Whether unmatched probe rows synthesize NULL in build columns.
     */
    boolean isBuildNullExtended() {
        return keepsProbeRows() || pairedColumn >= 0;
    }

    /**
     * Whether unmatched build rows synthesize NULL in probing columns.
     */
    boolean isProbeNullExtended() {
        return nativeKind == NativeJoins.KIND_RIGHT || nativeKind == NativeJoins.KIND_FULL;
    }

    /**
     * Whether the output has each row of the probing side.
     */
    boolean keepsProbeRows() {
        return nativeKind == NativeJoins.KIND_LEFT || nativeKind == NativeJoins.KIND_FULL;
    }

    /**
     * Adds the symbol tables of the columns of the output that come from {@code build} to {@code symbols}, null for any
     * other column.
     */
    void openSymbols(SymbolTableSource build, ObjList<SymbolTable> symbols) {
        final boolean isBuildNullExtended = isBuildNullExtended();
        for (int i = 0, n = places.size(); i < n; i++) {
            final int column = getBuildColumn(i);
            final SymbolTable table = column >= 0 && ColumnType.isSymbol(this.build.getColumnType(column)) ? build.newSymbolTable(column) : null;
            symbols.add(isBuildNullExtended ? NullIncludingSymbolTable.wrapOwned(table) : table);
        }
    }

    /**
     * Makes the rows of {@code output} those that the kernel wrote to {@code rows}, for rows of {@code input}, or for rows
     * of {@code build} alone when that is null. {@code symbols}: see {@link #openSymbols}. {@code one}: the address of a
     * byte 1.
     */
    void publish(@Nullable BatchView input, NativeOutputs rows, JoinBuild build, ObjList<SymbolTable> symbols, long one, BatchView output) {
        final long batch = rows.getAddress();
        final int rowCount = NativeRowBatch.rowCount(batch);
        output.setRowCount(rowCount);
        if (rowCount == 0) {
            // the kernel describes no columns
            return;
        }
        final int probeCount = probe.getColumnCount();
        // the readers return the columns of the build alone, and the ids of probing rows come behind their columns
        final int shift = input == null ? -probeCount : input.hasRowIds() ? 1 : 0;
        for (int i = 0, n = places.size(); i < n; i++) {
            final int place = getPlace(i);
            final ColumnView column = output.getColumn(i);
            if (place == ROW_NUMBER) {
                column.ofAbsent();
            } else if (place == HAS_MASTER) {
                if (input != null) {
                    column.of(ColumnView.LAYOUT_FIXED, one, Byte.BYTES, 0, 0, null);
                    column.markLasting();
                    column.mapConstant();
                } else {
                    // reads false
                    column.ofAbsent();
                }
            } else if (place >= probeCount) {
                column.ofDescriptor(NativeRowBatch.column(batch, place + shift), rows.allocation, symbols.getQuick(i));
                if (place < probeCount + storedOutputCount) {
                    build.publishRecords(getBuildColumn(i), column);
                }
            } else if (input != null) {
                column.ofPicked(input.getColumn(place), input.getRowCount(), NativeRowBatch.column(batch, place), rows.allocation);
            } else {
                column.ofAbsent();
            }
        }
        if (shift > 0) {
            output.pickRowIds(input, NativeRowBatch.column(batch, probeCount), rows.allocation);
        } else {
            output.clearRowIds();
        }
    }

    /**
     * Tells {@code run} the columns of the probing side whose values the kernel reads.
     */
    public void readProbe(NativeRun run) {
        for (int i = 0, n = keys.size(); i < n; i++) {
            final int column = isMasterBuilt ? keys.getRightColumn(i) : keys.getLeftColumn(i);
            run.read(column, probe.getColumnType(column));
        }
        for (int i = 0, n = pairs != null ? pairs.getColumnCount() : 0; i < n; i++) {
            if (!isBuildColumn(pairs.getColumn(i))) {
                final int column = sideColumn(pairs.getColumn(i));
                run.read(column, probe.getColumnType(column));
            }
        }
        if (pairedColumn >= 0) {
            run.read(pairedColumn, ColumnType.BOOLEAN);
        }
    }

    /**
     * Whether the output has rows of the build by themselves, once every probing row is read.
     */
    boolean returnsBuildRows() {
        return switch (nativeKind) {
            case NativeJoins.KIND_RIGHT, NativeJoins.KIND_FULL, NativeJoins.KIND_BUILD_SEMI,
                 NativeJoins.KIND_BUILD_ANTI -> true;
            default -> false;
        };
    }

    /**
     * Whether the output has some of the probing rows, each of them once.
     */
    boolean returnsSomeProbeRows() {
        return nativeKind == NativeJoins.KIND_SEMI || nativeKind == NativeJoins.KIND_ANTI;
    }

    /**
     * The same join with the other side as its build.
     */
    public JoinSpec reversed() {
        return new JoinSpec(kind, nullKeyMatch, !isMasterBuilt, master, slave, keys, pairs, output, numbered, pairedColumn, isSummary, isCounting, isOrdered);
    }

    private static int columnBytes(int type) {
        // the kernel keeps the text of a column of varying sizes beside a view of 16 bytes
        return ColumnType.isFixedSize(type) || ColumnType.isSymbol(type) ? ColumnType.sizeOf(type) : 2 * Long.BYTES;
    }
}
