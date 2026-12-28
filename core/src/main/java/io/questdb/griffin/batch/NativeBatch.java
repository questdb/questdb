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

package io.questdb.griffin.batch;

import io.questdb.griffin.batch.expr.NativeDictionary;
import io.questdb.griffin.batch.expr.NativeExpressionLowering;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The batches of one input of an operator as the Rust kernels read them: a descriptor of each column, which points at
 * the storage and the mapping of the column in the batch, and the dictionaries of the SYMBOL columns. A kernel that keeps
 * rows copies them, and its output refers to the dictionaries by the keys of the input.
 */
public final class NativeBatch implements QuietCloseable {
    private static final IntHashSet NO_DICTIONARIES = new IntHashSet(0);
    // by column, null for a column whose texts the kernel does not read by the keys of a dictionary
    private final ObjList<NativeDictionary> dictionaries;
    // input column indices to describe, or null to describe all columns
    private final @Nullable IntList describedColumns;
    private final boolean hasLocators;
    // the descriptors, one more for the ids of the rows, and a byte for each column that tells whether its texts outlive
    // the batch
    private final KeptBlock description;
    private final RecordMetadata metadata;
    private final ColumnView rest = new ColumnView();
    // the symbol tables of the last batch that had one, by column
    private final ObjList<SymbolTable> symbols;
    // writes the rows of a batch whose reader computes them to the values, both null before the first such batch
    private @Nullable BatchCopier copier;
    private @Nullable MemoryTracker tracker;
    private @Nullable BatchView values;

    /**
     * The batches of rows of {@code metadata}. {@code memory}: that of the descriptions, which stay for the next execution
     * then, or null.
     */
    public NativeBatch(RecordMetadata metadata, @Nullable ExecutionMemory memory) {
        this(metadata, null, false, null, memory);
    }

    /**
     * {@code hasLocators}: another column follows those of the batch, a LONG that holds the locator of each row, see
     * {@link RetainedRows}. It has no values for a batch whose rows have no ids.
     */
    public NativeBatch(RecordMetadata metadata, boolean hasLocators, @Nullable ExecutionMemory memory) {
        this(metadata, null, hasLocators, null, memory);
    }

    /**
     * {@code dictionaryColumns}: the SYMBOL columns whose dictionaries the kernel reads, or null for every one.
     */
    public NativeBatch(RecordMetadata metadata, @Nullable IntHashSet dictionaryColumns, @Nullable ExecutionMemory memory) {
        this(metadata, dictionaryColumns, false, null, memory);
    }

    /**
     * Like {@link #NativeBatch(RecordMetadata, ExecutionMemory)}, but describes only the input columns listed in
     * {@code describedColumns} (with no symbol dictionaries), skipping untouched pass-through columns.
     */
    public NativeBatch(RecordMetadata metadata, IntList describedColumns, @Nullable ExecutionMemory memory) {
        this(metadata, NO_DICTIONARIES, false, describedColumns, memory);
    }

    private NativeBatch(RecordMetadata metadata, @Nullable IntHashSet dictionaryColumns, boolean hasLocators,
                        @Nullable IntList describedColumns, @Nullable ExecutionMemory memory) {
        this.description = new KeptBlock(memory);
        this.describedColumns = describedColumns;
        this.hasLocators = hasLocators;
        final int columnCount = metadata.getColumnCount();
        this.metadata = metadata;
        this.dictionaries = new ObjList<>(columnCount);
        this.symbols = new ObjList<>(columnCount);
        for (int i = 0; i < columnCount; i++) {
            final boolean hasDictionary = ColumnType.isSymbol(metadata.getColumnType(i)) && (dictionaryColumns == null || dictionaryColumns.contains(i));
            dictionaries.add(hasDictionary ? new NativeDictionary(memory) : null);
            symbols.add(null);
        }
    }

    @Override
    public void close() {
        description.destroy();
        Misc.free(values);
        Misc.freeObjListAndKeepObjects(dictionaries);
    }

    /**
     * Describes the rows of {@code batch} from {@code rowLo} on, and returns the address of the descriptors, which stay
     * until the next call.
     */
    public long describe(BatchView batch, int rowLo) {
        batch = materialize(batch);
        final long descriptors = descriptors();
        if (describedColumns != null) {
            for (int k = 0, n = describedColumns.size(); k < n; k++) {
                final int i = describedColumns.getQuick(k);
                final ColumnView column = batch.getColumn(i);
                final long descriptor = descriptors + (long) i * NativeExpressions.COLUMN_DESC_SIZE;
                rest.copyFrom(column, rowLo);
                rest.describe(descriptor, NativeExpressionLowering.valueType(metadata.getColumnType(i)));
            }
            return descriptors;
        }
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            final ColumnView column = batch.getColumn(i);
            final long descriptor = descriptors + (long) i * NativeExpressions.COLUMN_DESC_SIZE;
            rest.copyFrom(column, rowLo);
            final int type = metadata.getColumnType(i);
            rest.describe(descriptor, NativeExpressionLowering.valueType(type));
            final NativeDictionary dictionary = dictionaries.getQuick(i);
            if (dictionary != null && column.getSymbolTable() != null) {
                symbols.setQuick(i, column.getSymbolTable());
                Unsafe.putLong(descriptor + NativeExpressions.COLUMN_DESC_SYMBOLS_OFFSET, dictionary.describe(column, tracker));
            }
        }
        if (hasLocators) {
            describeLocators(batch, rowLo);
        }
        return descriptors;
    }

    /**
     * Describes the ids of the rows that {@link #describe} describes as one more column, behind the others, and returns the
     * address of its descriptor.
     */
    public long describeRowIds(BatchView batch, int rowLo) {
        final long descriptor = descriptors() + (long) metadata.getColumnCount() * NativeExpressions.COLUMN_DESC_SIZE;
        rest.copyFrom(batch.getRowIds(), rowLo);
        rest.describe(descriptor, ColumnType.LONG);
        // Mark row-id descriptors with ROW_ID layout so Rust RowBatch::select preserves their mapping
        // instead of clearing index/identity fields as it does for value-less ABSENT data columns.
        Unsafe.putInt(descriptor + NativeExpressions.COLUMN_DESC_LAYOUT_OFFSET, NativeExpressions.COLUMN_LAYOUT_ROW_ID);
        return descriptor;
    }

    /**
     * Describes the rows of {@code batch} for a kernel that keeps them: the texts of the columns that {@link #getLasting}
     * tells stay where they are, and {@code records} keeps the values of the RECORD columns, or is null when the batch has
     * none, see {@link KeptRecords#append}. {@code retainsPages}: see {@link BatchSource#retainsNativePages}.
     */
    public long describeKept(BatchView batch, boolean retainsPages, @Nullable KeptRecords records) {
        if (retainsPages) {
            findLasting(batch);
        }
        batch = materialize(batch);
        final long descriptors = describe(batch, 0);
        if (records != null) {
            records.append(batch, descriptors);
        }
        return descriptors;
    }

    /**
     * Has the descriptions of the dictionaries, which those of the last batches point at, tell every key that the batches
     * brought, see {@link #getDictionary}.
     */
    public void describeDictionaries() {
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            getDictionary(i);
        }
    }

    /**
     * Has {@link #getLasting} tell which columns of {@code batch} read pages of a table, whose source keeps them mapped until
     * it is released, see {@link BatchSource#retainsNativePages}, and whose owner keeps them for batches that outlive the
     * source.
     */
    public void findLasting(BatchView batch) {
        final long lasting = getLasting();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            final ColumnView column = batch.getColumn(i);
            // the values of a deferred projection go to a batch of our own
            final boolean isLasting = batch.deferredProjection == null && column.isNativePage() && column.getDataOwner() != null;
            Unsafe.putByte(lasting + i, (byte) (isLasting ? 1 : 0));
        }
    }

    public int getColumnCount() {
        return metadata.getColumnCount() + (hasLocators ? 1 : 0);
    }

    /**
     * The address of the description of the dictionary of a SYMBOL column, with every key that the batches brought, or 0
     * when no batch had one, as its values are all NULL, and for the locators. It lasts until the next call or batch.
     */
    public long getDictionary(int column) {
        final SymbolTable table = symbols.getQuiet(column);
        return table != null ? dictionaries.getQuick(column).describeAll(table, tracker) : 0;
    }

    /**
     * The address of the last written dictionary description for {@code column}, or 0 when none was written.
     */
    public long getDictionaryAddress(int column) {
        final NativeDictionary dictionary = dictionaries.getQuiet(column);
        return dictionary != null ? dictionary.getAddress() : 0;
    }

    /**
     * The symbol table of the last batch that had one for {@code column}, or null.
     */
    public @Nullable SymbolTable getSymbolTable(int column) {
        return symbols.getQuiet(column);
    }

    /**
     * The address of a byte for each column: 0, as the texts of a batch may go with it, unless {@link #findLasting} found
     * that they stay.
     */
    public long getLasting() {
        return descriptors() + (long) (metadata.getColumnCount() + 1) * NativeExpressions.COLUMN_DESC_SIZE;
    }

    /**
     * The tracker of the open execution, if any.
     */
    public @Nullable MemoryTracker getMemoryTracker() {
        return tracker;
    }

    /**
     * The batch with its values in its columns: itself, or a copy, which lasts until the next call, of one whose reader
     * computes them.
     */
    public BatchView materialize(BatchView batch) {
        if (batch.deferredProjection == null) {
            return batch;
        }
        if (values == null) {
            copier = BatchCopier.forExecution(metadata);
            values = new BatchView(metadata.getColumnCount());
            values.open(tracker);
        }
        copier.clear(values);
        copier.append(batch, 0, batch.getRowCount(), values);
        return values;
    }

    public void open(@Nullable MemoryTracker tracker) {
        this.tracker = tracker;
        if (values != null) {
            values.open(tracker);
        }
    }

    public @Nullable Throwable release(@Nullable Throwable failure) {
        rest.ofAbsent();
        if (values != null) {
            failure = values.release(failure);
        }
        symbols.setAll(symbols.size(), null);
        failure = NativeDictionary.releaseAll(dictionaries, failure);
        description.release();
        if (description.getAddress() != 0) {
            // the next execution begins without a column that lasts
            Unsafe.setMemory(getLasting(), metadata.getColumnCount(), (byte) 0);
        }
        return failure;
    }

    private void describeLocators(BatchView batch, int rowLo) {
        if (batch.hasRowIds()) {
            final long descriptor = describeRowIds(batch, rowLo);
            Unsafe.putLong(descriptor + NativeExpressions.COLUMN_DESC_AUX_OFFSET, RetainedRows.locatorOffset(batch));
        } else {
            rest.ofAbsent();
            rest.describe(descriptors() + (long) metadata.getColumnCount() * NativeExpressions.COLUMN_DESC_SIZE, ColumnType.LONG);
        }
    }

    /**
     * The address of the descriptors, for which the first batch makes room.
     */
    private long descriptors() {
        return description.get((long) (metadata.getColumnCount() + 1) * (NativeExpressions.COLUMN_DESC_SIZE + 1), tracker);
    }
}
