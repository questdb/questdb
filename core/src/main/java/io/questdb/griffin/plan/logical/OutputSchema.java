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

package io.questdb.griffin.plan.logical;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.std.Chars;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.Objects;

/**
 * Compilation-owned column descriptions aligned with stable logical IDs.
 * Names, qualifiers and nested schemas are borrowed immutable descriptions for this compilation;
 * copying or clearing a schema does not mutate them. Executable factories must export
 * independently owned metadata and names before compilation storage is reused. A schema of a plan the compilation
 * detaches is frozen, see {@link #ownNames()}: every execution of the plan reads it, and nothing may change it.
 */
public final class OutputSchema implements Mutable {
    public static final int COLUMN_AMBIGUOUS = -2;
    /**
     * The most columns a schema keeps room for across {@link #clearAndTrim()}. It covers the widest tables QuestDB
     * users commonly keep, a few hundred columns, so their plans reuse the room statement after statement, while a
     * join chain, which grows one prefix schema per step, keeps room only in the steps up to this width. The cap is
     * fixed rather than following recent use, see {@link io.questdb.std.RetainedCapacity}: a pooled node can sit
     * unused for any number of statements, so a policy that shrinks a schema only when it clears again would keep
     * the room of one wide statement in every node that statement took.
     */
    public static final int MAX_RETAINED_CAPACITY = 512;
    private static final int VISIBLE = 1;
    private static final int SYMBOL_TABLE_STATIC = 2;
    private static final int NAME_PROTECTED = 4;
    private static final int ID_INDEX_MIN_COLUMNS = 64;
    private static final int INDEX_MIN_SCANS = 8;
    private static final int NAME_INDEX_MIN_COLUMNS = 16;
    private final IntList columnIds = new IntList();
    private final ObjList<OutputSchema> columnMetadata = new ObjList<>();
    private final ObjList<CharSequence> columnNames = new ObjList<>();
    private final ObjList<CharSequence> columnQualifiers = new ObjList<>();
    private final IntList columnTypes = new IntList();
    private final IntList columnFlags = new IntList();
    private final IntIntHashMap idIndexes = new IntIntHashMap();
    private final NameIndex nameIndex = new NameIndex(false);
    private int idIndexedCount;
    private int idScanCount;
    private boolean isFrozen;
    private int nameScopeHi;
    private int nameScopeLo;
    // created by the first qualified lookup that needs it, as most schemas never serve one
    private NameIndex qualifiedNameIndex;
    private int timestampIndex = -1;

    public OutputSchema add(int columnId, CharSequence name, int type, boolean isVisible) {
        return add(columnId, name, type, null, isVisible);
    }

    public OutputSchema add(int columnId, CharSequence name, int type, OutputSchema metadata, boolean isVisible) {
        return add(columnId, name, type, metadata, isVisible, null);
    }

    public OutputSchema add(int columnId, CharSequence name, int type, OutputSchema metadata, boolean isVisible, CharSequence qualifier) {
        checkMutable();
        if (columnId < 0) {
            throw new IllegalArgumentException("negative logical column ID");
        }
        Objects.requireNonNull(name, "name");
        final int count = getColumnCount();
        columnIds.checkCapacity(count + 1);
        columnMetadata.checkCapacity(count + 1);
        columnNames.checkCapacity(count + 1);
        columnQualifiers.checkCapacity(count + 1);
        columnTypes.checkCapacity(count + 1);
        columnFlags.checkCapacity(count + 1);
        columnIds.add(columnId);
        columnMetadata.add(metadata);
        columnNames.add(name);
        columnQualifiers.add(qualifier);
        columnTypes.add(type);
        columnFlags.add(isVisible ? VISIBLE : 0);
        return this;
    }

    /**
     * Appends column {@code index} of {@code source} under {@code columnId}, {@code name} and {@code isVisible},
     * with the source's type, nested schema, symbol-table capability and name protection, and no qualifier.
     */
    public void addColumnAs(OutputSchema source, int index, int columnId, CharSequence name, boolean isVisible) {
        addColumnAs(source, index, columnId, name, isVisible, null);
    }

    /**
     * Appends column {@code index} of {@code source} under {@code columnId}, {@code name}, {@code isVisible} and
     * {@code qualifier}, with the source's type, nested schema, symbol-table capability and name protection.
     */
    public void addColumnAs(OutputSchema source, int index, int columnId, CharSequence name, boolean isVisible, CharSequence qualifier) {
        add(columnId, name, source.getColumnType(index), source.getMetadata(index), isVisible, qualifier);
        columnFlags.setQuick(getColumnCount() - 1, source.columnFlags.getQuick(index) & ~VISIBLE | (isVisible ? VISIBLE : 0));
    }

    /**
     * Appends column {@code index} of {@code source} with every attribute: id, name, qualifier, type, nested
     * schema, visibility, symbol-table capability and name protection. The designated timestamp is not touched.
     */
    public void addColumnFrom(OutputSchema source, int index) {
        add(source.getColumnId(index), source.getColumnName(index), source.getColumnType(index), source.getMetadata(index),
                source.isVisible(index), source.getColumnQualifier(index));
        columnFlags.setQuick(getColumnCount() - 1, source.columnFlags.getQuick(index));
    }

    /**
     * Appends column {@code index} of {@code metadata} under {@code columnId}, visible, with its name, type,
     * nested fields and symbol-table capability.
     */
    public void addColumnFrom(RecordMetadata metadata, int index, int columnId) {
        final int type = metadata.getColumnType(index);
        OutputSchema fields = null;
        if (ColumnType.tagOf(type) == ColumnType.RECORD) {
            final RecordMetadata nested = metadata.getMetadata(index);
            if (nested != null) {
                fields = new OutputSchema();
                for (int i = 0, n = nested.getColumnCount(); i < n; i++) {
                    fields.addColumnFrom(nested, i, i);
                }
                fields.setTimestampIndex(nested.getTimestampIndex());
            }
        }
        add(columnId, metadata.getColumnName(index), type, fields, true);
        setSymbolTableStatic(getColumnCount() - 1, metadata.isSymbolTableStatic(index));
    }

    /**
     * Appends every column of {@code source} as {@link #addColumnFrom} does.
     */
    public void addColumnsFrom(OutputSchema source) {
        for (int i = 0, n = source.getColumnCount(); i < n; i++) {
            addColumnFrom(source, i);
        }
    }

    /**
     * Appends every column of {@code source} to a join scope: under {@code qualifier}, or under its own qualifier
     * when {@code qualifier} is null, and without name protection, which guards a projection's own alias only; a
     * join scope names its inputs' columns bare, so that the composed reference resolves. The other attributes are
     * kept as {@link #addColumnFrom} keeps them.
     */
    public void addColumnsFrom(OutputSchema source, CharSequence qualifier) {
        for (int i = 0, n = source.getColumnCount(); i < n; i++) {
            addColumnFrom(source, i);
            final int index = getColumnCount() - 1;
            columnFlags.setQuick(index, columnFlags.getQuick(index) & ~NAME_PROTECTED);
            if (qualifier != null) {
                columnQualifiers.setQuick(index, qualifier);
            }
        }
    }

    /**
     * Appends the column a window or aggregate {@code function} computes, of the type of the call and with the
     * static symbol table its function reports, see {@link FunctionExpression#isSymbolTableStatic}, as the factory
     * that computes the column reports it.
     */
    public void addFunctionColumn(int columnId, CharSequence name, FunctionExpression function, boolean isVisible) {
        add(columnId, name, function.getDataType(), isVisible);
        setSymbolTableStatic(getColumnCount() - 1, function.isSymbolTableStatic());
    }

    /**
     * Appends every column of {@code source} in source order: columns present in {@code previous} keep their previous
     * attributes, columns absent from {@code previous} are appended hidden, and each column takes its symbol-table
     * capability from {@code source}.
     */
    void addAlignedColumnsFrom(OutputSchema source, OutputSchema previous) {
        for (int i = 0, n = source.getColumnCount(); i < n; i++) {
            final int index = previous.getColumnIndexById(source.getColumnId(i));
            if (index < 0) {
                add(source.getColumnId(i), source.getColumnName(i), source.getColumnType(i),
                        source.getMetadata(i), false, source.getColumnQualifier(i));
            } else {
                addColumnFrom(previous, index);
            }
            setSymbolTableStatic(getColumnCount() - 1, source.isSymbolTableStatic(i));
        }
    }

    /**
     * Appends, hidden, every column of {@code source} the schema lacks, with its name, type, metadata and qualifier.
     */
    public void addMissingColumnsFrom(OutputSchema source) {
        for (int i = 0, n = source.getColumnCount(); i < n; i++) {
            if (getColumnIndexById(source.getColumnId(i)) < 0) {
                add(source.getColumnId(i), source.getColumnName(i), source.getColumnType(i), source.getMetadata(i), false,
                        source.getColumnQualifier(i));
                setSymbolTableStatic(getColumnCount() - 1, source.isSymbolTableStatic(i));
            }
        }
    }

    @Override
    public void clear() {
        checkMutable();
        columnIds.clear();
        truncate(columnMetadata, 0);
        truncate(columnNames, 0);
        truncate(columnQualifiers, 0);
        columnTypes.clear();
        columnFlags.clear();
        if (idIndexes.size() > 0) {
            idIndexes.clear();
        }
        idIndexedCount = 0;
        idScanCount = 0;
        nameIndex.clear();
        if (qualifiedNameIndex != null) {
            qualifiedNameIndex.clear();
        }
        nameScopeHi = 0;
        nameScopeLo = 0;
        timestampIndex = -1;
    }

    /**
     * Clears the schema for the pooled node that owns it to be reused, giving it back its initial capacity when it
     * grew past {@link #MAX_RETAINED_CAPACITY} columns, so that a pooled node does not keep the room one wide
     * statement needed.
     */
    public void clearAndTrim() {
        clearAndTrim(MAX_RETAINED_CAPACITY);
    }

    public void clearAndTrim(int maxRetainedCapacity) {
        checkMutable();
        if (columnIds.capacity() > maxRetainedCapacity) {
            columnIds.restoreInitialCapacity();
            columnMetadata.restoreInitialCapacity();
            columnNames.restoreInitialCapacity();
            columnQualifiers.restoreInitialCapacity();
            columnTypes.restoreInitialCapacity();
            columnFlags.restoreInitialCapacity();
            idIndexes.restoreInitialCapacity();
            nameIndex.restoreInitialCapacity();
            qualifiedNameIndex = null;
        }
        clear();
    }

    static void ownNames(ObjList<CharSequence> names) {
        for (int i = 0, n = names.size(); i < n; i++) {
            names.setQuick(i, Chars.toString(names.getQuick(i)));
        }
    }

    /**
     * Owns the names of the schema of a plan the compilation detaches, and freezes the schema: the lookup indexes a wide
     * schema builds as it is read are built now, so that concurrent readers change nothing, and every later change
     * fails.
     */
    void ownNames() {
        if (isFrozen) {
            return;
        }
        ownNames(columnNames);
        ownNames(columnQualifiers);
        for (int i = 0, n = columnMetadata.size(); i < n; i++) {
            final OutputSchema metadata = columnMetadata.getQuick(i);
            if (metadata != null) {
                final OutputSchema owned = new OutputSchema();
                owned.copyFrom(metadata);
                owned.ownNames();
                columnMetadata.setQuick(i, owned);
            }
        }
        if (columnIds.size() >= ID_INDEX_MIN_COLUMNS) {
            indexIds();
        }
        if (columnNames.size() >= NAME_INDEX_MIN_COLUMNS) {
            nameIndex.extend();
            qualifiedNameIndex().extend();
        }
        isFrozen = true;
    }

    public void copyFrom(OutputSchema that) {
        checkMutable();
        if (that != this) {
            clear();
            columnIds.addAll(that.columnIds);
            columnMetadata.addAll(that.columnMetadata);
            columnNames.addAll(that.columnNames);
            columnQualifiers.addAll(that.columnQualifiers);
            columnTypes.addAll(that.columnTypes);
            columnFlags.addAll(that.columnFlags);
            timestampIndex = that.timestampIndex;
        }
    }

    /**
     * Freezes a schema that no detached plan holds, such as one that a description of a batch plan builds for its
     * executions to read, as {@link #ownNames()} freezes the schemas of a detached plan.
     */
    public void freeze() {
        ownNames();
    }

    /**
     * Returns how many columns the schema holds before its storage grows.
     */
    @TestOnly
    public int getCapacity() {
        return columnIds.capacity();
    }

    public int getColumnCount() {
        return columnIds.size();
    }

    public int getColumnId(int index) {
        return columnIds.getQuick(index);
    }

    public int getColumnIndexById(int columnId) {
        if (!isIdIndexWorthwhile()) {
            return columnIds.indexOf(columnId, 0, columnIds.size());
        }
        indexIds();
        final int keyIndex = idIndexes.keyIndex(columnId);
        return keyIndex < 0 ? idIndexes.valueAt(keyIndex) : -1;
    }

    public int getColumnIndexQuiet(CharSequence name) {
        return getColumnIndexQuiet(name, 0, name.length());
    }

    public int getColumnIndexQuiet(CharSequence name, int lo, int hi) {
        if (nameIndex.isWorthwhile()) {
            int index = nameIndex.find(null, 0, 0, name, lo, hi);
            if (index > -1) {
                for (int previous = nameIndex.getPrevious(index); previous > -1; previous = nameIndex.getPrevious(previous)) {
                    index = previous;
                }
            }
            return index;
        }
        for (int i = 0, n = columnNames.size(); i < n; i++) {
            if (isReferenceable(i) && equalsIgnoreCase(columnNames.getQuick(i), name, lo, hi)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Resolves a visible source reference, returning -1 when absent or {@link #COLUMN_AMBIGUOUS}
     * when several columns of the same {@link #setNameScope name scope} rank match and no column of a higher rank
     * does. A null qualifier searches the whole current scope.
     * The ordinary name lookup above intentionally retains projection-alias precedence.
     */
    public int getColumnIndexQuiet(CharSequence qualifier, CharSequence name, int lo, int hi) {
        return getColumnIndexQuiet(qualifier, 0, qualifier == null ? 0 : qualifier.length(), name, lo, hi);
    }

    /**
     * Resolves a reference as {@link #getColumnIndexQuiet(CharSequence, CharSequence, int, int)} does, under the
     * qualifier that {@code qualifier[qualifierLo, qualifierHi)} spells.
     */
    public int getColumnIndexQuiet(CharSequence qualifier, int qualifierLo, int qualifierHi, CharSequence name, int lo, int hi) {
        int index = -1;
        int indexRank = Integer.MAX_VALUE;
        boolean isAmbiguous = false;
        final NameIndex names = qualifier == null ? nameIndex
                : columnNames.size() >= NAME_INDEX_MIN_COLUMNS ? qualifiedNameIndex() : null;
        if (names != null && names.isWorthwhile()) {
            // the chain leads from the last column of the name to the first
            for (int i = names.find(qualifier, qualifierLo, qualifierHi, name, lo, hi); i > -1 && !(isAmbiguous && indexRank == 0); i = names.getPrevious(i)) {
                final int rank = nameRank(i);
                if (rank < indexRank) {
                    index = i;
                    indexRank = rank;
                    isAmbiguous = false;
                } else if (rank == indexRank) {
                    isAmbiguous = true;
                }
            }
            return isAmbiguous ? COLUMN_AMBIGUOUS : index;
        }
        for (int i = 0, n = columnNames.size(); i < n && !(isAmbiguous && indexRank == 0); i++) {
            if (isReferenceable(i) && (qualifier == null || equalsIgnoreCase(columnQualifiers.getQuick(i), qualifier, qualifierLo, qualifierHi))
                    && equalsIgnoreCase(columnNames.getQuick(i), name, lo, hi)) {
                final int rank = nameRank(i);
                if (rank < indexRank) {
                    index = i;
                    indexRank = rank;
                    isAmbiguous = false;
                } else if (rank == indexRank) {
                    isAmbiguous = true;
                }
            }
        }
        return isAmbiguous ? COLUMN_AMBIGUOUS : index;
    }

    public CharSequence getColumnName(int index) {
        return columnNames.getQuick(index);
    }

    public CharSequence getColumnQualifier(int index) {
        return columnQualifiers.getQuick(index);
    }

    public int getColumnType(int index) {
        return columnTypes.getQuick(index);
    }

    @TestOnly
    public int getIdIndexSize() {
        return idIndexes.size();
    }

    public OutputSchema getMetadata(int index) {
        return columnMetadata.getQuick(index);
    }

    @TestOnly
    public int getNameSlotCount() {
        return nameIndex.slots.size();
    }

    public int getTimestampColumnId() {
        return timestampIndex < 0 ? -1 : getColumnId(timestampIndex);
    }

    public int getTimestampIndex() {
        return timestampIndex;
    }

    /**
     * Whether a column, visible or not, has the name in any case.
     */
    public boolean hasColumnName(CharSequence name) {
        for (int i = 0, n = columnNames.size(); i < n; i++) {
            if (Chars.equalsIgnoreCase(columnNames.getQuick(i), name)) {
                return true;
            }
        }
        return false;
    }

    public boolean hasColumnQualifier(CharSequence qualifier) {
        for (int i = 0, n = columnQualifiers.size(); i < n; i++) {
            if (Chars.equalsIgnoreCaseNc(qualifier, columnQualifiers.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    public boolean hasColumnQualifiers() {
        for (int i = 0, n = columnQualifiers.size(); i < n; i++) {
            if (columnQualifiers.getQuick(i) != null) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether {@code that} has the schema's column count and types, in order.
     */
    public boolean hasColumnTypesOf(OutputSchema that) {
        if (that.getColumnCount() != getColumnCount()) {
            return false;
        }
        for (int i = 0, n = getColumnCount(); i < n; i++) {
            if (that.getColumnType(i) != getColumnType(i)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether {@code metadata} has the schema's column count and types, in order.
     */
    public boolean hasColumnTypesOf(RecordMetadata metadata) {
        if (metadata.getColumnCount() != getColumnCount()) {
            return false;
        }
        for (int i = 0, n = getColumnCount(); i < n; i++) {
            if (metadata.getColumnType(i) != getColumnType(i)) {
                return false;
            }
        }
        return true;
    }

    public boolean isNameProtected(int index) {
        return (columnFlags.getQuick(index) & NAME_PROTECTED) != 0;
    }

    public boolean isSymbolTableStatic(int index) {
        return (columnFlags.getQuick(index) & SYMBOL_TABLE_STATIC) != 0;
    }

    public boolean isVisible(int index) {
        return (columnFlags.getQuick(index) & VISIBLE) != 0;
    }

    /**
     * A compiler-protected name (dotted, or an operator token) that enclosing queries cannot reference.
     */
    public void protectName(int index) {
        checkMutable();
        invalidateNameIndex(index);
        columnFlags.setQuick(index, columnFlags.getQuick(index) | NAME_PROTECTED);
    }

    public void remove(int index) {
        checkMutable();
        invalidateIdIndex(index);
        invalidateNameIndex(index);
        columnIds.removeIndex(index);
        columnMetadata.remove(index);
        columnNames.remove(index);
        columnQualifiers.remove(index);
        columnTypes.removeIndex(index);
        columnFlags.removeIndex(index);
        if (timestampIndex == index) {
            timestampIndex = -1;
        } else if (timestampIndex > index) {
            timestampIndex--;
        }
    }

    /**
     * Keeps the columns at {@code indexes}, in that order, each with every attribute; the designated timestamp
     * stays designated when it is kept, else the schema designates none. Keeping every column in its place changes
     * nothing.
     */
    public void retain(IntList indexes) {
        checkMutable();
        final int count = getColumnCount();
        final int n = indexes.size();
        if (n == count) {
            int i = 0;
            while (i < n && indexes.getQuick(i) == i) {
                i++;
            }
            if (i == n) {
                return;
            }
        }
        final int timestampId = getTimestampColumnId();
        for (int i = 0; i < n; i++) {
            addColumnFrom(this, indexes.getQuick(i));
        }
        for (int i = 0; i < n; i++) {
            columnIds.setQuick(i, columnIds.getQuick(count + i));
            columnMetadata.setQuick(i, columnMetadata.getQuick(count + i));
            columnNames.setQuick(i, columnNames.getQuick(count + i));
            columnQualifiers.setQuick(i, columnQualifiers.getQuick(count + i));
            columnTypes.setQuick(i, columnTypes.getQuick(count + i));
            columnFlags.setQuick(i, columnFlags.getQuick(count + i));
        }
        columnIds.setPos(n);
        truncate(columnMetadata, n);
        truncate(columnNames, n);
        truncate(columnQualifiers, n);
        columnTypes.setPos(n);
        columnFlags.setPos(n);
        idIndexedCount = 0;
        invalidateNameIndex(-1);
        setTimestampColumnId(timestampId);
    }

    public void setColumnId(int index, int columnId) {
        checkMutable();
        if (columnId < 0) {
            throw new IllegalArgumentException("negative logical column ID");
        }
        invalidateIdIndex(index);
        columnIds.setQuick(index, columnId);
    }

    public void setColumnName(int index, CharSequence name, CharSequence qualifier) {
        checkMutable();
        invalidateNameIndex(index);
        columnNames.setQuick(index, name);
        columnQualifiers.setQuick(index, qualifier);
    }

    public void setColumnType(int index, int type) {
        checkMutable();
        columnTypes.setQuick(index, type);
    }

    /**
     * Ranks the columns for {@link #getColumnIndexQuiet(CharSequence, CharSequence, int, int)}: the columns from
     * {@code lo} to {@code hi} hide the other columns that share their names, and the columns before {@code lo} hide
     * the columns from {@code hi} on, as an ON clause sees the inputs of its comma group, then the inputs before the
     * group, then the later inputs; an {@code hi} of 0 gives every column the same standing.
     */
    public void setNameScope(int lo, int hi) {
        assert lo <= hi;
        nameScopeLo = lo;
        nameScopeHi = hi;
    }

    public void setSymbolTableStatic(int index, boolean isStatic) {
        checkMutable();
        final int flags = columnFlags.getQuick(index);
        columnFlags.setQuick(index, isStatic ? flags | SYMBOL_TABLE_STATIC : flags & ~SYMBOL_TABLE_STATIC);
    }

    /**
     * Designates the column with the id, or none when the schema does not list it.
     */
    public void setTimestampColumnId(int columnId) {
        checkMutable();
        timestampIndex = getColumnIndexById(columnId);
    }

    public void setTimestampIndex(int index) {
        checkMutable();
        if (index < -1 || index >= getColumnCount()) {
            throw new IndexOutOfBoundsException("timestamp column index: " + index);
        }
        timestampIndex = index;
    }

    /**
     * Makes every column visible.
     */
    public void showColumns() {
        for (int i = 0, n = getColumnCount(); i < n; i++) {
            columnFlags.setQuick(i, columnFlags.getQuick(i) | VISIBLE);
        }
        invalidateNameIndex(0);
    }

    private static boolean equalsIgnoreCase(@Nullable CharSequence text, CharSequence token, int lo, int hi) {
        return text != null && text.length() == hi - lo && Chars.equalsIgnoreCase(text, token, lo, hi);
    }

    private static void truncate(ObjList<?> list, int size) {
        list.set(size, list.size(), null);
        list.setPos(size);
    }

    private void checkMutable() {
        if (isFrozen) {
            throw new IllegalStateException("output schema of a detached plan is frozen");
        }
    }

    /**
     * Extends the id index over the columns appended since the last lookup, rebuilding it after an invalidation;
     * an id keeps its first index.
     */
    private void indexIds() {
        final int count = columnIds.size();
        if (idIndexedCount == count) {
            return;
        }
        if (idIndexedCount == 0) {
            idIndexes.clear();
        }
        for (int i = idIndexedCount; i < count; i++) {
            final int keyIndex = idIndexes.keyIndex(columnIds.getQuick(i));
            if (keyIndex >= 0) {
                idIndexes.putAt(keyIndex, columnIds.getQuick(i), i);
            }
        }
        idIndexedCount = count;
    }

    private void invalidateIdIndex(int index) {
        if (index < idIndexedCount) {
            idIndexedCount = 0;
        }
    }

    private void invalidateNameIndex(int index) {
        nameIndex.invalidate(index);
        if (qualifiedNameIndex != null) {
            qualifiedNameIndex.invalidate(index);
        }
    }

    /**
     * Whether a lookup should use the id index: the schema is wide, and the index is built or the schema has
     * already been scanned often enough to amortise building it.
     */
    private boolean isIdIndexWorthwhile() {
        return columnIds.size() >= ID_INDEX_MIN_COLUMNS && (idIndexedCount > 0 || ++idScanCount > INDEX_MIN_SCANS);
    }

    private boolean isReferenceable(int index) {
        return (columnFlags.getQuick(index) & (VISIBLE | NAME_PROTECTED)) == VISIBLE;
    }

    /**
     * The rank of the column in name lookups, 0 the highest, see {@link #setNameScope}.
     */
    private int nameRank(int index) {
        return index < nameScopeLo ? 1 : index < nameScopeHi || nameScopeHi == 0 ? 0 : 2;
    }

    private NameIndex qualifiedNameIndex() {
        if (qualifiedNameIndex == null) {
            qualifiedNameIndex = new NameIndex(true);
        }
        return qualifiedNameIndex;
    }

    /**
     * Finds the referenceable columns by name, or by qualifier and name, in any case. Every table of a join may have a
     * column of one name, so a qualified reference does not search the columns that share its name.
     */
    private final class NameIndex implements Mutable {
        private final boolean isQualified;
        // for each indexed column the one before it under the same key, or -1
        private final IntList previous = new IntList();
        private final IntList slots = new IntList();
        private int indexedCount;
        private int scanCount;

        private NameIndex(boolean isQualified) {
            this.isQualified = isQualified;
        }

        @Override
        public void clear() {
            previous.clear();
            slots.clear();
            indexedCount = 0;
            scanCount = 0;
        }

        /**
         * Extends the index over the columns appended since the last lookup, rebuilding it after an invalidation or
         * when it must grow.
         */
        private void extend() {
            final int count = columnNames.size();
            if (indexedCount == count) {
                return;
            }
            final int capacity = Numbers.ceilPow2(count * 2);
            if (indexedCount == 0 || slots.size() < capacity) {
                indexedCount = 0;
                slots.setAll(capacity, 0);
            }
            previous.setPos(count);
            for (int i = indexedCount; i < count; i++) {
                final CharSequence name = columnNames.getQuick(i);
                final CharSequence qualifier = isQualified ? columnQualifiers.getQuick(i) : null;
                if (isReferenceable(i) && (!isQualified || qualifier != null)) {
                    final int slot = findSlot(qualifier, 0, isQualified ? qualifier.length() : 0, name, 0, name.length());
                    previous.setQuick(i, slots.getQuick(slot) - 1);
                    slots.setQuick(slot, i + 1);
                }
            }
            indexedCount = count;
        }

        /**
         * Returns the last referenceable column of the name, or -1; the earlier ones chain through
         * {@link #getPrevious}.
         */
        private int find(CharSequence qualifier, int qualifierLo, int qualifierHi, CharSequence name, int lo, int hi) {
            extend();
            return slots.getQuick(findSlot(qualifier, qualifierLo, qualifierHi, name, lo, hi)) - 1;
        }

        private int findSlot(CharSequence qualifier, int qualifierLo, int qualifierHi, CharSequence name, int lo, int hi) {
            final int mask = slots.size() - 1;
            int hash = Chars.lowerCaseHashCode(name, lo, hi);
            if (isQualified) {
                hash = 31 * hash + Chars.lowerCaseHashCode(qualifier, qualifierLo, qualifierHi);
            }
            int slot = hash & mask;
            int indexed;
            while ((indexed = slots.getQuick(slot)) != 0
                    && !(equalsIgnoreCase(columnNames.getQuick(indexed - 1), name, lo, hi)
                    && (!isQualified || equalsIgnoreCase(columnQualifiers.getQuick(indexed - 1), qualifier, qualifierLo, qualifierHi)))) {
                slot = (slot + 1) & mask;
            }
            return slot;
        }

        private int getPrevious(int index) {
            return previous.getQuick(index);
        }

        private void invalidate(int index) {
            if (index < indexedCount) {
                indexedCount = 0;
            }
        }

        /**
         * Whether a lookup should use the index: the schema is wide, and the index is built or the schema has already
         * been scanned often enough to amortise building it.
         */
        private boolean isWorthwhile() {
            return columnNames.size() >= NAME_INDEX_MIN_COLUMNS && (indexedCount > 0 || ++scanCount > INDEX_MIN_SCANS);
        }

        private void restoreInitialCapacity() {
            previous.restoreInitialCapacity();
            slots.restoreInitialCapacity();
        }
    }
}
