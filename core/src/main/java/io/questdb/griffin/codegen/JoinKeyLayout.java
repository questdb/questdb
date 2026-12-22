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

package io.questdb.griffin.codegen;

import io.questdb.ParanoiaState;
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.RecordSinkTemplate;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.engine.join.ChainedSymbolShortCircuit;
import io.questdb.griffin.engine.join.NoopSymbolShortCircuit;
import io.questdb.griffin.engine.join.StringToSymbolJoinKeyMapping;
import io.questdb.griffin.engine.join.SymbolJoinKeyMapping;
import io.questdb.griffin.engine.join.SymbolKeyMappingRecordCopier;
import io.questdb.griffin.engine.join.SymbolShortCircuit;
import io.questdb.griffin.engine.join.SymbolToSymbolJoinKeyMapping;
import io.questdb.griffin.engine.join.VarcharToSymbolJoinKeyMapping;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.BitSet;
import io.questdb.std.BoolList;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.function.IntPredicate;

import static io.questdb.cairo.ColumnType.*;

/**
 * The equality keys of a join: the key columns of both sides, how the join compares each pair, the map key types, and
 * the per-column conversions the key sinks apply so that both sides write every key with its map key type.
 */
public final class JoinKeyLayout implements Mutable {
    /**
     * Whether the join compares each key by translated symbol key, see {@link JoinKey#isSymbolKeyTranslated}, at the
     * position of its columns in {@link #masterIndexes} and {@link #slaveIndexes}.
     */
    final BoolList isSymbolKeyTranslated = new BoolList();
    final ArrayColumnTypes keyTypes;
    /**
     * The recorded mapping of each key, see {@link JoinKey#getMapping}, at the position of its columns in
     * {@link #masterIndexes} and {@link #slaveIndexes}.
     */
    final ObjList<JoinKey.Mapping> mappings = new ObjList<>();
    final ListColumnFilter masterColumns;
    final IntList masterIndexes;
    final ListColumnFilter slaveColumns;
    final IntList slaveIndexes;
    private final BitSet masterStringAsVarchar = new BitSet();
    private final BitSet masterSymbolAsString;
    private final IntList masterSymbolColumns;
    private final BitSet masterTimestampAsMixedKey = new BitSet();
    private final BitSet slaveStringAsVarchar = new BitSet();
    private final BitSet slaveSymbolAsString = new BitSet();
    private final IntList slaveSymbolColumns;
    private final BitSet slaveTimestampAsMixedKey = new BitSet();
    RecordSink masterSink;
    int[] masterSymbolKeys;
    RecordSink slaveSink;
    int[] slaveSymbolKeys;
    /**
     * The mapping the master key sink translates the single key by, see {@link #prepareKeySinks}; null when the sinks
     * write the keys themselves.
     */
    SymbolJoinKeyMapping symbolKeyMapping;

    JoinKeyLayout(IntList masterSymbolColumns, IntList slaveSymbolColumns) {
        this(new ListColumnFilter(), new ListColumnFilter(), new ArrayColumnTypes(), new IntList(), new IntList(), new BitSet(),
                masterSymbolColumns, slaveSymbolColumns);
    }

    JoinKeyLayout(
            ListColumnFilter slaveColumns,
            ListColumnFilter masterColumns,
            ArrayColumnTypes keyTypes,
            IntList masterIndexes,
            IntList slaveIndexes,
            BitSet masterSymbolAsString,
            IntList masterSymbolColumns,
            IntList slaveSymbolColumns
    ) {
        this.slaveColumns = slaveColumns;
        this.masterColumns = masterColumns;
        this.keyTypes = keyTypes;
        this.masterIndexes = masterIndexes;
        this.slaveIndexes = slaveIndexes;
        this.masterSymbolAsString = masterSymbolAsString;
        this.masterSymbolColumns = masterSymbolColumns;
        this.slaveSymbolColumns = slaveSymbolColumns;
    }

    /**
     * Lays out the keys of a join step that the join looks up, see {@link JoinKey#getLookupKeyIndex}, without converting
     * SYMBOL keys to INT.
     */
    public static JoinKeyLayout of(OutputSchema masterOutput, OutputSchema slaveOutput, ObjList<JoinKey> keys, RecordMetadata masterMetadata,
                                   RecordMetadata slaveMetadata, boolean isSelfJoin) {
        return of(masterOutput, slaveOutput, keys, masterMetadata, slaveMetadata, isSelfJoin, null);
    }

    public static JoinKeyLayout of(OutputSchema masterOutput, OutputSchema slaveOutput, ObjList<JoinKey> keys, RecordMetadata masterMetadata,
                                   RecordMetadata slaveMetadata, boolean isSelfJoin, @Nullable IntList slaveMapping) {
        final JoinKeyLayout layout = new JoinKeyLayout(new IntList(), new IntList());
        JoinFactoryGenerator.resolveKeys(masterOutput, slaveOutput, keys, layout);
        if (!isSelfJoin) {
            for (int i = 0, n = layout.mappings.size(); i < n; i++) {
                if (layout.mappings.getQuick(i) == JoinKey.Mapping.SHARED_SYMBOL_TABLE) {
                    layout.mappings.setQuick(i, JoinKey.Mapping.VALUE);
                }
            }
        }
        if (slaveMapping != null) {
            for (int i = 0, n = layout.slaveIndexes.size(); i < n; i++) {
                layout.slaveIndexes.setQuick(i, slaveMapping.getQuick(layout.slaveIndexes.getQuick(i)));
            }
        }
        layout.of(masterMetadata, slaveMetadata);
        return layout;
    }

    @Override
    public void clear() {
        keyTypes.clear();
        masterColumns.clear();
        slaveColumns.clear();
        clearKeys();
        masterStringAsVarchar.clear();
        masterSymbolAsString.clear();
        masterSymbolColumns.clear();
        masterTimestampAsMixedKey.clear();
        slaveStringAsVarchar.clear();
        slaveSymbolAsString.clear();
        slaveSymbolColumns.clear();
        slaveTimestampAsMixedKey.clear();
        clearSinks();
    }

    /**
     * The column of {@code metadata}, the master's or the slave's, that holds the single key in the key's own type, which
     * {@code isKeyType} accepts, or -1: its values are the bytes the record sink copies.
     */
    public int getSingleKeyColumn(RecordMetadata metadata, boolean master, IntPredicate isKeyType) {
        if (keyTypes.getColumnCount() == 1 && isKeyType.test(keyTypes.getColumnType(0))) {
            final int column = (master ? masterColumns : slaveColumns).getColumnIndexFactored(0);
            if (metadata.getColumnType(column) == keyTypes.getColumnType(0)) {
                return column;
            }
        }
        return -1;
    }

    public int getSingleLongKeyColumn(RecordMetadata metadata, boolean master) {
        if (keyTypes.getColumnCount() == 1 && keyTypes.getColumnType(0) == ColumnType.LONG) {
            final int column = (master ? masterColumns : slaveColumns).getColumnIndexFactored(0);
            if (metadata.getColumnType(column) == ColumnType.LONG) {
                return column;
            }
        }
        return -1;
    }

    public ArrayColumnTypes getKeyTypes() {
        return keyTypes;
    }

    private static JoinKey.Mapping slaveSymbolKeyMapping(int masterType) {
        return switch (masterType) {
            case ColumnType.SYMBOL -> JoinKey.Mapping.SYMBOL_TO_SYMBOL;
            case STRING -> JoinKey.Mapping.STRING_TO_SYMBOL;
            case VARCHAR, VARCHAR_SLICE -> JoinKey.Mapping.VARCHAR_TO_SYMBOL;
            default ->
                    throw new IllegalStateException("join key pairs a SYMBOL with a " + ColumnType.nameOf(masterType));
        };
    }
    private void alignSharedKeyTypes(RecordMetadata masterMetadata, RecordMetadata slaveMetadata) {
        boolean isChanged = true;
        while (isChanged) {
            isChanged = false;
            for (int k = 0, m = slaveColumns.getColumnCount(); k < m; k++) {
                final int columnIndexA = slaveColumns.getColumnIndexFactored(k);
                final int columnIndexB = masterColumns.getColumnIndexFactored(k);
                final int keyType = keyTypes.getColumnType(k);
                if (keyType == STRING || keyType == ColumnType.SYMBOL) {
                    if (slaveStringAsVarchar.get(columnIndexA) || masterStringAsVarchar.get(columnIndexB)) {
                        keyTypes.set(k, VARCHAR);
                        if (!isVarchar(slaveMetadata.getColumnType(columnIndexA))) {
                            slaveStringAsVarchar.set(columnIndexA);
                        }
                        if (!isVarchar(masterMetadata.getColumnType(columnIndexB))) {
                            masterStringAsVarchar.set(columnIndexB);
                        }
                        slaveSymbolAsString.set(columnIndexA);
                        masterSymbolAsString.set(columnIndexB);
                        isChanged = true;
                    } else if (keyType == ColumnType.SYMBOL
                            && (slaveSymbolAsString.get(columnIndexA) || masterSymbolAsString.get(columnIndexB))) {
                        keyTypes.set(k, STRING);
                        slaveSymbolAsString.set(columnIndexA);
                        masterSymbolAsString.set(columnIndexB);
                        isChanged = true;
                    }
                } else if (isTimestamp(keyType)
                        && slaveTimestampAsMixedKey.get(columnIndexA) != masterTimestampAsMixedKey.get(columnIndexB)) {
                    // the other pair of the marked column compares TIMESTAMP with TIMESTAMP_NS
                    keyTypes.set(k, TIMESTAMP);
                    slaveTimestampAsMixedKey.set(columnIndexA);
                    masterTimestampAsMixedKey.set(columnIndexB);
                    isChanged = true;
                }
            }
        }
    }

    private void clearSinks() {
        masterSink = null;
        masterSymbolKeys = null;
        slaveSink = null;
        slaveSymbolKeys = null;
        symbolKeyMapping = null;
    }

    /**
     * The mapping of the master column of the key at {@code index} of the layout onto the static symbol table of its
     * slave column, which the key records, see {@link JoinKey.Mapping#isSlaveSymbolKey}.
     */
    private SymbolJoinKeyMapping createMapping(CairoConfiguration configuration, int index) {
        final int masterIndex = masterColumns.getColumnIndexFactored(index);
        final int slaveIndex = slaveColumns.getColumnIndexFactored(index);
        return switch (mappings.getQuick(index)) {
            case SYMBOL_TO_SYMBOL -> new SymbolToSymbolJoinKeyMapping(configuration, masterIndex, slaveIndex);
            case STRING_TO_SYMBOL -> new StringToSymbolJoinKeyMapping(masterIndex, slaveIndex);
            case VARCHAR_TO_SYMBOL -> new VarcharToSymbolJoinKeyMapping(masterIndex, slaveIndex);
            case VALUE, SHARED_SYMBOL_TABLE -> throw new IllegalStateException("join key maps no slave symbol key");
        };
    }

    /**
     * The short circuit of the master rows whose value of a short-circuit key, see {@link #isShortCircuitKey}, no slave
     * row holds: the mapping of the one such key, the chain of the mappings of several, in key order, or none.
     */
    private SymbolShortCircuit createShortCircuit(CairoConfiguration configuration) {
        int mappedCount = 0;
        int mappedIndex = -1;
        for (int k = 0, n = mappings.size(); k < n; k++) {
            if (isShortCircuitKey(k)) {
                mappedCount++;
                mappedIndex = k;
            }
        }
        if (mappedCount < 2) {
            return mappedCount == 0 ? NoopSymbolShortCircuit.INSTANCE : createMapping(configuration, mappedIndex);
        }
        final SymbolJoinKeyMapping[] chain = new SymbolJoinKeyMapping[mappedCount];
        for (int k = 0, n = mappings.size(), i = 0; k < n; k++) {
            if (isShortCircuitKey(k)) {
                chain[i++] = createMapping(configuration, k);
            }
        }
        return new ChainedSymbolShortCircuit(chain);
    }

    /**
     * Whether a mapping of its own finds the master values of the key at {@code index} that no slave row holds: a key
     * that maps, see {@link JoinKey.Mapping#isSlaveSymbolKey}, unless the key sink translates its symbol keys, which
     * finds them as it writes the key, see {@link #convertSymbolKeysToInt}.
     */
    private boolean isShortCircuitKey(int index) {
        return mappings.getQuick(index).isSlaveSymbolKey() && !isSymbolKeyTranslated.get(index);
    }

    /**
     * Whether the key at {@code index} of the layout pairs two SYMBOL columns with static symbol tables that the key
     * sinks write as strings, as each key the join compares by translated symbol key must, see
     * {@link JoinKey#isSymbolKeyTranslated}.
     */
    private boolean isTranslatable(int index, RecordMetadata masterMetadata, RecordMetadata slaveMetadata) {
        final int masterIndex = masterColumns.getColumnIndexFactored(index);
        final int slaveIndex = slaveColumns.getColumnIndexFactored(index);
        return keyTypes.getColumnType(index) == STRING
                && masterMetadata.getColumnType(masterIndex) == ColumnType.SYMBOL
                && slaveMetadata.getColumnType(slaveIndex) == ColumnType.SYMBOL
                && masterMetadata.isSymbolTableStatic(masterIndex)
                && slaveMetadata.isSymbolTableStatic(slaveIndex)
                && masterSymbolAsString.get(masterIndex)
                && slaveSymbolAsString.get(slaveIndex);
    }

    /**
     * Creates the key sinks of the single key whose master value the mapping translates onto the static symbol table
     * of its slave column, so both sides write the slave's symbol key as an INT.
     */
    private void prepareSymbolMappingSinks(CairoConfiguration configuration, BytecodeAssembler asm, RecordMetadata slaveMetadata, SymbolJoinKeyMapping mapping) {
        slaveSymbolAsString.unset(slaveColumns.getColumnIndexFactored(0));
        keyTypes.clear();
        keyTypes.add(ColumnType.INT);
        masterSymbolKeys = null;
        slaveSymbolKeys = null;
        symbolKeyMapping = mapping;
        masterSink = new SymbolKeyMappingRecordCopier(mapping);
        slaveSink = createSlaveSink(configuration, asm, slaveMetadata);
    }

    /**
     * Whether the recorded mapping of each key agrees with the factories, see {@link JoinKey.Mapping}: a key whose
     * columns share a symbol table pairs two SYMBOL columns of a join that may share them, {@code isSymbolTableShareable},
     * and of a join that maps master values onto the static symbol tables of its slave, {@code isSlaveSymbolKeyMapped},
     * every other key maps exactly when its slave column is a SYMBOL with a static symbol table and its master column a
     * SYMBOL, STRING or VARCHAR.
     */
    boolean hasMappingsOf(RecordMetadata masterMetadata, RecordMetadata slaveMetadata, boolean isSymbolTableShareable, boolean isSlaveSymbolKeyMapped) {
        for (int k = 0, n = mappings.size(); k < n; k++) {
            final int masterType = masterMetadata.getColumnType(masterIndexes.getQuick(k));
            final int slaveIndex = slaveIndexes.getQuick(k);
            final int slaveType = slaveMetadata.getColumnType(slaveIndex);
            final JoinKey.Mapping mapping = mappings.getQuick(k);
            if (mapping == JoinKey.Mapping.SHARED_SYMBOL_TABLE) {
                if (!isSymbolTableShareable || masterType != ColumnType.SYMBOL || slaveType != ColumnType.SYMBOL) {
                    return false;
                }
            } else if (mapping != (isSlaveSymbolKeyMapped && slaveType == ColumnType.SYMBOL && slaveMetadata.isSymbolTableStatic(slaveIndex)
                    ? slaveSymbolKeyMapping(masterType) : JoinKey.Mapping.VALUE)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Drops the keys, so the layout lays out none.
     */
    void clearKeys() {
        masterIndexes.clear();
        slaveIndexes.clear();
        mappings.clear();
        isSymbolKeyTranslated.clear();
    }

    /**
     * Converts SYMBOL-SYMBOL join key pairs from string-based comparison to integer-based
     * comparison using SymbolTranslatingRecord. For each pair the plan records as translated,
     * see {@link JoinKey#isSymbolKeyTranslated}, which under {@link ParanoiaState#PLAN_PARANOIA_MODE}
     * must meet the facts of the factories, see {@link #isTranslatable}, this method:
     * <ul>
     *   <li>Unsets the symbol-as-string conversion of the master and the slave column</li>
     *   <li>Changes the keyTypes entry from STRING to INT</li>
     *   <li>Collects master/slave column indices into {@link #masterSymbolKeys} and {@link #slaveSymbolKeys},
     *   which stay null when no pair converts</li>
     * </ul>
     * Must be called before the key sinks are created.
     */
    void convertSymbolKeysToInt(RecordMetadata masterMetadata, RecordMetadata slaveMetadata) {
        masterSymbolColumns.clear();
        slaveSymbolColumns.clear();
        for (int k = 0, n = slaveColumns.getColumnCount(); k < n; k++) {
            if (isSymbolKeyTranslated.get(k)) {
                if (ParanoiaState.PLAN_PARANOIA_MODE && !isTranslatable(k, masterMetadata, slaveMetadata)) {
                    throw new AssertionError("planned symbol key translation differs from the factories");
                }
                keyTypes.set(k, ColumnType.INT);
                masterSymbolColumns.add(masterColumns.getColumnIndexFactored(k));
                slaveSymbolColumns.add(slaveColumns.getColumnIndexFactored(k));
            }
        }
        if (masterSymbolColumns.size() > 0) {
            // Unset the bits AFTER the loop, so that a column used by more than one
            // key pair keeps its bit until the loop has checked every pair
            for (int i = 0, n = masterSymbolColumns.size(); i < n; i++) {
                masterSymbolAsString.unset(masterSymbolColumns.getQuick(i));
                slaveSymbolAsString.unset(slaveSymbolColumns.getQuick(i));
            }
            masterSymbolKeys = masterSymbolColumns.toArray();
            slaveSymbolKeys = slaveSymbolColumns.toArray();
        } else {
            masterSymbolKeys = null;
            slaveSymbolKeys = null;
        }
    }

    public RecordSink createMasterSink(CairoConfiguration configuration, BytecodeAssembler asm, RecordMetadata masterMetadata) {
        return RecordSinkFactory.getInstance(configuration, asm, masterMetadata, masterColumns, masterSymbolAsString,
                masterStringAsVarchar, masterTimestampAsMixedKey);
    }

    public RecordSink createSlaveSink(CairoConfiguration configuration, BytecodeAssembler asm, RecordMetadata slaveMetadata) {
        return RecordSinkFactory.getInstance(configuration, asm, slaveMetadata, slaveColumns, slaveSymbolAsString,
                slaveStringAsVarchar, slaveTimestampAsMixedKey);
    }

    /**
     * True when the layout holds a single key, whose master value the join maps onto the static symbol table of its
     * slave column, see {@link JoinKey.Mapping#isSlaveSymbolKey}.
     */
    boolean isSingleSymbolKey() {
        return mappings.size() == 1 && mappings.getQuick(0).isSlaveSymbolKey();
    }
    /**
     * The template of master key sinks, which keeps this layout's filter and bit sets, so the layout must not be
     * reused while the template is live.
     */
    public RecordSinkTemplate masterSinkTemplate(CairoConfiguration configuration, BytecodeAssembler asm, RecordMetadata masterMetadata) {
        return new RecordSinkTemplate(configuration, asm, masterMetadata, masterColumns, masterSymbolAsString,
                masterStringAsVarchar, masterTimestampAsMixedKey);
    }

    /**
     * Lays out the keys pairing each master column index of {@link #masterIndexes} with the slave column index at the
     * same position of {@link #slaveIndexes}, compared as {@link #mappings} records.
     */
    void of(RecordMetadata masterMetadata, RecordMetadata slaveMetadata) {
        slaveColumns.clear();
        masterColumns.clear();
        for (int i = 0, n = slaveIndexes.size(); i < n; i++) {
            slaveColumns.add(slaveIndexes.getQuick(i) + 1);
            masterColumns.add(masterIndexes.getQuick(i) + 1);
        }
        keyTypes.clear();
        slaveSymbolAsString.clear();
        masterSymbolAsString.clear();
        slaveStringAsVarchar.clear();
        masterStringAsVarchar.clear();
        slaveTimestampAsMixedKey.clear();
        masterTimestampAsMixedKey.clear();
        clearSinks();
        for (int k = 0, m = slaveColumns.getColumnCount(); k < m; k++) {
            // Don't use tagOf(columnType) to compare the types.
            // Key types have too much exactly except SYMBOL and STRING special case
            final int columnIndexA = slaveColumns.getColumnIndexFactored(k);
            final int columnIndexB = masterColumns.getColumnIndexFactored(k);
            final int columnTypeA = slaveMetadata.getColumnType(columnIndexA);
            final int columnTypeB = masterMetadata.getColumnType(columnIndexB);
            assert LogicalPlans.isJoinKeyTypeCompatible(columnTypeB, columnTypeA);
            if (isVarchar(columnTypeA) || isVarchar(columnTypeB)) {
                keyTypes.add(VARCHAR);
                if (!isVarchar(columnTypeA)) {
                    slaveStringAsVarchar.set(columnIndexA);
                }
                if (!isVarchar(columnTypeB)) {
                    masterStringAsVarchar.set(columnIndexB);
                }
                slaveSymbolAsString.set(columnIndexA);
                masterSymbolAsString.set(columnIndexB);
            } else if (columnTypeB == ColumnType.SYMBOL) {
                if (mappings.getQuick(k) == JoinKey.Mapping.SHARED_SYMBOL_TABLE) {
                    keyTypes.add(ColumnType.SYMBOL);
                } else {
                    keyTypes.add(STRING);
                    slaveSymbolAsString.set(columnIndexA);
                    masterSymbolAsString.set(columnIndexB);
                }
            } else if (isString(columnTypeA) || isString(columnTypeB)) {
                keyTypes.add(columnTypeB);
                slaveSymbolAsString.set(columnIndexA);
                masterSymbolAsString.set(columnIndexB);
            } else if (columnTypeA != columnTypeB &&
                    isTimestamp(columnTypeA) && isTimestamp(columnTypeB)
            ) {
                // both sides write the key in the encoding of RecordSinkFactory.encodeMicrosForMixedKey()
                keyTypes.add(TIMESTAMP);
                slaveTimestampAsMixedKey.set(columnIndexA);
                masterTimestampAsMixedKey.set(columnIndexB);
            } else {
                keyTypes.add(columnTypeB);
            }
        }
        alignSharedKeyTypes(masterMetadata, slaveMetadata);
    }

    /**
     * Creates both key sinks of an ASOF join whose keys may map master values onto the static symbol tables of their
     * slave columns, see {@link JoinKey.Mapping#isSlaveSymbolKey}, and returns the short circuit of the master rows
     * whose mapped value no slave row holds. The single key that maps, see {@link #isSingleSymbolKey}, writes the
     * slave's symbol key on both sides, translated by the mapping, which is the short circuit and
     * {@link #symbolKeyMapping}; other keys write as {@link #prepareSinks} lays them out, and the short circuit chains
     * the mappings of every key {@link #isShortCircuitKey} names.
     */
    SymbolShortCircuit prepareKeySinks(CairoConfiguration configuration, BytecodeAssembler asm, RecordMetadata masterMetadata, RecordMetadata slaveMetadata) {
        if (isSingleSymbolKey()) {
            final SymbolJoinKeyMapping mapping = createMapping(configuration, 0);
            prepareSymbolMappingSinks(configuration, asm, slaveMetadata, mapping);
            return mapping;
        }
        prepareSinks(configuration, asm, masterMetadata, slaveMetadata);
        return createShortCircuit(configuration);
    }

    /**
     * Converts the SYMBOL-SYMBOL key pairs to INT where it can and creates both key sinks into {@link #masterSink}
     * and {@link #slaveSink}.
     */
    void prepareSinks(CairoConfiguration configuration, BytecodeAssembler asm, RecordMetadata masterMetadata, RecordMetadata slaveMetadata) {
        convertSymbolKeysToInt(masterMetadata, slaveMetadata);
        masterSink = createMasterSink(configuration, asm, masterMetadata);
        slaveSink = createSlaveSink(configuration, asm, slaveMetadata);
    }

    /**
     * The mapping of the single key of an ASOF join whose time-frame scan reads a single symbol key onto the static
     * symbol table of its slave column, see {@link #isSingleSymbolKey}.
     */
    SymbolJoinKeyMapping singleSymbolKeyMapping(CairoConfiguration configuration) {
        if (!isSingleSymbolKey()) {
            throw new IllegalStateException("recorded ASOF time-frame scan reads a single symbol key the join keys do not map");
        }
        return createMapping(configuration, 0);
    }

    /**
     * The template of slave key sinks, which keeps this layout's filter and bit sets, so the layout must not be
     * reused while the template is live.
     */
    public RecordSinkTemplate slaveSinkTemplate(CairoConfiguration configuration, BytecodeAssembler asm, RecordMetadata slaveMetadata) {
        return new RecordSinkTemplate(configuration, asm, slaveMetadata, slaveColumns, slaveSymbolAsString,
                slaveStringAsVarchar, slaveTimestampAsMixedKey);
    }
}
