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
import io.questdb.TelemetryEvent;
import io.questdb.TelemetryOrigin;
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnFilter;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.map.RecordValueSink;
import io.questdb.cairo.map.RecordValueSinkFactory;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.async.PageFrameReduceTaskFactory;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.PriorityMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.cast.CastStrToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastSymbolToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastTimestampToTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastVarcharToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastVarcharToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.griffin.engine.join.ArrayUnnestSource;
import io.questdb.griffin.engine.join.AsOfJoinDenseRecordCursorFactory;
import io.questdb.griffin.engine.join.AsOfJoinDenseSingleSymbolRecordCursorFactory;
import io.questdb.griffin.engine.join.AsOfJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.join.AsOfJoinIndexedRecordCursorFactory;
import io.questdb.griffin.engine.join.AsOfJoinLightNoKeyRecordCursorFactory;
import io.questdb.griffin.engine.join.AsOfJoinLightRecordCursorFactory;
import io.questdb.griffin.engine.join.AsOfJoinMemoizedRecordCursorFactory;
import io.questdb.griffin.engine.join.AsOfJoinNoKeyFastRecordCursorFactory;
import io.questdb.griffin.engine.join.AsOfJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.AsyncWindowJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.join.AsyncWindowJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.CrossJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.FilteredAsOfJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.join.FilteredAsOfJoinNoKeyFastRecordCursorFactory;
import io.questdb.griffin.engine.join.HashJoinLightRecordCursorFactory;
import io.questdb.griffin.engine.join.HashJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.HashOuterJoinFilteredLightRecordCursorFactory;
import io.questdb.griffin.engine.join.HashOuterJoinFilteredRecordCursorFactory;
import io.questdb.griffin.engine.join.HashOuterJoinLightRecordCursorFactory;
import io.questdb.griffin.engine.join.HashOuterJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.JoinKeyTable;
import io.questdb.griffin.engine.join.JoinKeyTableRead;
import io.questdb.griffin.engine.join.JoinRecordMetadata;
import io.questdb.griffin.engine.join.JsonUnnestSource;
import io.questdb.griffin.engine.join.LtJoinLightRecordCursorFactory;
import io.questdb.griffin.engine.join.LtJoinNoKeyFastRecordCursorFactory;
import io.questdb.griffin.engine.join.LtJoinNoKeyRecordCursorFactory;
import io.questdb.griffin.engine.join.LtJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.MarkoutHorizonRecordCursorFactory;
import io.questdb.griffin.engine.join.NestedLoopFullJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.NestedLoopLeftJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.NestedLoopRightJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.NullRecordFactory;
import io.questdb.griffin.engine.join.OuterCrossJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.RightOuterJoinRecordSource;
import io.questdb.griffin.engine.join.SpliceJoinLightRecordCursorFactory;
import io.questdb.griffin.engine.join.SymbolJoinKeyMapping;
import io.questdb.griffin.engine.join.SymbolShortCircuit;
import io.questdb.griffin.engine.join.UnnestRecordCursorFactory;
import io.questdb.griffin.engine.join.UnnestSource;
import io.questdb.griffin.engine.join.WindowJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.join.WindowJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncFilterResources;
import io.questdb.griffin.engine.table.ExtraNullColumnCursorFactory;
import io.questdb.griffin.engine.table.RuntimeConstGateRecordCursorFactory;
import io.questdb.griffin.engine.table.VirtualRecordCursorFactory;
import io.questdb.griffin.engine.window.WindowContextImpl;
import io.questdb.griffin.engine.window.WindowKeyExpressionIdentity;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinNullExtension;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.MatchFilterScope;
import io.questdb.griffin.plan.logical.NullKeyMatch;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.UnnestSpec;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.std.BitSet;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.CharSequenceIntHashMap;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import static io.questdb.cairo.ColumnType.*;

public final class JoinFactoryGenerator implements Mutable {
    private static final FullFatJoinGenerator CREATE_FULL_FAT_AS_OF_JOIN = AsOfJoinRecordCursorFactory::new;
    private static final FullFatJoinGenerator CREATE_FULL_FAT_LT_JOIN = LtJoinRecordCursorFactory::new;
    private final CharSequenceIntHashMap argumentColumns = new CharSequenceIntHashMap();
    private final BytecodeAssembler asm;
    private final SqlCodeGenerator codeGenerator;
    private final StringSink conditionSink;
    private final CairoConfiguration configuration;
    private final EntityColumnFilter entityColumnFilter;
    private final FilterFactoryGenerator filterGenerator;
    private final FunctionInstantiator functionInstantiator;
    private final IntHashSet intHashSet;
    private final ListColumnFilter memoKeyColumns = new ListColumnFilter();
    private final BitSet memoKeySymbolAsString = new BitSet();
    private final ArrayColumnTypes memoKeyTypes = new ArrayColumnTypes();
    private final PageFrameReduceTaskFactory reduceTaskFactory;
    private final ArrayColumnTypes slaveTypes = new ArrayColumnTypes();
    private final IntList slaveValueIndexes;

    JoinFactoryGenerator(
            CairoConfiguration configuration,
            SqlCodeGenerator codeGenerator,
            FilterFactoryGenerator filterGenerator,
            FunctionInstantiator functionInstantiator,
            BytecodeAssembler asm,
            EntityColumnFilter entityColumnFilter,
            PageFrameReduceTaskFactory reduceTaskFactory,
            StringSink conditionSink,
            IntHashSet intHashSet,
            IntList slaveValueIndexes
    ) {
        this.configuration = configuration;
        this.codeGenerator = codeGenerator;
        this.filterGenerator = filterGenerator;
        this.functionInstantiator = functionInstantiator;
        this.asm = asm;
        this.entityColumnFilter = entityColumnFilter;
        this.reduceTaskFactory = reduceTaskFactory;
        this.conditionSink = conditionSink;
        this.intHashSet = intHashSet;
        this.slaveValueIndexes = slaveValueIndexes;
    }

    public static FunctionExpression findWindowJoinSymbolEquality(BoundExpression predicate, OutputSchema scope, RecordMetadata metadata, int splitIndex) {
        if (!(predicate instanceof FunctionExpression call)) {
            return null;
        }
        if (call.isAnd() && call.getArgumentCount() == 2) {
            final FunctionExpression left = findWindowJoinSymbolEquality(call.argumentAt(0), scope, metadata, splitIndex);
            return left != null ? left : findWindowJoinSymbolEquality(call.argumentAt(1), scope, metadata, splitIndex);
        }
        if (!call.isEquality()
                || !(call.argumentAt(0) instanceof ColumnExpression left) || !(call.argumentAt(1) instanceof ColumnExpression right)) {
            return null;
        }
        final int leftIndex = scope.getColumnIndexById(left.getColumnId());
        final int rightIndex = scope.getColumnIndexById(right.getColumnId());
        return leftIndex >= 0 && rightIndex >= 0
                && metadata.getColumnType(leftIndex) == ColumnType.SYMBOL && metadata.getColumnType(rightIndex) == ColumnType.SYMBOL
                && (leftIndex < splitIndex) != (rightIndex < splitIndex)
                && metadata.isSymbolTableStatic(leftIndex) && metadata.isSymbolTableStatic(rightIndex) ? call : null;
    }

    @Override
    public void clear() {
        if (argumentColumns.size() > 0) {
            argumentColumns.clear();
        }
        slaveTypes.clear();
    }

    private static boolean hasJoinKeys(GenerationFrame frame) {
        return frame.listColumnFilterA.size() > 0 && frame.listColumnFilterB.size() > 0;
    }

    /**
     * Instantiates the step's aggregates into the given list, which the caller owns and frees on
     * failure, and declares their value types. The arguments that wait memoize into {@code saved},
     * when not null.
     */
    public static void instantiateWindowJoinAggregates(
            ObjList<FunctionExpression> aggregates,
            OutputSchema scope,
            RecordMetadata joinMetadata,
            ObjList<GroupByFunction> groupByFunctions,
            ArrayColumnTypes valueTypes,
            FunctionInstantiator instantiator,
            SqlExecutionContext executionContext,
            @Nullable ObjList<MemoizerFunction> saved
    ) throws SqlException {
        valueTypes.clear();
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            final FunctionExpression call = aggregates.getQuick(i);
            final GroupByFunction function = (GroupByFunction) (saved != null && SqlExecutionRequirements.requiresLiveWalProgress(call)
                    ? instantiator.instantiateBatchExpression(call, scope, joinMetadata, executionContext, saved)
                    : instantiator.instantiateAggregate(call, scope, joinMetadata, executionContext));
            groupByFunctions.add(function);
            function.initValueTypes(valueTypes);
        }
    }

    /**
     * Whether the factories report one table, as {@link PlanToFactoryRules#isSelfJoin} decides from the plan.
     */
    private static boolean isSelfJoin(RecordCursorFactory master, RecordCursorFactory slave) {
        return master.getTableToken() != null && master.getTableToken().equals(slave.getTableToken());
    }

    public static boolean isWindowJoinSlaveOnly(BoundExpression expression, OutputSchema scope, int splitIndex) {
        if (expression instanceof ColumnExpression column) {
            return scope.getColumnIndexById(column.getColumnId()) >= splitIndex;
        }
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (!isWindowJoinSlaveOnly(call.argumentAt(i), scope, splitIndex)) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Whether the factories allow the symbol key the window join step records, master column {@code masterIndex} of
     * the join metadata and slave column {@code slaveIndex} of the slave, see
     * {@link WindowJoinStep#getMasterSymbolKeyColumnId}: a step with constant window bounds whose two columns are
     * SYMBOL columns with static symbol tables in the join metadata, the master one among the master columns, which
     * precede {@code splitIndex}.
     */
    private static boolean isWindowJoinSymbolKey(WindowJoinStep step, RecordMetadata joinMetadata, int splitIndex, int masterIndex, int slaveIndex) {
        final int slaveJoinIndex = slaveIndex + splitIndex;
        return !step.isDynamic() && masterIndex >= 0 && masterIndex < splitIndex && slaveIndex >= 0 && slaveJoinIndex < joinMetadata.getColumnCount()
                && joinMetadata.getColumnType(masterIndex) == ColumnType.SYMBOL && joinMetadata.isSymbolTableStatic(masterIndex)
                && joinMetadata.getColumnType(slaveJoinIndex) == ColumnType.SYMBOL && joinMetadata.isSymbolTableStatic(slaveJoinIndex);
    }

    /**
     * Lays out the resolved keys of the join step over the factories, see {@link #resolveKeys}, and checks under
     * {@link ParanoiaState#PLAN_PARANOIA_MODE} that the mapping recorded for each key agrees with them, see
     * {@link JoinKeyLayout#hasMappingsOf}: only a self-join, {@code isSelfJoin}, other than a full-fat temporal join,
     * which reads slave key symbols back from its map as text, shares symbol tables.
     */
    private static void layOutKeys(JoinKeyLayout joinKeys, JoinInput step, boolean isSelfJoin, RecordMetadata masterMetadata, RecordMetadata slaveMetadata) {
        joinKeys.of(masterMetadata, slaveMetadata);
        final boolean isSymbolTableShareable = isSelfJoin && step.getAlgorithm() != JoinInput.Algorithm.FULL_FAT_TEMPORAL;
        if (ParanoiaState.PLAN_PARANOIA_MODE
                && !joinKeys.hasMappingsOf(masterMetadata, slaveMetadata, isSymbolTableShareable, step.isSlaveSymbolKeyMapped())) {
            throw new AssertionError("recorded join key mappings differ from the factories");
        }
    }

    /**
     * Fills the outer metadata of a column-only projection over the window join and returns the
     * projected column indexes, or null when the projection keeps every column in place.
     */
    private static @Nullable IntList projectWindowJoinOutput(
            ProjectPlan projection,
            OutputSchema output,
            GenericRecordMetadata innerMetadata,
            GenericRecordMetadata outerMetadata
    ) {
        final IntList columnIndex = new IntList(projection.getExpressions().size());
        boolean isIdentity = projection.getExpressions().size() == innerMetadata.getColumnCount();
        for (int i = 0, n = projection.getExpressions().size(); i < n; i++) {
            final int index = output.getColumnIndexById(((ColumnExpression) projection.getExpressions().getQuick(i)).getColumnId());
            columnIndex.add(index);
            isIdentity &= index == i;
            outerMetadata.add(TableColumnMetadata.passThroughOf(innerMetadata.getColumnMetadata(index), Chars.toString(projection.getOutput().getColumnName(i))));
        }
        outerMetadata.setTimestampIndex(PlanToFactoryRules.windowJoinProjectionTimestampIndex(projection, output, innerMetadata.getTimestampIndex()));
        return isIdentity ? null : columnIndex;
    }

    /**
     * The master columns this step passes through followed by its aggregate columns.
     */
    public static GenericRecordMetadata windowJoinInnerMetadata(
            WindowJoinPlan plan,
            int stepIndex,
            RecordMetadata masterMetadata,
            RecordMetadata joinMetadata,
            ObjList<GroupByFunction> groupByFunctions
    ) {
        final OutputSchema output = plan.getOutput();
        final int splitIndex = masterMetadata.getColumnCount();
        final GenericRecordMetadata innerMetadata;
        if (stepIndex < plan.getSteps().size() - 1) {
            innerMetadata = GenericRecordMetadata.copyOfNew(joinMetadata, splitIndex);
        } else if (stepIndex > 0) {
            innerMetadata = new GenericRecordMetadata();
            for (int i = 0; i < splitIndex; i++) {
                innerMetadata.add(TableColumnMetadata.passThroughOf(masterMetadata.getColumnMetadata(i), Chars.toString(output.getColumnName(i))));
            }
            innerMetadata.setTimestampIndex(masterMetadata.getTimestampIndex());
        } else {
            innerMetadata = GenericRecordMetadata.copyOfNew(masterMetadata);
        }
        final IntList aggregateColumnIds = plan.getSteps().getQuick(stepIndex).getAggregateColumnIds();
        for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
            final int index = output.getColumnIndexById(aggregateColumnIds.getQuick(i));
            final GroupByFunction function = groupByFunctions.getQuick(i);
            innerMetadata.add(TableColumnMetadata.ofFunction(Chars.toString(output.getColumnName(index)), function));
        }
        innerMetadata.setTimestampIndex(masterMetadata.getTimestampIndex());
        return innerMetadata;
    }

    /**
     * How the outer step reads the key table of the later INNER step {@link JoinInput#getKeyTableStep} names, as
     * {@link JoinInput#getKeyTableReads} records; null when it reads none.
     */
    private @Nullable JoinKeyTableRead createKeyTableRead(GenerationFrame frame, JoinInput step) {
        final JoinInput keyTableStep = step.getKeyTableStep();
        if (keyTableStep == null) {
            return null;
        }
        final int reads = step.getKeyTableReads();
        return new JoinKeyTableRead(
                frame.keyTable(keyTableStep, createCondition(keyTableStep)),
                (reads & PlanToFactoryRules.KEY_TABLE_PER_MASTER_ROW) != 0,
                (reads & PlanToFactoryRules.KEY_TABLE_PER_SLAVE_ROW) != 0
        );
    }

    private Plannable createCondition(JoinInput step) {
        conditionSink.clear();
        for (int i = 0, n = step.getKeys().size(); i < n; i++) {
            if (i > 0) {
                conditionSink.put(" and ");
            }
            final JoinKey key = step.getKeys().getQuick(i);
            conditionSink.put(key.getSlaveName()).put('=').put(key.getMasterName());
        }
        return new JoinCondition(conditionSink.toString());
    }

    /**
     * Consumes both factories and the key check on entry; the selected full-fat constructor consumes metadata as well.
     */
    @NotNull
    private RecordCursorFactory createFullFatJoin(
            GenerationFrame frame,
            RecordCursorFactory master,
            RecordMetadata masterMetadata,
            CharSequence masterAlias,
            RecordCursorFactory slave,
            RecordMetadata slaveMetadata,
            CharSequence slaveAlias,
            FullFatJoinGenerator generator,
            Plannable joinCondition,
            long toleranceInterval,
            @Nullable Function keyCheck
    ) {
        final JoinKeyLayout joinKeys = frame.joinKeys;
        final ListColumnFilter listColumnFilterA = joinKeys.slaveColumns;
        final ListColumnFilter listColumnFilterB = joinKeys.masterColumns;
        final ArrayColumnTypes keyTypes = joinKeys.keyTypes;
        final ArrayColumnTypes valueTypes = frame.valueTypes;
        final int mark = frame.markResources();
        frame.own(master);
        frame.own(slave);
        frame.own(keyCheck);
        try {
            // create hash set of key columns to easily find them
            intHashSet.clear();
            for (int i = 0, n = listColumnFilterA.getColumnCount(); i < n; i++) {
                intHashSet.add(listColumnFilterA.getColumnIndexFactored(i));
            }
            intHashSet.remove(slaveMetadata.getTimestampIndex());
            final int slaveOutputColumnCount = slaveMetadata.getColumnCount()
                    + listColumnFilterA.getColumnCount() - intHashSet.size();

            // at this point listColumnFilterB has column indexes of the master record that are JOIN keys
            // so masterCopier writes key columns of master record to a sink
            RecordSink masterCopier = joinKeys.createMasterSink(configuration, asm, masterMetadata);

            // This metadata allocates native memory, it has to be closed in case join
            // generation is unsuccessful. The exception can be thrown anywhere between
            // try...catch
            final JoinRecordMetadata metadata = frame.own(new JoinRecordMetadata(
                    configuration,
                    masterMetadata.getColumnCount() + slaveOutputColumnCount
            ));

            // metadata will have master record verbatim
            metadata.copyColumnMetadataFrom(masterAlias, masterMetadata);

            // slave record is split across key and value of map
            // the rationale is not to store columns twice
            // especially when map value does not support variable
            // length types

            final IntList columnIndex = new IntList(slaveOutputColumnCount);
            // In map record value columns go first, so at this stage
            // we add to metadata all slave columns that are not keys.
            // Add the same columns to filter while we are in this loop.

            // We clear listColumnFilterB because after this loop it will
            // contain indexes of slave table columns that are not keys.
            ColumnFilter masterTableKeyColumns = listColumnFilterB.copy();
            listColumnFilterB.clear();
            valueTypes.clear();
            slaveTypes.clear();
            int slaveTimestampIndex = slaveMetadata.getTimestampIndex();
            int slaveValueTimestampIndex = -1;
            for (int i = 0, n = slaveMetadata.getColumnCount(); i < n; i++) {
                if (intHashSet.excludes(i)) {
                    // this is not a key column. Add it to metadata as it is. Symbols columns are kept as symbols
                    final TableColumnMetadata m = slaveMetadata.getColumnMetadata(i);
                    metadata.add(slaveAlias, m);
                    listColumnFilterB.add(i + 1);
                    columnIndex.add(i);
                    valueTypes.add(m.getColumnType());
                    slaveTypes.add(m.getColumnType());
                    if (i == slaveTimestampIndex) {
                        slaveValueTimestampIndex = valueTypes.getColumnCount() - 1;
                    }
                }
            }
            assert slaveValueTimestampIndex != -1;

            // now add key columns to metadata
            int internalKeySuffix = 0;
            for (int i = 0, n = listColumnFilterA.getColumnCount(); i < n; i++) {
                int index = listColumnFilterA.getColumnIndexFactored(i);
                TableColumnMetadata m = slaveMetadata.getColumnMetadata(index);
                if (intHashSet.remove(index) < 0) {
                    // Every equality keeps its map key slot. Repeated slave columns
                    // get internal names until the logical output projection hides them.
                    String internalName;
                    do {
                        internalName = "__questdb_temporal_key_" + internalKeySuffix++;
                    } while (slaveMetadata.getColumnIndexQuiet(internalName) >= 0);
                    m = TableColumnMetadata.passThroughOf(m, internalName);
                }
                // Converted keys are read from the map; SYMBOL keys with a SYMBOL partner are
                // read from the master. The null record must use the same types.
                final int masterKeyColIdx = masterTableKeyColumns.getColumnIndexFactored(i);
                final int keyType = keyTypes.getColumnType(i);
                if (ColumnType.isSymbol(m.getColumnType()) ? !ColumnType.isSymbol(masterMetadata.getColumnType(masterKeyColIdx))
                        : keyType == VARCHAR && m.getColumnType() != VARCHAR
                          || ColumnType.isTimestampMicro(keyType) && ColumnType.isTimestampNano(m.getColumnType())) {
                    metadata.add(slaveAlias, new TableColumnMetadata(
                            m.getColumnName(), keyType, IndexType.NONE, 0, false, m.getMetadata()));
                    slaveTypes.add(keyType);
                } else {
                    if (ColumnType.isSymbol(m.getColumnType())
                            && m.isSymbolTableStatic() != masterMetadata.isSymbolTableStatic(masterKeyColIdx)) {
                        m = TableColumnMetadata.passThroughOf(m, m.getColumnName(), m.getColumnType(), masterMetadata.isSymbolTableStatic(masterKeyColIdx));
                    }
                    metadata.add(slaveAlias, m);
                    slaveTypes.add(m.getColumnType());
                }
                columnIndex.add(index);
            }

            if (masterMetadata.getTimestampIndex() != -1) {
                metadata.setTimestampIndex(masterMetadata.getTimestampIndex());
            }
            final RecordSink slaveCopier = joinKeys.createSlaveSink(configuration, asm, slaveMetadata);
            final RecordValueSink slaveValueSink = RecordValueSinkFactory.getInstance(asm, slaveMetadata, listColumnFilterB);
            final int columnSplit = masterMetadata.getColumnCount();
            frame.commitResources(mark);
            return generator.create(
                    configuration,
                    metadata,
                    master,
                    slave,
                    keyTypes,
                    valueTypes,
                    slaveTypes,
                    masterCopier,
                    slaveCopier,
                    columnSplit,
                    slaveValueSink,
                    columnIndex,
                    joinCondition,
                    masterTableKeyColumns,
                    toleranceInterval,
                    slaveValueTimestampIndex,
                    keyCheck
            );
        } catch (Throwable e) {
            frame.releaseResources(mark, e);
            throw e;
        }
    }

    @NotNull
    private JoinRecordMetadata createJoinMetadata(
            CharSequence masterAlias,
            RecordMetadata masterMetadata,
            CharSequence slaveAlias,
            RecordMetadata slaveMetadata
    ) {
        return createJoinMetadata(
                masterAlias,
                masterMetadata,
                slaveAlias,
                slaveMetadata,
                masterMetadata.getTimestampIndex()
        );
    }

    /**
     * Builds the NULL key gate of the step, see {@link JoinInput#getNullKeyGate}: the input of its gate step built
     * again, as a source read builds its source again, see {@link io.questdb.griffin.plan.logical.ReadPlan.Algorithm#REGENERATED},
     * and filtered by the gate as operator planning decided, see {@link JoinInput#getNullKeyGateAlgorithm}.
     */
    private RecordCursorFactory generateNullKeyGate(GenerationFrame frame, JoinInput step, SqlExecutionContext executionContext) throws SqlException {
        final LogicalPlan input = step.getNullKeyGateStep().getInput();
        final BoundExpression gate = step.getNullKeyGate();
        final int placementLo = frame.placementMark();
        final RecordCursorFactory base = codeGenerator.generate(frame, input, executionContext);
        final Function filter;
        try {
            filter = functionInstantiator.instantiate(gate, input.getOutput(), base.getMetadata(), executionContext);
        } catch (Throwable th) {
            Misc.free(base, th);
            throw th;
        }
        return filterGenerator.generate(frame, gate, input.getOutput(), base, filter, placementLo, executionContext,
                step.getNullKeyGateAlgorithm(), step.isNullKeyGateJitEligible(), null, false);
    }

    private boolean isWindowJoinVectorized(WindowJoinPlan plan, int stepIndex, ObjList<GroupByFunction> groupByFunctions, int splitIndex) {
        final WindowJoinStep step = plan.getSteps().getQuick(stepIndex);
        final ObjList<FunctionExpression> aggregates = step.getAggregates();
        boolean isVectorized = aggregates.size() > 0;
        for (int i = 0, n = aggregates.size(); i < n && isVectorized; i++) {
            isVectorized = groupByFunctions.getQuick(i).supportsBatchComputation()
                    && isWindowJoinSlaveOnly(aggregates.getQuick(i), step.getScope(), splitIndex);
        }
        return isVectorized;
    }

    /**
     * Consumes the raw factory, including failure. Maps the bound output onto the full-fat layout: master
     * columns, slave value columns, then slave keys. The full-fat map exposes normalized key types,
     * so converted text and timestamp keys are cast back to their bound types.
     */
    private RecordCursorFactory restoreTemporalOutput(
            GenerationFrame frame,
            RecordCursorFactory base,
            int masterColumnCount,
            OutputSchema slaveOutput,
            int slaveTimestampIndex,
            IntList slaveKeyIndexes,
            OutputSchema output
    ) throws SqlException {
        final int mark = frame.markResources();
        frame.own(base);
        try {
            final int slaveColumnCount = slaveOutput.getColumnCount();
            final IntList valueIndexes = slaveValueIndexes;
            valueIndexes.clear();
            int valueCount = 0;
            for (int i = 0; i < slaveColumnCount; i++) {
                valueIndexes.add(i == slaveTimestampIndex || slaveKeyIndexes.indexOf(i, 0, slaveKeyIndexes.size()) < 0 ? valueCount++ : -1);
            }
            final int columnCount = output.getColumnCount();
            final IntList indexes = new IntList(columnCount);
            for (int i = 0; i < masterColumnCount; i++) {
                indexes.add(i);
            }
            for (int i = masterColumnCount; i < columnCount; i++) {
                final int slaveIndex = slaveOutput.getColumnIndexById(output.getColumnId(i));
                final int valueIndex = valueIndexes.getQuick(slaveIndex);
                indexes.add(masterColumnCount + (valueIndex < 0
                        ? valueCount + slaveKeyIndexes.indexOf(slaveIndex, 0, slaveKeyIndexes.size())
                        : valueIndex));
            }
            final RecordMetadata raw = base.getMetadata();
            boolean isTypeRestored = false;
            for (int i = 0; i < columnCount; i++) {
                final int rawType = raw.getColumnType(indexes.getQuick(i));
                final int normalizedRawType = rawType == ColumnType.VARCHAR_SLICE ? ColumnType.VARCHAR : rawType;
                final int outputType = output.getColumnType(i);
                if (normalizedRawType != outputType) {
                    // A full-fat join exposes a shared slave key with the type of its first map key slot.
                    if (!(ColumnType.isSymbol(outputType) && (normalizedRawType == ColumnType.STRING || normalizedRawType == ColumnType.VARCHAR))
                            && !(outputType == ColumnType.STRING && (normalizedRawType == ColumnType.VARCHAR || ColumnType.isSymbol(normalizedRawType)))
                            && !(ColumnType.isTimestampNano(outputType) && ColumnType.isTimestampMicro(normalizedRawType))) {
                        throw new IllegalStateException("temporal join output type differs from its factory");
                    }
                    isTypeRestored = true;
                }
            }
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            if (isTypeRestored) {
                final ObjList<Function> functions = frame.ownList(new ObjList<>(columnCount));
                for (int i = 0; i < columnCount; i++) {
                    final int rawIndex = indexes.getQuick(i);
                    final Function column = FunctionResolver.createColumn(0, rawIndex, raw);
                    final int rawType = raw.getColumnType(rawIndex);
                    final int normalizedRawType = rawType == ColumnType.VARCHAR_SLICE ? ColumnType.VARCHAR : rawType;
                    if (normalizedRawType == output.getColumnType(i)) {
                        functions.add(column);
                        metadata.add(raw.getColumnMetadata(rawIndex));
                    } else if (ColumnType.isTimestamp(normalizedRawType)) {
                        functions.add(new CastTimestampToTimestampFunctionFactory.Func(column, normalizedRawType, output.getColumnType(i)));
                        metadata.add(new TableColumnMetadata(raw.getColumnName(rawIndex), output.getColumnType(i)));
                    } else if (output.getColumnType(i) == ColumnType.STRING) {
                        functions.add(ColumnType.isSymbol(normalizedRawType)
                                ? new CastSymbolToStrFunctionFactory.Func(column)
                                : new CastVarcharToStrFunctionFactory.Func(column));
                        metadata.add(new TableColumnMetadata(raw.getColumnName(rawIndex), ColumnType.STRING));
                    } else {
                        functions.add(normalizedRawType == ColumnType.STRING
                                ? new CastStrToSymbolFunctionFactory.Func(column)
                                : new CastVarcharToSymbolFunctionFactory.Func(column));
                        metadata.add(new TableColumnMetadata(raw.getColumnName(rawIndex), ColumnType.SYMBOL,
                                IndexType.NONE, 0, false, null));
                    }
                }
                metadata.setTimestampIndex(raw.getTimestampIndex());
                final PriorityMetadata priorityMetadata = new PriorityMetadata(0, raw);
                frame.commitResources(mark);
                return new VirtualRecordCursorFactory(metadata, priorityMetadata, functions, base, 0);
            }
            for (int i = 0; i < columnCount; i++) {
                metadata.add(raw.getColumnMetadata(indexes.getQuick(i)));
            }
            metadata.setTimestampIndex(raw.getTimestampIndex());
            frame.commitResources(mark);
            return CodegenSupport.selectIfNeeded(metadata, indexes, base);
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
    }

    /**
     * The column that holds the batch argument of each aggregate of a vectorized window join. Aggregates share a column
     * when their arguments render one bound identity and materialize as one type. An argument with no identity, such as
     * a bind variable or a non-deterministic call, gets a column of its own.
     */
    private IntList windowJoinArgumentColumns(ObjList<FunctionExpression> aggregates, ObjList<GroupByFunction> groupByFunctions, OutputSchema scope) {
        final IntList columnIndex = new IntList(groupByFunctions.size());
        if (argumentColumns.size() > 0) {
            argumentColumns.clear();
        }
        try {
            int columnCount = 0;
            for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
                final GroupByFunction function = groupByFunctions.getQuick(i);
                final Function argument = function.getComputeBatchArg();
                conditionSink.clear();
                if (argument == null) {
                    conditionSink.putAscii('_');
                } else {
                    conditionSink.put(ColumnType.tagOf(function.getComputeBatchArgType())).putAscii(':');
                    if (!WindowKeyExpressionIdentity.render(aggregates.getQuick(i).argumentAt(0), argument, scope, conditionSink)) {
                        columnIndex.add(columnCount++);
                        continue;
                    }
                }
                final int keyIndex = argumentColumns.keyIndex(conditionSink);
                if (keyIndex < 0) {
                    columnIndex.add(argumentColumns.valueAt(keyIndex));
                } else {
                    argumentColumns.putAt(keyIndex, conditionSink, columnCount);
                    columnIndex.add(columnCount++);
                }
            }
            return columnIndex;
        } finally {
            if (argumentColumns.size() > 0) {
                argumentColumns.clear();
            }
        }
    }

    /**
     * Resolves the column indexes of the keys the join looks up into the layout's master and slave indexes, see
     * {@link JoinKey#getLookupKeyIndex}, and their mappings, see {@link JoinKey#getMapping}.
     */
    static void resolveKeys(OutputSchema masterOutput, OutputSchema slaveOutput, ObjList<JoinKey> keys, JoinKeyLayout layout) {
        layout.clearKeys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinKey key = keys.getQuick(i);
            final int masterIndex = masterOutput.getColumnIndexById(key.getMasterColumnId());
            final int slaveIndex = slaveOutput.getColumnIndexById(key.getSlaveColumnId());
            if (masterIndex < 0 || slaveIndex < 0) {
                throw new IllegalStateException("bound join input has changed");
            }
            if (key.getLookupKeyIndex() == -1) {
                layout.masterIndexes.add(masterIndex);
                layout.slaveIndexes.add(slaveIndex);
                layout.mappings.add(key.getMapping());
                layout.isSymbolKeyTranslated.add(key.isSymbolKeyTranslated());
            }
        }
    }

    // Consumes metadata, both inputs, the optional filter, the slave filter of an INNER step or the match filter of an
    // outer one, and the optional NULL key checks on entry. An outer step reads the key table of a later INNER step
    // through keyTableRead, and an INNER step publishes its table to earlier outer steps through keyTable.
    RecordCursorFactory createHashJoin(
            GenerationFrame frame,
            JoinRecordMetadata metadata,
            RecordCursorFactory master,
            RecordCursorFactory slave,
            JoinInput step,
            Function filter,
            @Nullable Function nullKeyCheck,
            @Nullable Function slaveNullKeyCheck,
            @Nullable RecordCursorFactory nullKeyGate,
            @Nullable JoinKeyTableRead keyTableRead,
            @Nullable JoinKeyTable keyTable,
            Plannable context
    ) {
        final JoinKind joinType = step.getJoinType();
        final int mark = frame.markResources();
        frame.own(slave);
        frame.own(master);
        frame.own(metadata);
        frame.own(slaveNullKeyCheck);
        frame.own(nullKeyCheck);
        frame.own(nullKeyGate);
        frame.own(filter);
        try {
            final RecordMetadata masterMetadata = master.getMetadata();
            final RecordMetadata slaveMetadata = slave.getMetadata();
            final JoinKeyLayout joinKeys = frame.joinKeys;
            joinKeys.prepareSinks(configuration, asm, masterMetadata, slaveMetadata);
            final RecordSink masterKeyCopier = joinKeys.masterSink;
            final RecordSink slaveKeyCopier = joinKeys.slaveSink;
            final ArrayColumnTypes keyTypes = joinKeys.keyTypes;
            final ArrayColumnTypes valueTypes = frame.valueTypes;
            final int[] masterSymbolKeyCols = joinKeys.masterSymbolKeys;
            final int[] slaveSymbolKeyCols = joinKeys.slaveSymbolKeys;
            final int masterColumnCount = masterMetadata.getColumnCount();
            assert step.getNullExtension() == JoinNullExtension.BY_KEYS || filter != null : "outer join NULL-extended by its ON residual has none";
            assert nullKeyGate == null || filter != null && joinType.isOuter() : "NULL key gate of a join that consults none";
            assert keyTableRead == null || filter != null && joinType.isOuter() : "key table read by a join that consults none";
            assert keyTable == null || joinType == JoinKind.INNER : "key table published by an outer join";

            assert !joinType.isMasterNullExtensionRead() : "OUTER CROSS or OUTER LEFT join has a join key";
            if (step.getAlgorithm() == JoinInput.Algorithm.LIGHT_HASH) {
                valueTypes.clear();
                valueTypes.add(INT); // chain tail offset

                if (joinType == JoinKind.INNER) {
                    // For inner join we can also store per-key count to speed up size calculation.
                    valueTypes.add(INT); // record count for the key

                    frame.commitResources(mark);
                    return new HashJoinLightRecordCursorFactory(
                            configuration,
                            metadata,
                            master,
                            slave,
                            keyTypes,
                            valueTypes,
                            masterKeyCopier,
                            slaveKeyCopier,
                            masterColumnCount,
                            context,
                            masterSymbolKeyCols,
                            slaveSymbolKeyCols,
                            step.getBuildSide(),
                            step.getBuildSideRule(),
                            filter,
                            keyTable
                    );
                }

                if (joinType == JoinKind.RIGHT_OUTER || joinType == JoinKind.FULL_OUTER) {
                    // the match flag, or the state of the key's rows under a match filter evaluated per row of one input
                    valueTypes.add(filter != null && step.getMatchFilterScope() != MatchFilterScope.PER_PAIR ? LONG : BOOLEAN);
                }
                if (filter != null) {
                    final NullKeyMatch nullKeyMatch = step.getNullKeyMatch();
                    frame.commitResources(mark);
                    return new HashOuterJoinFilteredLightRecordCursorFactory(
                            configuration,
                            metadata,
                            master,
                            slave,
                            keyTypes,
                            valueTypes,
                            masterKeyCopier,
                            slaveKeyCopier,
                            masterColumnCount,
                            filter,
                            context,
                            joinType,
                            masterSymbolKeyCols,
                            slaveSymbolKeyCols,
                            step.getNullExtension(),
                            nullKeyCheck,
                            slaveNullKeyCheck,
                            nullKeyMatch,
                            step.getMatchFilterScope(),
                            nullKeyGate,
                            keyTableRead,
                            step.getBuildSide(),
                            step.getDeferredNullKeyBatchRows()
                    );
                }

                frame.commitResources(mark);
                return new HashOuterJoinLightRecordCursorFactory(
                        configuration,
                        metadata,
                        master,
                        slave,
                        keyTypes,
                        valueTypes,
                        masterKeyCopier,
                        slaveKeyCopier,
                        masterColumnCount,
                        context,
                        joinType,
                        masterSymbolKeyCols,
                        slaveSymbolKeyCols,
                        step.getBuildSide()
                );
            }

            valueTypes.clear();
            valueTypes.add(LONG); // chain head offset
            valueTypes.add(LONG); // chain tail offset
            valueTypes.add(LONG); // record count for the key
            if (joinType == JoinKind.RIGHT_OUTER || joinType == JoinKind.FULL_OUTER) {
                if (filter == null) {
                    valueTypes.add(BOOLEAN); // match flag
                } else if (step.getMatchFilterScope() != MatchFilterScope.PER_PAIR) {
                    valueTypes.add(LONG); // state of the key's rows under a match filter evaluated per row of one input
                }
            }

            final RecordSink slaveSink = CodegenSupport.wholeRowSink(configuration, asm, entityColumnFilter, slaveMetadata);

            if (joinType == JoinKind.INNER) {
                frame.commitResources(mark);
                return new HashJoinRecordCursorFactory(
                        configuration,
                        metadata,
                        master,
                        slave,
                        keyTypes,
                        valueTypes,
                        masterKeyCopier,
                        slaveKeyCopier,
                        slaveSink,
                        masterColumnCount,
                        context,
                        masterSymbolKeyCols,
                        slaveSymbolKeyCols,
                        keyTable
                );
            }

            if (filter != null) {
                final NullKeyMatch nullKeyMatch = step.getNullKeyMatch();
                frame.commitResources(mark);
                return new HashOuterJoinFilteredRecordCursorFactory(
                        configuration,
                        metadata,
                        master,
                        slave,
                        keyTypes,
                        valueTypes,
                        masterKeyCopier,
                        slaveKeyCopier,
                        slaveSink,
                        masterColumnCount,
                        filter,
                        context,
                        joinType,
                        masterSymbolKeyCols,
                        slaveSymbolKeyCols,
                        step.getNullExtension(),
                        nullKeyCheck,
                        nullKeyMatch,
                        step.getMatchFilterScope(),
                        nullKeyGate,
                        keyTableRead,
                        step.getDeferredNullKeyBatchRows()
                );
            }

            frame.commitResources(mark);
            return new HashOuterJoinRecordCursorFactory(
                    configuration,
                    metadata,
                    master,
                    slave,
                    keyTypes,
                    valueTypes,
                    masterKeyCopier,
                    slaveKeyCopier,
                    slaveSink,
                    masterColumnCount,
                    context,
                    joinType,
                    masterSymbolKeyCols,
                    slaveSymbolKeyCols
            );
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
    }

    @NotNull
    JoinRecordMetadata createJoinMetadata(
            CharSequence masterAlias,
            RecordMetadata masterMetadata,
            CharSequence slaveAlias,
            RecordMetadata slaveMetadata,
            int timestampIndex
    ) {
        JoinRecordMetadata metadata;
        metadata = new JoinRecordMetadata(
                configuration,
                masterMetadata.getColumnCount() + slaveMetadata.getColumnCount()
        );

        try {
            metadata.copyColumnMetadataFrom(masterAlias, masterMetadata);
            metadata.copyColumnMetadataFrom(slaveAlias, slaveMetadata);
        } catch (Throwable th) {
            Misc.free(metadata, th);
            throw th;
        }

        if (timestampIndex != -1) {
            metadata.setTimestampIndex(timestampIndex);
        }
        return metadata;
    }

    /**
     * Consumes the metadata and both factories on entry, including on failure.
     */
    RecordCursorFactory createMarkoutHorizonJoin(
            JoinRecordMetadata metadata,
            RecordCursorFactory master,
            RecordCursorFactory slave,
            int masterTimestampIndex,
            int slaveSequenceIndex
    ) {
        final RecordSink slaveSink;
        final int columnSplit;
        try {
            columnSplit = master.getMetadata().getColumnCount();
            slaveSink = CodegenSupport.wholeRowSink(configuration, asm, entityColumnFilter, slave.getMetadata());
        } catch (Throwable th) {
            Misc.free(metadata, th);
            Misc.free(master, th);
            if (slave != master) {
                Misc.free(slave, th);
            }
            throw th;
        }
        return new MarkoutHorizonRecordCursorFactory(configuration, metadata, master, slave,
                columnSplit, masterTimestampIndex, slaveSequenceIndex, slaveSink);
    }

    /**
     * Consumes metadata, both inputs and the optional outer ON filter on entry, including failure. An OUTER CROSS join
     * publishes whether its slave has rows through {@code slaveRows}, the filter of the gate over the master side of
     * the RIGHT or FULL join under it. An OUTER LEFT join reads the rows that RIGHT or FULL join, {@code outerJoin},
     * NULL-extends on its master side. A LEFT or OUTER LEFT join with {@code memoKeyIndexes} memoizes its filter by the
     * master columns at those indexes, see {@link JoinInput#getMemoKeyColumnIds}, keying a SYMBOL column of a table that
     * is not static, as {@code masterOutput} describes the master, by its string.
     */
    RecordCursorFactory createNestedLoopJoin(
            GenerationFrame frame,
            JoinRecordMetadata metadata,
            RecordCursorFactory master,
            RecordCursorFactory slave,
            JoinKind joinType,
            @Nullable Function filter,
            @Nullable OuterCrossJoinRecordCursorFactory.SlaveRows slaveRows,
            @Nullable RightOuterJoinRecordSource outerJoin,
            @Nullable OutputSchema masterOutput,
            @Nullable IntList memoKeyIndexes
    ) {
        final int mark = frame.markResources();
        if (slave != master) {
            frame.own(slave);
        }
        frame.own(master);
        frame.own(metadata);
        frame.own(filter);
        try {
            final int columnSplit = master.getMetadata().getColumnCount();
            switch (joinType) {
                case CROSS, INNER -> {
                    // INNER residual ON belongs to the caller's filter over matched pairs.
                    if (filter != null) {
                        throw new IllegalArgumentException("non-outer nested loop join cannot own an ON filter");
                    }
                    frame.commitResources(mark);
                    return new CrossJoinRecordCursorFactory(metadata, master, slave, columnSplit);
                }
                case LEFT_OUTER, OUTER_LEFT -> {
                    // the generation loop passes the RIGHT or FULL join to an OUTER LEFT join alone
                    assert (joinType == JoinKind.OUTER_LEFT) == (outerJoin != null) : joinType;
                    filter = filter != null ? filter : BooleanConstant.TRUE;
                    final Record slaveNull = NullRecordFactory.getInstance(slave.getMetadata());
                    if (memoKeyIndexes == null) {
                        frame.commitResources(mark);
                        return new NestedLoopLeftJoinRecordCursorFactory(metadata, master, slave, columnSplit, filter, slaveNull, outerJoin);
                    }
                    assert masterOutput != null : "memoized join without its master output";
                    final RecordSink memoKeySink = memoKeySink(master.getMetadata(), masterOutput, memoKeyIndexes);
                    frame.commitResources(mark);
                    return new NestedLoopLeftJoinRecordCursorFactory(configuration, metadata, master, slave, columnSplit, filter, slaveNull,
                            outerJoin, memoKeySink, memoKeyTypes, memoKeyIndexes);
                }
                case RIGHT_OUTER -> {
                    filter = filter != null ? filter : BooleanConstant.TRUE;
                    final Record masterNull = NullRecordFactory.getInstance(master.getMetadata());
                    frame.commitResources(mark);
                    return new NestedLoopRightJoinRecordCursorFactory(metadata, master, slave, columnSplit, filter, masterNull);
                }
                case FULL_OUTER -> {
                    filter = filter != null ? filter : BooleanConstant.TRUE;
                    final Record masterNull = NullRecordFactory.getInstance(master.getMetadata());
                    final Record slaveNull = NullRecordFactory.getInstance(slave.getMetadata());
                    frame.commitResources(mark);
                    return new NestedLoopFullJoinRecordCursorFactory(configuration, metadata, master, slave, columnSplit, filter, masterNull, slaveNull);
                }
                case OUTER_CROSS -> {
                    if (filter != null || slaveRows == null) {
                        throw new IllegalArgumentException("outer cross join needs no ON filter and a gate");
                    }
                    frame.commitResources(mark);
                    return new OuterCrossJoinRecordCursorFactory(metadata, master, slave, columnSplit, slaveRows);
                }
                default -> throw new IllegalArgumentException("unsupported nested loop join type: " + joinType);
            }
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
    }

    /**
     * The sink that writes the values of the master columns at {@code memoKeyIndexes} as the key of a nested loop join's
     * memo, and lays out {@link #memoKeyTypes}: a SYMBOL column keys by its symbol key when its table is static, see
     * {@link OutputSchema#isSymbolTableStatic}, else by its string, and every other column by its own type.
     */
    private RecordSink memoKeySink(RecordMetadata masterMetadata, OutputSchema masterOutput, IntList memoKeyIndexes) {
        memoKeyColumns.clear();
        memoKeyTypes.clear();
        memoKeySymbolAsString.clear();
        for (int i = 0, n = memoKeyIndexes.size(); i < n; i++) {
            final int index = memoKeyIndexes.getQuick(i);
            final int type = masterMetadata.getColumnType(index);
            assert PlanToFactoryRules.isMemoKeyType(type) : "memo key of an unsupported type";
            memoKeyColumns.add(index + 1);
            if (ColumnType.isSymbol(type) && !masterOutput.isSymbolTableStatic(index)) {
                memoKeyTypes.add(STRING);
                memoKeySymbolAsString.set(index);
            } else {
                memoKeyTypes.add(type);
            }
        }
        return RecordSinkFactory.getInstance(configuration, asm, masterMetadata, memoKeyColumns, memoKeySymbolAsString);
    }

    /**
     * Joins the step at {@code position} of the join's ordered inputs to its master, without the filter of the joined
     * rows the step holds. The master holds what the generator placed from {@code placementLo} to
     * {@code slavePlacementLo}, see {@link GenerationFrame#placementMark}, and the slave what it placed from
     * {@code slavePlacementLo} on. Consumes both input factories on entry, including failure. {@code slaveRows} is the
     * gate filter of an OUTER CROSS step and {@code outerJoin} the RIGHT or FULL join an OUTER LEFT step reads, see
     * {@link #createNestedLoopJoin}.
     */
    RecordCursorFactory generate(
            GenerationFrame frame,
            JoinPlan join,
            int position,
            OutputSchema masterOutput,
            CharSequence masterAlias,
            RecordCursorFactory master,
            RecordCursorFactory slave,
            int placementLo,
            int slavePlacementLo,
            @Nullable OuterCrossJoinRecordCursorFactory.SlaveRows slaveRows,
            @Nullable RightOuterJoinRecordSource outerJoin,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final JoinInput step = join.getOrderedInputs().getQuick(position);
        final int mark = frame.markResources();
        frame.own(slave);
        frame.own(master);
        final RecordCursorFactory joined;
        try {
            final JoinKind joinType = step.getJoinType();
            if (joinType.isTemporal() || joinType == JoinKind.UNNEST) {
                throw new IllegalStateException("unsupported logical join type");
            }
            final int keyCount = step.getKeys().size();
            if ((joinType == JoinKind.CROSS || joinType == JoinKind.OUTER_CROSS) && (keyCount != 0 || step.getOnResidual() != null)) {
                throw new IllegalStateException("CROSS join has a join condition");
            }
            final RecordMetadata masterMetadata = master.getMetadata();
            final RecordMetadata slaveMetadata = slave.getMetadata();
            final boolean isSelfJoin = PlanToFactoryRules.isSelfJoin(join, position);
            assert isSelfJoin == isSelfJoin(master, slave) : "self-join differs from the factories";
            final int markoutTimestampIndex = masterOutput.getColumnIndexById(step.getMarkoutTimestampColumnId());
            final boolean isMarkout = step.getAlgorithm() == JoinInput.Algorithm.MARKOUT;
            final JoinRecordMetadata metadata = frame.own(createJoinMetadata(masterAlias, masterMetadata, step.getBindingAlias(),
                    slaveMetadata, isMarkout || !PlanToFactoryRules.isMasterTimestampKept(join, position) ? -1 : masterMetadata.getTimestampIndex()));
            final BoundExpression stepFilter = step.getMatchFilter() != null ? step.getMatchFilter() : step.getSlaveFilter();
            final Function joinFilter = stepFilter == null ? null
                    : frame.own(functionInstantiator.instantiate(stepFilter, step.getOutput(), metadata, executionContext));
            if (isMarkout) {
                assert joinFilter == null : "markout horizon join cannot have a match filter";
                final int markoutSequenceIndex = step.getInput().getOutput().getColumnIndexById(step.getMarkoutSequenceColumnId());
                frame.commitResources(mark);
                joined = createMarkoutHorizonJoin(metadata, master, slave, markoutTimestampIndex, markoutSequenceIndex);
            } else if (keyCount == 0) {
                final IntList memoKeyColumnIds = step.getMemoKeyColumnIds();
                IntList memoKeyIndexes = null;
                if (memoKeyColumnIds.size() > 0) {
                    memoKeyIndexes = new IntList(memoKeyColumnIds.size());
                    for (int i = 0, n = memoKeyColumnIds.size(); i < n; i++) {
                        final int index = masterOutput.getColumnIndexById(memoKeyColumnIds.getQuick(i));
                        assert index >= 0 : "memo key is not a master column";
                        memoKeyIndexes.add(index);
                    }
                }
                frame.commitResources(mark);
                joined = createNestedLoopJoin(frame, metadata, master, slave, joinType, joinFilter, slaveRows, outerJoin, masterOutput,
                        memoKeyIndexes);
            } else {
                final JoinKeyLayout joinKeys = frame.joinKeys;
                resolveKeys(masterOutput, step.getInput().getOutput(), step.getKeys(), joinKeys);
                layOutKeys(joinKeys, step, isSelfJoin, masterMetadata, slaveMetadata);
                Function nullKeyCheck = null;
                Function slaveNullKeyCheck = null;
                if (step.getNullKeyCheck() != null) {
                    nullKeyCheck = frame.own(functionInstantiator.instantiate(step.getNullKeyCheck(), masterOutput, masterMetadata, executionContext));
                }
                if (step.getSlaveNullKeyCheck() != null) {
                    slaveNullKeyCheck = frame.own(functionInstantiator.instantiate(step.getSlaveNullKeyCheck(), step.getInput().getOutput(), slaveMetadata, executionContext));
                }
                if (PlanToFactoryRules.isSlaveEmptied(step)) {
                    frame.untrack(mark, slave);
                    slave = frame.own(frame.emptied(slavePlacementLo, frame.placementMark(), slave));
                } else if (PlanToFactoryRules.isMasterEmptied(step)) {
                    frame.untrack(mark, master);
                    master = frame.own(frame.emptied(placementLo, slavePlacementLo, master));
                }
                final RecordCursorFactory nullKeyGate = step.getNullKeyGate() != null ? frame.own(generateNullKeyGate(frame, step, executionContext)) : null;
                final JoinKeyTableRead keyTableRead = createKeyTableRead(frame, step);
                final JoinKeyTable keyTable = joinType == JoinKind.INNER ? frame.claimKeyTable(step) : null;
                final Plannable condition = createCondition(step);
                frame.commitResources(mark);
                joined = createHashJoin(frame, metadata, master, slave, step, joinFilter, nullKeyCheck, slaveNullKeyCheck, nullKeyGate,
                        keyTableRead, keyTable, condition);
            }
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
        return joined;
    }

    /**
     * Builds the master input of the join. The build of the master input of the join a MASTER_SUFFIX LIMIT reads is
     * the only one that may take that LIMIT, see {@link FilterFactoryGenerator#instantiateMasterSuffixLimit}: the
     * generator builds the master input before the other inputs, and its scan is reached from the master input
     * through projections and a filter only, see {@link PlanToFactoryRules#masterSuffixScan}. Another build of that
     * scan plan, of a source read or of the gate of a NULL-extending step, follows its first build, see
     * {@link SqlCodeGenerator#generate}, and reads every row.
     */
    private RecordCursorFactory generateMaster(GenerationFrame frame, JoinPlan join, LogicalPlan master, SqlExecutionContext executionContext)
            throws SqlException {
        if (frame.masterSuffixLimit == null || frame.masterSuffixJoin != join) {
            return codeGenerator.generate(frame, master, executionContext);
        }
        frame.isMasterSuffixMasterBuilding = true;
        try {
            return codeGenerator.generate(frame, master, executionContext);
        } finally {
            frame.isMasterSuffixMasterBuilding = false;
        }
    }

    RecordCursorFactory generateJoin(GenerationFrame frame, JoinPlan join, SqlExecutionContext executionContext) throws SqlException {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final JoinInput first = ordered.getQuick(0);
        final int pendingKeyTableCount = frame.pendingKeyTableCount();
        final int placementLo = frame.placementMark();
        RecordCursorFactory master = generateMaster(frame, join, first.getInput(), executionContext);
        CharSequence masterAlias = first.getBindingAlias();
        OutputSchema masterOutput = first.getOutput();
        try {
            frame.addShared(first.getInput(), master);
        } catch (Throwable th) {
            Misc.free(master, th);
            throw th;
        }
        OuterCrossJoinRecordCursorFactory.SlaveRows slaveRows = null;
        // the factory of the latest RIGHT or FULL step, whose record an OUTER LEFT step reads, see
        // LogicalPlans.masterNullingPosition()
        RightOuterJoinRecordSource outerJoin = null;
        int outerJoinPosition = -1;
        for (int i = 1, n = ordered.size(); i < n; i++) {
            final JoinInput step = ordered.getQuick(i);
            if (step.getJoinType() == JoinKind.UNNEST) {
                master = generateUnnest(frame, step.getUnnest(), masterOutput, master,
                        masterAlias, step.getBindingAlias(), executionContext);
                if (step.getJoinedRowFilter() != null) {
                    master = filterGenerator.generatePostJoin(frame, step, step.getJoinedRowFilter(), master, placementLo, executionContext);
                }
                masterOutput = step.getOutput();
                masterAlias = null;
                continue;
            }
            if (step.getAlgorithm() == JoinInput.Algorithm.TEMPORAL_STOLEN_FILTER) {
                master = generateStolenFilterTemporal(frame, step, PlanToFactoryRules.isSelfJoin(join, i), masterOutput, masterAlias, master,
                        placementLo, executionContext);
                masterOutput = step.getOutput();
                masterAlias = null;
                continue;
            }
            if (step.getMasterCopy() != null) {
                // the step reads the rows of the join of the inputs before it back by row id
                master = RowCopies.copy(configuration, asm, entityColumnFilter, master, step.getMasterCopy());
            }
            final int slavePlacementLo = frame.placementMark();
            RecordCursorFactory slave;
            try {
                slave = codeGenerator.generate(frame, step.getInput(), executionContext);
            } catch (Throwable th) {
                Misc.free(master, th);
                throw th;
            }
            try {
                frame.addShared(step.getInput(), slave);
            } catch (Throwable th) {
                Misc.free(slave, th);
                Misc.free(master, th);
                throw th;
            }
            final OuterCrossJoinRecordCursorFactory.SlaveRows stepSlaveRows = slaveRows;
            slaveRows = null;
            if (i + 1 < n && ordered.getQuick(i + 1).getJoinType() == JoinKind.OUTER_CROSS) {
                try {
                    final CharSequence nextAlias = ordered.getQuick(i + 1).getBindingAlias();
                    slaveRows = new OuterCrossJoinRecordCursorFactory.SlaveRows(nextAlias);
                    master = new RuntimeConstGateRecordCursorFactory(master, slaveRows);
                } catch (Throwable th) {
                    Misc.free(slave, th);
                    Misc.free(master, th);
                    throw th;
                }
            }
            master = switch (step.getJoinType()) {
                case ASOF, LT ->
                        generateTemporal(frame, step, PlanToFactoryRules.isSelfJoin(join, i), masterOutput, masterAlias, master,
                                slave, slave.getMetadata(), null, null, placementLo, executionContext);
                case SPLICE ->
                        generateSplice(frame, step, PlanToFactoryRules.isSelfJoin(join, i), masterOutput, masterAlias, master, slave,
                                placementLo, executionContext);
                default -> {
                    final JoinKind joinType = step.getJoinType();
                    assert joinType != JoinKind.OUTER_LEFT || outerJoinPosition == LogicalPlans.masterNullingPosition(ordered, i)
                            : "OUTER LEFT step reads another RIGHT or FULL step";
                    final RecordCursorFactory joined = generate(frame, join, i, masterOutput, masterAlias, master, slave, placementLo,
                            slavePlacementLo, stepSlaveRows, joinType == JoinKind.OUTER_LEFT ? outerJoin : null, executionContext);
                    if (joinType == JoinKind.RIGHT_OUTER || joinType == JoinKind.FULL_OUTER) {
                        outerJoin = (RightOuterJoinRecordSource) joined;
                        outerJoinPosition = i;
                    }
                    final BoundExpression filter = step.getJoinedRowFilter();
                    yield filter == null ? joined : filterGenerator.generatePostJoin(frame, step, filter, joined, placementLo, executionContext);
                }
            };
            masterOutput = step.getOutput();
            masterAlias = null;
        }
        assert frame.pendingKeyTableCount() == pendingKeyTableCount : "key table of a join step the generator built no hash join for";
        return master;
    }

    /**
     * Builds the ASOF join by the recorded algorithm and, for a keyed join that navigates the time frames of its slave,
     * the recorded time-frame scan, mapping master key values onto the static symbol tables of the slave as the keys
     * record, see {@link JoinKey#getMapping}. Prepared keys must be installed before entry. Consumes both factories and
     * the key check, including failure.
     */
    RecordCursorFactory generateJoinAsof(
            GenerationFrame frame,
            JoinInput.Algorithm algorithm,
            @Nullable JoinInput.TimeFrameScan timeFrameScan,
            RecordCursorFactory master,
            RecordMetadata masterMetadata,
            CharSequence masterAlias,
            RecordCursorFactory slave,
            RecordMetadata slaveMetadata,
            @Nullable IntList slaveCrossIndex,
            @Nullable PreparedFilter stolenFilter,
            CharSequence slaveAlias,
            Plannable condition,
            long toleranceInterval,
            @Nullable Function keyCheck
    ) {
        final JoinKeyLayout joinKeys = frame.joinKeys;
        final int mark = frame.markResources();
        frame.own(slave);
        frame.own(master);
        frame.own(keyCheck);
        try {
            if (algorithm == JoinInput.Algorithm.FULL_FAT_TEMPORAL) {
                frame.commitResources(mark);
                return createFullFatJoin(
                        frame,
                        master,
                        masterMetadata,
                        masterAlias,
                        slave,
                        slaveMetadata,
                        slaveAlias,
                        CREATE_FULL_FAT_AS_OF_JOIN,
                        condition,
                        toleranceInterval,
                        keyCheck
                );
            }

            final JoinRecordMetadata joinMetadata = frame.own(createJoinMetadata(masterAlias, masterMetadata, slaveAlias, slaveMetadata));
            if (hasJoinKeys(frame)) {
                final int joinColumnSplit = masterMetadata.getColumnCount();
                if (stolenFilter != null) {
                    joinKeys.prepareSinks(configuration, asm, masterMetadata, slaveMetadata);
                    final Record slaveNull = NullRecordFactory.getInstance(slaveMetadata);
                    final Function filter = frame.own(stolenFilter.adopt().takeFilter());
                    assert filter != null : "a stolen filter holds its filter";
                    final int slaveTimestampIndex = slaveMetadata.getTimestampIndex();
                    frame.commitResources(mark);
                    return new FilteredAsOfJoinFastRecordCursorFactory(
                            configuration,
                            joinMetadata,
                            master,
                            joinKeys.masterSink,
                            slave,
                            joinKeys.slaveSink,
                            filter,
                            joinColumnSplit,
                            slaveNull,
                            slaveCrossIndex,
                            slaveTimestampIndex,
                            toleranceInterval,
                            joinKeys.masterSymbolKeys,
                            joinKeys.slaveSymbolKeys,
                            keyCheck
                    );
                }
                if (algorithm == JoinInput.Algorithm.TEMPORAL_TIME_FRAME) {
                    final int slaveSymbolColumnIndex = joinKeys.slaveColumns.getColumnIndexFactored(0);
                    if (ParanoiaState.PLAN_PARANOIA_MODE && (timeFrameScan == JoinInput.TimeFrameScan.DENSE && joinKeys.isSingleSymbolKey()
                            || timeFrameScan == JoinInput.TimeFrameScan.INDEXED && !slaveMetadata.isColumnIndexed(slaveSymbolColumnIndex))) {
                        throw new AssertionError("recorded ASOF time-frame scan differs from the join keys");
                    }
                    switch (timeFrameScan) {
                        case DENSE_SINGLE_SYMBOL -> {
                            final SymbolJoinKeyMapping symbolJoinKeyMapping = joinKeys.singleSymbolKeyMapping(configuration);
                            frame.commitResources(mark);
                            return new AsOfJoinDenseSingleSymbolRecordCursorFactory(
                                    configuration,
                                    joinMetadata,
                                    master,
                                    slave,
                                    joinColumnSplit,
                                    slaveSymbolColumnIndex,
                                    symbolJoinKeyMapping,
                                    condition,
                                    toleranceInterval,
                                    keyCheck
                            );
                        }
                        case DENSE -> {
                            joinKeys.prepareSinks(configuration, asm, masterMetadata, slaveMetadata);
                            frame.commitResources(mark);
                            return new AsOfJoinDenseRecordCursorFactory(
                                    configuration,
                                    joinMetadata,
                                    master,
                                    joinKeys.masterSink,
                                    slave,
                                    joinKeys.slaveSink,
                                    joinColumnSplit,
                                    joinKeys.keyTypes,
                                    condition,
                                    toleranceInterval,
                                    joinKeys.masterSymbolKeys,
                                    joinKeys.slaveSymbolKeys,
                                    keyCheck
                            );
                        }
                        case INDEXED -> {
                            final SymbolJoinKeyMapping symbolJoinKeyMapping = joinKeys.singleSymbolKeyMapping(configuration);
                            frame.commitResources(mark);
                            return new AsOfJoinIndexedRecordCursorFactory(
                                    configuration,
                                    joinMetadata,
                                    master,
                                    slave,
                                    joinColumnSplit,
                                    slaveSymbolColumnIndex,
                                    symbolJoinKeyMapping,
                                    condition,
                                    toleranceInterval,
                                    keyCheck
                            );
                        }
                        case MEMOIZED, MEMOIZED_DRIVEBY -> {
                            final SymbolJoinKeyMapping symbolJoinKeyMapping = joinKeys.singleSymbolKeyMapping(configuration);
                            frame.commitResources(mark);
                            return new AsOfJoinMemoizedRecordCursorFactory(
                                    configuration,
                                    joinMetadata,
                                    master,
                                    slave,
                                    joinColumnSplit,
                                    slaveSymbolColumnIndex,
                                    symbolJoinKeyMapping,
                                    condition,
                                    toleranceInterval,
                                    timeFrameScan == JoinInput.TimeFrameScan.MEMOIZED_DRIVEBY,
                                    keyCheck
                            );
                        }
                        case FAST -> {
                        }
                        case null -> throw new IllegalStateException("ASOF time-frame scan is not planned");
                    }
                    // A single mapped key compares the slave's symbol keys, mapped from the master's values, instead
                    // of symbols as strings.
                    final SymbolShortCircuit symbolShortCircuit = joinKeys.prepareKeySinks(configuration, asm, masterMetadata, slaveMetadata);
                    frame.commitResources(mark);
                    return new AsOfJoinFastRecordCursorFactory(
                            configuration,
                            joinMetadata,
                            master,
                            joinKeys.masterSink,
                            slave,
                            joinKeys.slaveSink,
                            joinColumnSplit,
                            symbolShortCircuit,
                            condition,
                            toleranceInterval,
                            joinKeys.masterSymbolKeys,
                            joinKeys.slaveSymbolKeys,
                            keyCheck
                    );
                }

                // fallback for keyed join when no optimizations are applicable, or when asof_linear hint is used: a
                // single mapped key still compares symbol keys instead of symbols as strings
                joinKeys.prepareKeySinks(configuration, asm, masterMetadata, slaveMetadata);
                frame.commitResources(mark);
                return new AsOfJoinLightRecordCursorFactory(
                        configuration,
                        joinMetadata,
                        master,
                        slave,
                        joinKeys.keyTypes,
                        joinKeys.masterSink,
                        joinKeys.slaveSink,
                        joinKeys.symbolKeyMapping,
                        joinColumnSplit,
                        condition,
                        toleranceInterval,
                        joinKeys.masterSymbolKeys,
                        joinKeys.slaveSymbolKeys,
                        keyCheck
                );
            }

            // reaching this point means the join is non-keyed
            final int masterColumnCount = masterMetadata.getColumnCount();
            if (stolenFilter != null) {
                final Record slaveNull = NullRecordFactory.getInstance(slaveMetadata);
                final Function filter = frame.own(stolenFilter.adopt().takeFilter());
                assert filter != null : "a stolen filter holds its filter";
                final int slaveTimestampIndex = slaveMetadata.getTimestampIndex();
                frame.commitResources(mark);
                return new FilteredAsOfJoinNoKeyFastRecordCursorFactory(
                        configuration,
                        joinMetadata,
                        master,
                        slave,
                        filter,
                        masterColumnCount,
                        slaveNull,
                        slaveCrossIndex,
                        slaveTimestampIndex,
                        toleranceInterval
                );
            }
            if (algorithm == JoinInput.Algorithm.TEMPORAL_TIME_FRAME) {
                frame.commitResources(mark);
                return new AsOfJoinNoKeyFastRecordCursorFactory(
                        configuration,
                        joinMetadata,
                        master,
                        slave,
                        masterColumnCount,
                        toleranceInterval
                );
            }
            // fallback for non-keyed join when no optimizations are applicable, or the asof_linear hint is used:
            frame.commitResources(mark);
            return new AsOfJoinLightNoKeyRecordCursorFactory(
                    joinMetadata,
                    master,
                    slave,
                    masterColumnCount,
                    toleranceInterval
            );
        } catch (Throwable t) {
            frame.releaseResources(mark, t);
            throw t;
        }
    }

    /**
     * Prepared keys must be installed before entry. Consumes both factories and the key check, including failure.
     */
    RecordCursorFactory generateJoinLt(
            GenerationFrame frame,
            JoinInput.Algorithm algorithm,
            RecordCursorFactory master,
            RecordMetadata masterMetadata,
            CharSequence masterAlias,
            RecordCursorFactory slave,
            RecordMetadata slaveMetadata,
            CharSequence slaveAlias,
            Plannable condition,
            long toleranceInterval,
            @Nullable Function keyCheck
    ) {
        final int mark = frame.markResources();
        frame.own(slave);
        frame.own(master);
        frame.own(keyCheck);
        try {
            if (algorithm == JoinInput.Algorithm.FULL_FAT_TEMPORAL) {
                frame.commitResources(mark);
                return createFullFatJoin(
                        frame,
                        master,
                        masterMetadata,
                        masterAlias,
                        slave,
                        slaveMetadata,
                        slaveAlias,
                        CREATE_FULL_FAT_LT_JOIN,
                        condition,
                        toleranceInterval,
                        keyCheck
                );
            }

            final JoinRecordMetadata joinMetadata = frame.own(createJoinMetadata(masterAlias, masterMetadata, slaveAlias, slaveMetadata));
            final int columnSplit = masterMetadata.getColumnCount();
            if (hasJoinKeys(frame)) {
                final JoinKeyLayout joinKeys = frame.joinKeys;
                joinKeys.prepareSinks(configuration, asm, masterMetadata, slaveMetadata);
                final ArrayColumnTypes valueTypes = frame.valueTypes;
                valueTypes.clear();
                valueTypes.add(LONG);
                frame.commitResources(mark);
                return new LtJoinLightRecordCursorFactory(
                        configuration,
                        joinMetadata,
                        master,
                        slave,
                        joinKeys.keyTypes,
                        valueTypes,
                        joinKeys.masterSink,
                        joinKeys.slaveSink,
                        columnSplit,
                        condition,
                        toleranceInterval,
                        joinKeys.masterSymbolKeys,
                        joinKeys.slaveSymbolKeys,
                        keyCheck
                );
            }

            if (algorithm == JoinInput.Algorithm.TEMPORAL_TIME_FRAME) {
                frame.commitResources(mark);
                return new LtJoinNoKeyFastRecordCursorFactory(
                        configuration,
                        joinMetadata,
                        master,
                        slave,
                        columnSplit,
                        toleranceInterval
                );
            }

            frame.commitResources(mark);
            return new LtJoinNoKeyRecordCursorFactory(
                    joinMetadata,
                    master,
                    slave,
                    columnSplit,
                    toleranceInterval
            );
        } catch (Throwable t) {
            frame.releaseResources(mark, t);
            throw t;
        }
    }

    /**
     * Prepared keys must be installed before entry. Consumes both factories, including failure. Operator planning
     * validates that both support random access.
     */
    RecordCursorFactory generateJoinSplice(
            GenerationFrame frame,
            RecordCursorFactory master,
            RecordMetadata masterMetadata,
            CharSequence masterAlias,
            RecordCursorFactory slave,
            RecordMetadata slaveMetadata,
            CharSequence slaveAlias,
            Plannable condition
    ) {
        assert master.recordCursorSupportsRandomAccess() && slave.recordCursorSupportsRandomAccess() : "splice join input lacks random access";
        final int mark = frame.markResources();
        frame.own(slave);
        frame.own(master);
        try {
            // Neither side's timestamp describes the combined SPLICE stream.
            final JoinRecordMetadata joinMetadata = frame.own(createJoinMetadata(masterAlias, masterMetadata, slaveAlias, slaveMetadata, -1));
            final JoinKeyLayout joinKeys = frame.joinKeys;
            final RecordSink masterKeySink = joinKeys.createMasterSink(configuration, asm, masterMetadata);
            final RecordSink slaveKeySink = joinKeys.createSlaveSink(configuration, asm, slaveMetadata);
            final ArrayColumnTypes valueTypes = frame.valueTypes;
            valueTypes.clear();
            valueTypes.add(LONG); // the offset of the key's state
            final int columnSplit = masterMetadata.getColumnCount();
            frame.commitResources(mark);
            return new SpliceJoinLightRecordCursorFactory(configuration, joinMetadata, master, slave, joinKeys.keyTypes,
                    valueTypes, masterKeySink, slaveKeySink, columnSplit, condition);
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
    }

    /**
     * Consumes both factories on entry. The joined factories hold what the generator placed from
     * {@code placementLo} on, see {@link GenerationFrame#placementMark}. {@code isSelfJoin} is
     * {@link PlanToFactoryRules#isSelfJoin} of the step.
     */
    RecordCursorFactory generateSplice(
            GenerationFrame frame,
            JoinInput step,
            boolean isSelfJoin,
            OutputSchema masterOutput,
            CharSequence masterAlias,
            RecordCursorFactory master,
            RecordCursorFactory slave,
            int placementLo,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final int mark = frame.markResources();
        frame.own(slave);
        frame.own(master);
        try {
            if (step.getJoinType() != JoinKind.SPLICE) {
                throw new IllegalStateException("unsupported logical splice join type");
            }
            final RecordMetadata masterMetadata = master.getMetadata();
            final RecordMetadata slaveMetadata = slave.getMetadata();
            assert masterMetadata.getTimestampIndex() >= 0 && slaveMetadata.getTimestampIndex() >= 0;
            if (step.getOnResidual() != null) {
                throw new IllegalStateException("SPLICE join has an ON residual");
            }
            assert isSelfJoin == isSelfJoin(master, slave) : "self-join differs from the factories";
            final JoinKeyLayout joinKeys = frame.joinKeys;
            resolveKeys(masterOutput, step.getInput().getOutput(), step.getKeys(), joinKeys);
            layOutKeys(joinKeys, step, isSelfJoin, masterMetadata, slaveMetadata);
            // Unlike ASOF/LT, designated-timestamp equality remains an actual SPLICE key.
            final Plannable condition = joinKeys.masterIndexes.size() == 0 ? null : createCondition(step);
            final CharSequence slaveAlias = step.getBindingAlias();
            frame.commitResources(mark);
            final RecordCursorFactory joined = generateJoinSplice(frame, master, masterMetadata, masterAlias, slave, slaveMetadata,
                    slaveAlias, condition);
            return step.getJoinedRowFilter() == null ? joined
                    : filterGenerator.generatePostJoin(frame, step, step.getJoinedRowFilter(), joined, placementLo, executionContext);
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
    }

    /**
     * Builds the ASOF join step that steals the filter of its slave: the join reads the time frames under the filter,
     * through the columns of the selection the generator builds the slave from, if any. The joined factories hold the
     * what the generator placed from {@code placementLo} on, see {@link GenerationFrame#placementMark}.
     * Consumes the master, including on failure. {@code isSelfJoin} is {@link PlanToFactoryRules#isSelfJoin} of the step.
     */
    RecordCursorFactory generateStolenFilterTemporal(
            GenerationFrame frame,
            JoinInput step,
            boolean isSelfJoin,
            OutputSchema masterOutput,
            CharSequence masterAlias,
            RecordCursorFactory master,
            int placementLo,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final ProjectPlan projection = PlanToFactoryRules.temporalSlaveProjection(step.getInput());
        final PreparedFilter prepared = frame.pushPreparedFilter();
        Throwable primary = null;
        try {
            final RecordCursorFactory slave;
            try {
                slave = codeGenerator.generateStolenFilter(frame, PlanToFactoryRules.temporalStolenFilter(step.getInput()), prepared, executionContext);
            } catch (Throwable th) {
                Misc.free(master, th);
                throw th;
            }
            final RecordMetadata slaveMetadata;
            final IntList crossIndex;
            final CodegenSupport.ProjectedSelection selection = frame.projectedSelection;
            try {
                selection.of(projection, slave.getMetadata());
                slaveMetadata = selection.metadata;
                crossIndex = selection.crossIndex;
            } catch (Throwable th) {
                Misc.free(slave, th);
                Misc.free(master, th);
                throw th;
            } finally {
                selection.clear();
            }
            return generateTemporal(frame, step, isSelfJoin, masterOutput, masterAlias, master, slave, slaveMetadata, crossIndex,
                    prepared, placementLo, executionContext);
        } catch (Throwable th) {
            primary = th;
            throw th;
        } finally {
            frame.popPreparedFilter(primary);
        }
    }

    /**
     * Consumes both factories on entry. The joined factories hold what the generator placed from
     * {@code placementLo} on, see {@link GenerationFrame#placementMark}. {@code isSelfJoin} is
     * {@link PlanToFactoryRules#isSelfJoin} of the step.
     */
    RecordCursorFactory generateTemporal(
            GenerationFrame frame,
            JoinInput step,
            boolean isSelfJoin,
            OutputSchema masterOutput,
            CharSequence masterAlias,
            RecordCursorFactory master,
            RecordCursorFactory slave,
            RecordMetadata slaveMetadata,
            @Nullable IntList slaveCrossIndex,
            @Nullable PreparedFilter stolenFilter,
            int placementLo,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final int mark = frame.markResources();
        frame.own(slave);
        frame.own(master);
        try {
            final JoinKind joinType = step.getJoinType();
            if (joinType != JoinKind.ASOF && joinType != JoinKind.LT) {
                throw new IllegalStateException("unsupported logical temporal join type");
            }
            final RecordMetadata masterMetadata = master.getMetadata();
            final JoinKeyLayout joinKeys = frame.joinKeys;
            assert masterMetadata.getTimestampIndex() >= 0 && slaveMetadata.getTimestampIndex() >= 0;
            if (step.getOnResidual() != null) {
                throw new IllegalStateException("temporal join has an ON residual");
            }
            assert isSelfJoin == isSelfJoin(master, slave) : "self-join differs from the factories";
            final boolean isKeyed = LogicalPlans.isKeyedTemporalJoin(step, masterOutput, masterMetadata.getTimestampIndex(),
                    slaveMetadata.getTimestampIndex());
            if (isKeyed) {
                resolveKeys(masterOutput, step.getInput().getOutput(), step.getKeys(), joinKeys);
            } else {
                joinKeys.clearKeys();
            }
            layOutKeys(joinKeys, step, isSelfJoin, masterMetadata, slaveMetadata);
            final long toleranceInterval = step.getToleranceInterval();
            final JoinInput.Algorithm algorithm = step.getAlgorithm();
            final Plannable condition = createCondition(step);
            Function keyCheck = null;
            if (step.getKeyCheck() != null) {
                keyCheck = frame.own(functionInstantiator.instantiate(step.getKeyCheck(), masterOutput, masterMetadata, executionContext));
            }
            final CharSequence slaveAlias = step.getBindingAlias();
            final JoinInput.TimeFrameScan timeFrameScan = step.getTimeFrameScan();
            frame.commitResources(mark);
            final RecordCursorFactory joined = joinType == JoinKind.ASOF
                    ? generateJoinAsof(frame, algorithm, timeFrameScan, master, masterMetadata, masterAlias,
                    slave, slaveMetadata, slaveCrossIndex, stolenFilter, slaveAlias, condition, toleranceInterval, keyCheck)
                    : generateJoinLt(frame, algorithm, master, masterMetadata, masterAlias, slave, slaveMetadata,
                    slaveAlias, condition, toleranceInterval, keyCheck);
            final RecordCursorFactory restored = algorithm != JoinInput.Algorithm.FULL_FAT_TEMPORAL ? joined
                    : restoreTemporalOutput(frame, joined, masterMetadata.getColumnCount(), step.getInput().getOutput(), slaveMetadata.getTimestampIndex(),
                    joinKeys.slaveIndexes, step.getOutput());
            return step.getJoinedRowFilter() == null ? restored
                    : filterGenerator.generatePostJoin(frame, step, step.getJoinedRowFilter(), restored, placementLo, executionContext);
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
    }

    /**
     * Consumes the master and argument functions on entry, including failure.
     */
    RecordCursorFactory generateUnnest(
            RecordCursorFactory masterFactory,
            CharSequence masterAlias,
            CharSequence unnestAlias,
            ObjList<Function> functions,
            ObjList<ObjList<CharSequence>> jsonColumnNames,
            ObjList<IntList> jsonColumnTypes,
            ObjList<CharSequence> columnAliases,
            boolean isStandalone,
            boolean hasOrdinality
    ) {
        JoinRecordMetadata outputMetadata = null;
        final ObjList<UnnestSource> sources = new ObjList<>(functions.size());
        final int columnSplit;
        final ObjList<CharSequence> columnNames;
        try {
            final int exprCount = functions.size();
            int outputCount = 0;
            for (int i = 0; i < exprCount; i++) {
                final ObjList<CharSequence> names = jsonColumnNames.getQuiet(i);
                outputCount += names == null ? 1 : names.size();
            }
            final int totalUnnestColumns = outputCount + (hasOrdinality ? 1 : 0);
            final RecordMetadata masterMetadata = masterFactory.getMetadata();
            columnSplit = isStandalone ? 0 : masterMetadata.getColumnCount();
            outputMetadata = new JoinRecordMetadata(configuration, columnSplit + totalUnnestColumns);
            if (!isStandalone) {
                outputMetadata.copyColumnMetadataFrom(masterAlias, masterMetadata);
                outputMetadata.setTimestampIndex(masterMetadata.getTimestampIndex());
            }
            columnNames = new ObjList<>(totalUnnestColumns);
            int aliasIndex = 0;
            for (int i = 0; i < exprCount; i++) {
                final Function function = functions.getQuick(i);
                final ObjList<CharSequence> declaredNames = jsonColumnNames.getQuiet(i);
                if (declaredNames != null) {
                    final ObjList<CharSequence> names = new ObjList<>(declaredNames.size());
                    for (int j = 0; j < declaredNames.size(); j++) {
                        names.add(Chars.toString(declaredNames.getQuick(j)));
                    }
                    final IntList types = jsonColumnTypes.getQuick(i);
                    sources.add(new JsonUnnestSource(function, names, types, configuration.getJsonUnnestMaxValueSize()));
                    for (int j = 0; j < names.size(); j++) {
                        final String name = Chars.toString(aliasIndex < columnAliases.size()
                                ? columnAliases.getQuick(aliasIndex) : names.getQuick(j));
                        columnNames.add(name);
                        outputMetadata.add(unnestAlias, name, types.getQuick(j), IndexType.NONE, 0, false, null);
                        aliasIndex++;
                    }
                } else {
                    sources.add(new ArrayUnnestSource(function));
                    final String name = aliasIndex < columnAliases.size()
                            ? Chars.toString(columnAliases.getQuick(aliasIndex))
                            : outputCount == 1 ? "value" : "value" + (aliasIndex + 1);
                    columnNames.add(name);
                    final int type = function.getType();
                    final int elementType = ColumnType.decodeArrayElementType(type);
                    final int dimensions = ColumnType.decodeArrayDimensionality(type);
                    final int outputType = dimensions > 1
                            ? ColumnType.encodeArrayType((short) elementType, dimensions - 1) : elementType;
                    outputMetadata.add(unnestAlias, name, outputType, IndexType.NONE, 0, false, null);
                    aliasIndex++;
                }
            }
            if (hasOrdinality) {
                final String name = columnAliases.size() == totalUnnestColumns
                        ? Chars.toString(columnAliases.getQuick(outputCount)) : "ordinality";
                columnNames.add(name);
                outputMetadata.add(unnestAlias, name, ColumnType.LONG, IndexType.NONE, 0, false, null);
            }
        } catch (Throwable th) {
            Misc.free(outputMetadata, th);
            Misc.freeObjList(functions, th);
            Misc.freeObjListIfCloseable(sources, th);
            Misc.free(masterFactory, th);
            throw th;
        }
        return new UnnestRecordCursorFactory(outputMetadata, masterFactory, functions, sources,
                columnSplit, hasOrdinality, columnNames);
    }

    /**
     * Consumes the master on entry; bound arguments read its final physical column layout.
     */
    RecordCursorFactory generateUnnest(
            GenerationFrame frame,
            UnnestSpec spec,
            OutputSchema input,
            RecordCursorFactory masterFactory,
            CharSequence masterAlias,
            CharSequence unnestAlias,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final int mark = frame.markResources();
        frame.own(masterFactory);
        try {
            final ObjList<Function> functions = frame.ownList(new ObjList<>(spec.getExpressions().size()));
            final RecordMetadata metadata = masterFactory.getMetadata();
            for (int i = 0; i < spec.getExpressions().size(); i++) {
                final BoundExpression expression = spec.getExpressions().getQuick(i);
                final Function function = functionInstantiator.instantiate(expression, input, metadata, executionContext);
                functions.add(function);
            }
            frame.commitResources(mark);
            return generateUnnest(masterFactory, masterAlias, unnestAlias, functions,
                    spec.getJsonColumnNames(), spec.getJsonColumnTypes(), spec.getColumnAliases(), spec.isStandalone(), spec.hasOrdinality());
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
    }

    RecordCursorFactory generateWindowJoin(GenerationFrame frame, WindowJoinPlan windowJoin, ProjectPlan projection, SqlExecutionContext executionContext)
            throws SqlException {
        final int placementLo = frame.placementMark();
        final ObjList<WindowJoinStep> steps = windowJoin.getSteps();
        final boolean isFilterStolen = steps.size() > 0 && steps.getQuick(0).getAlgorithm() != null && steps.getQuick(0).getAlgorithm().isFilterStolen();
        final PreparedFilter prepared = frame.pushPreparedFilter(isFilterStolen);
        final RecordCursorFactory master;
        Throwable primary = null;
        try {
            RecordCursorFactory current = codeGenerator.generateSource(frame, windowJoin.getMaster(), prepared, executionContext);
            for (int i = 0, n = steps.size(); i < n; i++) {
                final WindowJoinStep step = steps.getQuick(i);
                final RecordCursorFactory slave;
                try {
                    slave = codeGenerator.generate(frame, step.getSlave(), executionContext);
                } catch (Throwable th) {
                    Misc.free(current, th);
                    throw th;
                }
                current = generateWindowJoin(frame, windowJoin, i, i == n - 1 ? projection : null, current, slave,
                        i == 0 ? prepared : null, executionContext);
            }
            master = current;
        } catch (Throwable th) {
            primary = th;
            throw th;
        } finally {
            frame.popPreparedFilter(isFilterStolen, primary);
        }
        return windowJoin.isEmpty() ? frame.emptied(placementLo, frame.placementMark(), master) : master;
    }

    RecordCursorFactory generateWindowJoin(
            GenerationFrame frame,
            WindowJoinPlan plan,
            int stepIndex,
            @Nullable ProjectPlan projection,
            RecordCursorFactory master,
            RecordCursorFactory slave,
            @Nullable PreparedFilter stolenFilter,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final ArrayColumnTypes valueTypes = frame.valueTypes;
        final WindowJoinStep step = plan.getSteps().getQuick(stepIndex);
        final int mark = frame.markResources();
        frame.own(slave);
        frame.own(master);
        try {
            final RecordMetadata masterMetadata = master.getMetadata();
            final RecordMetadata slaveMetadata = slave.getMetadata();
            assert masterMetadata.getTimestampIndex() >= 0 && slaveMetadata.getTimestampIndex() >= 0;
            final int masterTimestampType = masterMetadata.getTimestampType();
            final TimestampDriver timestampDriver = getTimestampDriver(masterTimestampType);
            final boolean isDynamicWindow = step.isDynamic();
            long lo = step.getLo();
            long hi = step.getHi();
            if (step.getLoExpression() == null && step.getLoTimeUnit() != 0) {
                lo = WindowContextImpl.toTimestampUnits(masterTimestampType, lo, step.getLoTimeUnit(), step.getLoPosition(), "start");
            }
            if (step.getHiExpression() == null && step.getHiTimeUnit() != 0) {
                hi = WindowContextImpl.toTimestampUnits(masterTimestampType, hi, step.getHiTimeUnit(), step.getHiPosition(), "end");
            }
            Function windowLoFunc = null;
            Function windowHiFunc = null;
            if (step.getLoExpression() != null) {
                windowLoFunc = frame.own(functionInstantiator.instantiate(step.getLoExpression(), step.getMasterScope(), masterMetadata, executionContext));
            }
            if (step.getHiExpression() != null) {
                windowHiFunc = frame.own(functionInstantiator.instantiate(step.getHiExpression(), step.getMasterScope(), masterMetadata, executionContext));
            }
            assert isDynamicWindow || hi >= lo * -1;

            final OutputSchema scope = step.getScope();
            final int splitIndex = masterMetadata.getColumnCount();
            final JoinRecordMetadata joinMetadata = frame.own(createJoinMetadata(stepIndex == 0 ? step.getMasterAlias() : null, masterMetadata, step.getSlaveAlias(),
                    slaveMetadata, masterMetadata.getTimestampIndex()));
            final ObjList<FunctionExpression> aggregates = step.getAggregates();
            final ObjList<GroupByFunction> groupByFunctions = frame.ownList(new ObjList<>(aggregates.size()));
            instantiateWindowJoinAggregates(aggregates, scope, joinMetadata, groupByFunctions,
                    valueTypes, functionInstantiator, executionContext, null);
            final GenericRecordMetadata innerMetadata = windowJoinInnerMetadata(plan, stepIndex, masterMetadata, joinMetadata, groupByFunctions);
            GenericRecordMetadata outerMetadata = innerMetadata;
            IntList columnIndex = null;
            if (projection != null) {
                outerMetadata = new GenericRecordMetadata();
                columnIndex = projectWindowJoinOutput(projection, plan.getOutput(), innerMetadata, outerMetadata);
            }

            int masterSymbolIndex = -1;
            int slaveSymbolIndex = -1;
            if (step.getMasterSymbolKeyColumnId() != -1) {
                masterSymbolIndex = scope.getColumnIndexById(step.getMasterSymbolKeyColumnId());
                slaveSymbolIndex = scope.getColumnIndexById(step.getSlaveSymbolKeyColumnId()) - splitIndex;
                if (ParanoiaState.PLAN_PARANOIA_MODE && !isWindowJoinSymbolKey(step, joinMetadata, splitIndex, masterSymbolIndex, slaveSymbolIndex)) {
                    throw new AssertionError("window join step symbol key differs from its factories");
                }
            }
            final BoundExpression filter = step.getResidualFilter();
            Function joinFilter = null;
            if (filter != null) {
                joinFilter = frame.own(functionInstantiator.instantiate(filter, scope, joinMetadata, executionContext));
                if (joinFilter.isConstant()) {
                    joinFilter.init(null, executionContext);
                }
                final WindowJoinStep.NullExtension nullExtension = step.getNullExtension();
                if (ParanoiaState.PLAN_PARANOIA_MODE
                        && (nullExtension == WindowJoinStep.NullExtension.NONE) == (joinFilter.isConstant() && !joinFilter.getBool(null))) {
                    throw new AssertionError("window join step filter differs from its instantiated function");
                }
                if (nullExtension != WindowJoinStep.NullExtension.NONE) {
                    // An empty window reports a value other than NULL for some aggregates, e.g. count() is 0, isOrdered()
                    // is true and haversine_dist_deg() is 0.0: the value each one reads over a group of no rows, which
                    // spliced column k reads from groupByFunctions[k].
                    final IntList emptyValueTypes = new IntList();
                    final LongList emptyValues = GroupByUtils.computeNonNullEmptyValues(groupByFunctions, valueTypes.getColumnCount(), emptyValueTypes);
                    frame.untrack(mark, master);
                    final Throwable failure = frame.releaseResources(mark, null);
                    if (failure != null) {
                        Misc.free(master, failure);
                        CairoException.rethrowCleanupFailure(failure);
                    }
                    final GenericRecordMetadata extensionMetadata = columnIndex == null ? outerMetadata : innerMetadata;
                    final RecordCursorFactory extension = new ExtraNullColumnCursorFactory(extensionMetadata, splitIndex, master,
                            emptyValues, emptyValues != null ? emptyValueTypes : null);
                    return columnIndex == null ? extension : CodegenSupport.select(outerMetadata, columnIndex, extension, false);
                }
                // Operator planning drops a constant-true residual and null-extends a step whose filter is constant
                // false, so the factory evaluates whatever residual the plan records on each pair of rows.
                if (ParanoiaState.PLAN_PARANOIA_MODE && joinFilter.isConstant()) {
                    throw new AssertionError("window join step kept a constant residual filter");
                }
            }

            final boolean isVectorized = step.isVectorized();
            if (ParanoiaState.PLAN_PARANOIA_MODE
                    && isVectorized != (joinFilter == null && isWindowJoinVectorized(plan, stepIndex, groupByFunctions, splitIndex))) {
                throw new AssertionError("window join step vectorization differs from its instantiated functions");
            }
            final IntList argumentColumnIndex = isVectorized
                    ? windowJoinArgumentColumns(aggregates, groupByFunctions, scope) : null;

            final WindowJoinStep.Algorithm algorithm = step.getAlgorithm();
            if (algorithm == null) {
                throw new IllegalStateException("window join step algorithm is not planned");
            }
            final boolean isParallel = algorithm.isParallel();
            if (isParallel) {
                final int workerCount = ParallelWorkers.count(executionContext);
                master.changePageFrameSizes(configuration.getSqlSmallPageFrameMinRows(), configuration.getSqlSmallPageFrameMaxRows());
                final ObjList<Function> workerJoinFilters = frame.ownList(ParallelWorkers.cloneFunction(
                        functionInstantiator, filter, scope, joinMetadata, joinFilter, workerCount, executionContext
                ));
                final ObjList<ObjList<GroupByFunction>> workerGroupByFunctions = frame.ownWorkers(ParallelWorkers.cloneAggregates(
                        functionInstantiator, aggregates, scope, joinMetadata, groupByFunctions, workerCount, executionContext
                ));
                ObjList<Function> workerLoFuncs = null;
                ObjList<Function> workerHiFuncs = null;
                if (masterSymbolIndex == -1) {
                    workerLoFuncs = frame.ownList(ParallelWorkers.cloneFunction(
                            functionInstantiator, step.getLoExpression(), step.getMasterScope(), masterMetadata, windowLoFunc, workerCount, executionContext
                    ));
                    workerHiFuncs = frame.ownList(ParallelWorkers.cloneFunction(
                            functionInstantiator, step.getHiExpression(), step.getMasterScope(), masterMetadata, windowHiFunc, workerCount, executionContext
                    ));
                }
                final AsyncFilterResources masterFilterResources = frame.own(ParallelWorkers.prepareFilter(
                        frame, filterGenerator, stolenFilter, master, true, -1, executionContext
                ));
                final boolean isIncludePrevailing = step.isIncludePrevailing();
                final int loSign = step.getLoSign();
                final int hiSign = step.getHiSign();
                final char loTimeUnit = step.getLoTimeUnit();
                final char hiTimeUnit = step.getHiTimeUnit();
                frame.commitResources(mark);
                final RecordCursorFactory result = frame.own(masterSymbolIndex != -1
                        ? new AsyncWindowJoinFastRecordCursorFactory(
                        executionContext.getCairoEngine(), configuration, asm, executionContext.getMessageBus(),
                        joinMetadata, outerMetadata, columnIndex, master, slave, joinFilter, workerJoinFilters,
                        isIncludePrevailing, masterSymbolIndex, slaveSymbolIndex, lo, hi, valueTypes,
                        groupByFunctions, workerGroupByFunctions, masterFilterResources, argumentColumnIndex,
                        reduceTaskFactory, workerCount
                )
                        : new AsyncWindowJoinRecordCursorFactory(
                        executionContext.getCairoEngine(), configuration, asm, executionContext.getMessageBus(),
                        joinMetadata, outerMetadata, columnIndex, master, slave, isIncludePrevailing,
                        joinFilter, workerJoinFilters, lo, hi, windowLoFunc, windowHiFunc, workerLoFuncs, workerHiFuncs,
                        loSign, hiSign, loTimeUnit, hiTimeUnit,
                        isDynamicWindow ? timestampDriver : null, valueTypes, groupByFunctions, workerGroupByFunctions,
                        masterFilterResources, argumentColumnIndex, reduceTaskFactory, workerCount
                ));
                executionContext.storeTelemetry(TelemetryEvent.PARALLEL_WINDOW_JOIN, TelemetryOrigin.NO_MATTERS);
                frame.commitResources(mark);
                return result;
            }
            assert slave.supportsTimeFrameCursor() : "serial window join slave serves no time frames";
            final boolean isIncludePrevailing = step.isIncludePrevailing();
            final int loSign = step.getLoSign();
            final int hiSign = step.getHiSign();
            final char loTimeUnit = step.getLoTimeUnit();
            final char hiTimeUnit = step.getHiTimeUnit();
            frame.commitResources(mark);
            final RecordCursorFactory result = frame.own(masterSymbolIndex != -1
                    ? new WindowJoinFastRecordCursorFactory(asm, configuration, outerMetadata, joinMetadata, master, slave,
                    columnIndex, isIncludePrevailing, lo, hi, groupByFunctions, valueTypes, slaveSymbolIndex, masterSymbolIndex,
                    joinFilter, argumentColumnIndex)
                    : new WindowJoinRecordCursorFactory(asm, configuration, outerMetadata, joinMetadata, master, slave,
                    isIncludePrevailing, columnIndex, lo, hi, windowLoFunc, windowHiFunc, loSign, hiSign,
                    loTimeUnit, hiTimeUnit, isDynamicWindow ? timestampDriver : null,
                    groupByFunctions, valueTypes, joinFilter));
            executionContext.storeTelemetry(TelemetryEvent.SINGLE_THREAD_WINDOW_JOIN, TelemetryOrigin.NO_MATTERS);
            frame.commitResources(mark);
            return result;
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
    }

    @FunctionalInterface
    public interface FullFatJoinGenerator {
        RecordCursorFactory create(
                CairoConfiguration configuration,
                RecordMetadata metadata,
                RecordCursorFactory masterFactory,
                RecordCursorFactory slaveFactory,
                @Transient ColumnTypes mapKeyTypes,
                @Transient ColumnTypes mapValueTypes,
                @Transient ColumnTypes slaveColumnTypes,
                RecordSink masterKeySink,
                RecordSink slaveKeySink,
                int columnSplit,
                RecordValueSink slaveValueSink,
                IntList columnIndex,
                Plannable joinCondition,
                ColumnFilter masterTableKeyColumns,
                long toleranceInterval,
                int slaveValueTimestampIndex,
                @Nullable Function keyCheck
        );
    }

    private record JoinCondition(String text) implements Plannable {
        @Override
        public void toPlan(PlanSink sink) {
            sink.val(text);
        }
    }
}
