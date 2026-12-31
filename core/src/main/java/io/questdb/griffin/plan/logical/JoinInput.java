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

import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.LongIntHashMap;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectFactory;
import io.questdb.std.ObjectPool;
import org.jetbrains.annotations.Nullable;

import java.util.Objects;

/**
 * One source occurrence and its matching conditions in a join block. Operator planning records the step's physical
 * facts: the facts it records with the algorithm, the key check, the NULL key check and match, the match filter and
 * the time-frame scan, and the filter algorithm, may be read once it decided the algorithm, see {@link #getAlgorithm},
 * and the input the step hashes once it settled it, see {@link #isAlgorithmDecided}; under
 * {@link io.questdb.ParanoiaState#PLAN_PARANOIA_MODE} an earlier read fails.
 */
public final class JoinInput implements PlanFactSource {
    public static final ObjectFactory<JoinInput> FACTORY = JoinInput::new;
    public static final int HINT_ASOF_DENSE = 1;
    public static final int HINT_ASOF_INDEX = 2;
    public static final int HINT_ASOF_LINEAR = 4;
    public static final int HINT_ASOF_MEMOIZED = 8;
    public static final int HINT_ASOF_MEMOIZED_DRIVEBY = 16;
    public static final int HINT_MARKOUT_HORIZON = 32;
    // Column remapping can collapse distinct keys before decorrelation removes them.
    private final LongIntHashMap keyPairCounts = new LongIntHashMap();
    private final ObjectPool<JoinKey> keyPool = new ObjectPool<>(JoinKey.FACTORY, 1, 1);
    private final ObjList<JoinKey> keys = new ObjList<>();
    private final IntList memoKeyColumnIds = new IntList();
    private final OutputSchema output = new OutputSchema();
    private Algorithm algorithm;
    private CharSequence bindingAlias;
    private BuildSide buildSide;
    private BuildSideRule buildSideRule;
    private long deferredNullKeyBatchRows;
    private FilterPlan.Algorithm filterAlgorithm;
    private BuildSide hintedBuildSide;
    private int hints;
    private LogicalPlan input;
    private boolean isDecorrelated;
    private boolean isDependent;
    private boolean isExpressionSubquery;
    private @Nullable Subquery expressionSubquery;
    private boolean isGroupByPlaced;
    private boolean isMasterNullingReduced;
    private boolean isNullKeyGateJitEligible;
    private boolean isSubquery;
    private boolean isWindowHinted;
    private BoundExpression joinedRowFilter;
    private JoinKind joinType;
    private BoundExpression keyCheck;
    private BoundExpression keyFilter;
    private int keyTableReads;
    private JoinInput keyTableStep;
    private int markoutSequenceColumnId = -1;
    private int markoutTimestampColumnId = -1;
    private RowCopy masterCopy;
    private BoundExpression matchFilter;
    private MatchFilterScope matchFilterScope = MatchFilterScope.PER_PAIR;
    private JoinNullExtension nullExtension = JoinNullExtension.BY_KEYS;
    private BoundExpression nullKeyCheck;
    private BoundExpression nullKeyGate;
    private FilterPlan.Algorithm nullKeyGateAlgorithm;
    private JoinInput nullKeyGateStep;
    private NullKeyMatch nullKeyMatch;
    private BoundExpression onResidual;
    private int position = -1;
    private BoundExpression postJoinFilter;
    private CharSequence qbName;
    private JoinKind reducedJoinType;
    private BoundExpression slaveFilter;
    private BoundExpression slaveNullKeyCheck;
    private SymbolKey timeFrameKey;
    private TimeFrameScan timeFrameScan;
    private long toleranceInterval = Numbers.LONG_NULL;
    private UnnestSpec unnest;

    /**
     * Reduces a RIGHT or FULL step whose later steps drop every row it NULL-extends on its master side: a RIGHT step
     * joins INNER, or CROSS without keys, and a FULL step joins LEFT. The step still designates no timestamp, see
     * {@link #isMasterTimestampDropped}.
     */
    public void dropMasterNullExtension() {
        assert joinType == JoinKind.RIGHT_OUTER || joinType == JoinKind.FULL_OUTER : joinType;
        isMasterNullingReduced = true;
        recordReducedJoinType();
        if (joinType == JoinKind.FULL_OUTER) {
            joinType = JoinKind.LEFT_OUTER;
        } else {
            dropNullExtension();
        }
    }

    /**
     * Reduces a LEFT or FULL step whose later steps drop every row it NULL-extends on its own side: a LEFT step joins
     * INNER, or CROSS without keys, and a FULL step joins RIGHT.
     */
    public void dropSlaveNullExtension() {
        assert joinType == JoinKind.LEFT_OUTER || joinType == JoinKind.FULL_OUTER : joinType;
        recordReducedJoinType();
        if (joinType == JoinKind.FULL_OUTER) {
            joinType = JoinKind.RIGHT_OUTER;
        } else {
            dropNullExtension();
        }
    }

    /**
     * Joins the step with the type that a filter after it reduces the type it was written with to, recording the outer
     * type it reduces, see {@link #getReducedJoinType}.
     */
    public void reduceJoinType(JoinKind type) {
        if (type != joinType && joinType.isOuter()) {
            recordReducedJoinType();
        }
        joinType = type;
    }

    /**
     * Keys the step on a master and a slave column unless it already is; a CROSS step that gains a key joins INNER.
     */
    public void addKey(int masterId, int slaveId, CharSequence masterName, CharSequence slaveName, int position) {
        final long pair = Numbers.encodeLowHighInts(masterId, slaveId);
        final int index = keyPairCounts.keyIndex(pair);
        if (index < 0) {
            return;
        }
        keyPairCounts.putAt(index, pair, 1);
        keys.add(keyPool.next().of(masterId, slaveId, masterName, slaveName, position));
        if (joinType == JoinKind.CROSS) {
            joinType = JoinKind.INNER;
        }
    }

    void ownNames() {
        output.ownNames();
        bindingAlias = Chars.toString(bindingAlias);
        qbName = Chars.toString(qbName);
        for (int i = 0, n = keys.size(); i < n; i++) {
            keys.getQuick(i).ownNames();
        }
    }

    @Override
    public void clear() {
        keyPairCounts.clear();
        keys.clear();
        keyPool.clear();
        memoKeyColumnIds.clear();
        output.clearAndTrim();
        algorithm = null;
        bindingAlias = null;
        buildSide = null;
        buildSideRule = null;
        deferredNullKeyBatchRows = 0;
        filterAlgorithm = null;
        hints = 0;
        input = null;
        isDecorrelated = false;
        isDependent = false;
        isExpressionSubquery = false;
        expressionSubquery = null;
        isGroupByPlaced = false;
        hintedBuildSide = null;
        isMasterNullingReduced = false;
        isNullKeyGateJitEligible = false;
        isSubquery = false;
        isWindowHinted = false;
        joinedRowFilter = null;
        keyCheck = null;
        keyFilter = null;
        keyTableReads = 0;
        keyTableStep = null;
        joinType = null;
        markoutSequenceColumnId = -1;
        markoutTimestampColumnId = -1;
        masterCopy = null;
        matchFilter = null;
        matchFilterScope = MatchFilterScope.PER_PAIR;
        nullExtension = JoinNullExtension.BY_KEYS;
        nullKeyCheck = null;
        nullKeyGate = null;
        nullKeyGateAlgorithm = null;
        nullKeyGateStep = null;
        nullKeyMatch = null;
        onResidual = null;
        position = -1;
        postJoinFilter = null;
        qbName = null;
        reducedJoinType = null;
        slaveFilter = null;
        slaveNullKeyCheck = null;
        timeFrameKey = null;
        timeFrameScan = null;
        toleranceInterval = Numbers.LONG_NULL;
        unnest = null;
    }

    /**
     * How the generator joins this step to its master, or null before operator planning decided it.
     */
    public Algorithm getAlgorithm() {
        return algorithm;
    }

    public CharSequence getBindingAlias() {
        return bindingAlias;
    }

    /**
     * The input a light hash join step hashes, which operator planning records: for an INNER step whose slave nothing
     * else carries, {@link BuildSide#MASTER} as soon as it plans the step; for any other INNER step once it settles the
     * input that drives it, {@link BuildSide#FIXED_MASTER} when a consumer reads the order of its master, else the input
     * proven never to hold more rows than the other, or the smaller one at execution when the master supports random
     * access, {@link BuildSide#SMALLER}, else the slave; for an outer step whose factory can hash its master, see
     * {@link PlanToFactoryRules#isOuterMasterHashable}, the smaller one at execution when that master supports random
     * access, else the slave; for a step that the leading hint has build its master, see {@link #isMasterBuildHinted},
     * the master unless a consumer reads its order. Null for a step of another algorithm or kind, and for one operator
     * planning has not settled. Read only once operator planning settled it, see {@link #isAlgorithmDecided}.
     */
    public BuildSide getBuildSide() {
        PlanFacts.checkDecided(isAlgorithmDecided(), "JoinInput.buildSide");
        return buildSide;
    }

    /**
     * The rule that chose the input the light INNER hash join step hashes from the row counts of the tables that bound
     * its two inputs, and that the join applies again at each cursor open, see {@link BuildSideRule}; null for a step
     * whose choice no row count decides. Read only once operator planning settled it, see {@link #isAlgorithmDecided}.
     */
    public BuildSideRule getBuildSideRule() {
        PlanFacts.checkDecided(isAlgorithmDecided(), "JoinInput.buildSideRule");
        return buildSideRule;
    }

    /**
     * The most rows of the NULL key chain the RIGHT or FULL hash join step matches in one pass over its probed rows once
     * the probe ends, which operator planning records as it plans the join, see
     * {@link PlanToFactoryRules#deferredNullKeyBatchRows}, and bounds by the LIMIT over the join, see
     * {@link PlanToFactoryRules#limitedNullKeyBatchRows}; 0 for a step that matches them as it probes.
     */
    public long getDeferredNullKeyBatchRows() {
        PlanFacts.checkDecided(isAlgorithmDecided(), "JoinInput.deferredNullKeyBatchRows");
        return deferredNullKeyBatchRows;
    }

    /**
     * How the generator applies the filter over the rows the step joins, which operator planning records: the post-join
     * filter, the ON residual of a step that filters the rows it joins with it rather than match rows by it, see
     * {@link #getMatchFilter}, or the conjunction of both, which it never folds. Null for a step with neither.
     */
    public FilterPlan.Algorithm getFilterAlgorithm() {
        PlanFacts.checkDecided(algorithm != null, "JoinInput.filterAlgorithm");
        return filterAlgorithm;
    }

    /**
     * The input that the leading hint of the query has the step build, when it names the step: the slave, or for an
     * outer, SEMI or ANTI step that it has probe the rows the step joins to, the master; null without the hint.
     */
    public BuildSide getHintedBuildSide() {
        return hintedBuildSide;
    }

    public int getHints() {
        return hints;
    }

    public LogicalPlan getInput() {
        return input;
    }

    public JoinKind getJoinType() {
        return joinType;
    }

    /**
     * The filter the generator applies over the rows the step joins, as {@link #getFilterAlgorithm} says, which
     * operator planning records: the conjunction of the ON residual of a step that filters the rows it joins with it
     * rather than match rows by it, see {@link #getMatchFilter}, and the post-join filter, without the conjuncts the
     * step evaluates itself, see {@link #getSlaveFilter}; null when nothing remains.
     */
    public BoundExpression getJoinedRowFilter() {
        PlanFacts.checkDecided(algorithm != null, "JoinInput.joinedRowFilter");
        return joinedRowFilter;
    }

    /**
     * The predicate over the master row of an ASOF or LT step that a slave row can match it, which operator planning
     * records: the conjunction of {@code =} between the master column of each key the step checks instead of looking
     * it up and the master column of the key it looks up instead, see {@link JoinKey#getLookupKeyIndex}. Null when the
     * step looks up every key, and for any other step.
     */
    public BoundExpression getKeyCheck() {
        PlanFacts.checkDecided(algorithm != null, "JoinInput.keyCheck");
        return keyCheck;
    }

    /**
     * Slave-only equality derived when two join keys share a master column.
     */
    public BoundExpression getKeyFilter() {
        return keyFilter;
    }

    public ObjList<JoinKey> getKeys() {
        return keys;
    }

    /**
     * Slave column of a markout horizon CROSS join, or -1 when the join is not one.
     */
    public int getMarkoutSequenceColumnId() {
        return markoutSequenceColumnId;
    }

    public int getMarkoutTimestampColumnId() {
        return markoutTimestampColumnId;
    }

    /**
     * The copy of the rows of the step's master, the join of the inputs before it, that the step reads in place of the
     * master's own cursor, which operator planning records: a SPLICE step after the second input reads its master by
     * row id, which no join gives. Null when the step reads the master's own cursor; the copy of the first input of
     * the join is that input's own, see {@link LogicalPlan#getOutputCopy()}.
     */
    public RowCopy getMasterCopy() {
        return masterCopy;
    }

    /**
     * The filter the step applies while it matches rows, which operator planning records, see
     * {@link PlanToFactoryRules#isOnResidualFiltered}: the ON residual of a step that NULL-extends an input, which pairs
     * two rows only when they pass it, and NULL-extends a preserved row that passes it with no row. Null for any other
     * step, whose ON residual, if any, filters the rows it joins instead, see {@link #getJoinedRowFilter}.
     */
    public BoundExpression getMatchFilter() {
        PlanFacts.checkDecided(algorithm != null, "JoinInput.matchFilter");
        return matchFilter;
    }

    /**
     * How often the factory of the step evaluates its match filter, see {@link #getMatchFilter}, which operator
     * planning records, see {@link PlanToFactoryRules#matchFilterScope}.
     */
    public MatchFilterScope getMatchFilterScope() {
        PlanFacts.checkDecided(isAlgorithmDecided(), "JoinInput.matchFilterScope");
        return matchFilterScope;
    }

    /**
     * The ids of the master columns a nested loop LEFT or OUTER LEFT step keys the memo of its match filter by, see
     * {@link #getMatchFilter}, which operator planning records, see {@link PlanToFactoryRules#isMatchMemoized}: the
     * factory keeps the row ids of the slave rows that pass the filter with a master row under the values the row holds
     * in those columns, and replays them for a later master row that holds the same values instead of evaluating the
     * filter over the slave again. Empty for a step without a memo.
     */
    public IntList getMemoKeyColumnIds() {
        PlanFacts.checkDecided(isAlgorithmDecided(), "JoinInput.memoKeyColumnIds");
        return memoKeyColumnIds;
    }

    /**
     * How the outer step decides which of the rows it preserves it NULL-extends.
     */
    public JoinNullExtension getNullExtension() {
        return nullExtension;
    }

    /**
     * What the keys of the key table step, see {@link #getKeyTableStep}, read of this step, which operator planning
     * records with it, see {@link PlanToFactoryRules#keyTableReads}: the factory asks the key table once per master row,
     * once per slave row, or for the rows it NULL-extends alone, as the flags say; 0 when the step reads no key table.
     */
    public int getKeyTableReads() {
        PlanFacts.checkDecided(algorithm != null, "JoinInput.keyTableReads");
        return keyTableReads;
    }

    /**
     * The later INNER hash join step of the join whose key table this step reads, which operator planning records for a
     * step NULL-extended by its ON residual, see {@link PlanToFactoryRules#keyTableStepPosition}: the step evaluates its
     * ON residual on no pair of rows that the later step drops for its key, and seeks no row that passes it with a row
     * the later step drops NULL-extended; null when the step reads none.
     */
    public JoinInput getKeyTableStep() {
        PlanFacts.checkDecided(algorithm != null, "JoinInput.keyTableStep");
        return keyTableStep;
    }

    /**
     * The predicate over the master row that the master columns of the keys all hold the values a NULL record reads for
     * them, see {@link JoinNullExtension#BY_ON_RESIDUAL}, which operator planning records for a step that NULL-extends
     * master rows by its ON residual, see {@link PlanToFactoryRules#isMasterNullKeyChecked}; null for any other step.
     */
    public BoundExpression getNullKeyCheck() {
        PlanFacts.checkDecided(algorithm != null, "JoinInput.nullKeyCheck");
        return nullKeyCheck;
    }

    /**
     * The predicate over the input of the later step {@link #getNullKeyGateStep} that its keys on the key columns of
     * this step hold the values a NULL record reads for them, which operator planning records for a step NULL-extended
     * by its ON residual, see {@link PlanToFactoryRules#nullKeyGateStep}: every row the step NULL-extends holds those
     * values in its key columns, so it reaches the output only when a row of that input passes the predicate. The
     * generator builds the input again and filters it, as {@link #getNullKeyGateAlgorithm} says, and the step asks the
     * filtered rows once per execution, before it seeks the rows to NULL-extend; null when the step has no such gate.
     */
    public BoundExpression getNullKeyGate() {
        PlanFacts.checkDecided(algorithm != null, "JoinInput.nullKeyGate");
        return nullKeyGate;
    }

    /**
     * How the generator filters the rows of the input it builds again for the NULL key gate, see
     * {@link #getNullKeyGate}: in parallel over its page frames or serially; null when the step has no gate.
     */
    public FilterPlan.Algorithm getNullKeyGateAlgorithm() {
        PlanFacts.checkDecided(algorithm != null, "JoinInput.nullKeyGateAlgorithm");
        return nullKeyGateAlgorithm;
    }

    /**
     * The later INNER step of the join whose input the NULL key gate reads, see {@link #getNullKeyGate}; null when the
     * step has no gate.
     */
    public JoinInput getNullKeyGateStep() {
        PlanFacts.checkDecided(algorithm != null, "JoinInput.nullKeyGateStep");
        return nullKeyGateStep;
    }

    /**
     * How the factory of the step finds the rows that pass its match filter with a row whose keys are all NULL, which
     * operator planning records once it recorded the match filter, see {@link PlanToFactoryRules#nullKeyMatch}; null
     * for a step its keys NULL-extend.
     */
    public NullKeyMatch getNullKeyMatch() {
        PlanFacts.checkDecided(algorithm != null, "JoinInput.nullKeyMatch");
        return nullKeyMatch;
    }

    public BoundExpression getOnResidual() {
        return onResidual;
    }

    public OutputSchema getOutput() {
        return output;
    }

    public int getPosition() {
        return position;
    }

    public BoundExpression getPostJoinFilter() {
        return postJoinFilter;
    }

    /**
     * The {@code qb_name} of the sub-query block this input joins, or null when the block has no name.
     */
    public @Nullable CharSequence getQbName() {
        return qbName;
    }

    /**
     * The outer type the step was written with when a filter first reduced it, at binding, see {@link #reduceJoinType},
     * or in the optimiser, see {@link #dropMasterNullExtension} and {@link #dropSlaveNullExtension}; or null. As
     * written, a RIGHT step dropped the rows of its master that it matched no row with and a LEFT step those of its own
     * input, so the query never evaluated a filter after the step on them; a FULL step dropped no row, and the query
     * evaluated a conjunct of such a filter on the rows of either side only after the conjuncts written before it. The
     * step evaluated its ON residual on the rows it joined, whatever its type.
     */
    public JoinKind getReducedJoinType() {
        return reducedJoinType;
    }

    /**
     * The predicate over the slave row that an INNER light hash join step evaluates on the rows its keys match, which
     * operator planning records: the leading conjuncts of the filter over the rows the step joins that read nothing but
     * slave columns and master columns that a key equates with a slave column of the same values, see
     * {@link LogicalPlans#isKeyMatchType}, with those slave columns in place of the master columns. The step evaluates
     * it once per slave row when it hashes its master. Null for a step without such conjuncts and for any other step.
     */
    public BoundExpression getSlaveFilter() {
        PlanFacts.checkDecided(algorithm != null, "JoinInput.slaveFilter");
        return slaveFilter;
    }

    /**
     * The predicate over the slave row that the slave columns of the keys all hold the values a NULL record reads for
     * them, see {@link JoinNullExtension#BY_ON_RESIDUAL}, which operator planning records for a RIGHT or FULL step that
     * NULL-extends its rows by its ON residual and may hash its master, see {@link PlanToFactoryRules#isSlaveNullKeyChecked};
     * null for any other step.
     */
    public BoundExpression getSlaveNullKeyCheck() {
        PlanFacts.checkDecided(algorithm != null, "JoinInput.slaveNullKeyCheck");
        return slaveNullKeyCheck;
    }

    public OutputSchema getSourceOutput() {
        return unnest == null ? input.getOutput() : unnest.getOutput();
    }

    /**
     * What the factory of the slave of a keyed ASOF join that navigates the time frames of its slave exposes of the
     * symbol table and the index of the step's single symbol key, which operator planning chooses the
     * {@link #getTimeFrameScan time-frame scan} by and records with it; null for any other step.
     */
    public SymbolKey getTimeFrameKey() {
        PlanFacts.checkDecided(algorithm != null, "JoinInput.timeFrameKey");
        return timeFrameKey;
    }

    /**
     * How a keyed ASOF join that navigates the time frames of its slave finds the slave row of each master row, which
     * operator planning records; null for any other step.
     */
    public TimeFrameScan getTimeFrameScan() {
        PlanFacts.checkDecided(algorithm != null, "JoinInput.timeFrameScan");
        return timeFrameScan;
    }

    /**
     * ASOF/LT TOLERANCE in the units of the higher-precision designated timestamp of the two sides, or
     * {@link Numbers#LONG_NULL} when the join has none.
     */
    public long getToleranceInterval() {
        return toleranceInterval;
    }

    public UnnestSpec getUnnest() {
        return unnest;
    }

    /**
     * True when a key pairs the master column with the slave column.
     */
    public boolean hasKey(int masterColumnId, int slaveColumnId) {
        return keyPairCounts.keyIndex(Numbers.encodeLowHighInts(masterColumnId, slaveColumnId)) < 0;
    }

    /**
     * True when a key is on the column, master or slave side.
     */
    public boolean hasKeyOn(int columnId) {
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (keys.getQuick(i).isOn(columnId)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The index of the first key on the master column, or -1 when none is.
     */
    public int indexOfMasterKey(int masterColumnId) {
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (keys.getQuick(i).getMasterColumnId() == masterColumnId) {
                return i;
            }
        }
        return -1;
    }

    /**
     * True when operator planning decided the algorithm of the step and the input that drives it.
     */
    public boolean isAlgorithmDecided() {
        return algorithm != null && (buildSide != null || !(isMasterBuildHinted() || joinType == JoinKind.INNER && algorithm == Algorithm.LIGHT_HASH));
    }

    /**
     * True when the step joins its input on keys.
     */
    public boolean isKeyed() {
        return keys.size() > 0;
    }

    public boolean isMarkout() {
        return getAlgorithm() == Algorithm.MARKOUT;
    }

    /**
     * True when the step reads its master again for each slave row: a RIGHT nested loop.
     */
    public boolean isMasterRewound() {
        return isNestedLoop() && joinType == JoinKind.RIGHT_OUTER;
    }

    /**
     * True when the step reads one input again for each row of the other: a relational join without keys.
     */
    public boolean isNestedLoop() {
        return joinType.isRelational() && !isKeyed();
    }

    /**
     * True when the step reads its slave again for each master row: every nested loop but a RIGHT join's, including
     * one whose slave the step reads from a copy, see {@link LogicalPlan#getOutputCopy()}, which operator planning
     * decides later.
     */
    public boolean isSlaveRewound() {
        return isNestedLoop() && joinType != JoinKind.RIGHT_OUTER;
    }

    /**
     * True when decorrelation rewrote the step from a LATERAL step that read columns of the inputs before it, see
     * {@link #isDependent}: its input may hold the domains of those columns and the reads of the inputs they come from.
     */
    public boolean isDecorrelated() {
        return isDecorrelated;
    }

    /**
     * True when the input reads columns of the inputs before it through {@link OuterColumnExpression}s, as a
     * LATERAL body does; decorrelation rewrites the step into an ordinary one before optimisation.
     */
    public boolean isDependent() {
        return isDependent;
    }

    /**
     * Whether the place_group_by hint of the query names the step, or every step of the join it joins, so that the
     * optimiser aggregates its input before the join, see {@link io.questdb.griffin.SqlHints#PLACE_GROUP_BY_HINT}.
     */
    public boolean isGroupByPlaced() {
        return isGroupByPlaced;
    }

    /**
     * Whether the step joins without the rows it NULL-extends on its master side, see {@link #dropMasterNullExtension}.
     */
    public boolean isMasterNullingReduced() {
        return isMasterNullingReduced;
    }

    /**
     * Whether the step is a RIGHT, FULL or SPLICE join as the query states it, reduced or not, see
     * {@link #dropMasterNullExtension}: such a step emits rows without its master's designated timestamp, so its
     * output designates none, whether the rest of the query drops those rows or not.
     */
    public boolean isMasterTimestampDropped() {
        return isMasterNullingReduced || joinType.isMasterNulling();
    }

    /**
     * Whether the leading hint has the step, one that joins after the inputs it reads, build the rows of those inputs and
     * probe them with its own, see {@link #getHintedBuildSide}.
     */
    public boolean isMasterBuildHinted() {
        return hintedBuildSide == BuildSide.MASTER;
    }

    /**
     * True when the step may emit its rows in another order than its master's, and so designates no timestamp: a light
     * INNER hash join that hashes the input it chose by size or the one execution finds smaller, or its master, against
     * which it streams a slave nothing else carries, rather than the slave of a master a consumer fixed, see
     * {@link #getBuildSide}; and a step that builds its master as the leading hint asks.
     */
    public boolean isMasterOrderLost() {
        return (joinType == JoinKind.INNER || isMasterBuildHinted()) && buildSide != null && buildSide != BuildSide.FIXED_MASTER;
    }

    /**
     * True when the step may map the value of the master column of a key onto the static symbol table of its slave
     * column, see {@link JoinKey.Mapping#isSlaveSymbolKey}: an ASOF join that scans its slave and reads it back by row
     * id, or that navigates the time frames of its slave.
     */
    public boolean isSlaveSymbolKeyMapped() {
        return joinType == JoinKind.ASOF && (algorithm == Algorithm.TEMPORAL || algorithm == Algorithm.TEMPORAL_TIME_FRAME);
    }

    /**
     * Whether the JIT may compile the parallel filter of the NULL key gate, see {@link #getNullKeyGateAlgorithm}.
     */
    public boolean isNullKeyGateJitEligible() {
        PlanFacts.checkDecided(algorithm != null, "JoinInput.isNullKeyGateJitEligible");
        return isNullKeyGateJitEligible;
    }

    public @Nullable Subquery getExpressionSubquery() {
        return expressionSubquery;
    }

    public boolean isExpressionSubquery() {
        return isExpressionSubquery;
    }

    public boolean isSubquery() {
        return isSubquery;
    }

    /**
     * Whether the use_window hint of the query names the sub-query that the step joins, see
     * {@link io.questdb.griffin.SqlHints#USE_WINDOW_HINT}.
     */
    public boolean isWindowHinted() {
        return isWindowHinted;
    }

    public JoinInput of(LogicalPlan input, JoinKind joinType, CharSequence bindingAlias, int position) {
        this.input = Objects.requireNonNull(input);
        this.isExpressionSubquery = false;
        this.expressionSubquery = null;
        this.isSubquery = false;
        this.joinType = Objects.requireNonNull(joinType);
        this.bindingAlias = bindingAlias;
        this.position = position;
        this.unnest = null;
        return this;
    }

    public JoinInput ofUnnest(UnnestSpec unnest, CharSequence bindingAlias, int position) {
        this.input = null;
        this.isExpressionSubquery = false;
        this.expressionSubquery = null;
        this.isSubquery = false;
        this.joinType = JoinKind.UNNEST;
        this.bindingAlias = bindingAlias;
        this.position = position;
        this.unnest = Objects.requireNonNull(unnest);
        return this;
    }

    public void removeKey(int index) {
        final JoinKey key = keys.getQuick(index);
        final long pair = Numbers.encodeLowHighInts(key.getMasterColumnId(), key.getSlaveColumnId());
        final int pairIndex = keyPairCounts.keyIndex(pair);
        final int count = keyPairCounts.valueAt(pairIndex);
        if (count == 1) {
            keyPairCounts.removeAt(pairIndex);
        } else {
            keyPairCounts.putAt(pairIndex, pair, count - 1);
        }
        keys.remove(index);
    }

    /**
     * Records the algorithm; the build side of a light INNER hash join, and of a SEMI or ANTI step that the leading hint
     * has build its master, stays undecided until operator planning settles the input that drives it, see {@link #getBuildSide}.
     */
    public void setAlgorithm(Algorithm algorithm) {
        this.algorithm = algorithm;
        buildSide = null;
        buildSideRule = null;
        deferredNullKeyBatchRows = 0;
        matchFilterScope = MatchFilterScope.PER_PAIR;
        memoKeyColumnIds.clear();
    }

    public void setBuildSide(BuildSide buildSide) {
        this.buildSide = buildSide;
        buildSideRule = null;
    }

    /**
     * Records the input the light INNER hash join step hashes, as {@code rule} chose it from the row counts of the
     * tables that bound its inputs, and the rule the join applies again at each cursor open.
     */
    public void setBuildSide(BuildSide buildSide, BuildSideRule rule) {
        this.buildSide = buildSide;
        buildSideRule = rule;
    }

    public void setDeferredNullKeyBatchRows(long deferredNullKeyBatchRows) {
        this.deferredNullKeyBatchRows = deferredNullKeyBatchRows;
    }

    public void setDecorrelated(boolean isDecorrelated) {
        this.isDecorrelated = isDecorrelated;
    }

    public void setDependent(boolean isDependent) {
        this.isDependent = isDependent;
    }

    public void setFilterAlgorithm(FilterPlan.Algorithm filterAlgorithm) {
        this.filterAlgorithm = filterAlgorithm;
    }

    public void setGroupByPlaced(boolean isGroupByPlaced) {
        this.isGroupByPlaced = isGroupByPlaced;
    }

    public void setHintedBuildSide(BuildSide hintedBuildSide) {
        this.hintedBuildSide = hintedBuildSide;
    }

    public void setHints(int hints) {
        this.hints = hints;
    }

    public void setInput(LogicalPlan input) {
        this.input = Objects.requireNonNull(input);
    }

    public void setJoinType(JoinKind joinType) {
        this.joinType = Objects.requireNonNull(joinType);
    }

    public void setJoinedRowFilter(BoundExpression joinedRowFilter) {
        this.joinedRowFilter = joinedRowFilter;
    }

    public void setKeyCheck(BoundExpression keyCheck) {
        this.keyCheck = keyCheck;
    }

    public void setKeyFilter(BoundExpression keyFilter) {
        this.keyFilter = keyFilter;
    }

    public void setMarkout(int timestampColumnId, int sequenceColumnId) {
        markoutTimestampColumnId = timestampColumnId;
        markoutSequenceColumnId = sequenceColumnId;
    }

    public void setMasterNullingReduced(boolean isMasterNullingReduced) {
        this.isMasterNullingReduced = isMasterNullingReduced;
    }

    /**
     * Records the later step whose key table this step reads, see {@link #getKeyTableStep}, and what its keys read of
     * this step, see {@link #getKeyTableReads}; null and 0 for a step that reads none.
     */
    public void setKeyTable(JoinInput keyTableStep, int keyTableReads) {
        assert (keyTableStep == null) == (keyTableReads == 0) : "key table is partially recorded";
        this.keyTableStep = keyTableStep;
        this.keyTableReads = keyTableReads;
    }

    public void setMasterCopy(RowCopy masterCopy) {
        this.masterCopy = masterCopy;
    }

    public void setMatchFilter(BoundExpression matchFilter) {
        this.matchFilter = matchFilter;
    }

    public void setMatchFilterScope(MatchFilterScope matchFilterScope) {
        this.matchFilterScope = Objects.requireNonNull(matchFilterScope);
    }

    /**
     * Records the memo keys of the step, see {@link #getMemoKeyColumnIds}: the columns of {@code master} that
     * {@code filter} reads, see {@link PlanToFactoryRules#memoKeyColumnIds}; none when {@code filter} is null.
     */
    public void setMemoKeys(BoundExpression filter, OutputSchema master) {
        memoKeyColumnIds.clear();
        if (filter != null) {
            PlanToFactoryRules.memoKeyColumnIds(filter, master, memoKeyColumnIds);
        }
    }

    public void setNullExtension(JoinNullExtension nullExtension) {
        this.nullExtension = Objects.requireNonNull(nullExtension);
    }

    public void setNullKeyCheck(BoundExpression nullKeyCheck) {
        this.nullKeyCheck = nullKeyCheck;
    }

    /**
     * Records the NULL key gate of the step, see {@link #getNullKeyGate}: the later step whose input it reads, the
     * predicate over that input, how the generator filters the input and whether the JIT may compile the filter; all
     * null and false for a step without one.
     */
    public void setNullKeyGate(JoinInput gateStep, BoundExpression gate, FilterPlan.Algorithm gateAlgorithm, boolean isGateJitEligible) {
        assert (gateStep == null) == (gate == null) && (gate == null) == (gateAlgorithm == null) && (gate != null || !isGateJitEligible)
                : "NULL key gate is partially recorded";
        nullKeyGateStep = gateStep;
        nullKeyGate = gate;
        nullKeyGateAlgorithm = gateAlgorithm;
        isNullKeyGateJitEligible = isGateJitEligible;
    }

    public void setNullKeyMatch(NullKeyMatch nullKeyMatch) {
        this.nullKeyMatch = nullKeyMatch;
    }

    public void setOnResidual(BoundExpression onResidual) {
        this.onResidual = onResidual;
    }

    public void setPostJoinFilter(BoundExpression postJoinFilter) {
        this.postJoinFilter = postJoinFilter;
    }

    public void setReducedJoinType(JoinKind reducedJoinType) {
        this.reducedJoinType = reducedJoinType;
    }

    public void setSlaveFilter(BoundExpression slaveFilter) {
        this.slaveFilter = slaveFilter;
    }

    public void setSlaveNullKeyCheck(BoundExpression slaveNullKeyCheck) {
        this.slaveNullKeyCheck = slaveNullKeyCheck;
    }

    public void setExpressionSubquery(boolean isExpressionSubquery) {
        this.isExpressionSubquery = isExpressionSubquery;
        this.expressionSubquery = null;
    }

    public void setExpressionSubquery(Subquery expressionSubquery) {
        this.isExpressionSubquery = true;
        this.expressionSubquery = Objects.requireNonNull(expressionSubquery);
    }

    public void setSubquery(boolean isSubquery) {
        this.isSubquery = isSubquery;
    }

    public void setWindowHinted(boolean isWindowHinted) {
        this.isWindowHinted = isWindowHinted;
    }

    /**
     * Records the time-frame scan of the step and the symbol key operator planning chose it by, see
     * {@link #getTimeFrameKey()}; both null for a step that reads no time frames by key.
     */
    public void setTimeFrameScan(TimeFrameScan timeFrameScan, SymbolKey timeFrameKey) {
        assert (timeFrameScan == null) == (timeFrameKey == null);
        this.timeFrameScan = timeFrameScan;
        this.timeFrameKey = timeFrameKey;
    }

    public void setToleranceInterval(long toleranceInterval) {
        this.toleranceInterval = toleranceInterval;
    }

    public void setQbName(@Nullable CharSequence qbName) {
        this.qbName = qbName;
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        JoinKey.visitFacts(keys, visitor);
        visitor.output("output", output);
        visitor.fact("algorithm", algorithm);
        visitor.fact("bindingAlias", bindingAlias);
        visitor.fact("buildSide", buildSide);
        visitor.fact("buildSideRule", buildSideRule);
        visitor.fact("deferredNullKeyBatchRows", deferredNullKeyBatchRows);
        visitor.fact("filterAlgorithm", filterAlgorithm);
        visitor.fact("hints", hints);
        visitor.fact("isDecorrelated", isDecorrelated);
        visitor.fact("isDependent", isDependent);
        visitor.fact("expressionSubquery", expressionSubquery);
        visitor.fact("isExpressionSubquery", isExpressionSubquery);
        visitor.fact("isGroupByPlaced", isGroupByPlaced);
        visitor.fact("hintedBuildSide", hintedBuildSide);
        visitor.fact("isMasterNullingReduced", isMasterNullingReduced);
        visitor.fact("isNullKeyGateJitEligible", isNullKeyGateJitEligible);
        visitor.fact("isSubquery", isSubquery);
        visitor.fact("isWindowHinted", isWindowHinted);
        visitor.fact("joinType", joinType);
        visitor.fact("keyTableReads", keyTableReads);
        visitor.reference("keyTableStep", keyTableStep);
        visitor.fact("masterCopy", masterCopy);
        visitor.fact("matchFilterScope", matchFilterScope);
        visitor.fact("memoKeyCount", memoKeyColumnIds.size());
        visitor.fact("nullExtension", nullExtension);
        visitor.fact("nullKeyGateAlgorithm", nullKeyGateAlgorithm);
        visitor.reference("nullKeyGateStep", nullKeyGateStep);
        visitor.fact("nullKeyMatch", nullKeyMatch);
        visitor.fact("qbName", qbName);
        visitor.fact("reducedJoinType", reducedJoinType);
        visitor.fact("position", position);
        visitor.fact("timeFrameKey", timeFrameKey);
        visitor.fact("timeFrameScan", timeFrameScan);
        visitor.fact("toleranceInterval", toleranceInterval);
        visitor.fact("unnest", unnest != null);
        if (unnest != null) {
            unnest.visitFacts(visitor);
        }
    }

    @Override
    public void visitReads(PlanExpressionVisitor visitor) {
        if (unnest != null) {
            unnest.visitReads(visitor);
        }
        if (JoinKey.visitReads(keys, visitor)) {
            rebuildKeyPairCounts();
        }
        joinedRowFilter = PlanReads.expression(joinedRowFilter, visitor);
        keyCheck = PlanReads.expression(keyCheck, visitor);
        keyFilter = PlanReads.expression(keyFilter, visitor);
        matchFilter = PlanReads.expression(matchFilter, visitor);
        nullKeyCheck = PlanReads.expression(nullKeyCheck, visitor);
        nullKeyGate = PlanReads.expression(nullKeyGate, visitor);
        onResidual = PlanReads.expression(onResidual, visitor);
        postJoinFilter = PlanReads.expression(postJoinFilter, visitor);
        slaveFilter = PlanReads.expression(slaveFilter, visitor);
        slaveNullKeyCheck = PlanReads.expression(slaveNullKeyCheck, visitor);
        markoutTimestampColumnId = PlanReads.columnId(markoutTimestampColumnId, -1, visitor);
        markoutSequenceColumnId = PlanReads.columnId(markoutSequenceColumnId, -1, visitor);
        PlanReads.columnIds(memoKeyColumnIds, null, visitor);
    }

    private void dropNullExtension() {
        joinType = isKeyed() ? JoinKind.INNER : JoinKind.CROSS;
        nullExtension = JoinNullExtension.BY_KEYS;
    }

    private void rebuildKeyPairCounts() {
        keyPairCounts.clear();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinKey key = keys.getQuick(i);
            final long pair = Numbers.encodeLowHighInts(key.getMasterColumnId(), key.getSlaveColumnId());
            final int index = keyPairCounts.keyIndex(pair);
            keyPairCounts.putAt(index, pair, index < 0 ? keyPairCounts.valueAt(index) + 1 : 1);
        }
    }

    private void recordReducedJoinType() {
        if (reducedJoinType == null) {
            reducedJoinType = joinType;
        }
    }

    /**
     * How the generator joins a step to its master.
     */
    public enum Algorithm {
        /**
         * Pairs every master row with every slave row that passes the join condition.
         */
        NESTED_LOOP,
        /**
         * Hashes copies of the slave rows by key.
         */
        HASH,
        /**
         * Hashes the row ids of a random-access slave by key.
         */
        LIGHT_HASH,
        /**
         * Expands each master row over a slave of ascending horizon offsets, in master timestamp order.
         */
        MARKOUT,
        /**
         * An ASOF or LT join that scans a random-access slave linearly and reads it back by row id.
         */
        TEMPORAL,
        /**
         * An ASOF or LT join that navigates the time frames of its slave.
         */
        TEMPORAL_TIME_FRAME,
        /**
         * An ASOF join that applies the filter of its slave itself, while it reads the time frames under that filter.
         */
        TEMPORAL_STOLEN_FILTER,
        /**
         * An ASOF or LT join that keeps copies of the slave rows.
         */
        FULL_FAT_TEMPORAL,
        /**
         * A SPLICE join.
         */
        SPLICE,
        /**
         * Expands each master row by the UNNEST expressions.
         */
        UNNEST
    }

    /**
     * What the factory of an ASOF join's slave exposes of the symbol table of the step's single key column, see
     * {@link #getTimeFrameKey()}.
     */
    public enum SymbolKey {
        /**
         * No symbol table the generator maps the master's keys onto: the step has more than one key, the slave column
         * is not a static SYMBOL, the master column is of another type, or a self-join reads the same column.
         */
        NONE,
        /**
         * A static symbol table without an index.
         */
        STATIC,
        /**
         * A static symbol table and an index.
         */
        INDEXED_STATIC
    }

    /**
     * How a keyed ASOF join that navigates the time frames of its slave finds the slave row of each master row, see
     * {@link #getTimeFrameScan}. The variants that read a single symbol key map the master's symbol keys onto the
     * slave's symbol table.
     */
    public enum TimeFrameScan {
        /**
         * Scans the time frames back from the master timestamp until a slave row matches the key.
         */
        FAST,
        /**
         * Resumes a forward scan from the previous master row and a backward scan from where both started,
         * remembering the latest slave row of each key either passes, which the {@code asof_dense} hint asks for.
         */
        DENSE,
        /**
         * The dense scan of a single symbol key.
         */
        DENSE_SINGLE_SYMBOL,
        /**
         * Reads the latest slave row of the single symbol key from the index of the slave's key column, which the
         * {@code asof_index} hint asks for.
         */
        INDEXED,
        /**
         * Scans the time frames back for the single symbol key, remembering where it found each key and where it did
         * not, which the {@code asof_memoized} hint asks for.
         */
        MEMOIZED,
        /**
         * The memoized scan that also remembers the other keys it passes on the way, which the
         * {@code asof_memoized_driveby} hint asks for.
         */
        MEMOIZED_DRIVEBY
    }
}
