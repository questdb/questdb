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

package io.questdb.griffin.optimiser;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.orderby.SortKeyEncoder;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.ForwardingPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.HorizonJoinSlave;
import io.questdb.griffin.plan.logical.JoinDependency;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinNullExtension;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlanPrinter;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanFactRecorder;
import io.questdb.griffin.plan.logical.PlanStage;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationCasts;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SharedReadPlan;
import io.questdb.griffin.plan.logical.SortKeys;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.griffin.plan.logical.UnnestSpec;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Checks the invariants of a logical plan tree at the stage each step of the optimiser leaves it at, see
 * {@link PlanStage}, when {@code PLAN_PARANOIA_MODE} is on: its structure, its column scopes and the reads each node
 * exposes here, the physical choices operator planning records through {@link PhysicalChoiceVerifier}, and
 * decorrelation's output through {@link DecorrelationVerifier}. A violation fails with the invariant, the node and the
 * step that produced the plan.
 */
public final class PlanVerifier {
    public static final String ACCESS_PATH = "scan access path facts contradict its kind";
    public static final String ACCESS_PATH_UNPLANNED = "scan has no access path after access path planning";
    public static final String AGGREGATE_ALGORITHM = "aggregate algorithm contradicts its kind, keys or input";
    public static final String AGGREGATE_CALL = "aggregate value is not an aggregate call";
    public static final String AGGREGATE_SHAPE = "aggregate output is not its keys followed by its aggregates";
    public static final String AGGREGATE_STREAM = "stream GROUP BY contradicts its key or its algorithm";
    public static final String AGGREGATE_TYPE = "aggregate output type differs from its expression";
    public static final String CHOICE_UNPLANNED = "physical choice is not recorded after access path planning";
    public static final String COLUMN_TYPE = "column expression type differs from the column it reads";
    public static final String COPY_FACT = "plan copy differs from its source in a fact";
    public static final String CURSOR_PLAN = "sub-query cursor has no plan";
    public static final String DECORRELATION_CARRIER = "decorrelation carrier reads a column that a step matching per outer row null-extends";
    public static final String DECORRELATION_CARRIER_UNRESOLVED = "decorrelation carrier is a column of neither its step nor a step before it";
    public static final String DECORRELATION_STEP_LOST = "join step that does not commute is missing from the plan after decorrelation";
    public static final String DEPENDENT_STEP = "dependent join step survives decorrelation";
    public static final String DISTINCT_ALGORITHM = "DISTINCT algorithm contradicts the random access or the designated timestamp order of its input";
    public static final String DOMAIN_READ_ALGORITHM = "domain read reads its domain otherwise than the domain serves it";
    public static final String DOMAIN_READ_COLUMNS = "domain read column is paired with no key of its domain for the same outer column";
    public static final String DOMAIN_READ_PRODUCER = "domain read reads a decorrelation domain outside the plan";
    public static final String DOMAIN_READ_RELEASED = "domain read reads a decorrelation domain that a set operation releases with its right branch";
    public static final String DUPLICATE_COLUMN_ID = "output lists a column id twice";
    public static final String EXPRESSION_NULL = "expression is null";
    public static final String EXPRESSION_SHARED = "expression node appears twice in one expression tree";
    public static final String FILL_ALGORITHM = "fill algorithm contradicts whether its input is a SAMPLE BY cursor without a fill or delivers its buckets in order";
    public static final String FILL_SHAPE = "fill lists differ in length";
    public static final String FILL_TIMESTAMP = "fill does not designate its bucket timestamp";
    public static final String FILTER_ALGORITHM = "filter algorithm contradicts the filter the generator builds";
    public static final String FUNCTION_OVERLOAD = "function call has no overload";
    public static final String FUNCTION_SYMBOL_TABLE = "window or aggregate column records a static symbol table other than its call's";
    public static final String GUARDED_READ_SHAPE = "guarded read does not read the columns of its open input through its filtered input";
    public static final String HORIZON_ALGORITHM = "horizon join algorithm contradicts its consumer or inputs";
    public static final String HORIZON_CONSUMER = "horizon join consumer contradicts whether an aggregate reads it directly";
    public static final String HORIZON_JOIN_SHAPE = "horizon join output does not start with the master columns";
    public static final String HORIZON_SLAVE_TIME_FRAME = "horizon join slave serves no time-frame cursors";
    public static final String INPUT_COPY = "physical choice keeps copies of the rows of an input with a column no copy holds";
    public static final String INPUT_NULL = "input is null";
    public static final String INPUT_RANDOM_ACCESS = "physical choice reads an input by row id that lacks random access";
    public static final String INPUT_RECOMPUTED = "physical choice reads an input again that computes its rows again although a copy could hold them";
    public static final String JOIN_ALGORITHM = "join step algorithm contradicts its kind, keys or hints";
    public static final String JOIN_BUILD_SIDE = "join step build side contradicts its algorithm, its master side or the row bounds of its inputs";
    public static final String JOIN_FILTER_ORIGIN = "join filter conjunct origin is neither WHERE nor an input of the join";
    public static final String JOIN_FILTER_ORIGINS = "join filter conjuncts and their origins differ in length";
    public static final String JOIN_INPUT_SOURCE = "join input has neither a plan nor an UNNEST, or both";
    public static final String JOIN_KEY_FILTER = "join step has a key filter, which no operator evaluates and filter pushdown moves into its input";
    public static final String JOIN_KEY_LOOKUP = "join key lookups contradict the keys operator planning checks instead of looking them up";
    public static final String JOIN_KEY_TABLE = "join step key table is not that of the first later INNER step that hashes its slave and keys on columns of the step, before a step that NULL-extends its master";
    public static final String JOIN_KEY_TABLE_READS = "join step key table reads are not what the keys of its key table step read of the step";
    public static final String JOIN_KEY_TRANSLATION = "join key symbol translation contradicts the key types, static symbol tables or shared columns";
    public static final String JOIN_MATCH_FILTER = "join step match filter is not the ON residual of a step that NULL-extends an input";
    public static final String JOIN_MATCH_FILTER_SCOPE = "join step evaluates its match filter per row of an input the filter does not allow";
    public static final String JOIN_MEMO_KEYS = "join step memo keys are not the master columns its match filter reads, or the step may not memoize its match filter";
    public static final String JOIN_NULL_EXTENSION = "join step NULL-extended by its ON residual is not a LEFT, RIGHT or FULL hash join with an ON residual";
    public static final String JOIN_NULL_KEY_CHECK = "join step NULL key check contradicts whether it NULL-extends master rows by its ON residual";
    public static final String JOIN_NULL_KEY_DEFERRAL = "join step defers matching its NULL key chain where it may not, or by other batches than the LIMIT over it bounds";
    public static final String JOIN_NULL_KEY_GATE = "join step NULL key gate is not the gate over the input of the first later INNER step keyed on its key columns before a step that NULL-extends its master";
    public static final String JOIN_NULL_KEY_MATCH = "join step NULL key match contradicts how the step NULL-extends, the inputs its match filter reads, or whether the filter gives a row one answer";
    public static final String JOIN_ON_KEPT = "join step that does not commute lost an ON condition fact in decorrelation";
    public static final String JOIN_ORDER = "ordered join inputs are not a permutation of the inputs";
    public static final String JOIN_OUTER_CROSS = "OUTER CROSS step does not directly follow a RIGHT or FULL step, or has a key or an ON residual";
    public static final String JOIN_OUTER_LEFT = "OUTER LEFT step does not follow a RIGHT or FULL step past INNER steps only, or has a key";
    public static final String JOIN_OUTPUT = "join output does not list every input column exactly once";
    public static final String JOIN_SCOPE = "join step scope differs from its ordered prefix";
    public static final String JOIN_SLAVE_VALUE_TYPE = "full-fat temporal join stores a slave column its map value cannot hold";
    public static final String JOIN_TIMESTAMP = "join designated timestamp is not the one its steps designate";
    public static final String JOIN_UNORDERED = "join keeps its unordered join graph after join ordering";
    public static final String LATEST_BY_ALGORITHM = "LATEST BY over a table scan has an algorithm for a derived input";
    public static final String LATEST_BY_ORDER = "ascending LATEST BY reads an input whose ascending timestamp order the plan does not prove";
    public static final String LATEST_BY_REREAD = "LATEST BY reads again an input whose second read may yield other values";
    public static final String LIMIT_APPLICATION = "LIMIT application contradicts the sort, the scan or the join under it";
    public static final String NODE_SHARED = "node is reached through two paths";
    public static final String OPERAND_COLUMN = "LIMIT, SAMPLE BY or FILL operand reads a column";
    public static final String ORDER_KEYS = "order keys and directions differ in length";
    public static final String ORDER_REQUEST = "requested order names a column the node does not output";
    public static final String OUTER_COLUMN_SCOPE = "outer column outside a dependent join step";
    public static final String OUTER_COLUMN_UNRESOLVED = "outer column is not a column of a preceding join input";
    public static final String OUTPUT_COPY = "row copy holds a column no copy holds, gives what the node it copies already offers, or copies a node the generator never builds alone";
    public static final String OUTPUT_FORWARDING = "output does not forward the input columns";
    public static final String OUTPUT_TIMESTAMP = "designated timestamp differs from the input's";
    public static final String PARQUET_PUSHDOWN = "Parquet pushdown contradicts the predicate the node reads its rows under";
    public static final String PREDICATE_CONSTANT = "constant predicate is not folded to a literal";
    public static final String GROUPING_CALL = "GROUPING call reads no grouping key of its grouping sets";
    public static final String GROUPING_SET_KEY = "grouping set lists an index that is no grouping key";
    public static final String GROUPING_SET_ROLLUP = "grouping set rolls up a key that is no column of its own";
    public static final String GROUPING_SET_SHARED = "grouping sets count consumers of a shared cursor their factory does not serve";
    public static final String PREDICATE_TYPE = "predicate is not BOOLEAN";
    public static final String PROJECT_COUNTS = "projection column reference counts are stale";
    public static final String PROJECT_SHAPE = "projection expression count differs from its output";
    public static final String PROJECT_TIMESTAMP_KEPT = "selection keeps the designated timestamp of its input under a consumer other than a sort that designates its own";
    public static final String PROJECT_TYPE = "projection output type differs from its expression";
    public static final String READ_UNCHECKED = "node reads an expression or column id its checks do not cover";
    public static final String SAMPLE_BY_ALGORITHM = "SAMPLE BY algorithm contradicts its fill";
    public static final String SAMPLE_BY_BUCKET = "SAMPLE BY bucket key is not a grouping key over the SAMPLE BY timestamp";
    public static final String SAMPLE_BY_BUCKET_UNFLOORED = "aggregate groups by the bare SAMPLE BY timestamp, which only the SAMPLE BY cursor buckets";
    public static final String SAMPLE_BY_SHAPE = "SAMPLE BY shape contradicts the facts of its clause";
    public static final String SCAN_KEY_PATTERN = "scan key pattern is not a conjunct of its residual";
    public static final String SCAN_LIMIT = "scan has a LIMIT hi without a lo";
    public static final String SCAN_SHAPE = "scan source column indexes differ in length from its output";
    public static final String SET_OPERATION_CAST = "set operation cast facts differ from its branch types";
    public static final String SET_OPERATION_MERGE = "merge facts of a set operation other than UNION ALL";
    public static final String SET_OPERATION_MERGE_ORDER = "UNION ALL merge reads a branch order the plan does not prove, or sorts its right branch without a merge";
    public static final String SET_OPERATION_SHAPE = "set operation branches and output differ in column count";
    public static final String SET_OPERATION_SYMBOLS = "set operation symbol columns are not ascending output indexes";
    public static final String SHARED_READ_ALGORITHM = "shared read runs outside of the batch engine, or builds its plan again";
    public static final String SHARED_READ_COLUMNS = "shared read columns do not pair with columns of the shared plan of their types";
    public static final String SHARED_READ_PRODUCER = "shared read reads no GROUP BY or join of its own tree that computes its rows without the read";
    public static final String SHARED_SOURCE_UNRECORDED = "plan reads a node from another place the statement does not record";
    public static final String SORT_ALGORITHM = "sort algorithm contradicts the sort or its input";
    public static final String SORT_KEYS = "sort has no keys or keys and directions differ in length";
    public static final String SORT_NULL_PLACEMENTS = "sort places NULLs past its keys or by keys that do not all encode";
    public static final String SORT_TIMESTAMP = "sort designates a timestamp other than its first key";
    public static final String SOURCE_READ_ALGORITHM = "source read reads its source otherwise than the source serves it";
    public static final String SOURCE_READ_COLUMNS = "source read columns do not pair with source columns of their types";
    public static final String SOURCE_READ_SOURCE = "source read reads a join input that its join does not order before the step holding the read";
    public static final String STAGE = "plan is not at the stage the pass requires";
    public static final String TIMESTAMP_READ = "consumer reads a designated timestamp its input does not designate";
    public static final String TIMESTAMP_TYPE = "designated timestamp is not a timestamp column";
    public static final String UNRESOLVED_COLUMN = "column id is not in scope";
    public static final String WINDOW_ALGORITHM = "window algorithm contradicts whether every window function streams";
    public static final String WINDOW_CALL = "window function is not a window call";
    public static final String WINDOW_JOIN_ALGORITHM = "window join step algorithm contradicts its filter or master";
    public static final String WINDOW_JOIN_SCOPE = "window join step scope differs from its master and slave columns";
    public static final String WINDOW_JOIN_SHAPE = "window join output is not the master columns followed by the step aggregates";
    public static final String WINDOW_ORDER = "window function reads an order its input does not deliver";
    public static final String WINDOW_OUTPUT = "window output is not input columns followed by its function columns";
    public static final String WINDOW_SHAPE = "window functions, specs and column ids differ in length";
    private final ObjList<BoundExpression> checkedExpressions;
    private final ObjList<DomainReadPlan> domainReads = new ObjList<>();
    /**
     * The join steps whose input the walk is in, outermost first, each after its join in {@link #walkedJoins}.
     */
    private final ObjList<JoinInput> walkedJoinSteps = new ObjList<>();
    private final ObjList<JoinPlan> walkedJoins = new ObjList<>();
    private final IntList checkedReadIds;
    private final IntHashSet columnIds;
    private final DecorrelationVerifier decorrelation;
    private final IntHashSet expressionIdentities = new IntHashSet();
    private final OutputSchema joinScope;
    private final OccurrenceCounter occurrences = new OccurrenceCounter();
    private final ObjList<JoinInput> outerInputs;
    private final IntList readIds = new IntList();
    private final ReadEnumerator readEnumerator = new ReadEnumerator();
    /**
     * The walk positions, see {@link #visited}, that each right branch a set operation releases before it reads its
     * left branch spans, as pairs of first and past-last position.
     */
    private final IntList releasedBranches = new IntList();
    private final ObjList<SharedReadPlan> sharedReads = new ObjList<>();
    private final ObjList<LogicalPlan> visited;
    private int aliasCount;
    private OutputSchema aliasScope;
    private int allowedNativeTimestampColumnId = -1;
    private int allowedNativeTimestampType = ColumnType.UNDEFINED;
    private BoundExpression expectedConjunct;
    private final ExpressionVisitor conjunctMatch = conjunct -> conjunct == expectedConjunct ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private BoundExpression expressionRoot;
    private OutputSchema expressionScope;
    private boolean isBatchEngine;
    private LogicalPlan node;
    private String pass;
    private LogicalPlan root;
    private String site;
    private PlanStage stage;
    private final ExpressionVisitor expressionNodes = this::expressionNode;
    private final PlanVisitor sharedSources = this::sharedSource;

    /**
     * Borrows temporary lists from the optimiser: the verifier runs between stages and leaves every structure empty.
     */
    PlanVerifier(
            ObjList<LogicalPlan> visited,
            OutputSchema joinScope,
            IntHashSet columnIds,
            ObjList<JoinInput> outerInputs,
            ObjList<BoundExpression> checkedExpressions,
            IntList checkedReadIds
    ) {
        this.visited = visited;
        this.joinScope = joinScope;
        this.columnIds = columnIds;
        this.outerInputs = outerInputs;
        this.checkedExpressions = checkedExpressions;
        this.checkedReadIds = checkedReadIds;
        this.decorrelation = new DecorrelationVerifier(outerInputs, checkedReadIds, readIds);
    }

    /**
     * A verifier over its own temporary lists, for checking hand-built plans.
     */
    @TestOnly
    public static PlanVerifier newStandalone() {
        return new PlanVerifier(new ObjList<>(), new OutputSchema(), new IntHashSet(), new ObjList<>(), new ObjList<>(), new IntList());
    }

    /**
     * Fails when a node of the copy differs from its source in a fact, see {@link PlanFactRecorder}:
     * {@code sourceFacts} holds the renaming of the copy and pairs each plan object of the source with its copy, and
     * {@code copiedFacts} records the copy. A source read of a node of the source stands in the copy for the node's
     * subtree, see {@link LogicalPlanCopier#copy}.
     */
    public static void verifyCopy(LogicalPlan source, LogicalPlan copy, PlanFactRecorder sourceFacts, PlanFactRecorder copiedFacts) {
        verifyCopy(source, copy, sourceFacts, copiedFacts, source);
    }

    /**
     * Records the ON condition facts of every join step of the plan that does not commute, which
     * {@link #verifyDecorrelation} compares decorrelation's output with.
     */
    public void recordBarrierJoins(LogicalPlan root) {
        decorrelation.record(root);
    }

    public void clear() {
        isBatchEngine = false;
        clearWalkState();
        joinScope.clearAndTrim();
        occurrences.clear();
        decorrelation.clear();
    }

    /**
     * Fails when the plan is not at {@code stage}, the stage {@code pass} requires, see {@link LogicalPlan#getStage}.
     */
    public void setBatchEngine(boolean isBatchEngine) {
        this.isBatchEngine = isBatchEngine;
    }

    public void requireStage(LogicalPlan root, PlanStage stage, String pass) {
        if (root.getStage() != stage) {
            throw failure(STAGE, -1, stage.name(), root, pass, root);
        }
    }

    /**
     * Verifies the invariants of {@code stage} on the plan {@code pass} produced. Before {@link PlanStage#DECORRELATED},
     * a dependent join step reads the inputs before it through outer columns; from {@link PlanStage#JOINS_ORDERED} on,
     * every join is ordered; from {@link PlanStage#REWRITTEN} on, the physical choices operator planning records agree
     * with the rules {@link PhysicalChoiceVerifier} checks, and at {@link PlanStage#PHYSICAL} every scan the generator
     * builds has an access path, and every sort, LIMIT, filter, GROUP BY, LATEST BY over a derived input, join step and
     * window join step the generator builds has the physical choice operator planning records for it.
     */
    public void verify(LogicalPlan root, PlanStage stage, String pass) {
        verifyForest(root, null, stage, pass);
    }

    /**
     * Verifies {@code root} together with any detached shared producer roots as a single forest so that
     * {@link SharedReadPlan} and {@link DomainReadPlan} targets living in detached producers are checked against the
     * full visited set.
     */
    public void verifyForest(LogicalPlan root, @Nullable ObjList<LogicalPlan> detachedProducers, PlanStage stage, String pass) {
        this.root = root;
        this.pass = pass;
        this.stage = stage;
        clearWalkState();
        try {
            plan(root);
            if (detachedProducers != null) {
                for (int i = 0, n = detachedProducers.size(); i < n; i++) {
                    plan(detachedProducers.getQuick(i));
                }
            }
            for (int i = 0, n = domainReads.size(); i < n; i++) {
                node = domainReads.getQuick(i);
                final int producerIndex = visited.indexOf(domainReads.getQuick(i).getProducer());
                if (producerIndex < 0) {
                    fail(DOMAIN_READ_PRODUCER);
                }
                if (isReleasedBefore(producerIndex, visited.indexOf(node))) {
                    fail(DOMAIN_READ_RELEASED);
                }
            }
            for (int i = 0, n = sharedReads.size(); i < n; i++) {
                final SharedReadPlan read = sharedReads.getQuick(i);
                node = read;
                if (visited.indexOf(read.getTarget()) < 0 || !read.getTarget().walkTopDown(plan -> plan == read ? TreeWalk.STOP : TreeWalk.CONTINUE)) {
                    fail(SHARED_READ_PRODUCER);
                }
            }
        } finally {
            clearWalkState();
            this.root = null;
            this.pass = null;
            this.stage = null;
            node = null;
            site = null;
        }
    }

    /**
     * Verifies decorrelation's output against the facts {@link #recordBarrierJoins} recorded, see
     * {@link DecorrelationVerifier}.
     */
    public void verifyDecorrelation(LogicalPlan root, String pass, DecorrelationCarriers carriers) {
        decorrelation.verify(root, pass, carriers);
    }

    /**
     * Verifies that the plan has no source read and no domain read when its statement records none,
     * {@code hasSharedSources}: operator planning counts the consumers of shared sources only for a statement that
     * records one, see {@link OperatorPlanning#countSharedConsumers}.
     */
    public void verifySharedSources(LogicalPlan root, boolean hasSharedSources) {
        if (hasSharedSources) {
            return;
        }
        this.root = root;
        pass = "access path planning";
        try {
            root.walkTopDown(sharedSources);
        } finally {
            this.root = null;
            pass = null;
            node = null;
        }
    }

    /**
     * Whether the set operation records, for each of its {@code count} columns, the type it casts the branches to.
     */
    private static boolean hasRecordedCastTypes(SetOperationPlan operation, int count) {
        final IntList castTypes = operation.getCastTypes();
        if (castTypes.size() != count) {
            return false;
        }
        try {
            for (int i = 0; i < count; i++) {
                if (castTypes.getQuick(i) != SetOperationCasts.getCastType(operation, i, true)) {
                    return false;
                }
            }
            return true;
        } catch (SqlException e) {
            return false;
        }
    }

    /**
     * Whether {@code conjunct} is, by identity, one of the conjuncts of the AND tree {@code predicate}.
     */
    private boolean isConjunct(BoundExpression predicate, BoundExpression conjunct) {
        if (predicate == conjunct) {
            return true;
        }
        if (predicate == null) {
            return false;
        }
        expectedConjunct = conjunct;
        try {
            return !LogicalPlans.walkConjuncts(predicate, conjunctMatch);
        } finally {
            expectedConjunct = null;
        }
    }

    private static boolean sameColumns(OutputSchema output, OutputSchema input) {
        final int n = output.getColumnCount();
        if (n != input.getColumnCount()) {
            return false;
        }
        for (int i = 0; i < n; i++) {
            if (output.getColumnId(i) != input.getColumnId(i) || output.getColumnType(i) != input.getColumnType(i)) {
                return false;
            }
        }
        return true;
    }

    private static boolean sameText(CharSequence text, CharSequence other) {
        return text == null ? other == null : other != null && Chars.equals(text, other);
    }

    private static void verifyCopy(LogicalPlan source, LogicalPlan copy, PlanFactRecorder sourceFacts, PlanFactRecorder copiedFacts,
                                   LogicalPlan root) {
        if (copy instanceof SourceReadPlan read && read.getTarget() == source) {
            return;
        }
        sourceFacts.record(source);
        copiedFacts.record(copy);
        final String fact = sourceFacts.firstDifference(copiedFacts);
        if (fact != null) {
            throw failure(COPY_FACT, -1, fact, source, "plan copy", root);
        }
        for (int i = 0, n = source.inputCount(); i < n; i++) {
            verifyCopy(source.inputAt(i), copy.inputAt(i), sourceFacts, copiedFacts, root);
        }
    }

    /**
     * Checks the access path of a scan, which access path planning records on a {@link PlanStage#REWRITTEN} plan.
     */
    private void accessPath(ScanPlan scan) {
        if (!stage.isRewritten()) {
            return;
        }
        if (scan.getAccessPath() != null) {
            final OutputSchema output = scan.getOutput();
            site = "scan access path";
            final int indexColumnId = scan.getIndexColumnId();
            if (indexColumnId >= 0) {
                readColumn(output, indexColumnId);
            }
            predicate(output, scan.getResidual());
            if (scan.getIntervalScan() != ScanPlan.IntervalScan.NONE && scan.getNativeTimestampColumnId() >= 0) {
                predicateAllowingNativeTimestamp(output, scan.getIntervalPredicate(), scan.getNativeTimestampColumnId(), scan.getNativeTimestampType());
            } else {
                predicate(output, scan.getIntervalPredicate());
            }
            predicate(output, scan.getFrameResidual());
            for (int i = 0, n = scan.getIndexKeys().size(); i < n; i++) {
                expression(output, scan.getIndexKeys().getQuick(i));
            }
            for (int i = 0, n = scan.getExcludedKeys().size(); i < n; i++) {
                expression(output, scan.getExcludedKeys().getQuick(i));
            }
            if (scan.getKeySubquery() != null) {
                expression(output, scan.getKeySubquery());
            }
            predicate(output, scan.getKeyPattern());
            // the generator filters the rows the pattern admits with the residual less the pattern, which it removes
            // by identity
            if (scan.getKeyPattern() != null && !isConjunct(scan.getResidual(), scan.getKeyPattern())) {
                fail(SCAN_KEY_PATTERN);
            }
            predicate(output, scan.getWithin());
        }
    }

    private void clearWalkState() {
        checkedExpressions.clear();
        checkedReadIds.clear();
        if (columnIds.size() > 0) {
            columnIds.clear();
        }
        domainReads.clear();
        sharedReads.clear();
        if (expressionIdentities.size() > 0) {
            expressionIdentities.clear();
        }
        joinScope.clear();
        outerInputs.clear();
        readIds.clear();
        releasedBranches.clear();
        visited.clear();
        walkedJoinSteps.clear();
        walkedJoins.clear();
    }

    private void column(int columnId, int dataType, boolean isCast) {
        int index = expressionScope.getColumnIndexById(columnId);
        final int type;
        if (index >= 0) {
            type = expressionScope.getColumnType(index);
        } else if (columnId == allowedNativeTimestampColumnId) {
            type = allowedNativeTimestampType;
        } else {
            index = aliasScope == null ? -1 : aliasScope.getColumnIndexById(columnId);
            if (index < 0 || index >= aliasCount) {
                fail(UNRESOLVED_COLUMN, columnId);
            }
            type = aliasScope.getColumnType(index);
        }
        if (!isCast && type != dataType) {
            fail(COLUMN_TYPE, columnId);
        }
    }

    private void predicateAllowingNativeTimestamp(OutputSchema scope, @Nullable BoundExpression predicate, int nativeTsId, int nativeTsType) {
        final int prevId = allowedNativeTimestampColumnId;
        final int prevType = allowedNativeTimestampType;
        allowedNativeTimestampColumnId = nativeTsId;
        allowedNativeTimestampType = nativeTsType;
        try {
            predicate(scope, predicate);
        } finally {
            allowedNativeTimestampColumnId = prevId;
            allowedNativeTimestampType = prevType;
        }
    }

    private void expression(OutputSchema scope, BoundExpression root) {
        expression(scope, null, 0, root);
    }

    /**
     * Checks one expression tree, which reads the columns of {@code scope} and, by alias, the first
     * {@code aliasCount} columns of {@code aliases}. Its nodes are distinct objects: the JIT serializer keys
     * per-position state on node identity. A sub-query cursor is the exception: the instantiator keys sub-query reuse
     * across its positions on its identity. The identity hashes only pre-filter; a repeated hash counts the node's
     * positions exactly.
     */
    private void expression(OutputSchema scope, OutputSchema aliases, int aliasCount, BoundExpression root) {
        checkedExpressions.add(root);
        if (root == null) {
            fail(EXPRESSION_NULL);
        }
        expressionTree(scope, aliases, aliasCount, root);
    }

    /**
     * As {@link #expression}, of an expression that the node reads once and the walk checks over another scope too.
     */
    private void expressionTree(OutputSchema scope, @Nullable OutputSchema aliases, int aliasCount, BoundExpression root) {
        expressionRoot = root;
        expressionScope = scope;
        aliasScope = aliases;
        this.aliasCount = aliasCount;
        try {
            root.walk(expressionNodes);
        } finally {
            expressionRoot = null;
            expressionScope = null;
            aliasScope = null;
            this.aliasCount = 0;
            expressionIdentities.clear();
        }
    }

    private TreeWalk expressionNode(BoundExpression expression) {
        if (!(expression instanceof CursorExpression) && !expressionIdentities.add(System.identityHashCode(expression))
                && occurrences.count(expressionRoot, expression) > 1) {
            fail(EXPRESSION_SHARED);
        }
        switch (expression) {
            case ColumnExpression column -> column(column.getColumnId(), column.getDataType(), column.isCast());
            case OuterColumnExpression outer -> outerColumn(outer);
            case FunctionExpression call -> {
                if (call.getOverload() == null) {
                    fail(FUNCTION_OVERLOAD);
                }
                for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                    if (call.argumentAt(i) == null) {
                        fail(EXPRESSION_NULL);
                    }
                }
            }
            case CursorExpression cursor -> {
                if (cursor.getPlan() == null) {
                    fail(CURSOR_PLAN);
                }
            }
            case BindVariableExpression _, ConstantExpression _, TypeExpression _ -> {
            }
        }
        return TreeWalk.CONTINUE;
    }

    private void expressions(OutputSchema scope, ObjList<? extends BoundExpression> expressions) {
        for (int i = 0, n = expressions.size(); i < n; i++) {
            expression(scope, expressions.getQuick(i));
        }
    }

    private void fail(String invariant) {
        throw failure(invariant, -1, site, node, pass, root);
    }

    private void fail(String invariant, int columnId) {
        throw failure(invariant, columnId, site, node, pass, root);
    }

    private void failIfViolated(String invariant) {
        if (invariant != null) {
            fail(invariant);
        }
    }

    /**
     * Checks a domain read: each of its columns pairs with a distinct key of its producer named after the same outer
     * column, of its type, and it reads its producer as {@link PhysicalChoiceVerifier#domainRead} allows. The producer
     * must lie in the plan, which {@link #verify} asserts once the walk has visited every node.
     */
    private void domainRead(DomainReadPlan read) {
        final OutputSchema output = read.getOutput();
        final OutputSchema producerOutput = read.getProducer().getOutput();
        final IntList producerIds = read.getTargetColumnIds();
        if (producerIds.size() != output.getColumnCount()) {
            fail(DOMAIN_READ_COLUMNS);
        }
        for (int i = 0, n = producerIds.size(); i < n; i++) {
            final int index = producerOutput.getColumnIndexById(producerIds.getQuick(i));
            if (index < 0 || index >= read.getProducer().getGroupingExpressions().size()
                    || producerOutput.getColumnType(index) != output.getColumnType(i)
                    || ColumnType.isSymbol(output.getColumnType(i))
                    && producerOutput.isSymbolTableStatic(index) != output.isSymbolTableStatic(i)
                    || !Chars.equals(producerOutput.getColumnName(index), output.getColumnName(i))
                    || producerIds.indexOf(producerIds.getQuick(i), 0, i) > -1) {
                fail(DOMAIN_READ_COLUMNS, output.getColumnId(i));
            }
        }
        domainReads.add(read);
    }

    /**
     * Checks a source read: each of its columns pairs with a column of its source of its type, and the source is an
     * input of a join whose step the walk is in, ordered before that step, so the generator builds the source first. The
     * batch engine computes the source where the first of its readers needs it, so there an input after the step may be
     * it as well, one that reads no source itself, which rules out a cycle of reads.
     * The optimiser verifies the root of each generation frame on its own and the walk enters no subquery, so the walk
     * holds only the joins of the read's frame, and the generator builds the source in that frame.
     * {@link PhysicalChoiceVerifier#sourceRead} checks how the read reads the source.
     */
    private void sourceRead(SourceReadPlan read) {
        final OutputSchema output = read.getOutput();
        final JoinInput source = read.getSource();
        final IntList sourceIds = read.getTargetColumnIds();
        if (source == null || source.getInput() == null) {
            fail(SOURCE_READ_SOURCE);
        }
        final OutputSchema sourceOutput = source.getInput().getOutput();
        if (sourceIds.size() != output.getColumnCount()) {
            fail(SOURCE_READ_COLUMNS);
        }
        for (int i = 0, n = sourceIds.size(); i < n; i++) {
            final int index = sourceOutput.getColumnIndexById(sourceIds.getQuick(i));
            if (index < 0 || sourceOutput.getColumnType(index) != output.getColumnType(i)
                    || ColumnType.isSymbol(output.getColumnType(i))
                    && sourceOutput.isSymbolTableStatic(index) != output.isSymbolTableStatic(i)) {
                fail(SOURCE_READ_COLUMNS, output.getColumnId(i));
            }
        }
        for (int i = walkedJoins.size() - 1; i >= 0; i--) {
            final ObjList<JoinInput> ordered = walkedJoins.getQuick(i).getOrderedInputs();
            final int sourceIndex = ordered.indexOf(source);
            final int stepIndex = ordered.indexOf(walkedJoinSteps.getQuick(i));
            if (sourceIndex > -1 && (sourceIndex < stepIndex || isBatchEngine && sourceIndex > stepIndex
                    && source.getInput().walkTopDown(plan -> plan instanceof SourceReadPlan ? TreeWalk.STOP : TreeWalk.CONTINUE))) {
                return;
            }
        }
        fail(SOURCE_READ_SOURCE);
    }

    private void fill(FillPlan fill) {
        forwards(fill, FILL_TIMESTAMP);
        final int count = fill.getTargetColumnIds().size();
        if (fill.getModes().size() != count || fill.getValues().size() != count) {
            fail(FILL_SHAPE);
        }
        final OutputSchema input = fill.getChild().getOutput();
        site = "fill targets";
        resolveAll(input, fill.getTargetColumnIds());
        site = "fill sources";
        final IntList sources = fill.getSourceColumnIds();
        for (int i = 0, n = sources.size(); i < n; i++) {
            if (sources.getQuick(i) >= 0) {
                readColumn(input, sources.getQuick(i));
            }
        }
        site = "fill timestamp";
        timestampColumn(input, fill.getTimestampColumnId());
        for (int i = 0; i < count; i++) {
            noColumnReads(fill.getValues().getQuick(i));
        }
        noColumnReads(fill.getFrom());
        noColumnReads(fill.getTo());
        noColumnReads(fill.getOffset());
        noColumnReads(fill.getTimezone());
    }

    /**
     * The output is what {@link ForwardingPlan#deriveOutput()} lays out: the input's columns, attribute for
     * attribute, under the node's own timestamp designation.
     */
    private void forwards(ForwardingPlan plan, String timestampInvariant) {
        final OutputSchema output = plan.getOutput();
        final OutputSchema input = plan.getChild().getOutput();
        final int n = output.getColumnCount();
        if (n != input.getColumnCount()) {
            fail(OUTPUT_FORWARDING);
        }
        for (int i = 0; i < n; i++) {
            final boolean isExpectedStatic = input.isSymbolTableStatic(i)
                    && !(plan instanceof FillPlan fill && fill.hasNonNullSymbolConstantFill(output.getColumnId(i)));
            if (output.getColumnId(i) != input.getColumnId(i) || output.getColumnType(i) != input.getColumnType(i)
                    || !Chars.equals(output.getColumnName(i), input.getColumnName(i))
                    || !sameText(output.getColumnQualifier(i), input.getColumnQualifier(i))
                    || output.getMetadata(i) != input.getMetadata(i)
                    || output.isVisible(i) != input.isVisible(i)
                    || output.isSymbolTableStatic(i) != isExpectedStatic
                    || output.isNameProtected(i) != input.isNameProtected(i)) {
                fail(OUTPUT_FORWARDING, output.getColumnId(i));
            }
        }
        if (output.getTimestampIndex() != plan.derivedTimestampIndex()) {
            fail(timestampInvariant);
        }
    }

    private void grouping(GroupingPlan aggregate) {
        final OutputSchema output = aggregate.getOutput();
        final ObjList<BoundExpression> keys = aggregate.getGroupingExpressions();
        final ObjList<FunctionExpression> values = aggregate.getAggregates();
        final int keyCount = keys.size();
        if (keyCount + values.size() != output.getColumnCount()) {
            fail(AGGREGATE_SHAPE);
        }
        final OutputSchema input = aggregate.getChild().getOutput();
        site = "grouping keys";
        for (int i = 0; i < keyCount; i++) {
            final BoundExpression key = keys.getQuick(i);
            expression(input, key);
            if (key.getDataType() != output.getColumnType(i)) {
                fail(AGGREGATE_TYPE, output.getColumnId(i));
            }
            if (ColumnType.isSymbol(output.getColumnType(i))) {
                final boolean isStatic = key instanceof ColumnExpression column
                        && input.getColumnIndexById(column.getColumnId()) >= 0
                        && input.isSymbolTableStatic(input.getColumnIndexById(column.getColumnId()));
                if (output.isSymbolTableStatic(i) != isStatic) {
                    fail(AGGREGATE_TYPE, output.getColumnId(i));
                }
            }
        }
        site = "aggregates";
        for (int i = 0, n = values.size(); i < n; i++) {
            final FunctionExpression value = values.getQuick(i);
            expression(input, value);
            if (!value.isAggregate()) {
                fail(AGGREGATE_CALL, output.getColumnId(keyCount + i));
            }
            if (value.getDataType() != output.getColumnType(keyCount + i)) {
                fail(AGGREGATE_TYPE, output.getColumnId(keyCount + i));
            }
            final boolean isExpectedStatic = value.isSymbolTableStatic()
                    && !(aggregate instanceof SampleByPlan sample && sample.isNonNullSymbolFillValue(i));
            if (isExpectedStatic != output.isSymbolTableStatic(keyCount + i)) {
                fail(FUNCTION_SYMBOL_TABLE, output.getColumnId(keyCount + i));
            }
        }
        final int bucketKeyIndex = aggregate.getBucketKeyIndex();
        if (bucketKeyIndex >= keyCount || bucketKeyIndex >= 0 && !LogicalPlans.readsColumn(keys.getQuick(bucketKeyIndex), aggregate.getTimestampColumnId())) {
            fail(SAMPLE_BY_BUCKET);
        }
        // an aggregate groups each row by its bucket key, so a bare timestamp key makes a group of every timestamp
        if (aggregate instanceof AggregatePlan && bucketKeyIndex >= 0 && keys.getQuick(bucketKeyIndex) instanceof ColumnExpression) {
            fail(SAMPLE_BY_BUCKET_UNFLOORED);
        }
        if (aggregate.getTimestampColumnId() >= 0) {
            site = "SAMPLE BY timestamp";
            timestampColumn(input, aggregate.getTimestampColumnId());
        }
        noColumnReads(aggregate.getOffset());
        noColumnReads(aggregate.getTimezone());
        if (aggregate instanceof AggregatePlan plain) {
            groupingSets(plain);
        }
        if (aggregate instanceof SampleByPlan sample) {
            final BoundExpression bucket = sample.getBucket();
            if (bucket != null) {
                site = "SAMPLE BY bucket";
                expression(input, bucket);
                if (!ColumnType.isTimestamp(bucket.getDataType()) || !LogicalPlans.readsColumn(bucket, sample.getTimestampColumnId())) {
                    fail(SAMPLE_BY_BUCKET);
                }
            }
            noColumnReads(sample.getFrom());
            noColumnReads(sample.getTo());
            for (int i = 0, n = sample.getFillValues().size(); i < n; i++) {
                noColumnReads(sample.getFillValues().getQuick(i));
            }
        }
    }

    private void groupingSets(AggregatePlan aggregate) {
        final ObjList<BoundExpression> keys = aggregate.getGroupingExpressions();
        final ObjList<IntList> sets = aggregate.getGroupingSets();
        for (int s = 0, n = sets.size(); s < n; s++) {
            final IntList set = sets.getQuick(s);
            for (int i = 0, m = set.size(); i < m; i++) {
                if (set.getQuick(i) < 0 || set.getQuick(i) >= keys.size()) {
                    fail(GROUPING_SET_KEY);
                }
            }
        }
        for (int k = 0, n = keys.size(); k < n; k++) {
            if (!LogicalPlans.isKeyInEveryGroupingSet(aggregate, k)) {
                if (!LogicalPlans.isColumnKey(aggregate, keys.getQuick(k))
                        || LogicalPlans.groupingColumnIndex(aggregate, ((ColumnExpression) keys.getQuick(k)).getColumnId()) != k) {
                    fail(GROUPING_SET_ROLLUP);
                }
            }
        }
        final ObjList<FunctionExpression> values = aggregate.getAggregates();
        for (int i = 0, n = values.size(); i < n; i++) {
            final FunctionExpression value = values.getQuick(i);
            if (LogicalPlans.isGroupingCall(value)) {
                if (!aggregate.hasGroupingSets()) {
                    fail(GROUPING_CALL);
                }
                for (int a = 0, m = value.getArgumentCount(); a < m; a++) {
                    if (LogicalPlans.groupingArgumentKeyIndex(aggregate, value.argumentAt(a)) < 0) {
                        fail(GROUPING_CALL);
                    }
                }
            }
        }
    }

    private void horizonJoin(HorizonJoinPlan horizon) {
        boolean isAggregated = false;
        for (int i = 0, n = visited.size(); i < n && !isAggregated; i++) {
            isAggregated = visited.getQuick(i) instanceof AggregatePlan aggregate && aggregate.getChild() == horizon;
        }
        if (horizon.getConsumer() == null || isAggregated != (horizon.getConsumer() == HorizonJoinPlan.Consumer.AGGREGATE)) {
            fail(HORIZON_CONSUMER);
        }
        final OutputSchema master = horizon.getMaster().getOutput();
        final OutputSchema output = horizon.getOutput();
        if (output.getColumnCount() < master.getColumnCount() + HorizonJoinPlan.HORIZON_COLUMN_COUNT
                || output.getColumnType(master.getColumnCount()) != ColumnType.LONG
                || !ColumnType.isTimestamp(output.getColumnType(master.getColumnCount() + 1))) {
            fail(HORIZON_JOIN_SHAPE);
        }
        for (int i = 0, n = master.getColumnCount(); i < n; i++) {
            if (output.getColumnId(i) != master.getColumnId(i) || output.getColumnType(i) != master.getColumnType(i)) {
                fail(HORIZON_JOIN_SHAPE, master.getColumnId(i));
            }
        }
        int index = master.getColumnCount() + HorizonJoinPlan.HORIZON_COLUMN_COUNT;
        for (int i = 0, n = horizon.getSlaves().size(); i < n; i++) {
            final HorizonJoinSlave slave = horizon.getSlaves().getQuick(i);
            final OutputSchema slaveOutput = slave.getInput().getOutput();
            masterKeys(master, slave.getKeys());
            site = "key check";
            predicate(master, slave.getKeyCheck());
            slaveKeys(slaveOutput, slave.getKeys());
            for (int j = 0, m = slaveOutput.getColumnCount(); j < m; j++) {
                final boolean isHeld = index < output.getColumnCount() && output.getColumnId(index) == slaveOutput.getColumnId(j);
                if (isHeld ? output.getColumnType(index) != slaveOutput.getColumnType(j) : !horizon.isNarrowed()) {
                    fail(HORIZON_JOIN_SHAPE);
                }
                index += isHeld ? 1 : 0;
            }
        }
        if (index != output.getColumnCount()) {
            fail(HORIZON_JOIN_SHAPE);
        }
    }

    /**
     * Whether operator planning has recorded every physical choice of the plan, at {@link PlanStage#PHYSICAL}.
     */
    private boolean isPlanned() {
        return stage == PlanStage.PHYSICAL;
    }

    /**
     * True when a right branch of {@link #releasedBranches} holds the node at walk position {@code producerIndex} and
     * not the one at {@code readIndex}: its set operation releases the node before the other reads it, see
     * {@link PlanToFactoryRules#isRightReleasedFirst}.
     */
    private boolean isReleasedBefore(int producerIndex, int readIndex) {
        for (int i = 0, n = releasedBranches.size(); i < n; i += 2) {
            final int lo = releasedBranches.getQuick(i);
            final int hi = releasedBranches.getQuick(i + 1);
            if (producerIndex >= lo && producerIndex < hi && (readIndex < lo || readIndex >= hi)) {
                return true;
            }
        }
        return false;
    }

    private void join(JoinPlan join) {
        if (stage != PlanStage.BOUND && join.getGraph() != null) {
            fail(JOIN_UNORDERED);
        }
        final ObjList<JoinInput> inputs = join.getInputs();
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        if (ordered.size() > 0) {
            if (ordered.size() != inputs.size()) {
                fail(JOIN_ORDER);
            }
            for (int i = 0, n = inputs.size(); i < n; i++) {
                if (ordered.indexOf(inputs.getQuick(i)) < 0) {
                    fail(JOIN_ORDER);
                }
            }
        }
        final ObjList<JoinInput> steps = ordered.size() > 0 ? ordered : inputs;
        final boolean isUnordered = join.getGraph() != null;
        joinScope.clear();
        for (int i = 0, n = steps.size(); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            joinStep(step, isUnordered);
            if (join.isNarrowed() && i > 0 && step.getJoinType() != JoinKind.UNNEST) {
                narrowedStep(step);
            } else if (step.getOutput().getColumnCount() > 0 && !sameColumns(step.getOutput(), joinScope)) {
                fail(JOIN_SCOPE);
            }
            joinStepKind(steps, i);
        }
        if (isUnordered) {
            for (int i = 0, n = steps.size(); i < n; i++) {
                stepPredicates(steps.getQuick(i));
            }
            site = "join graph conjuncts";
            final ObjList<BoundExpression> residuals = join.getGraph().getResiduals();
            for (int i = 0, n = residuals.size(); i < n; i++) {
                predicate(joinScope, residuals.getQuick(i));
            }
            final ObjList<BoundExpression> constantFilters = join.getGraph().getConstantFilters();
            for (int i = 0, n = constantFilters.size(); i < n; i++) {
                predicate(joinScope, constantFilters.getQuick(i));
            }
            site = "join graph keys";
            final ObjList<JoinDependency> dependencies = join.getGraph().getDependencies();
            for (int i = 0, n = dependencies.size(); i < n; i++) {
                final JoinDependency dependency = dependencies.getQuick(i);
                for (int k = 0, count = dependency == null ? 0 : dependency.getKeys().size(); k < count; k++) {
                    readColumn(joinScope, dependency.getKeys().getQuick(k).getLeftColumnId());
                    readColumn(joinScope, dependency.getKeys().getQuick(k).getRightColumnId());
                }
            }
        }
        site = null;
        final OutputSchema output = join.getOutput();
        if (output.getColumnCount() != joinScope.getColumnCount()) {
            fail(JOIN_OUTPUT);
        }
        for (int i = 0, n = joinScope.getColumnCount(); i < n; i++) {
            final int index = output.getColumnIndexById(joinScope.getColumnId(i));
            if (index < 0 || output.getColumnType(index) != joinScope.getColumnType(i)) {
                fail(JOIN_OUTPUT, joinScope.getColumnId(i));
            }
        }
        if (output.getTimestampColumnId() != LogicalPlans.joinTimestampColumnId(join, steps.size())) {
            fail(JOIN_TIMESTAMP, output.getTimestampColumnId());
        }
        final IntList origins = join.getFilterConjunctOrigins();
        if (origins.size() != join.getFilterConjuncts().size()) {
            fail(JOIN_FILTER_ORIGINS);
        }
        for (int i = 0, n = origins.size(); i < n; i++) {
            final int origin = origins.getQuick(i);
            if (origin < -1 || origin >= join.getInputs().size()) {
                fail(JOIN_FILTER_ORIGIN);
            }
        }
        site = "filter conjuncts";
        expressions(output, join.getFilterConjuncts());
        joinScope.clear();
    }

    private void joinInputs(JoinPlan join) {
        final ObjList<JoinInput> inputs = join.getInputs();
        for (int i = 0, n = inputs.size(); i < n; i++) {
            final JoinInput step = inputs.getQuick(i);
            node = join;
            if ((step.getInput() == null) == (step.getUnnest() == null)) {
                fail(JOIN_INPUT_SOURCE);
            }
            if (step.getInput() == null) {
                continue;
            }
            if (!step.isDependent()) {
                walkedJoins.add(join);
                walkedJoinSteps.add(step);
                plan(step.getInput());
                walkedJoins.setPos(walkedJoins.size() - 1);
                walkedJoinSteps.setPos(walkedJoinSteps.size() - 1);
                continue;
            }
            if (stage.compareTo(PlanStage.DECORRELATED) >= 0) {
                fail(DEPENDENT_STEP);
            }
            final int base = outerInputs.size();
            for (int k = 0; k < i; k++) {
                outerInputs.add(inputs.getQuick(k));
            }
            plan(step.getInput());
            outerInputs.setPos(base);
        }
    }

    private void joinStep(JoinInput step, boolean isUnordered) {
        final OutputSchema source = step.getSourceOutput();
        final UnnestSpec unnest = step.getUnnest();
        if (unnest != null) {
            site = "UNNEST expressions";
            expressions(joinScope, unnest.getExpressions());
            if (unnest.isStandalone()) {
                joinScope.clear();
            }
        }
        masterKeys(joinScope, step.getKeys());
        if (step.getAlgorithm() != null) {
            site = "key check";
            predicate(joinScope, step.getKeyCheck());
            site = "NULL key check";
            predicate(joinScope, step.getNullKeyCheck());
            if (step.isAlgorithmDecided()) {
                site = "memo keys";
                resolveAll(joinScope, step.getMemoKeyColumnIds());
            }
        }
        if (step.getMarkoutTimestampColumnId() >= 0) {
            site = "markout timestamp";
            timestampColumn(joinScope, step.getMarkoutTimestampColumnId());
        }
        slaveKeys(source, step.getKeys());
        if (step.getAlgorithm() != null) {
            site = "slave NULL key check";
            predicate(source, step.getSlaveNullKeyCheck());
            if (step.getNullKeyGateStep() != null) {
                site = "NULL key gate";
                predicate(step.getNullKeyGateStep().getInput().getOutput(), step.getNullKeyGate());
            }
        }
        if (step.getMarkoutSequenceColumnId() >= 0) {
            site = "markout sequence";
            readColumn(source, step.getMarkoutSequenceColumnId());
        }
        joinScope.addColumnsFrom(source);
        if (!isUnordered) {
            stepPredicates(step);
        }
        if (step.getAlgorithm() != null) {
            site = "slave filter";
            predicate(source, step.getSlaveFilter());
            site = "match filter";
            predicate(joinScope, step.getMatchFilter());
            site = "joined row filter";
            predicate(joinScope, step.getJoinedRowFilter());
        }
    }

    /**
     * An OUTER CROSS step directly follows a RIGHT or FULL step, and an OUTER LEFT step follows one past INNER steps
     * only, see {@link LogicalPlans#masterNullingPosition}; neither has a key, and the former no ON residual either. A
     * step that its ON residual NULL-extends is a LEFT, RIGHT or FULL join with an ON residual, built as a hash join.
     */
    private void joinStepKind(ObjList<JoinInput> steps, int position) {
        final JoinInput step = steps.getQuick(position);
        final JoinKind type = step.getJoinType();
        if (type.isMasterNullExtensionRead()) {
            final int outer = LogicalPlans.masterNullingPosition(steps, position);
            final JoinKind outerType = outer > 0 ? steps.getQuick(outer).getJoinType() : null;
            final boolean isCross = type == JoinKind.OUTER_CROSS;
            if (outerType != JoinKind.RIGHT_OUTER && outerType != JoinKind.FULL_OUTER || step.isKeyed()
                    || isCross && step.getOnResidual() != null) {
                fail(isCross ? JOIN_OUTER_CROSS : JOIN_OUTER_LEFT);
            }
        }
        if (step.getNullExtension() == JoinNullExtension.BY_ON_RESIDUAL) {
            final JoinInput.Algorithm algorithm = step.getAlgorithm();
            if (!type.isOuter() || step.getOnResidual() == null
                    || algorithm != null && algorithm != JoinInput.Algorithm.HASH && algorithm != JoinInput.Algorithm.LIGHT_HASH) {
                fail(JOIN_NULL_EXTENSION);
            }
        }
    }

    private void latestBy(LatestByPlan latest) {
        forwards(latest, OUTPUT_TIMESTAMP);
        final OutputSchema input = latest.getChild().getOutput();
        site = "LATEST BY keys";
        resolveAll(input, latest.getKeyColumnIds());
        final int timestampId = latest.getTimestampColumnId();
        site = "LATEST BY timestamp";
        if (timestampId < 0 || input.getColumnIndexById(timestampId) >= 0) {
            if (timestampId >= 0) {
                timestampColumn(input, timestampId);
            }
            return;
        }
        // LATEST BY over a table reads the table's designated timestamp whether or not the scan projects it
        checkedReadIds.add(timestampId);
        final ScanPlan scan = LogicalPlans.latestByScan(latest);
        if (scan == null || scan.getNativeTimestampColumnId() != timestampId) {
            fail(UNRESOLVED_COLUMN, timestampId);
        }
    }

    private void limit(LimitPlan limit) {
        forwards(limit, OUTPUT_TIMESTAMP);
        if (limit.getLo() == null) {
            fail(EXPRESSION_NULL);
        }
        noColumnReads(limit.getLo());
        noColumnReads(limit.getHi());
    }

    private void masterKeys(OutputSchema scope, ObjList<JoinKey> keys) {
        site = "master keys";
        for (int i = 0, n = keys.size(); i < n; i++) {
            readColumn(scope, keys.getQuick(i).getMasterColumnId());
        }
    }

    /**
     * The step of a narrowed join outputs columns of its joined rows in their order, among them those that its own
     * filter reads. A later step, or a consumer of the join, that reads one it leaves out does not find it.
     */
    private void narrowedStep(JoinInput step) {
        final OutputSchema output = step.getOutput();
        int next = 0;
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final int index = joinScope.getColumnIndexById(output.getColumnId(i));
            if (index < next || output.getColumnType(i) != joinScope.getColumnType(index)) {
                fail(JOIN_SCOPE, output.getColumnId(i));
            }
            next = index + 1;
        }
        if (step.getPostJoinFilter() != null) {
            site = "narrowed filter";
            expressionTree(output, null, 0, step.getPostJoinFilter());
        }
        joinScope.copyFrom(output);
    }

    private void noColumnReads(BoundExpression expression) {
        if (expression == null) {
            return;
        }
        if (LogicalPlans.readsColumn(expression)) {
            fail(OPERAND_COLUMN);
        }
        // a correlated LIMIT reads outer columns until decorrelation ranks it
        expression(null, expression);
    }

    private void outerColumn(OuterColumnExpression outer) {
        if (outerInputs.size() == 0) {
            fail(OUTER_COLUMN_SCOPE, outer.getColumnId());
        }
        for (int i = outerInputs.size() - 1; i >= 0; i--) {
            final OutputSchema source = outerInputs.getQuick(i).getSourceOutput();
            final int index = source.getColumnIndexById(outer.getColumnId());
            if (index >= 0) {
                if (source.getColumnType(index) != outer.getDataType()) {
                    fail(COLUMN_TYPE, outer.getColumnId());
                }
                return;
            }
        }
        fail(OUTER_COLUMN_UNRESOLVED, outer.getColumnId());
    }

    private void plan(LogicalPlan plan) {
        node = plan;
        if (visited.indexOf(plan) >= 0) {
            fail(NODE_SHARED);
        }
        visited.add(plan);
        if (plan instanceof JoinPlan join) {
            joinInputs(join);
        } else {
            for (int i = 0, n = plan.inputCount(); i < n; i++) {
                final LogicalPlan input = plan.inputAt(i);
                if (input == null) {
                    node = plan;
                    fail(INPUT_NULL);
                }
                plan(input);
            }
        }
        node = plan;
        site = null;
        checkedExpressions.clear();
        checkedReadIds.clear();
        schema(plan.getOutput());
        switch (plan) {
            case ScanPlan scan -> scan(scan);
            case FunctionSourcePlan source -> {
                if (source.getSourceColumnIndexes().size() != source.getOutput().getColumnCount()) {
                    fail(SCAN_SHAPE);
                }
            }
            case FilterPlan filter -> {
                forwards(filter, OUTPUT_TIMESTAMP);
                site = "filter predicate";
                if (filter.getPredicate() == null) {
                    fail(EXPRESSION_NULL);
                }
                if (stage.isRewritten() && PlanToFactoryRules.isFusedFilter(filter) && filter.getChild() instanceof ScanPlan scan
                        && scan.getNativeTimestampColumnId() >= 0 && scan.getNativeTimestampColumnName() != null) {
                    predicateAllowingNativeTimestamp(filter.getChild().getOutput(), filter.getPredicate(),
                            scan.getNativeTimestampColumnId(), scan.getNativeTimestampType());
                } else {
                    predicate(filter.getChild().getOutput(), filter.getPredicate());
                }
                if (filter.getLimitCount() != null) {
                    site = "filter LIMIT";
                    noColumnReads(filter.getLimitCount());
                }
            }
            case GuardedReadPlan read -> guardedRead(read);
            case ProjectPlan project -> project(project);
            case GroupingPlan grouping -> grouping(grouping);
            case DistinctPlan distinct -> {
                forwards(distinct, OUTPUT_TIMESTAMP);
            }
            case DomainReadPlan read -> domainRead(read);
            case SharedReadPlan read -> sharedRead(read);
            case SourceReadPlan read -> sourceRead(read);
            case FillPlan fill -> fill(fill);
            case WindowPlan window -> window(window);
            case JoinPlan join -> join(join);
            case WindowJoinPlan windowJoin -> windowJoin(windowJoin);
            case HorizonJoinPlan horizon -> horizonJoin(horizon);
            case LatestByPlan latest -> latestBy(latest);
            case SetOperationPlan operation -> setOperation(operation);
            case SortPlan sort -> sort(sort);
            case LimitPlan limit -> limit(limit);
        }
        if (stage.isRewritten()) {
            failIfViolated(PhysicalChoiceVerifier.check(plan, isPlanned(), isBatchEngine));
            failIfViolated(PhysicalChoiceVerifier.keptInputTimestamps(plan, plan == root));
        }
        site = null;
        reads(plan);
    }

    private void guardedRead(GuardedReadPlan read) {
        final OutputSchema output = read.getOutput();
        final OutputSchema filtered = read.getFiltered().getOutput();
        final OutputSchema open = read.getOpen().getOutput();
        final int count = output.getColumnCount();
        if (filtered.getColumnCount() != count || open.getColumnCount() != count) {
            fail(GUARDED_READ_SHAPE);
        }
        for (int i = 0; i < count; i++) {
            if (open.getColumnId(i) != output.getColumnId(i) || open.getColumnType(i) != output.getColumnType(i)
                    || filtered.getColumnType(i) != output.getColumnType(i)) {
                fail(GUARDED_READ_SHAPE, output.getColumnId(i));
            }
        }
        site = "guarded read guard";
        if (read.getGuard().getDataType() != ColumnType.BOOLEAN) {
            fail(PREDICATE_TYPE);
        }
        noColumnReads(read.getGuard());
    }

    private void predicate(OutputSchema scope, BoundExpression predicate) {
        if (predicate == null) {
            return;
        }
        expression(scope, predicate);
        if (predicate.getDataType() != ColumnType.BOOLEAN) {
            fail(PREDICATE_TYPE);
        }
        if (!(predicate instanceof ConstantExpression) && !(predicate instanceof ColumnExpression)
                && (predicate.getFunctionFlags() & BoundExpression.CONSTANT) != 0) {
            fail(PREDICATE_CONSTANT);
        }
    }

    private void project(ProjectPlan project) {
        final OutputSchema output = project.getOutput();
        final ObjList<BoundExpression> expressions = project.getExpressions();
        if (expressions.size() != output.getColumnCount()) {
            fail(PROJECT_SHAPE);
        }
        final OutputSchema input = project.getChild().getOutput();
        final boolean hasUpdateConversions = project.hasUpdateConversions();
        // a column may read an earlier column of the same projection by alias, unless the projection converts UPDATE columns
        for (int i = 0, n = expressions.size(); i < n; i++) {
            final BoundExpression expression = expressions.getQuick(i);
            expression(input, output, hasUpdateConversions ? 0 : i, expression);
            if (!hasUpdateConversions) {
                if (expression.getDataType() != output.getColumnType(i)) {
                    fail(PROJECT_TYPE, output.getColumnId(i));
                }
                if (ColumnType.isSymbol(output.getColumnType(i))) {
                    final boolean isStatic = expression instanceof ColumnExpression column
                            && input.getColumnIndexById(column.getColumnId()) >= 0
                            && input.isSymbolTableStatic(input.getColumnIndexById(column.getColumnId()));
                    if (output.isSymbolTableStatic(i) != isStatic) {
                        fail(PROJECT_TYPE, output.getColumnId(i));
                    }
                }
            }
        }
        requestedColumn(project.getRequestedOrderColumnId(), output);
        requestedOrder(project.getRequestedOrder(), output);
        final int distinctColumnCount = project.getDistinctColumnCount();
        if (distinctColumnCount >= 0) {
            final int distinctWindowColumnCount = project.getDistinctWindowColumnCount();
            project.deriveColumnReferenceCounts(columnIds);
            if (project.getDistinctColumnCount() != distinctColumnCount || project.getDistinctWindowColumnCount() != distinctWindowColumnCount) {
                fail(PROJECT_COUNTS);
            }
        }
    }

    private void readColumn(OutputSchema scope, int columnId) {
        checkedReadIds.add(columnId);
        typeOf(scope, columnId);
    }

    /**
     * Every expression and column id the node hands to {@link LogicalPlan#visitReads} is one its checks covered, and
     * the reverse, so a read a node adds without exposing it fails here.
     */
    private void reads(LogicalPlan plan) {
        readEnumerator.expressionCount = 0;
        readIds.clear();
        plan.visitReads(readEnumerator);
        if (readEnumerator.expressionCount != checkedExpressions.size()) {
            fail(READ_UNCHECKED);
        }
        if (readIds.size() != checkedReadIds.size()) {
            fail(READ_UNCHECKED);
        }
        readIds.sortGroups(1);
        checkedReadIds.sortGroups(1);
        for (int i = 0, n = readIds.size(); i < n; i++) {
            if (readIds.getQuick(i) != checkedReadIds.getQuick(i)) {
                fail(READ_UNCHECKED, readIds.getQuick(i));
            }
        }
        checkedExpressions.clear();
        checkedReadIds.clear();
        readIds.clear();
    }

    private void requestedColumn(int columnId, OutputSchema output) {
        if (columnId >= 0 && output.getColumnIndexById(columnId) < 0) {
            fail(ORDER_REQUEST, columnId);
        }
    }

    private void requestedOrder(SortKeys order, OutputSchema output) {
        if (order.getColumnIds().size() != order.getDirections().size()) {
            fail(ORDER_KEYS);
        }
        for (int i = 0, n = order.size(); i < n; i++) {
            requestedColumn(order.getColumnIds().getQuick(i), output);
        }
    }

    private void resolveAll(OutputSchema scope, IntList columnIds) {
        for (int i = 0, n = columnIds.size(); i < n; i++) {
            readColumn(scope, columnIds.getQuick(i));
        }
    }

    private void scan(ScanPlan scan) {
        if (scan.getSourceColumnIndexes().size() != scan.getOutput().getColumnCount()) {
            fail(SCAN_SHAPE);
        }
        if (scan.getLimitLo() == null && scan.getLimitHi() != null) {
            fail(SCAN_LIMIT);
        }
        site = "scan LIMIT";
        noColumnReads(scan.getLimitLo());
        noColumnReads(scan.getLimitHi());
        requestedOrder(scan.getRequestedOrder(), scan.getOutput());
        accessPath(scan);
    }

    private void schema(OutputSchema output) {
        columnIds.clear();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (!columnIds.add(output.getColumnId(i))) {
                fail(DUPLICATE_COLUMN_ID, output.getColumnId(i));
            }
        }
        columnIds.clear();
        final int timestampIndex = output.getTimestampIndex();
        if (timestampIndex >= 0 && (timestampIndex >= output.getColumnCount() || !ColumnType.isTimestamp(output.getColumnType(timestampIndex)))) {
            fail(TIMESTAMP_TYPE);
        }
    }

    private void setOperation(SetOperationPlan operation) {
        final int count = operation.getOutput().getColumnCount();
        if (operation.getLeft().getOutput().getColumnCount() != count || operation.getRight().getOutput().getColumnCount() != count) {
            fail(SET_OPERATION_SHAPE);
        }
        final IntList symbols = operation.getSymbolColumns();
        for (int i = 0, n = symbols.size(); i < n; i++) {
            final int index = symbols.getQuick(i);
            if (index < 0 || index >= count || i > 0 && index <= symbols.getQuick(i - 1)) {
                fail(SET_OPERATION_SYMBOLS);
            }
        }
        final boolean isCastRequired = operation.isCastRequired();
        if (isCastRequired != SetOperationCasts.isCastRequired(operation) || isCastRequired && !hasRecordedCastTypes(operation, count)) {
            fail(SET_OPERATION_CAST);
        }
        requestedColumn(operation.getRequestedOrderColumnId(), operation.getOutput());
        if (PlanToFactoryRules.isRightReleasedFirst(operation)) {
            releasedBranches.add(visited.indexOf(operation.getRight()));
            releasedBranches.add(visited.size());
        }
    }

    private TreeWalk sharedSource(LogicalPlan plan) {
        if (plan instanceof ReadPlan) {
            node = plan;
            fail(SHARED_SOURCE_UNRECORDED);
        }
        return TreeWalk.CONTINUE;
    }

    private void slaveKeys(OutputSchema scope, ObjList<JoinKey> keys) {
        site = "slave keys";
        for (int i = 0, n = keys.size(); i < n; i++) {
            readColumn(scope, keys.getQuick(i).getSlaveColumnId());
        }
    }

    /**
     * Checks a shared read: each of its columns pairs with a column of the shared producer of its type, and that
     * producer (any non-read plan node such as a GROUP BY, join, filtered scan, or materialized CTE) lies in the
     * tree of the read, which {@link #verify} asserts once the walk has visited every node.
     */
    private void sharedRead(SharedReadPlan read) {
        final OutputSchema output = read.getOutput();
        final LogicalPlan target = read.getTarget();
        final OutputSchema targetOutput = target.getOutput();
        final IntList targetIds = read.getTargetColumnIds();
        if (targetIds.size() != output.getColumnCount()) {
            fail(SHARED_READ_COLUMNS);
        }
        for (int i = 0, n = targetIds.size(); i < n; i++) {
            final int index = targetOutput.getColumnIndexById(targetIds.getQuick(i));
            if (index < 0 || targetOutput.getColumnType(index) != output.getColumnType(i)
                    || ColumnType.isSymbol(output.getColumnType(i))
                    && targetOutput.isSymbolTableStatic(index) != output.isSymbolTableStatic(i)) {
                fail(SHARED_READ_COLUMNS, output.getColumnId(i));
            }
        }
        if (target instanceof ReadPlan) {
            fail(SHARED_READ_PRODUCER);
        }
        sharedReads.add(read);
    }

    private void sort(SortPlan sort) {
        final IntList keys = sort.getColumnIds();
        if (keys.size() == 0 || keys.size() != sort.getDirections().size()) {
            fail(SORT_KEYS);
        }
        site = "sort keys";
        resolveAll(sort.getOutput(), keys);
        if (sort.getNullPlacements().size() > keys.size() || sort.getKeyPositions().size() > keys.size()) {
            fail(SORT_NULL_PLACEMENTS);
        }
        if (sort.hasNullPlacement()) {
            final OutputSchema output = sort.getOutput();
            for (int i = 0, n = keys.size(); i < n; i++) {
                if (!SortKeyEncoder.isEncodable(ColumnType.tagOf(output.getColumnType(output.getColumnIndexById(keys.getQuick(i)))))) {
                    fail(SORT_NULL_PLACEMENTS);
                }
            }
        }
        forwards(sort, SORT_TIMESTAMP);
    }

    private void stepPredicates(JoinInput step) {
        site = "ON residual";
        predicate(joinScope, step.getOnResidual());
        site = "post-join filter";
        predicate(joinScope, step.getPostJoinFilter());
        site = "key filter";
        predicate(joinScope, step.getKeyFilter());
    }

    private void timestampColumn(OutputSchema scope, int columnId) {
        checkedReadIds.add(columnId);
        if (!ColumnType.isTimestamp(typeOf(scope, columnId))) {
            fail(TIMESTAMP_TYPE, columnId);
        }
    }

    private int typeOf(OutputSchema scope, int columnId) {
        final int index = scope.getColumnIndexById(columnId);
        if (index < 0) {
            fail(UNRESOLVED_COLUMN, columnId);
        }
        return scope.getColumnType(index);
    }

    private void window(WindowPlan window) {
        final ObjList<FunctionExpression> functions = window.getFunctions();
        final int count = functions.size();
        if (window.getSpecs().size() != count || window.getFunctionColumnIds().size() != count) {
            fail(WINDOW_SHAPE);
        }
        final OutputSchema input = window.getChild().getOutput();
        for (int i = 0; i < count; i++) {
            final FunctionExpression call = functions.getQuick(i);
            site = "window functions";
            expression(input, call);
            final WindowSpec spec = window.getSpecs().getQuick(i);
            if (!call.isWindow() && !(call.isAggregate() && spec.isPartitionFrame())) {
                fail(WINDOW_CALL, window.getFunctionColumnIds().getQuick(i));
            }
            site = "PARTITION BY";
            expressions(input, spec.getPartitionBy());
            if (spec.getOrderByColumnIds().size() != spec.getOrderByDirections().size()) {
                fail(ORDER_KEYS);
            }
            site = "window ORDER BY";
            resolveAll(input, spec.getOrderByColumnIds());
            if (spec.getAnchor() != null) {
                site = "ANCHOR";
                expression(input, spec.getAnchor());
            }
        }
        site = null;
        final OutputSchema output = window.getOutput();
        final int inputColumns = output.getColumnCount() - count;
        if (inputColumns < 0) {
            fail(WINDOW_OUTPUT);
        }
        for (int i = 0; i < inputColumns; i++) {
            final int index = input.getColumnIndexById(output.getColumnId(i));
            if (index < 0 || input.getColumnType(index) != output.getColumnType(i)
                    || ColumnType.isSymbol(output.getColumnType(i))
                    && input.isSymbolTableStatic(index) != output.isSymbolTableStatic(i)) {
                fail(WINDOW_OUTPUT, output.getColumnId(i));
            }
        }
        for (int i = 0; i < count; i++) {
            final int columnId = window.getFunctionColumnIds().getQuick(i);
            if (output.getColumnId(inputColumns + i) != columnId || output.getColumnType(inputColumns + i) != functions.getQuick(i).getDataType()) {
                fail(WINDOW_OUTPUT, columnId);
            }
            if (output.isSymbolTableStatic(inputColumns + i) != functions.getQuick(i).isSymbolTableStatic()) {
                fail(FUNCTION_SYMBOL_TABLE, columnId);
            }
        }
        requestedOrder(window.getQueryOrder(), output);
    }

    private void windowJoin(WindowJoinPlan windowJoin) {
        final OutputSchema master = windowJoin.getMaster().getOutput();
        final OutputSchema output = windowJoin.getOutput();
        final ObjList<WindowJoinStep> steps = windowJoin.getSteps();
        int outputIndex = master.getColumnCount();
        for (int i = 0; i < outputIndex; i++) {
            if (i >= output.getColumnCount() || output.getColumnId(i) != master.getColumnId(i)
                    || output.getColumnType(i) != master.getColumnType(i)
                    || ColumnType.isSymbol(output.getColumnType(i))
                    && output.isSymbolTableStatic(i) != master.isSymbolTableStatic(i)) {
                fail(WINDOW_JOIN_SHAPE, master.getColumnId(i));
            }
        }
        for (int s = 0, m = steps.size(); s < m; s++) {
            final WindowJoinStep step = steps.getQuick(s);
            joinScope.clear();
            joinScope.addColumnsFrom(master);
            for (int t = 0; t < s; t++) {
                final WindowJoinStep earlier = steps.getQuick(t);
                for (int i = 0, n = earlier.getAggregates().size(); i < n; i++) {
                    joinScope.add(earlier.getAggregateColumnIds().getQuick(i), "", earlier.getAggregates().getQuick(i).getDataType(), false);
                }
            }
            if (step.getMasterScope().getColumnCount() > 0 && !sameColumns(step.getMasterScope(), joinScope)) {
                fail(WINDOW_JOIN_SCOPE);
            }
            site = "window bounds";
            if (step.getLoExpression() != null) {
                expression(joinScope, step.getLoExpression());
            }
            if (step.getHiExpression() != null) {
                expression(joinScope, step.getHiExpression());
            }
            joinScope.addColumnsFrom(step.getSlave().getOutput());
            if (step.getScope().getColumnCount() > 0 && !sameColumns(step.getScope(), joinScope)) {
                fail(WINDOW_JOIN_SCOPE);
            }
            site = "window join filter";
            predicate(joinScope, step.getFilter());
            if (step.isKeyPlanned()) {
                site = "window join residual filter";
                predicate(joinScope, step.getResidualFilter());
                site = "window join keys";
                for (int i = 0, n = step.getMasterKeyColumnIds().size(); i < n; i++) {
                    readColumn(joinScope, step.getMasterKeyColumnIds().getQuick(i));
                    readColumn(joinScope, step.getSlaveKeyColumnIds().getQuick(i));
                }
            }
            final ObjList<FunctionExpression> aggregates = step.getAggregates();
            if (step.getAggregateColumnIds().size() != aggregates.size()) {
                fail(WINDOW_JOIN_SHAPE);
            }
            for (int i = 0, n = aggregates.size(); i < n; i++) {
                final FunctionExpression call = aggregates.getQuick(i);
                site = "window join aggregates";
                expression(joinScope, call);
                if (!call.isAggregate()) {
                    fail(AGGREGATE_CALL, step.getAggregateColumnIds().getQuick(i));
                }
                final int columnId = step.getAggregateColumnIds().getQuick(i);
                site = null;
                if (outputIndex >= output.getColumnCount() || output.getColumnId(outputIndex) != columnId
                        || output.getColumnType(outputIndex) != call.getDataType()) {
                    fail(WINDOW_JOIN_SHAPE, columnId);
                }
                if (output.isSymbolTableStatic(outputIndex) != call.isSymbolTableStatic()) {
                    fail(FUNCTION_SYMBOL_TABLE, columnId);
                }
                outputIndex++;
            }
        }
        site = null;
        if (outputIndex != output.getColumnCount()) {
            fail(WINDOW_JOIN_SHAPE);
        }
        joinScope.clear();
    }

    /**
     * The failure of an invariant at {@code node}, with the plan {@code root} printed after it.
     */
    static AssertionError failure(String invariant, int columnId, String site, LogicalPlan node, String pass, LogicalPlan root) {
        final StringBuilder message = new StringBuilder(invariant);
        if (columnId >= 0) {
            message.append(" [column id ").append(columnId).append(']');
        }
        if (site != null) {
            message.append(" in ").append(site);
        }
        message.append(" at ").append(node.getClass().getSimpleName()).append(" position ").append(node.getPosition())
                .append(" after ").append(pass);
        try {
            message.append('\n').append(new LogicalPlanPrinter().print(root));
        } catch (Throwable ignore) {
            // the plan is being reported as broken; a print failure must not hide the invariant
        }
        return new AssertionError(message.toString());
    }

    private static final class OccurrenceCounter implements ExpressionVisitor {
        private int matchCount;
        private BoundExpression target;

        @Override
        public TreeWalk visit(BoundExpression expression) {
            if (expression == target) {
                matchCount++;
                return TreeWalk.SKIP_CHILDREN;
            }
            return TreeWalk.CONTINUE;
        }

        private void clear() {
            matchCount = 0;
            target = null;
        }

        private int count(BoundExpression tree, BoundExpression target) {
            this.target = target;
            matchCount = 0;
            try {
                tree.walk(this);
                return matchCount;
            } finally {
                this.target = null;
            }
        }
    }

    private final class ReadEnumerator implements PlanExpressionVisitor {
        private int expressionCount;

        @Override
        public int visitColumnId(int columnId, int position) {
            readIds.add(columnId);
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            boolean isChecked = expressionCount < checkedExpressions.size() && checkedExpressions.getQuick(expressionCount) == expression;
            for (int i = 0, n = checkedExpressions.size(); i < n && !isChecked; i++) {
                isChecked = checkedExpressions.getQuick(i) == expression;
            }
            if (!isChecked) {
                fail(READ_UNCHECKED);
            }
            expressionCount++;
            return expression;
        }
    }
}
