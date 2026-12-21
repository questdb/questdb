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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.HashJoinKeyLayout;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * One join of a parallel hash join, as the planner compiled it: the build input that the join
 * hashes, its equality keys over the probe and the build input, the join type and the condition
 * that EXPLAIN prints. The stage reads every column of its build input as payload, the key columns
 * included, since the joined row reads them all and a probe key cannot stand in for a build key:
 * SYMBOL dictionaries, TIMESTAMP units and STRING and VARCHAR types may differ between the two.
 * <p>
 * A LEFT join may carry an ON residual, the part of its ON condition beyond the keys, and any join
 * may carry a post-join filter, the WHERE conjuncts that the join's rows make resolvable. Both read
 * the joined row and run on the workers, for each pair of a probe row and one of its matches, with
 * a copy of their own on every worker when they are not thread safe. A probe row of a LEFT join
 * whose pairs all fail the residual yields one row with NULL build columns, as the serial join's,
 * and the post-join filter runs over that row too. A stage whose pairs run either filter in an
 * execution walks its matches on the workers, and so does every stage before it, whose columns the
 * filters may read; see {@link HashJoinStageStepper} and {@link #hasPairFilter(boolean, boolean)}. An
 * execution whose build ran a LEFT join's whole residual over the build's rows, see
 * {@link BuildOnFilter}, leaves the stage's pairs no residual, so that the stage hands its chains on,
 * as a stage without a residual does, unless a filter of its own or of a later stage reads its
 * matches. The filters of a later join of a stack compiled against that join's
 * metadata, whose leading columns are those of the stages before it, as the operator's joined row
 * lists them.
 * <p>
 * A residual that reads the master row alone, the probe row and the matches of the stages before
 * the stage, and holds one value per master row, as the serial join's planner tells, see
 * {@link #isMasterOnlyOnFilter()}, runs once per master row whose key has a match instead, as the
 * serial join runs it: the master row joins every match when it holds, and reads NULLs when it fails.
 * So does the rest of such a residual beyond the build ON filter. The stage still walks its matches
 * on the workers, since each master row decides between its pairs and one row of NULLs.
 * <p>
 * The first join of a parallel hash join may swap its inputs at execution, as the serial hash join
 * does, see {@link AsyncHashJoinSpec#isSwapCandidate()}: it then hashes its left input and streams
 * its build input. Such a stage also holds its keys with the inputs' roles swapped, its swap key
 * layout, and a stepper instance of its own for that orientation. A later join of a stack over such a first
 * join reads its keys off the left input's columns, which a swapped execution holds in the first
 * stage's build rather than in the probe scan: the later stage then also holds its keys as they read
 * the first stage's payload, its swap key source layout, whose probe side lays the left input's
 * columns out as the payload does, in the order the left input as compiled lists them.
 * <p>
 * Such a first join may also run the leading conjuncts of its post-join WHERE that the serial plan
 * moves into its Hash Join Light, which read the right input and the left input's keys alone, as its
 * right row filter, see {@link RightRowFilter}: an execution that swaps the inputs runs them once per
 * streamed row whose key has a match, wherever the stage looks the key up, and they decide nothing
 * about whether the stage walks its matches; any other execution runs them over each pair. The
 * post-join filter then holds the rest of the WHERE, and EXPLAIN prints the conjuncts as
 * {@code rightRowFilter}, rewritten onto the right input's keys, as the serial plan prints its Hash
 * Join Light's filter.
 * <p>
 * The stage owns its build input, its filters with their worker copies, and its instances of the
 * shared stepper template, {@link HashJoinStageStepperTemplate}, which probe the stage's build on the
 * workers: every query's stages share the template's profile, and the JVM has long compiled it. Once
 * the operator has probed enough rows to repay their warm-up, it defines hidden-class copies of the
 * template, whose lookups profile the stage's own key and probe classes alone, and runs those
 * instead; see {@link AsyncHashJoinAtom}.
 * <p>
 * The planner also records which columns of the joined row each filter reads, so that a probe task
 * decodes the probe columns that the filters read before it joins a Parquet frame; see
 * {@link AsyncHashJoinSpec#newProbeTaskColumns(boolean)}. A filter whose columns the planner did not
 * record reads, as far as the join knows, every column.
 * <p>
 * The leading conjuncts of a LEFT join's ON residual that read the build's columns alone may filter
 * the build's rows instead of the pairs; see {@link BuildOnFilter}. EXPLAIN then prints them as
 * {@code buildOnFilter}, against the build scan's columns, as the fused GROUP BY prints its ON
 * condition on the build alone, while {@code onFilter} keeps printing the whole residual, as the
 * serial join prints its filter.
 */
public final class HashJoinStageSpec implements Plannable, QuietCloseable {
    private final HashJoinInput buildInput;
    // The leading conjuncts of the ON residual that an execution may run over the build's rows, and
    // the rest of the residual; null when the residual leads with no conjunct of the build alone.
    @Nullable
    private BuildOnFilter buildOnFilter;
    // What getBuildOnFilterWithCopies() returns without a build ON filter: no function, no copies.
    private final ClonedFunction noBuildOnFilter = new ClonedFunction();
    // The keys as the serial plan's EXPLAIN prints them.
    private final String condition;
    private final boolean isOuter;
    // The joined rows' metadata, which the filters compiled against and print with; borrowed.
    private final RecordMetadata joinMetadata;
    private final HashJoinKeyLayout keyLayout;
    // Every build column, in build order.
    private final IntList payloadColumns = new IntList();
    // The keys with the inputs' roles swapped, which a first join that may swap its inputs builds its
    // left input by and probes its build input with; null for a stage that never swaps.
    @Nullable
    private final HashJoinKeyLayout swapKeyLayout;
    // The keys of a later join of a stack whose first join may swap its inputs, as a swapped execution
    // reads them: from the first stage's payload, which then holds the left input's rows; null for a
    // stage that never reads its keys there.
    @Nullable
    private final HashJoinKeyLayout swapKeySourceLayout;
    // The shared template's instance that the swapped orientation runs while the operator warms up;
    // null for a stage that never swaps.
    @Nullable
    private final HashJoinStageStepper swapTemplateStepper;
    // The shared template's instance that the query's orientation runs while the operator warms up.
    private final HashJoinStageStepper templateStepper = new HashJoinStageStepperTemplate();
    // True when the stage, the first join of a swap candidate, may swap its inputs; see
    // AsyncHashJoinSpec.isInputSwapPossible().
    private boolean isInputSwapPossible;
    // True when the ON residual reads the master row alone and holds one value per master row; see
    // isMasterOnlyOnFilter().
    private boolean isMasterOnlyOnFilter;
    private boolean isPayloadCopyable;
    private Function onFilter;
    // The joined row's columns that the ON residual reads; null while unknown.
    @Nullable
    private IntHashSet onFilterColumns;
    private Function postFilter;
    // The joined row's columns that the post-join filter reads; null while unknown.
    @Nullable
    private IntHashSet postFilterColumns;
    // The leading conjuncts of the post-join WHERE that the serial plan moves into its Hash Join
    // Light, in both forms; null without such conjuncts.
    @Nullable
    private RightRowFilter rightRowFilter;
    private ObjList<Function> workerOnFilters;
    private ObjList<Function> workerPostFilters;

    /**
     * Takes ownership of the build input and of the ON residual with its worker copies. The key
     * layout borrows the metadata of both inputs to make key sinks, so construct the join's runtime
     * stages while the inputs are open.
     *
     * @param buildInput      the input the stage hashes
     * @param keyLayout       the equality keys over the probe and the build input
     * @param isOuter         true for a LEFT OUTER join, false for an INNER one
     * @param condition       the keys as EXPLAIN prints them
     * @param joinMetadata    the joined rows' metadata, which the ON residual and the post-join
     *                        filter compile against; borrowed, null without either filter
     * @param onFilter        a LEFT join's ON residual, null without one
     * @param workerOnFilters each worker's copy of the ON residual, null when it is thread safe or
     *                        absent
     */
    public HashJoinStageSpec(
            HashJoinInput buildInput,
            HashJoinKeyLayout keyLayout,
            boolean isOuter,
            String condition,
            @Nullable RecordMetadata joinMetadata,
            @Nullable Function onFilter,
            @Nullable ObjList<Function> workerOnFilters
    ) {
        this(buildInput, keyLayout, null, null, isOuter, condition, joinMetadata, onFilter, workerOnFilters);
    }

    /**
     * A later join of a stack, as
     * {@link #HashJoinStageSpec(HashJoinInput, HashJoinKeyLayout, boolean, String, RecordMetadata, Function, ObjList)}
     * takes its arguments, with its keys as an execution that swaps the first join's inputs reads
     * them too.
     *
     * @param swapKeySourceLayout the equality keys with the probe side read from the first stage's
     *                            payload, which holds the left input's columns in the order the left
     *                            input as compiled lists them; null for a stack whose first join never
     *                            swaps its inputs
     */
    public HashJoinStageSpec(
            HashJoinInput buildInput,
            HashJoinKeyLayout keyLayout,
            boolean isOuter,
            String condition,
            @Nullable RecordMetadata joinMetadata,
            @Nullable Function onFilter,
            @Nullable ObjList<Function> workerOnFilters,
            @Nullable HashJoinKeyLayout swapKeySourceLayout
    ) {
        this(buildInput, keyLayout, null, swapKeySourceLayout, isOuter, condition, joinMetadata, onFilter, workerOnFilters);
    }

    /**
     * The first join of a parallel hash join that may swap its inputs at execution, as
     * {@link #HashJoinStageSpec(HashJoinInput, HashJoinKeyLayout, boolean, String, RecordMetadata, Function, ObjList)}
     * takes its arguments, with its keys in the swapped orientation too.
     *
     * @param swapKeyLayout the equality keys with the probe on the build input and the build on the
     *                      join's left input; null for a stage that never swaps. Only an INNER join
     *                      swaps
     */
    public HashJoinStageSpec(
            HashJoinInput buildInput,
            HashJoinKeyLayout keyLayout,
            @Nullable HashJoinKeyLayout swapKeyLayout,
            boolean isOuter,
            String condition,
            @Nullable RecordMetadata joinMetadata,
            @Nullable Function onFilter,
            @Nullable ObjList<Function> workerOnFilters
    ) {
        this(buildInput, keyLayout, swapKeyLayout, null, isOuter, condition, joinMetadata, onFilter, workerOnFilters);
    }

    private HashJoinStageSpec(
            HashJoinInput buildInput,
            HashJoinKeyLayout keyLayout,
            @Nullable HashJoinKeyLayout swapKeyLayout,
            @Nullable HashJoinKeyLayout swapKeySourceLayout,
            boolean isOuter,
            String condition,
            @Nullable RecordMetadata joinMetadata,
            @Nullable Function onFilter,
            @Nullable ObjList<Function> workerOnFilters
    ) {
        assert onFilter == null || isOuter : "an INNER join has no ON residual";
        assert onFilter == null || joinMetadata != null;
        assert swapKeyLayout == null || !isOuter : "only an INNER join swaps its inputs";
        assert swapKeyLayout == null || swapKeySourceLayout == null : "the first join reads its keys off its inputs";
        this.buildInput = buildInput;
        this.keyLayout = keyLayout;
        this.swapKeyLayout = swapKeyLayout;
        this.swapKeySourceLayout = swapKeySourceLayout;
        this.swapTemplateStepper = swapKeyLayout != null ? new HashJoinStageStepperTemplate() : null;
        this.isOuter = isOuter;
        this.condition = condition;
        this.joinMetadata = joinMetadata;
        this.onFilter = onFilter;
        this.workerOnFilters = workerOnFilters;
        payloadColumns.addAll(buildInput.getColumnMap());
    }

    /**
     * Adds to the sink the joined row's columns that the stage's ON residual and post-join filter
     * read, and those that the form of its right row filter that an execution of the given
     * orientation runs reads, see {@link #getRightRowFilter(int, boolean)}, by their index in the
     * joined rows' metadata, and returns true; returns false, and leaves the sink in no defined
     * state, when the stage has a filter whose columns the planner did not record.
     *
     * @param isSwapped true for an execution that swaps the first join's inputs; only the first
     *                  stage of a swap candidate has a right row filter, so the flag changes
     *                  nothing for any other stage
     */
    public boolean addFilterColumns(IntHashSet sink, boolean isSwapped) {
        if (rightRowFilter != null) {
            sink.addAll(isSwapped ? rightRowFilter.filterColumns : rightRowFilter.pairFilterColumns);
        }
        if (onFilter != null) {
            if (onFilterColumns == null) {
                return false;
            }
            sink.addAll(onFilterColumns);
        }
        if (postFilter != null) {
            if (postFilterColumns == null) {
                return false;
            }
            sink.addAll(postFilterColumns);
        }
        return true;
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeBestEffort(null, buildOnFilter);
        buildOnFilter = null;
        failure = Misc.freeBestEffort(failure, rightRowFilter);
        rightRowFilter = null;
        failure = Misc.freeObjListBestEffort(failure, workerOnFilters);
        workerOnFilters = null;
        failure = Misc.freeBestEffort(failure, onFilter);
        onFilter = null;
        failure = Misc.freeObjListBestEffort(failure, workerPostFilters);
        workerPostFilters = null;
        failure = Misc.freeBestEffort(failure, postFilter);
        postFilter = null;
        failure = Misc.freeBestEffort(failure, buildInput);
        CairoException.rethrowCleanupFailure(failure);
    }

    public HashJoinInput getBuildInput() {
        return buildInput;
    }

    /**
     * The leading conjuncts of the ON residual that read the build's columns alone, compiled against
     * the build scan's columns, which an execution may run over the build's rows; see
     * {@link BuildOnFilter}. Null without such conjuncts.
     */
    @Nullable
    public Function getBuildOnFilter() {
        return buildOnFilter != null ? buildOnFilter.filter.getFunction() : null;
    }

    /**
     * {@link #getBuildOnFilter()} and each worker's copy of it, which the stage's build borrows; its
     * function is null without a build ON filter.
     */
    public ClonedFunction getBuildOnFilterWithCopies() {
        return buildOnFilter != null ? buildOnFilter.filter : noBuildOnFilter;
    }

    /**
     * The build-scan columns that {@link #getBuildOnFilter()} reads; null without a build ON
     * filter or when the planner did not record its columns.
     */
    @Nullable
    public IntHashSet getBuildOnFilterColumns() {
        return buildOnFilter != null ? buildOnFilter.filterColumns : null;
    }

    public HashJoinKeyLayout getKeyLayout() {
        return keyLayout;
    }

    /**
     * The ON residual that a slot runs: the slot's worker copy, or the owner's residual for the
     * owner's slot, -1, and for a residual without worker copies; null without a residual.
     */
    @Nullable
    public Function getOnFilter(int slotId) {
        return slotId < 0 || workerOnFilters == null ? onFilter : workerOnFilters.getQuick(slotId);
    }

    /**
     * The build columns that the joined row reads, in the order the joined row reads them: every
     * column of the build input as compiled, as the frame columns that hold them.
     */
    public IntList getPayloadColumns() {
        return payloadColumns;
    }

    /**
     * The post-join filter that a slot runs, as {@link #getOnFilter(int)} picks the residual; null
     * without a post-join filter.
     */
    @Nullable
    public Function getPostFilter(int slotId) {
        return slotId < 0 || workerPostFilters == null ? postFilter : workerPostFilters.getQuick(slotId);
    }

    /**
     * The form of the right row filter that a slot runs in an execution of the given orientation,
     * picked per slot as {@link #getOnFilter(int)} picks the residual: the conjuncts rewritten onto
     * the right input's keys, which a swapped execution runs once per probe row whose key has a
     * match, or the conjuncts as written, which any other execution runs over each pair; null
     * without a right row filter. See {@link RightRowFilter}.
     *
     * @param isSwapped true for an execution that swaps the stage's inputs
     */
    @Nullable
    public Function getRightRowFilter(int slotId, boolean isSwapped) {
        if (rightRowFilter == null) {
            return null;
        }
        final ObjList<Function> workerFilters = isSwapped ? rightRowFilter.workerFilters : rightRowFilter.workerPairFilters;
        if (slotId < 0 || workerFilters == null) {
            return isSwapped ? rightRowFilter.filter : rightRowFilter.pairFilter;
        }
        return workerFilters.getQuick(slotId);
    }

    /**
     * The joined row's columns that the right row filter reads in the form that a swapped execution
     * runs, by their index in the joined rows' metadata; null without a right row filter.
     */
    @Nullable
    public IntHashSet getRightRowFilterColumns() {
        return rightRowFilter != null ? rightRowFilter.filterColumns : null;
    }

    /**
     * The part of the ON residual that a slot runs over the pairs of an execution whose build ran
     * {@link #getBuildOnFilter()} over its rows: the conjuncts after the leading ones of the build
     * alone, picked per slot as {@link #getOnFilter(int)} picks the residual; null when those
     * conjuncts make up the whole residual, or when the stage has none of them.
     */
    @Nullable
    public Function getRemainingOnFilter(int slotId) {
        if (buildOnFilter == null) {
            return null;
        }
        final ObjList<Function> workerRemainders = buildOnFilter.workerRemainders;
        return slotId < 0 || workerRemainders == null ? buildOnFilter.remainder : workerRemainders.getQuick(slotId);
    }

    /**
     * True when the stage's pairs run a filter on the workers in an execution, so that the workers
     * walk the stage's matches rather than leaving them to the consumer: the post-join filter, or the
     * ON residual, or, in an execution whose build ran {@link #getBuildOnFilter()} over its rows, the
     * rest of the residual, which is null when those conjuncts make up the whole residual. A residual
     * that reads the master row alone, see {@link #isMasterOnlyOnFilter()}, runs once per master row
     * whose key has a match rather than over the pairs, but still makes the workers walk the stage's
     * matches, since each master row decides between its pairs and one row of NULLs. The right row
     * filter runs over the pairs of an execution that keeps the inputs' roles; a swapped execution
     * runs it once per probe row whose key has a match, wherever the stage looks the key up, and it
     * decides only whether the row's matches go on, all of them or none: the stage then walks them
     * only when another filter or a later stage reads them. See {@link RightRowFilter}.
     *
     * @param isBuildOnFilterApplied true when the execution's build ran the build ON filter over its
     *                               rows; see {@link HashJoinBuildStage#isBuildOnFilterApplied()}
     * @param isSwapped              true when the execution swaps the stage's inputs
     */
    public boolean hasPairFilter(boolean isBuildOnFilterApplied, boolean isSwapped) {
        assert !isBuildOnFilterApplied || buildOnFilter != null;
        assert !isSwapped || swapKeyLayout != null;
        if (postFilter != null || (rightRowFilter != null && !isSwapped)) {
            return true;
        }
        return isBuildOnFilterApplied ? buildOnFilter.remainder != null : onFilter != null;
    }

    public boolean hasPostFilter() {
        return postFilter != null;
    }

    /**
     * True when the stage, the first join of a swap candidate, runs the leading conjuncts of its
     * post-join WHERE that the serial plan moves into its Hash Join Light; see {@link RightRowFilter}.
     */
    public boolean hasRightRowFilter() {
        return rightRowFilter != null;
    }

    /**
     * The stage's keys with the inputs' roles swapped, for a first join that may swap its inputs;
     * null for a stage that never swaps.
     */
    @Nullable
    public HashJoinKeyLayout getSwapKeyLayout() {
        return swapKeyLayout;
    }

    /**
     * A later join's keys as an execution that swaps the first join's inputs reads them: from the
     * first stage's payload, which then holds the left input's rows; null for a stage that never reads
     * its keys there.
     */
    @Nullable
    public HashJoinKeyLayout getSwapKeySourceLayout() {
        return swapKeySourceLayout;
    }

    /**
     * True when the leading conjuncts of the ON residual that read the build alone run over the
     * build's rows only in an execution whose build table holds no more rows than the probe table,
     * since one of them can cost far more on a build row than the hash insert it spares; see
     * {@link BuildOnFilter}. False for a stage without such conjuncts.
     */
    public boolean isBuildOnFilterSized() {
        return buildOnFilter != null && buildOnFilter.isSized;
    }

    /**
     * True when the ON residual reads the master row alone, the probe row and the matches of the
     * stages before the stage, and holds one value per master row: it is deterministic and stable
     * within an execution, as the serial join's planner tells for the same join. The workers then
     * run the residual, or the rest of it beyond the build ON filter, once per master row whose key
     * has a match, rather than over each pair. False for a stage without a residual.
     */
    public boolean isMasterOnlyOnFilter() {
        return isMasterOnlyOnFilter;
    }

    public boolean isOuter() {
        return isOuter;
    }

    /**
     * Takes the leading conjuncts of the ON residual that read the build alone, with the rest of the
     * residual and the worker copies of both, which the planner compiled; see {@link BuildOnFilter}.
     * The stage frees them from here on, with its other filters.
     */
    public void ofBuildOnFilter(BuildOnFilter buildOnFilter) {
        assert this.buildOnFilter == null && onFilter != null && isOuter;
        this.buildOnFilter = buildOnFilter;
    }

    /**
     * Takes the leading conjuncts of the post-join WHERE that the serial plan moves into its Hash
     * Join Light, in both forms, with their worker copies, which the planner compiled; see
     * {@link RightRowFilter}. Only the first join of a swap candidate, an INNER join, takes them. The
     * stage frees them from here on, with its other filters.
     */
    public void ofRightRowFilter(RightRowFilter rightRowFilter) {
        assert this.rightRowFilter == null && !isOuter && swapKeyLayout != null;
        assert rightRowFilter.supportsParallelism();
        this.rightRowFilter = rightRowFilter;
    }

    /**
     * Takes the post-join filter and its worker copies, which the planner compiled against the
     * joined rows' metadata, or, given nulls, lets go of the ones it took without freeing them, so
     * that a caller whose rebuild of the join failed frees them itself.
     *
     * @param postFilter        the WHERE conjuncts that the stage's joined rows make resolvable
     * @param workerPostFilters each worker's copy of the filter, null when it is thread safe
     */
    public void ofPostFilter(@Nullable Function postFilter, @Nullable ObjList<Function> workerPostFilters) {
        ofPostFilter(postFilter, workerPostFilters, null);
    }

    /**
     * Takes the post-join filter and its worker copies as {@link #ofPostFilter(Function, ObjList)}
     * does, with the joined row's columns that the filter reads.
     *
     * @param postFilterColumns the joined row's columns that the filter reads, by their index in the
     *                          joined rows' metadata; null when unknown
     */
    public void ofPostFilter(
            @Nullable Function postFilter,
            @Nullable ObjList<Function> workerPostFilters,
            @Nullable IntHashSet postFilterColumns
    ) {
        assert postFilter == null ? workerPostFilters == null : this.postFilter == null && joinMetadata != null;
        this.postFilter = postFilter;
        this.workerPostFilters = workerPostFilters;
        this.postFilterColumns = postFilter != null ? postFilterColumns : null;
    }

    /**
     * Records whether the ON residual reads the master row alone and holds one value per master row,
     * as the serial join's planner tells; see {@link #isMasterOnlyOnFilter()}.
     */
    public void setMasterOnlyOnFilter(boolean isMasterOnlyOnFilter) {
        assert !isMasterOnlyOnFilter || (onFilter != null && isOuter);
        this.isMasterOnlyOnFilter = isMasterOnlyOnFilter;
    }

    /**
     * Records the joined row's columns that the ON residual reads, by their index in the joined rows'
     * metadata, which the planner collects from the residual's expression.
     */
    public void setOnFilterColumns(@Nullable IntHashSet onFilterColumns) {
        this.onFilterColumns = onFilterColumns;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Build");
        sink.attr("joinType").val(isOuter ? "left outer" : "inner");
        sink.attr("condition").val(condition);
        // The plan shows the inputs in the query's roles, and a first join that may still swap them
        // at execution the rule it swaps by.
        if (isInputSwapPossible) {
            sink.attr("inputSwap").val("when the left input is smaller");
        }
        if (keyLayout.getSymbolKeyProbeColumns().size() > 0) {
            sink.attr("symbolKeyJoin").val(true);
        }
        // The copy is chosen per execution, from the build's and the probe's row counts, so the plan
        // names the rule rather than the outcome.
        if (isPayloadCopyable) {
            sink.attr("buildPayload").val("copied when the probe is large enough");
        }
        final RecordCursorFactory buildFactory = buildInput.getFactory();
        // The ON residual and the post-join filter read the joined row, as the serial join's filter
        // and the filter over it do, and print its columns. The build scan's stolen filter reads the
        // scan's columns. A compiled filter runs as JIT code, so its attribute says so; the
        // operator's own name speaks for the probe filter only.
        final AsyncFilterContext buildFilterContext = buildInput.getFilterContext();
        final RecordMetadata callerMetadata = sink.getMetadata();
        try {
            sink.setMetadata(joinMetadata);
            // The right row filter's conjuncts rewritten onto the right input's keys, as the serial
            // plan prints its Hash Join Light's slave filter.
            if (rightRowFilter != null) {
                sink.attr("rightRowFilter").val(rightRowFilter.filter);
            }
            sink.optAttr("onFilter", onFilter);
            sink.optAttr("postJoinFilter", postFilter);
            sink.setMetadata(buildFactory.getMetadata());
            sink.optAttr(buildInput.isFilterCompiled() ? "buildJitFilter" : "buildFilter", buildFilterContext.getFilter(-1));
            // The leading conjuncts of the residual that read the build alone, against the build
            // scan's columns, and, when an execution runs them over the build's rows only for a build
            // table no larger than the probe table, the rule by which it decides.
            if (buildOnFilter != null) {
                sink.attr("buildOnFilter").val(buildOnFilter.filter.getFunction());
                if (buildOnFilter.isSized) {
                    sink.attr("buildOnFilterPushdown").val("when the build table holds no more rows than the probe table");
                }
            }
        } finally {
            sink.setMetadata(callerMetadata);
        }
        sink.child(buildFactory);
    }

    // The shared template's instance of the swapped orientation; null for a stage that never swaps.
    @Nullable
    HashJoinStageStepper getSwapTemplateStepper() {
        return swapTemplateStepper;
    }

    // The shared template's instance of the query's orientation.
    HashJoinStageStepper getTemplateStepper() {
        return templateStepper;
    }

    // Each worker's copy of the ON residual, null when the residual is thread safe or absent.
    @Nullable
    ObjList<Function> getWorkerOnFilters() {
        return workerOnFilters;
    }

    // Each worker's copy of the post-join filter, null when the filter is thread safe or absent.
    @Nullable
    ObjList<Function> getWorkerPostFilters() {
        return workerPostFilters;
    }

    // Each worker's copy of the rest of the residual beyond the build ON filter, null when it is
    // thread safe or absent.
    @Nullable
    ObjList<Function> getWorkerRemainingOnFilters() {
        return buildOnFilter != null ? buildOnFilter.workerRemainders : null;
    }

    // Each worker's copy of the form of the right row filter that an execution of the given
    // orientation runs, see getRightRowFilter(), null when it is thread safe or absent.
    @Nullable
    ObjList<Function> getWorkerRightRowFilters(boolean isSwapped) {
        if (rightRowFilter == null) {
            return null;
        }
        return isSwapped ? rightRowFilter.workerFilters : rightRowFilter.workerPairFilters;
    }

    /**
     * Records whether the stage, the first join of a swap candidate, may swap its inputs, as
     * EXPLAIN reports; see {@link AsyncHashJoinSpec#isInputSwapPossible()}.
     */
    void setInputSwapPossible(boolean isInputSwapPossible) {
        assert !isInputSwapPossible || swapKeyLayout != null;
        this.isInputSwapPossible = isInputSwapPossible;
    }

    /**
     * Records whether some execution may copy the build's payload columns, as EXPLAIN reports; the
     * join's runtime stage knows it from the payload's types.
     */
    void setPayloadCopyable(boolean isPayloadCopyable) {
        this.isPayloadCopyable = isPayloadCopyable;
    }

    /**
     * The leading conjuncts of a LEFT join's ON residual that read the build's columns alone, which
     * an execution runs over the build's rows rather than over the pairs, so that a build row that
     * fails them never enters the build, and the rest of the residual, which the pairs run then. A
     * probe row whose matches the conjuncts all drop has no match left, and reads NULLs, as the
     * serial join's row whose pairs all fail the residual.
     * <p>
     * The conjuncts are the residual's AND chain in the order the residual runs them, from its first
     * conjunct to the last before the first that reads anything else, and only those: the serial join
     * runs the chain over each pair from left to right, stops at the first conjunct that fails, and
     * fails the query at the first that throws. So no conjunct of a pair whose build row a leading
     * conjunct fails runs in the serial join after that one, and dropping the row spares nothing
     * that it would have run; a conjunct of the build alone after one that reads the probe row could
     * drop a row whose pairs throw in that earlier conjunct.
     * <p>
     * The serial join never runs the conjuncts over a build row without a match, though, so a build
     * whose conjuncts throw on one of its rows gives them up for the execution: it keeps that row
     * and every later one of its frame, and its later frames run no conjunct, while the pairs run the
     * whole residual, which throws for exactly the pairs whose serial join throws. A row that the
     * conjuncts dropped before failed one of them, without a throw, so its pairs fail the whole
     * residual too.
     * <p>
     * An execution whose build ran conjuncts that make up the whole residual leaves the pairs no
     * residual: a pair passes it exactly when its build row did, and the build kept those rows alone,
     * in its scan's order. The stage then hands its chains on, as a stage without a residual does,
     * unless its post-join filter or a later stage's filter reads its matches, and any other execution
     * of the same factory walks them; see {@link HashJoinStageSpec#hasPairFilter(boolean, boolean)}.
     * <p>
     * The conjuncts run over every build row, where the serial join runs them over the pairs alone,
     * at most one per probe row for a build of unique keys, so a conjunct that can cost far more on a
     * row than the hash insert it spares, by the fused GROUP BY's rule, see
     * {@link io.questdb.griffin.optimiser.HashJoinAggregationPlanning#isExpensive}, sizes the pushdown:
     * an execution runs the conjuncts over the build's rows only when the build table holds no more
     * rows than the probe table, as the open scans' table readers count them, the same sizes that
     * decide whether the build's key table is presized, see
     * {@link HashJoinBuildStage#isKeyCapacityPresizedFor}, and otherwise runs the whole residual over
     * the pairs. A scan without a table, such as {@code read_parquet()}, fails the rule. The decision
     * never changes a result, so a factory that runs again after the tables changed size decides
     * again, with no recompile.
     * <p>
     * Takes ownership of what it is given, and frees it on close.
     */
    public static final class BuildOnFilter implements QuietCloseable {
        // The leading conjuncts, compiled against the build scan's columns, and each worker's copy of
        // them, which are null when the conjuncts are thread safe.
        private final ClonedFunction filter = new ClonedFunction();
        // The build-scan columns that the leading conjuncts read; null when unknown.
        @Nullable
        private final IntHashSet filterColumns;
        private final boolean isSized;
        // The rest of the residual, compiled against the joined rows' metadata; null when the leading
        // conjuncts make up the whole residual.
        @Nullable
        private Function remainder;
        // Each worker's copy of the rest; null when thread safe or absent.
        @Nullable
        private ObjList<Function> workerRemainders;

        /**
         * @param filter        the leading conjuncts of the residual that read the build alone,
         *                      compiled against the build scan's columns
         * @param isSized       true when one of the conjuncts can cost far more on a build row than
         *                      the hash insert it spares, so that an execution runs them over the
         *                      build's rows only for a build table no larger than the probe table
         * @param filterColumns the build-scan columns that {@code filter} reads; null when unknown
         */
        public BuildOnFilter(Function filter, boolean isSized, @Nullable IntHashSet filterColumns) {
            this.filter.setFunction(filter);
            this.isSized = isSized;
            this.filterColumns = filterColumns;
        }

        @Override
        public void close() {
            Throwable failure = filter.close(null);
            failure = Misc.freeObjListBestEffort(failure, workerRemainders);
            workerRemainders = null;
            failure = Misc.freeBestEffort(failure, remainder);
            remainder = null;
            CairoException.rethrowCleanupFailure(failure);
        }

        /**
         * Takes the rest of the residual, after the leading conjuncts, compiled against the joined
         * rows' metadata; null when the conjuncts make up the whole residual.
         */
        public void ofRemainder(@Nullable Function remainder) {
            assert this.remainder == null;
            this.remainder = remainder;
        }

        /**
         * Takes each worker's copy of the leading conjuncts; null when they are thread safe.
         */
        public void ofWorkerFilters(@Nullable ObjList<Function> workerFilters) {
            filter.setPerWorkerFunctions(workerFilters);
        }

        /**
         * Takes each worker's copy of the rest of the residual; null when it is thread safe or absent.
         */
        public void ofWorkerRemainders(@Nullable ObjList<Function> workerRemainders) {
            assert this.workerRemainders == null && (workerRemainders == null || remainder != null);
            this.workerRemainders = workerRemainders;
        }
    }

    /**
     * The leading conjuncts of an INNER first join's post-join WHERE that the serial plan moves into
     * its Hash Join Light, see {@code SqlCodeGenerator.moveSlaveConditionsIntoHashJoin()}: each reads
     * the join's right input and, of the left input, columns that the join equates with right input
     * columns of one type whose equal values are the same, its keys, and has one value per row
     * however often it runs. They come in two forms, compiled against the joined rows' metadata: the
     * conjuncts rewritten onto the right input's keys, which read the right row alone, and the
     * conjuncts as written. For each pair that the join matches, the two hold the same value, since
     * the pair's keys hold identical values.
     * <p>
     * The serial join that hashes its left input, its master, reads the right input row by row, and
     * checks the rewritten form once per such row whose key has a match, before it returns any of
     * the row's matches, all of them or none; one that hashes its right input runs the form over each
     * entry of a chain. An execution of the parallel join that swaps its inputs streams the right
     * input likewise, and checks the rewritten form once per probe row whose key has a match, wherever
     * the stage looks the key up: the row then goes on with every one of its matches, as it would
     * without the conjuncts, or with none. The conjuncts decide nothing about how the matches go on,
     * so the stage hands its chains to the consumer, and a count reads their lengths, unless the rest
     * of the WHERE or a later stage reads its matches; see
     * {@link HashJoinStageSpec#hasPairFilter(boolean, boolean)}. Any other execution runs the conjuncts
     * as written over each pair, as the serial join that hashes its right input runs them over each
     * chain entry.
     * <p>
     * Takes ownership of what it is given, and frees it on close.
     */
    public static final class RightRowFilter implements QuietCloseable {
        // The leading conjuncts of the WHERE that the two forms hold.
        private final int conjunctCount;
        // The conjuncts rewritten onto the right input's keys.
        private final Function filter;
        // The joined row's columns that the rewritten conjuncts read.
        private final IntHashSet filterColumns;
        // The conjuncts as written.
        private final Function pairFilter;
        // The joined row's columns that the conjuncts as written read.
        private final IntHashSet pairFilterColumns;
        // Each worker's copy of either form; null when it is thread safe.
        @Nullable
        private ObjList<Function> workerFilters;
        @Nullable
        private ObjList<Function> workerPairFilters;

        /**
         * @param filter            the conjuncts rewritten onto the right input's keys, which hold one
         *                          value per row however often they run
         * @param filterColumns     the joined row's columns that {@code filter} reads
         * @param pairFilter        the same conjuncts as written
         * @param pairFilterColumns the joined row's columns that {@code pairFilter} reads
         * @param conjunctCount     the leading conjuncts of the WHERE that the forms hold
         */
        public RightRowFilter(
                Function filter,
                IntHashSet filterColumns,
                Function pairFilter,
                IntHashSet pairFilterColumns,
                int conjunctCount
        ) {
            assert conjunctCount > 0;
            this.filter = filter;
            this.filterColumns = filterColumns;
            this.pairFilter = pairFilter;
            this.pairFilterColumns = pairFilterColumns;
            this.conjunctCount = conjunctCount;
        }

        @Override
        public void close() {
            Throwable failure = Misc.freeObjListBestEffort(null, workerFilters);
            workerFilters = null;
            failure = Misc.freeBestEffort(failure, filter);
            failure = Misc.freeObjListBestEffort(failure, workerPairFilters);
            workerPairFilters = null;
            failure = Misc.freeBestEffort(failure, pairFilter);
            CairoException.rethrowCleanupFailure(failure);
        }

        /**
         * The leading conjuncts of the WHERE that the forms hold; the rest of the WHERE goes on to the
         * filters after them.
         */
        public int getConjunctCount() {
            return conjunctCount;
        }

        public Function getFilter() {
            return filter;
        }

        public Function getPairFilter() {
            return pairFilter;
        }

        /**
         * Takes each worker's copy of the rewritten conjuncts; null when they are thread safe.
         */
        public void ofWorkerFilters(@Nullable ObjList<Function> workerFilters) {
            assert this.workerFilters == null;
            this.workerFilters = workerFilters;
        }

        /**
         * Takes each worker's copy of the conjuncts as written; null when they are thread safe.
         */
        public void ofWorkerPairFilters(@Nullable ObjList<Function> workerPairFilters) {
            assert this.workerPairFilters == null;
            this.workerPairFilters = workerPairFilters;
        }

        /**
         * True when the workers can run both forms, through copies of their own when they are not
         * thread safe: a parallel hash join's stage then takes them, and otherwise the join keeps its
         * ordinary plan, whose Hash Join Light runs them on the thread that reads the join.
         */
        public boolean supportsParallelism() {
            // The forms differ only in which column of a key pair they read, of one type, and both
            // inputs are table scans, so the workers can run either exactly when they can run the
            // other.
            assert filter.supportsParallelism() == pairFilter.supportsParallelism();
            return filter.supportsParallelism() && pairFilter.supportsParallelism();
        }
    }
}
