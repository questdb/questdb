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
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.HashJoinKeyLayout;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.BuildSideRule;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * A parallel hash join as the planner compiled it: the left input, which the join streams, its
 * stages, one per join, and the joined rows' metadata, which lists the left input's columns and
 * then every stage's build columns, as the serial joins' metadata does.
 * <p>
 * The spec also records the answers to the two questions a parent asks a join about its order,
 * {@code followedOrderByAdvice()} and {@code getScanDirection()}, as the plan derives them for the
 * serial joins the operator replaces, see {@code PhysicalProperties}: the left input it keeps is the
 * frame scan the planner peeled from what the query compiled, which cannot answer for the joins.
 * <p>
 * An INNER first join may swap its inputs at execution, as the serial hash join does: when operator
 * planning left the input it hashes to the inputs' sizes or row counts, see
 * {@link #setBuildSide(BuildSide, BuildSideRule)}, the join applies the same rule, and when it picks
 * the left input, it hashes that input and streams its right one, the first stage's build input. The
 * spec of such a join, a swap candidate, holds the joined rows' column map in that orientation too.
 * <p>
 * A later join of the query whose keys read the left input's columns alone, a star join, joins the
 * rows of the joins before it, which no page frame holds: the planner absorbs it into the same
 * operator instead, as a stage of its own; see {@link #addStage(HashJoinStageSpec, RecordMetadata)}.
 * A stack whose first join may swap its inputs takes later joins too: an execution that swaps them
 * holds the left input's rows in the first stage's build, from which the later stages then read their
 * keys, as each later stage's swap key source layout lays them out; see
 * {@link HashJoinStageSpec#getSwapKeySourceLayout()}.
 * The spec goes on from one factory to the next as the planner absorbs the joins, with the stages
 * and their steppers, and with the answers recorded so far, so a parent's question asked of an
 * earlier factory still holds for the last one.
 * <p>
 * The spec owns the inputs, the stages and the metadata, every join's: a stage's filters compiled
 * against the metadata of its own join and print with it.
 */
public final class AsyncHashJoinSpec implements QuietCloseable {
    /**
     * The joins that one operator runs at most; a later join past them wraps the operator as the
     * master of an ordinary join.
     */
    public static final int MAX_STAGE_COUNT = 32;
    // For each column of the joined rows, its column in the record that holds it: a frame column of
    // the left input, or a payload column of a stage.
    private final IntList columnIndexes = new IntList();
    // The same, once the first join swapped its inputs: a payload column of the first stage for a
    // column of the left input, a frame column of the right input for a column of the first stage,
    // and a later stage's payload column for each of its columns, as in the query's orientation;
    // empty when the join never swaps.
    private final IntList columnIndexesB = new IntList();
    // For each column of the joined rows, the record that holds it: 0 for the left input's frames,
    // k + 1 for stage k's payload.
    private final IntList columnSources = new IntList();
    // The same, once the first join swapped its inputs: 1 for the left input, whose rows the first
    // stage holds, 0 for the first stage's columns, which the right input's frames hold, and k + 1 for
    // a later stage k's columns, as in the query's orientation; empty when the join never swaps.
    private final IntList columnSourcesB = new IntList();
    private final boolean isLeftOrderByAdviceFollowed;
    private final boolean isSwapCandidate;
    private final HashJoinInput leftInput;
    private final int leftScanDirection;
    // The joined rows' metadata of each join before the last, which that join's stage borrows.
    private final ObjList<RecordMetadata> previousMetadata = new ObjList<>();
    private final ObjList<HashJoinStageSpec> stages = new ObjList<>();
    // The input a swap candidate's first join hashes, as operator planning recorded it, and the rule
    // that picks it again at each cursor open; see setBuildSide().
    private BuildSide buildSide = BuildSide.SLAVE;
    @Nullable
    private BuildSideRule buildSideRule;
    // True once a parent asked the join about its order and the answer constrained it.
    private boolean isOrderDetermined;
    private RecordMetadata metadata;

    /**
     * Takes ownership of the left input, the stage and the metadata.
     *
     * @param leftInput                   the input the join streams
     * @param stage                       the first join
     * @param metadata                    the joined rows' metadata
     * @param isLeftOrderByAdviceFollowed the join's {@code followedOrderByAdvice()}, as the plan derives
     *                                    it for the serial joins
     * @param leftScanDirection           the join's {@code getScanDirection()}, as the plan derives it
     *                                    for the serial joins
     */
    public AsyncHashJoinSpec(
            HashJoinInput leftInput,
            HashJoinStageSpec stage,
            RecordMetadata metadata,
            boolean isLeftOrderByAdviceFollowed,
            int leftScanDirection
    ) {
        this.leftInput = leftInput;
        this.metadata = metadata;
        this.isLeftOrderByAdviceFollowed = isLeftOrderByAdviceFollowed;
        this.leftScanDirection = leftScanDirection;
        // A stage that holds its keys in the swapped orientation is the first join of a candidate.
        this.isSwapCandidate = stage.getSwapKeyLayout() != null;
        stage.setInputSwapPossible(isSwapCandidate);
        stages.add(stage);
        final IntList leftColumnMap = leftInput.getColumnMap();
        for (int c = 0, n = leftColumnMap.size(); c < n; c++) {
            columnSources.add(0);
            columnIndexes.add(leftColumnMap.getQuick(c));
        }
        // A stage's payload reader reads its payload columns by their payload index.
        final IntList payloadColumns = stage.getPayloadColumns();
        for (int c = 0, n = payloadColumns.size(); c < n; c++) {
            columnSources.add(1);
            columnIndexes.add(c);
        }
        if (isSwapCandidate) {
            // Swapped, the first stage hashes the left input, whose every column is a payload column
            // in the left input's order, and the probe reads the right input's frames, whose columns
            // the stage's payload columns name.
            for (int c = 0, n = leftColumnMap.size(); c < n; c++) {
                columnSourcesB.add(1);
                columnIndexesB.add(c);
            }
            for (int c = 0, n = payloadColumns.size(); c < n; c++) {
                columnSourcesB.add(0);
                columnIndexesB.add(payloadColumns.getQuick(c));
            }
        }
        assert columnSources.size() == metadata.getColumnCount();
    }

    /**
     * Appends the stage of a later join, which the operator then runs after the stages before it, a
     * star join whose keys read the left input's columns alone, and takes over the stage and the
     * metadata of the rows that join produces: the metadata so far, followed by the stage's build
     * columns. The metadata so far stays with the spec, for the earlier stages, which borrow it.
     * Only a spec that holds fewer than {@link #MAX_STAGE_COUNT} stages takes another. The stage of a
     * spec whose first join may swap its inputs holds its keys as a swapped execution reads them, from
     * the first stage's payload, and the stage of any other spec does not; see
     * {@link HashJoinStageSpec#getSwapKeySourceLayout()}.
     *
     * @param stage    the later join
     * @param metadata the joined rows' metadata of the later join
     */
    public void addStage(HashJoinStageSpec stage, RecordMetadata metadata) {
        assert stages.size() < MAX_STAGE_COUNT;
        assert stage.getSwapKeyLayout() == null;
        assert isSwapCandidate == (stage.getSwapKeySourceLayout() != null);
        assert metadata.getColumnCount() == columnSources.size() + stage.getPayloadColumns().size();
        previousMetadata.add(this.metadata);
        this.metadata = metadata;
        stages.add(stage);
        // The stage's payload reader reads its payload columns by their payload index, in either
        // orientation.
        final int source = stages.size();
        for (int c = 0, n = stage.getPayloadColumns().size(); c < n; c++) {
            columnSources.add(source);
            columnIndexes.add(c);
            if (isSwapCandidate) {
                columnSourcesB.add(source);
                columnIndexesB.add(c);
            }
        }
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeObjListBestEffort(null, stages);
        failure = Misc.freeBestEffort(failure, leftInput);
        failure = Misc.freeIfCloseableBestEffort(failure, metadata);
        metadata = null;
        for (int i = 0, n = previousMetadata.size(); i < n; i++) {
            failure = Misc.freeIfCloseableBestEffort(failure, previousMetadata.getQuick(i));
        }
        previousMetadata.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * For each column of the joined rows, its column in the record that holds it, which
     * {@link #getColumnSource(int)} names: a frame column of the left input, or a payload column of
     * a stage, by its payload index.
     */
    public int getColumnIndex(int column) {
        return columnIndexes.getQuick(column);
    }

    /**
     * For each column of the joined rows, the record that holds it: 0 for the left input's frames,
     * {@code k + 1} for stage {@code k}'s payload.
     */
    public int getColumnSource(int column) {
        return columnSources.getQuick(column);
    }

    public HashJoinInput getLeftInput() {
        return leftInput;
    }

    /**
     * The input the first join of a swap candidate hashes, see {@link #setBuildSide(BuildSide, BuildSideRule)}.
     */
    public BuildSide getBuildSide() {
        return buildSide;
    }

    /**
     * The rule that picks the input the first join of a swap candidate hashes from the row counts of
     * the tables that bound its inputs, at each cursor open; null when none does.
     */
    @Nullable
    public BuildSideRule getBuildSideRule() {
        return buildSideRule;
    }

    /**
     * The join's {@code getScanDirection()}, as the plan derives it for the serial joins.
     */
    public int getLeftScanDirection() {
        return leftScanDirection;
    }

    public RecordMetadata getMetadata() {
        return metadata;
    }

    public HashJoinStageSpec getStage(int stage) {
        return stages.getQuick(stage);
    }

    public int getStageCount() {
        return stages.size();
    }

    /**
     * True when a stage runs a post-join filter that the planner absorbed into the join.
     */
    public boolean hasPostFilter() {
        for (int i = 0, n = stages.size(); i < n; i++) {
            if (stages.getQuick(i).hasPostFilter()) {
                return true;
            }
        }
        return false;
    }

    /**
     * True while the first join may swap its inputs at execution: it is a candidate, see
     * {@link #isSwapCandidate()}, and no parent has fixed its order, see
     * {@link #markOrderDetermined(boolean)}. Every execution then compares the inputs' sizes.
     */
    public boolean isInputSwapPossible() {
        return isSwapCandidate && !isOrderDetermined;
    }

    /**
     * The join's {@code followedOrderByAdvice()}, as the plan derives it for the serial joins.
     */
    public boolean isLeftOrderByAdviceFollowed() {
        return isLeftOrderByAdviceFollowed;
    }

    /**
     * True once a parent asked the join, through any of the factories that held the spec, about its
     * order, and the answer constrained it; see {@link #markOrderDetermined(boolean)}.
     */
    @TestOnly
    public boolean isOrderDetermined() {
        return isOrderDetermined;
    }

    /**
     * True when the first join may swap its inputs, as the serial hash join swaps them: an INNER join
     * whose left input offers random access, and that operator planning let pick the input it hashes
     * at execution, see {@link #setBuildSide(BuildSide, BuildSideRule)}, whose keys the planner
     * compiled in both orientations, and so did every later join's.
     */
    public boolean isSwapCandidate() {
        return isSwapCandidate;
    }

    /**
     * Records the answer to a question a parent asked the join about its order, as the serial hash
     * join records it: an answer that constrains the order, an advice the left input followed or a
     * scan direction other than {@code SCAN_DIRECTION_OTHER}, rules the swap out for good, since the
     * parent depends on the left input's order from then on. Only a parent asks; the join, its cursor
     * and the planner read the recorded answers instead.
     */
    /**
     * Records the input the first join of a swap candidate hashes, as operator planning recorded it
     * for the serial light hash join, and the rule that picks it again at each cursor open, see
     * {@link BuildSideRule#chooseAtExecution()}; {@link BuildSide#SMALLER} leaves the pick to the
     * sizes the inputs report.
     */
    public void setBuildSide(BuildSide buildSide, @Nullable BuildSideRule buildSideRule) {
        assert isSwapCandidate;
        this.buildSide = buildSide;
        this.buildSideRule = buildSideRule;
    }

    public void markOrderDetermined(boolean isDetermined) {
        this.isOrderDetermined |= isDetermined;
        // The first stage's plan names the swap while it is possible.
        stages.getQuick(0).setInputSwapPossible(isInputSwapPossible());
    }

    /**
     * A flat record over the joined rows, whose sources the caller binds: the probe scan's frame
     * record and each stage's payload reader; see {@link MultiHashJoinRecord}. A candidate's record
     * holds the column map of the swapped orientation too, in which the probe scan is the right input
     * and the first stage's payload is the left input, while the later stages' payloads hold their
     * own columns, as in the query's orientation.
     */
    public MultiHashJoinRecord newJoinedRecord() {
        final ObjList<ColumnTypes> payloadTypes = new ObjList<>();
        for (int i = 0, n = stages.size(); i < n; i++) {
            payloadTypes.add(stages.getQuick(i).getBuildInput().getColumnTypes());
        }
        if (!isSwapCandidate) {
            return new MultiHashJoinRecord(columnSources, columnIndexes, payloadTypes, null, null, null);
        }
        final ObjList<ColumnTypes> payloadTypesB = new ObjList<>();
        payloadTypesB.add(leftInput.getColumnTypes());
        for (int i = 1, n = stages.size(); i < n; i++) {
            payloadTypesB.add(payloadTypes.getQuick(i));
        }
        return new MultiHashJoinRecord(columnSources, columnIndexes, payloadTypes, columnSourcesB, columnIndexesB, payloadTypesB);
    }

    /**
     * The columns of the probe scan's frames that a probe task reads in the given orientation, as
     * opposed to those that only the consumer reads: the columns that the probe input's stolen filter
     * reads, the probe-side key columns of every stage whose keys read the probe scan, and the probe
     * scan's columns that the stages' ON residuals, post-join filters and right row filters, in the
     * form that the orientation runs, read off the joined row. In the query's orientation every
     * stage's keys read the left input's frames; swapped, only the first stage's keys read the probe
     * scan, the right input's, and the later stages read theirs off the first stage's payload. A
     * task decodes these columns of a Parquet frame first and the others only for the frame's rows
     * that the consumer reads; see {@link AsyncHashJoinAtom}.
     *
     * @return a new set, by frame column, or null when a task reads every column of the frames, or
     * when the planner did not record which columns a filter reads, so that a task decodes whole
     * frames
     */
    @Nullable
    public IntHashSet newProbeTaskColumns(boolean isSwapped) {
        assert !isSwapped || isSwapCandidate;
        final HashJoinInput probeInput = isSwapped ? stages.getQuick(0).getBuildInput() : leftInput;
        final IntHashSet columns = new IntHashSet();
        if (probeInput.hasStolenFilter()) {
            final IntHashSet filterColumns = probeInput.getFilterContext().getFilterUsedColumnIndexes();
            if (filterColumns == null) {
                return null;
            }
            columns.addAll(filterColumns);
        }
        if (isSwapped) {
            final HashJoinKeyLayout swapKeyLayout = stages.getQuick(0).getSwapKeyLayout();
            assert swapKeyLayout != null;
            columns.addAll(swapKeyLayout.getProbeKeyColumns());
        } else {
            for (int k = 0, n = stages.size(); k < n; k++) {
                columns.addAll(stages.getQuick(k).getKeyLayout().getProbeKeyColumns());
            }
        }
        // The filters read the joined row, whose columns the probe scan holds when their source is 0.
        final IntHashSet filterColumns = new IntHashSet();
        for (int k = 0, n = stages.size(); k < n; k++) {
            if (!stages.getQuick(k).addFilterColumns(filterColumns, isSwapped)) {
                return null;
            }
        }
        final IntList sources = isSwapped ? columnSourcesB : columnSources;
        final IntList indexes = isSwapped ? columnIndexesB : columnIndexes;
        for (int i = 0, n = filterColumns.size(); i < n; i++) {
            final int column = filterColumns.get(i);
            if (sources.getQuick(column) == 0) {
                columns.add(indexes.getQuick(column));
            }
        }
        // A swapped execution runs the first stage's right row filter rewritten onto the right
        // input's keys, once per probe row, before it positions any match: the filter reads the probe
        // row alone, whose columns the set holds through addFilterColumns().
        assert !isSwapped || isRightRowFilterOnProbeRow();
        return columns.size() < probeInput.getMetadata().getColumnCount() ? columns : null;
    }

    /**
     * The build-scan frame columns of the given stage that probe tasks read in the given
     * orientation, as opposed to the payload columns that only the consumer's output reader reads:
     * the stage's build columns that the ON residuals, post-join filters and right row filters, in
     * the form that the orientation runs, of stages from {@code stage} onward read off the joined
     * row, plus, for a swapped first stage ({@code isSwapped == true}), the left input's columns that
     * later stages' swap key layouts read as their probe keys. Worker and owner probe readers decode
     * these columns of a Parquet build frame alone, while the consumer's output reader decodes every
     * payload column; see {@link HashJoinBuildFrames}.
     *
     * @param stage     zero-based stage index
     * @param isSwapped true for the swapped first stage (which hashes {@code leftInput}); false
     *                  for the query-orientation stages
     * @return a new set of build-scan frame column indexes (possibly empty when no probe task
     * reads any column of this stage), or null when a stage has a filter whose columns the planner
     * did not record, so that probe readers fall back to decoding all payload columns
     */
    @Nullable
    public IntHashSet newStageProbeColumns(int stage, boolean isSwapped) {
        assert stage >= 0 && stage < stages.size();
        assert !isSwapped || (stage == 0 && isSwapCandidate);
        final IntHashSet filterColumns = new IntHashSet();
        for (int j = stage, n = stages.size(); j < n; j++) {
            if (!stages.getQuick(j).addFilterColumns(filterColumns, isSwapped)) {
                return null;
            }
        }
        final IntHashSet columns = new IntHashSet();
        final IntList sources = isSwapped ? columnSourcesB : columnSources;
        final IntList indexes = isSwapped ? columnIndexesB : columnIndexes;
        final IntList payloadColumns = isSwapped ? leftInput.getColumnMap() : stages.getQuick(stage).getPayloadColumns();
        final int targetSource = stage + 1;
        for (int i = 0, n = filterColumns.size(); i < n; i++) {
            final int column = filterColumns.get(i);
            if (sources.getQuick(column) == targetSource) {
                columns.add(payloadColumns.getQuick(indexes.getQuick(column)));
            }
        }
        if (isSwapped) {
            for (int j = 1, n = stages.size(); j < n; j++) {
                final HashJoinKeyLayout swapKeySourceLayout = stages.getQuick(j).getSwapKeySourceLayout();
                assert swapKeySourceLayout != null;
                final IntList probeKeyColumns = swapKeySourceLayout.getProbeKeyColumns();
                for (int i = 0, m = probeKeyColumns.size(); i < m; i++) {
                    columns.add(payloadColumns.getQuick(probeKeyColumns.getQuick(i)));
                }
            }
        }
        return columns;
    }

    /**
     * True when the left input or a stage's build input reads data from outside the database.
     */
    public boolean usesExternalDataSource() {
        if (leftInput.usesExternalDataSource()) {
            return true;
        }
        for (int i = 0, n = stages.size(); i < n; i++) {
            if (stages.getQuick(i).getBuildInput().usesExternalDataSource()) {
                return true;
            }
        }
        return false;
    }

    // True when every column that the first stage's right row filter, rewritten onto the right
    // input's keys, reads has source 0 in a swapped execution's joined row, the probe row, which the
    // right input's frames hold; true for a stage without one.
    private boolean isRightRowFilterOnProbeRow() {
        final IntHashSet filterColumns = stages.getQuick(0).getRightRowFilterColumns();
        if (filterColumns == null) {
            return true;
        }
        for (int i = 0, n = filterColumns.size(); i < n; i++) {
            if (columnSourcesB.getQuick(filterColumns.get(i)) != 0) {
                return false;
            }
        }
        return true;
    }
}
