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

import io.questdb.ParanoiaState;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.functions.ArithmeticFunctionFactory;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Derives, on demand and from the plan alone, the physical properties of the factory codegen builds for a plan node:
 * whether its cursor supports random access, page frames, time frames, shared cursors and long top-K, whether it
 * applies a LIMIT itself or follows the order advice of its scans, and the order it emits its rows in, and the table it
 * reports. It reads the access paths and the operator decisions operator planning records on the plan. A property is
 * {@link Capability#UNKNOWN} where codegen decides it from facts the plan does not carry. A node whose consumer reads a
 * copy of its rows, see {@link LogicalPlan#getOutputCopy()}, has the properties of the copy. It also finds the table
 * and the LIMITs that bound the rows the factory returns, see {@link #rowBoundScan}.
 */
public final class PhysicalProperties {
    public static final int UNKNOWN_TIMESTAMP = -2;
    private static final int DIRECTION = 8;
    private static final int LIMIT = 4;
    private static final int ORDER_ADVICE = 6;
    private static final int PAGE_FRAMES = 2;
    private static final int RANDOM_ACCESS = 0;
    private static final int EMPTY = properties(Capability.YES, Capability.NO, Capability.NO, Capability.NO, ScanDirection.FORWARD);

    static {
        if (Capability.values().length > 4
                || Capability.NO.ordinal() != 0
                || Capability.YES.ordinal() != 1
                || Capability.UNKNOWN.ordinal() != 2) {
            throw new AssertionError("Capability ordinals do not match 2-bit packing");
        }
        if (ScanDirection.values().length > 4
                || ScanDirection.FORWARD.ordinal() != 0
                || ScanDirection.BACKWARD.ordinal() != 1
                || ScanDirection.OTHER.ordinal() != 2
                || ScanDirection.UNKNOWN.ordinal() != 3) {
            throw new AssertionError("ScanDirection ordinals do not match 2-bit packing");
        }
    }

    private PhysicalProperties() {
    }

    /**
     * The algorithm of a sort whose input already delivers the sort's order, null when it does not: the input delivers
     * the order advice the sort gave its scans, see {@link #isOrderAdviceDelivered}, the markout join the sort's hint
     * asks for runs, see {@link #isMarkoutHorizonDelivered}, or the input emits its rows in the order of the sort's
     * keys, see {@link #isSortOrderDelivered}. The sort keeps the input's order, see {@link SortPlan.Algorithm#INPUT_ORDER},
     * under the advice and where it designates no other timestamp than the input, and declares its own designated
     * timestamp over the input otherwise, see {@link SortPlan.Algorithm#TIMESTAMP_DECLARATION}, unless the markout join
     * delivers the order to a consumer that does not require the timestamp, {@code isTimestampRequired}. No input
     * delivers the order of a sort that moves the NULLs of a key, see {@link SortPlan#getNullPlacement}. {@code isBatch}: for
     * the batch engine. Adds to {@code proof}, when it returns an algorithm, the steps the answer relies on.
     */
    public static @Nullable SortPlan.Algorithm deliveredSortAlgorithm(SortPlan sort, boolean isTimestampRequired, boolean isBatch, OrderProof proof) {
        if (sort.hasNullPlacement() || !sort.hasEncodableKeys()) {
            return null;
        }
        final LogicalPlan input = sort.getChild();
        if (isOrderAdviceDelivered(input, proof)) {
            return SortPlan.Algorithm.INPUT_ORDER;
        }
        final boolean isMarkout = isMarkoutHorizonDelivered(sort, proof);
        if (!isMarkout && !isSortOrderDelivered(sort, isBatch, proof)) {
            return null;
        }
        final int sortedIndex = sort.getOutput().getTimestampIndex();
        if (!isMarkout && sortedIndex >= 0 && scanDirection(input, proof) != sortedDirection(sort)) {
            return null;
        }
        return sortedIndex < 0 || sortedIndex == timestampIndex(input) || isMarkout && !isTimestampRequired
                ? SortPlan.Algorithm.INPUT_ORDER : SortPlan.Algorithm.TIMESTAMP_DECLARATION;
    }

    /**
     * How many of the leading keys of an order the plan delivers: its rows come ordered lexicographically by that many of the
     * columns {@code columnIds} of its output, each in its direction; below 0 when they come in the reverse of these
     * directions. The type of a column sorts its NULLs. The orders that plans start, and the plans that keep the order of an
     * input, are those of {@link #orderOf(LogicalPlan, int)}. A sort delivers all its keys, and so does a scan those of the
     * order its table keeps its rows in. A key whose column a filter on the way pins to one value, see
     * {@link StorageOrderProof#pinnedColumn}, is delivered at any place, and the count ends with a key that a projection
     * computes from an ordered column. Columns that a join compares for equality do not stand in for each other. Adds to
     * {@code proof} the steps the count relies on, see {@link #orderOf(LogicalPlan, int, OrderProof)}.
     */
    public static int deliveredKeys(LogicalPlan plan, IntList columnIds, ObjList<SortDirection> directions, OrderProof proof) {
        return provedKeys(plan, OrderKeys.scratch(0).of(plan, columnIds, directions), proof, 0);
    }

    /**
     * Whether the factory follows the order advice of the scans under it, so it delivers the order they were asked for.
     */
    public static Capability followsOrderAdvice(LogicalPlan plan) {
        return capability(derive(plan, null), ORDER_ADVICE);
    }

    /**
     * Whether the factory follows the order advice of the scans under it, see {@link #followsOrderAdvice}, adding to
     * {@code proof}, when it does, the steps the answer relies on, see {@link OrderProof#addSteps}: those of each join the advice
     * passes through, down the ordered inputs, see {@link #orderedInput}, of the plans that follow it.
     */
    public static Capability followsOrderAdvice(LogicalPlan plan, OrderProof proof) {
        final Capability isFollowed = followsOrderAdvice(plan);
        if (proof.isRecording() && isFollowed == Capability.YES) {
            // Once plan follows order advice, every step reachable through orderedInput() follows it too
            // (orderedInput stops at joins that break master order, e.g. markout or master-nulling joins).
            for (LogicalPlan node = plan; node != null; node = orderedInput(node)) {
                if (node instanceof JoinPlan join) {
                    proof.addSteps(join, join.getOrderedInputs().size());
                }
            }
        }
        return isFollowed;
    }

    /**
     * Whether the LIMITs whose count only execution knows along the inputs that bound the rows of {@code other}, see
     * {@link #rowBoundScan}, bound the rows of the plan too, as a LIMIT of the same bind variable along its inputs does;
     * true when no such LIMIT bounds the rows of {@code other}. A row bound of the plan no larger than that of
     * {@code other}, see {@link #rowBoundLimit}, then stays no larger for every count execution reads.
     */
    public static boolean hasRuntimeLimitsOf(LogicalPlan plan, LogicalPlan other) {
        for (LogicalPlan node = other; node != null; node = boundingInput(node)) {
            if (node instanceof LimitPlan limit && isRuntimeLimit(limit) && !hasRuntimeLimit(plan, limit)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the factory applies the LIMIT of its consumer itself.
     */
    public static Capability implementsLimit(LogicalPlan plan) {
        return capability(derive(plan, null), LIMIT);
    }

    /**
     * True when the key never decreases along the input rows of the grouping: a TIMESTAMP, LONG or INT whose order the
     * input proves, see {@link #keyOrder}, forward, or backward where the GROUP BY takes {@code isEitherDirection}: a
     * parallel one reads the page frames of its base in the order it picks, and that of the batch engine passes on the
     * order of its input. Adds to {@code proof}, when true, the steps the proof relies on.
     */
    public static boolean isAscendingKey(GroupingPlan grouping, BoundExpression key, boolean isEitherDirection, OrderProof proof) {
        final int keyType = key.getDataType();
        if (!ColumnType.isTimestamp(keyType) && keyType != ColumnType.LONG && keyType != ColumnType.INT) {
            return false;
        }
        final int mark = proof.mark();
        final ScanDirection order = keyOrder(grouping.getChild(), key, proof);
        return proof.holds(order == ScanDirection.FORWARD || isEitherDirection && order == ScanDirection.BACKWARD, mark);
    }

    /**
     * True when the input of the LATEST BY, which inherits the designated timestamp order of its base, see
     * {@link LatestByPlan#isTimestampOrderInherited}, emits that timestamp ascending, as the plan proves it, see
     * {@link #orderOf}: the latest row of each key is then its last, as {@link LatestByPlan.Algorithm#ASCENDING_LIGHT}
     * takes it. Adds to {@code proof}, when true, the steps the proof relies on.
     */
    public static boolean isAscendingLatestBy(LatestByPlan latest, OrderProof proof) {
        final LogicalPlan input = latest.getChild();
        return latest.isTimestampOrderInherited()
                && isOrdered(input, input.getOutput().getColumnIndexById(latest.getTimestampColumnId()), ScanDirection.FORWARD, proof);
    }

    /**
     * True when a sort that keeps copies of the rows its LIMIT selects stops early, see
     * {@link SortPlan.Algorithm#PRESORTED_COPIED_LIMITED}: its input emits the sort's first key, its designated
     * timestamp, in an order the plan proves, see {@link #timestampKeyOrder}, in either direction, see
     * {@link #isScanAgainstOrder}. Adds to {@code proof}, when true, the steps the proof relies on.
     */
    public static boolean isCopiedPresorted(SortPlan sort, OrderProof proof) {
        return timestampKeyOrder(sort, proof) != ScanDirection.OTHER;
    }

    /**
     * True when the input of the fill emits its rows ascending by the bucket, as the plan proves it, see
     * {@link #orderOf}. Adds to {@code proof}, when true, the steps the proof relies on.
     */
    public static boolean isFillBucketOrdered(FillPlan fill, OrderProof proof) {
        final LogicalPlan input = fill.getChild();
        return isOrdered(input, input.getOutput().getColumnIndexById(fill.getTimestampColumnId()), ScanDirection.FORWARD, proof);
    }

    /**
     * True when the input of the sort emits its rows in the order of the sort's first key, see {@link #orderOf}. Adds
     * to {@code proof}, when true, the steps the proof relies on.
     */
    public static boolean isKeyOrdered(SortPlan sort, OrderProof proof) {
        final LogicalPlan input = sort.getChild();
        return isOrdered(input, input.getOutput().getColumnIndexById(sort.getColumnIds().getQuick(0)),
                ScanDirection.of(sort.getDirections().getQuick(0)), proof);
    }

    /**
     * True when the input of the sort emits its rows in the order of all the sort's keys, see {@link #deliveredKeys}. The
     * legacy engine, without {@code isBatch}, knows less: the order of the sort's only key, see {@link #isKeyOrdered}, or,
     * lexicographically, the order of several keys that a scan delivers from the order its table keeps its rows in, read
     * through filters, LIMITs, projections and sorts that keep their input's order, see
     * {@link StorageOrderProof#isStoredOrder}. Adds to {@code proof}, when true, the steps the proof relies on.
     */
    public static boolean isSortOrderDelivered(SortPlan sort, boolean isBatch, OrderProof proof) {
        if (isBatch) {
            final int mark = proof.mark();
            return proof.holds(deliveredKeys(sort.getChild(), sort.getColumnIds(), sort.getDirections(), proof) == sort.getColumnIds().size(), mark);
        }
        if (sort.getColumnIds().size() == 1) {
            return isKeyOrdered(sort, proof);
        }
        final LogicalPlan input = sort.getChild();
        final ScanPlan scan = StorageOrderProof.orderBase(input);
        if (scan == null) {
            return false;
        }
        final ScanDirection read = ordered(scanDirection(scan));
        return read != ScanDirection.OTHER
                && StorageOrderProof.isStoredOrder(input, scan, sort.getColumnIds(), sort.getDirections(), read == ScanDirection.BACKWARD);
    }

    /**
     * True when the plan returns no rows, as the factory of a source that holds none proves when the query compiles,
     * see {@link FunctionSourcePlan#isEmpty}, through the inputs that bound the rows of the plan, see
     * {@link #boundingInput}, and through a join each of whose rows joins a row of such an input: its first input or
     * the input of an INNER or CROSS step that no later step emitting rows without a master row follows, see
     * {@link JoinKind#isMasterNulling}.
     */
    public static boolean isKnownEmpty(LogicalPlan plan) {
        return switch (plan) {
            case FunctionSourcePlan source -> source.isEmpty();
            case JoinPlan join -> isJoinKnownEmpty(join);
            case AggregatePlan _, DistinctPlan _, DomainReadPlan _, FilterPlan _, GuardedReadPlan _, LimitPlan _,
                 ProjectPlan _, SortPlan _, SharedReadPlan _, SourceReadPlan _, WindowPlan _ -> {
                final LogicalPlan input = boundingInput(plan);
                yield input != null && isKnownEmpty(input);
            }
            case FillPlan _, HorizonJoinPlan _, LatestByPlan _, SampleByPlan _, ScanPlan _, SetOperationPlan _,
                 WindowJoinPlan _ -> false;
        };
    }

    /**
     * True when the relational join step at {@code inputIndex} may run the markout join, see
     * {@link JoinInput.Algorithm#MARKOUT}: the master column its {@code markout_horizon} hint names, see
     * {@link JoinInput#getMarkoutTimestampColumnId}, is the designated timestamp of its master, the first
     * {@code inputIndex} ordered inputs, which emits it ascending, see {@link #isOrdered}, and its slave emits
     * the offsets ascending, see {@link #isMarkoutOffsetOrdered}. Adds to {@code proof}, when true, the steps the answer
     * relies on.
     */
    public static boolean isMarkoutEligible(JoinPlan join, int inputIndex, JoinInput step, OrderProof proof) {
        if (!step.getJoinType().isRelational() || step.getMarkoutTimestampColumnId() < 0) {
            return false;
        }
        final int markoutIndex = join.getOrderedInputs().getQuick(inputIndex - 1).getOutput().getColumnIndexById(step.getMarkoutTimestampColumnId());
        if (markoutIndex < 0 || markoutIndex != masterTimestampIndex(join, inputIndex)) {
            return false;
        }
        final int mark = proof.mark();
        final LogicalPlan first = join.getOrderedInputs().getQuick(0).getInput();
        final int firstIndex = first.getOutput().getColumnIndexById(step.getMarkoutTimestampColumnId());
        if (proof.isRecording()) {
            proof.addSteps(join, inputIndex);
        }
        return proof.holds(isMarkoutOffsetOrdered(step, proof)
                && masterOrder(join, inputIndex) == Capability.YES
                && isOrdered(first, firstIndex, ScanDirection.FORWARD, proof), mark);
    }

    /**
     * True when the slave of the markout horizon step emits its offsets ascending, so the markout join emits the rows of
     * each master row in horizon order: the plan proves the order of the offset column, see {@link #orderOf}, or of the
     * column the projections over the slave compute the offsets from by LONG arithmetic that keeps the order of that
     * column while it does not wrap around, see {@link ArithmeticFunctionFactory#orderArgumentIndexBeforeWrap}, as the
     * documented {@code 1_000_000 * (x - 601)} over long_sequence() does. No other order fact reads through such
     * arithmetic, as its values wrap around at the bounds of the type; this one may, as the {@code markout_horizon} hint
     * asks for the join explicitly and its offsets, a horizon of time offsets, stay far inside those bounds. Adds to
     * {@code proof}, when true, the steps the proof relies on.
     */
    public static boolean isMarkoutOffsetOrdered(JoinInput step, OrderProof proof) {
        LogicalPlan slave = step.getInput();
        int columnIndex = slave.getOutput().getColumnIndexById(step.getMarkoutSequenceColumnId());
        while (slave instanceof ProjectPlan project && columnIndex >= 0) {
            BoundExpression offset = project.getExpressions().getQuick(columnIndex);
            while (offset instanceof FunctionExpression call && ArithmeticFunctionFactory.orderArgumentIndexBeforeWrap(call) >= 0) {
                offset = call.argumentAt(ArithmeticFunctionFactory.orderArgumentIndexBeforeWrap(call));
            }
            if (!(offset instanceof ColumnExpression column)) {
                break;
            }
            slave = project.getChild();
            columnIndex = slave.getOutput().getColumnIndexById(column.getColumnId());
            if (columnIndex >= 0 && slave.getOutput().getColumnType(columnIndex) != column.getDataType()) {
                columnIndex = -1;
            }
        }
        return isOrdered(slave, columnIndex, ScanDirection.FORWARD, proof);
    }

    /**
     * True when the input delivers the order its consumer requested of the scans under it: the advice reaches a
     * filtered table scan, see {@link PlanToFactoryRules#hasAdvisedInput}, and the input follows it, see
     * {@link #followsOrderAdvice}. Adds to {@code proof}, when true, the steps the answer relies on.
     */
    public static boolean isOrderAdviceDelivered(LogicalPlan input, OrderProof proof) {
        return PlanToFactoryRules.hasAdvisedInput(input) && followsOrderAdvice(input, proof) == Capability.YES;
    }

    /**
     * Whether the projection forwards its planned input columns in order with the same names, types and timestamp.
     */
    public static boolean isPassThroughProjection(ProjectPlan project) {
        return isPassThroughProjection(project, null, timestampIndex(project), timestampIndex(project.getChild()));
    }

    /**
     * Checks the columns against the supplied record metadata, or against the planned schema when layout is null.
     * A join can expose qualified column names in its record metadata. A GROUP BY projection can keep a key's
     * original spelling when only the case differs.
     */
    public static boolean isPassThroughProjection(ProjectPlan project, @Nullable RecordMetadata layout, int timestampIndex, int inputTimestampIndex) {
        if (LogicalPlans.isWindowOutputProjection(project) || LogicalPlans.isComputedProjection(project)) {
            return false;
        }
        final LogicalPlan input = project.getChild();
        final OutputSchema output = project.getOutput();
        final OutputSchema inputOutput = input.getOutput();
        if (output.getColumnCount() != (layout == null ? inputOutput.getColumnCount() : layout.getColumnCount())
                || timestampIndex != inputTimestampIndex) {
            return false;
        }
        final boolean isKeySpellingKept = LogicalPlans.skipFilters(input) instanceof AggregatePlan aggregate
                && aggregate.hasKeySpellingKept() && !(aggregate.getChild() instanceof HorizonJoinPlan);
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            final ColumnExpression column = (ColumnExpression) project.getExpressions().getQuick(i);
            final CharSequence name = output.getColumnName(i);
            final CharSequence inputName = layout == null ? LogicalPlans.outputColumnName(input, i) : layout.getColumnName(i);
            if (inputOutput.getColumnIndexById(column.getColumnId()) != i
                    || output.getColumnType(i) != (layout == null ? inputOutput.getColumnType(i) : layout.getColumnType(i))
                    || !(isKeySpellingKept ? Chars.equalsIgnoreCase(name, inputName) : Chars.equals(name, inputName))) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when the input of the sort emits the sort's first key, its designated timestamp, in an order the plan proves,
     * see {@link #timestampKeyOrder}, opposite to the direction the sort orders that key in, see
     * {@link SortPlan#isScanAgainstOrder}.
     */
    public static boolean isScanAgainstOrder(SortPlan sort) {
        final ScanDirection keyOrder = timestampKeyOrder(sort, OrderProof.NONE);
        return keyOrder != ScanDirection.OTHER && keyOrder != ScanDirection.of(sort.getDirections().getQuick(0));
    }

    /**
     * Whether the plan passes on the rows of its ordered input themselves, see {@link #orderedInput}, which a copy of
     * either holds alike: a filter, a LIMIT the sort under it does not apply, a sort that keeps its input's order and a
     * projection the window factories do not build.
     */
    public static boolean isRowPassedThrough(LogicalPlan plan) {
        return switch (plan) {
            case FilterPlan _ -> true;
            case LimitPlan limit -> limit.getApplication() != LimitPlan.Application.SORT;
            case SortPlan sort -> sort.getAlgorithm() != null && sort.getAlgorithm().isInputOrder();
            case ProjectPlan project ->
                    PlanToFactoryRules.projectionFactory(project) == PlanToFactoryRules.ProjectionFactory.VIRTUAL
                            || PlanToFactoryRules.projectionFactory(project) == PlanToFactoryRules.ProjectionFactory.SELECTION;
            case AggregatePlan _, DistinctPlan _, DomainReadPlan _, FillPlan _, FunctionSourcePlan _, GuardedReadPlan _,
                 HorizonJoinPlan _, JoinPlan _, LatestByPlan _, SampleByPlan _, ScanPlan _, SetOperationPlan _,
                 SharedReadPlan _, SourceReadPlan _, WindowJoinPlan _, WindowPlan _ -> false;
        };
    }

    /**
     * True when the input of the DISTINCT keeps the rows of each designated timestamp together, as the time-series
     * DISTINCT, see {@link DistinctPlan.Algorithm#TIME_SERIES}, requires: it designates a timestamp and emits it in an
     * order the plan proves, see {@link #orderOf}, in either direction. Adds to {@code proof}, when true, the steps the
     * proof relies on.
     */
    public static boolean isTimeSeriesInput(DistinctPlan distinct, OrderProof proof) {
        final LogicalPlan input = distinct.getChild();
        final int timestampIndex = timestampIndex(input);
        return timestampIndex >= 0 && orderOf(input, timestampIndex, proof) != ScanDirection.OTHER;
    }

    /**
     * True when the input of the window emits its rows in the order of the spec's only key, the input's designated
     * timestamp, as the plan proves it, see {@link #orderOf}. A RANGE frame requires a designated timestamp, and outside
     * the batch engine trusts it: the direction that the input reports is enough. Adds to {@code proof}, when true, the
     * steps the answer relies on.
     */
    public static boolean isTimestampKeyOrdered(LogicalPlan input, WindowSpec spec, boolean isBatchEngine, OrderProof proof) {
        final IntList order = spec.getOrderByColumnIds();
        final int timestampIndex = timestampIndex(input);
        if (order.size() != 1 || spec.hasNullPlacement() || input.getOutput().getColumnIndexById(order.getQuick(0)) != timestampIndex) {
            return false;
        }
        final int mark = proof.mark();
        final ScanDirection keyOrder = spec.getFramingMode() == WindowExpression.FRAMING_RANGE && !isBatchEngine
                ? scanDirection(input, proof) : orderOf(input, timestampIndex, proof);
        return proof.holds(keyOrder == ScanDirection.of(spec.getOrderByDirections().getQuick(0)), mark);
    }

    /**
     * True when the input of the sort emits its rows in the order of the sort's first key, its designated timestamp,
     * see {@link #timestampKeyOrder}. Adds to {@code proof}, when true, the steps the proof relies on.
     */
    public static boolean isTimestampOrdered(SortPlan sort, OrderProof proof) {
        final int mark = proof.mark();
        return proof.holds(timestampKeyOrder(sort, proof) == ScanDirection.of(sort.getDirections().getQuick(0)), mark);
    }

    /**
     * True when the input of the window emits its rows in the order of all keys of the spec, see {@link #deliveredKeys}. Adds to
     * {@code proof}, when true, the steps the answer relies on.
     */
    public static boolean isWindowOrdered(LogicalPlan input, WindowSpec spec, OrderProof proof) {
        final int keyCount = spec.getOrderByColumnIds().size();
        if (keyCount == 0 || spec.hasNullPlacement()) {
            return false;
        }
        final int mark = proof.mark();
        return proof.holds(deliveredKeys(input, spec.getOrderByColumnIds(), spec.getOrderByDirections(), proof) == keyCount, mark);
    }

    /**
     * Whether both sides of time series step {@code position} of the join deliver their rows in ascending order of their
     * timestamps, as the plan proves it, see {@link #orderOf}, rather than a TIMESTAMP clause says.
     */
    public static boolean isInTimeOrder(JoinPlan join, int position) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final LogicalPlan first = ordered.getQuick(0).getInput();
        final LogicalPlan slave = ordered.getQuick(position).getInput();
        return masterOrder(join, position) == Capability.YES
                && isOrdered(first, timestampIndex(first), ScanDirection.FORWARD, OrderProof.NONE)
                && isOrdered(slave, timestampIndex(slave), ScanDirection.FORWARD, OrderProof.NONE);
    }

    /**
     * True when the plan emits the values of the column at {@code columnIndex} in {@code direction}, as it proves it,
     * see {@link #orderOf}. Adds to {@code proof}, when true, the steps the proof relies on.
     */
    public static boolean isOrdered(LogicalPlan plan, int columnIndex, ScanDirection direction, OrderProof proof) {
        final int mark = proof.mark();
        return proof.holds(orderOf(plan, columnIndex, proof) == direction, mark);
    }

    /**
     * The order the plan emits the values of the expression over its columns in, as it proves it, see {@link #orderOf}:
     * the order of the column the expression reads, of its own type or through calls that keep its order, see
     * {@link LogicalPlans#orderSourceIndex}; {@link ScanDirection#OTHER} for any other expression. Adds to
     * {@code proof} the steps a proof relies on.
     */
    public static ScanDirection keyOrder(LogicalPlan plan, BoundExpression key, OrderProof proof) {
        final int index = LogicalPlans.orderSourceIndex(plan, key);
        return index < 0 ? ScanDirection.OTHER : orderOf(plan, index, proof);
    }

    /**
     * The order the factory of the first {@code inputCount} ordered inputs of the join emits its rows in.
     */
    public static ScanDirection masterScanDirection(JoinPlan join, int inputCount) {
        return direction(join(join, inputCount));
    }

    /**
     * The order the factory of the first {@code inputCount} ordered inputs of the join emits its rows in, see
     * {@link #masterScanDirection}, adding to {@code proof}, when it reports a direction, the steps the direction relies
     * on: those of the first {@code inputCount} inputs and those under the master the direction comes from, see
     * {@link #scanDirection(LogicalPlan, OrderProof)}.
     */
    public static ScanDirection masterScanDirection(JoinPlan join, int inputCount, OrderProof proof) {
        final ScanDirection direction = masterScanDirection(join, inputCount);
        if (proof.isRecording() && ordered(direction) != ScanDirection.OTHER) {
            proof.addSteps(join, inputCount);
            addDirectionSteps(join.getOrderedInputs().getQuick(0).getInput(), proof);
        }
        return direction;
    }

    /**
     * Whether the cursor of the factory the join step at ordered position {@code inputCount} reads as its master, the
     * first {@code inputCount} ordered inputs of the join, supports random access: that of the copy of the master the
     * step reads, see {@link JoinInput#getMasterCopy()}, or else that of the master's own factory.
     */
    public static Capability masterSupportsRandomAccess(JoinPlan join, int inputCount) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        assert inputCount < ordered.size() : "no step reads the whole join as its master";
        final RowCopy copy = ordered.getQuick(inputCount).getMasterCopy();
        return copy != null ? Capability.of(copy.isRandomAccess()) : capability(join(join, inputCount), RANDOM_ACCESS);
    }

    /**
     * The table the factory of the first {@code inputCount} ordered inputs of the join reports, see
     * {@link #tableToken}: the first input's alone, as the factory of a join reports none.
     */
    public static TableToken masterTableToken(JoinPlan join, int inputCount) {
        return inputCount == 1 ? tableToken(join.getOrderedInputs().getQuick(0).getInput()) : null;
    }

    /**
     * The designated timestamp of the factory of the first {@code inputCount} ordered inputs of the join.
     */
    public static int masterTimestampIndex(JoinPlan join, int inputCount) {
        return joinTimestamp(join, inputCount);
    }

    /**
     * The index of the output column the UNION ALL may merge its branches by, -1 for none: the column its consumer
     * requests the rows ordered by, in one TIMESTAMP type, when both branches designate it (or the right branch
     * logically designates it for a merge that sorts the right branch, see
     * {@link SetOperationPlan#isTimestampOrderPushable}), or when both branches already prove the requested order.
     */
    public static int mergeColumnIndex(SetOperationPlan operation) {
        if (operation.getOperation() != SetOperationKind.UNION_ALL || operation.getRequestedOrderDirection() == null) {
            return -1;
        }
        final int orderIndex = operation.getOutput().getColumnIndexById(operation.getRequestedOrderColumnId());
        if (orderIndex < 0) {
            return -1;
        }
        final LogicalPlan left = operation.getLeft();
        final LogicalPlan right = operation.getRight();
        final int leftType = left.getOutput().getColumnType(orderIndex);
        if (leftType != right.getOutput().getColumnType(orderIndex) || !ColumnType.isTimestamp(leftType)) {
            return -1;
        }
        if (orderIndex == timestampIndex(left)
                && (orderIndex == timestampIndex(right)
                || operation.isTimestampOrderPushable(orderIndex) && right.getOutput().getTimestampIndex() == orderIndex)) {
            return orderIndex;
        }
        final ScanDirection requested = ScanDirection.of(operation.getRequestedOrderDirection());
        return orderOf(left, orderIndex) == requested && orderOf(right, orderIndex) == requested ? orderIndex : -1;
    }

    /**
     * The order the factory emits the values of the column at {@code columnIndex} in, as the plan proves it:
     * {@link ScanDirection#FORWARD} when they never decrease, {@link ScanDirection#BACKWARD} when they never increase and
     * {@link ScanDirection#OTHER} otherwise. {@link #scanDirection} is the direction the factory reports for its
     * designated timestamp instead, which only a consumer that requires a designated timestamp trusts.
     * <p>
     * A key of the order a table keeps its rows in, whose earlier keys the filters over the scan pin, in the direction
     * the scan reads that order in, see {@link StorageOrderProof}, such as a table's own designated timestamp, a column
     * a source function declares ordered, the key of a stream GROUP BY, the first key of a sort, which sorts or proved
     * its input delivers that order, and the column a UNION ALL merges by start an order. A LATEST BY that scans a
     * table keeps the order of the table's stored keys, and a SAMPLE BY bucket and a fill that does not sort the order
     * of their timestamp. A projection
     * column keeps the order of the input column its calls keep the order of, see {@link LogicalPlans#orderSourceColumnId},
     * and any other plan the order of its ordered input, see {@link #orderedInput}. A TIMESTAMP clause starts none: it
     * only designates the column.
     */
    public static ScanDirection orderOf(LogicalPlan plan, int columnIndex) {
        return orderOf(plan, columnIndex, OrderProof.NONE);
    }

    /**
     * The order the factory emits the values of the column at {@code columnIndex} in, as the plan proves it, see
     * {@link #orderOf(LogicalPlan, int)}, adding to {@code proof}, when it proves one, the steps the proof relies on: those
     * of each join it passes through, which keeps its master's order only while its master drives it, see
     * {@link OrderProof#addSteps}. A consumer that acts on the proof fixes their master side.
     */
    public static ScanDirection orderOf(LogicalPlan plan, int columnIndex, OrderProof proof) {
        final int keys = columnIndex < 0 ? 0 : provedKeys(plan, OrderKeys.scratch(0).of(columnIndex), proof, 0);
        return keys == 0 ? ScanDirection.OTHER : keys < 0 ? ScanDirection.BACKWARD : ScanDirection.FORWARD;
    }

    /**
     * The input whose rows the plan emits in their order: the only input of a filter, a projection, a DISTINCT, a
     * window, a LIMIT and a sort that keeps its input's order, the input a LATEST BY that does not scan a table reads
     * the latest rows of again or copies them, see {@link LatestByPlan.Algorithm#MATERIALIZED} and
     * {@link LatestByPlan.Algorithm#COPY}, the master of a window join, of a HORIZON JOIN and of a join that keeps the order of its master, see {@link #masterOrder}, and the left input
     * of EXCEPT and INTERSECT; null for any other plan.
     */
    public static @Nullable LogicalPlan orderedInput(LogicalPlan plan) {
        return switch (plan) {
            case FilterPlan filter -> filter.getChild();
            case ProjectPlan project -> project.getChild();
            case DistinctPlan distinct -> distinct.getChild();
            case WindowPlan window -> window.getChild();
            case LimitPlan limit -> limit.getChild();
            case SortPlan sort ->
                    sort.getAlgorithm() != null && sort.getAlgorithm().isInputOrder() ? sort.getChild() : null;
            case WindowJoinPlan windowJoin -> windowJoin.getMaster();
            case HorizonJoinPlan horizon -> horizon.getMaster();
            case LatestByPlan latest -> PlanToFactoryRules.latestByScan(latest) == null
                    && latest.getAlgorithm() != null && !latest.ordersWinnersByKey() ? latest.getChild() : null;
            case JoinPlan join ->
                    masterOrder(join, join.getOrderedInputs().size()) == Capability.YES ? join.getOrderedInputs().getQuick(0).getInput() : null;
            case SetOperationPlan operation -> operation.getOperation().isUnion() ? null : operation.getLeft();
            case AggregatePlan _, DomainReadPlan _, FillPlan _, FunctionSourcePlan _, GuardedReadPlan _, SampleByPlan _,
                 ScanPlan _, SharedReadPlan _, SourceReadPlan _ -> null;
        };
    }

    /**
     * The input whose random access the factory of the plan's own operator has, null when it has random access of its
     * own or none: the input of the operators that pass its rows on with its random access, see
     * {@link #isRandomAccessPassedThrough}, the base a LATEST BY that does not scan a table reads again for the latest
     * rows, see {@link PlanToFactoryRules#isInputRowIdPassedOn}, the left input of EXCEPT and INTERSECT and the input
     * of a single-input join.
     */
    public static @Nullable LogicalPlan randomAccessInput(LogicalPlan plan) {
        return switch (plan) {
            case LatestByPlan latest ->
                    PlanToFactoryRules.latestByScan(latest) == null && PlanToFactoryRules.isInputRowIdPassedOn(latest)
                            ? PlanToFactoryRules.latestByBase(latest) : null;
            case SetOperationPlan operation -> operation.getOperation().isUnion() ? null : operation.getLeft();
            case JoinPlan join ->
                    join.getOrderedInputs().size() == 1 ? join.getOrderedInputs().getQuick(0).getInput() : null;
            case FilterPlan _, LimitPlan _, ProjectPlan _, SortPlan _ ->
                    isRandomAccessPassedThrough(plan) ? plan.inputAt(0) : null;
            case AggregatePlan _, DistinctPlan _, DomainReadPlan _, FillPlan _, FunctionSourcePlan _, GuardedReadPlan _,
                 HorizonJoinPlan _, SampleByPlan _, ScanPlan _, SharedReadPlan _, SourceReadPlan _, WindowJoinPlan _,
                 WindowPlan _ -> null;
        };
    }

    /**
     * Whether the rows of the plan are the rows of a stream GROUP BY, read through the plans that pass on the rows of
     * their ordered input, see {@link #isRowPassedThrough}, and the left input of EXCEPT and INTERSECT, without a copy
     * that gives them row ids, see {@link LogicalPlan#getOutputCopy()}. A copy of such rows, such as a sort's, stands
     * in for the map of a hash GROUP BY, which only the query memory limit bounds.
     */
    public static boolean readsStreamRows(LogicalPlan plan) {
        while (plan != null && (plan.getOutputCopy() == null || !plan.getOutputCopy().isRandomAccess())) {
            if (plan instanceof AggregatePlan aggregate) {
                return isStream(aggregate);
            }
            plan = isRowPassedThrough(plan) || plan instanceof SetOperationPlan ? orderedInput(plan) : null;
        }
        return false;
    }

    /**
     * The fewest rows a LIMIT of constant bounds allows along the inputs that bound the rows of the plan, see
     * {@link #rowBoundScan} and {@link #limitCount}; {@link Long#MAX_VALUE} for none. A LIMIT whose count only
     * execution knows may allow fewer, see {@link #hasRuntimeLimitsOf}.
     */
    public static long rowBoundLimit(LogicalPlan plan) {
        long limit = Long.MAX_VALUE;
        for (LogicalPlan node = plan; node != null; node = boundingInput(node)) {
            if (node instanceof LimitPlan limitPlan) {
                final long count = limitCount(limitPlan);
                if (count > -1) {
                    limit = Math.min(limit, count);
                }
            }
        }
        return limit;
    }

    /**
     * The scan whose table's row count bounds the rows the factory returns, null when no table does: a table scan
     * returns at most the rows of its table, and a filter, a projection, a keyed GROUP BY, a DISTINCT, a sort, a window,
     * a LIMIT and a decorrelation domain read at most the rows of their input. A scan of a live view returns rows its
     * table does not hold yet, and a cold Delta table's declared row count excludes late Delta runs, so neither bounds
     * its rows.
     */
    public static ScanPlan rowBoundScan(LogicalPlan plan) {
        LogicalPlan node = plan;
        while (node != null && !(node instanceof ScanPlan)) {
            node = boundingInput(node);
        }
        return node instanceof ScanPlan scan && !scan.getTableToken().isLiveView() && !scan.hasDelta() ? scan : null;
    }

    /**
     * The scan whose table's row count, capped by the LIMITs along the way, see {@link #rowBoundLimit} and
     * {@link #hasRuntimeLimitsOf}, is the number of rows the factory returns, null when no table's is: the scan of
     * {@link #rowFloorScan} unless it reads a live view.
     */
    public static ScanPlan rowCountScan(LogicalPlan plan) {
        final ScanPlan scan = rowFloorScan(plan);
        return scan != null && !scan.getTableToken().isLiveView() ? scan : null;
    }

    /**
     * The scan whose table's row count, capped by the LIMITs along the way, see {@link #rowBoundLimit} and
     * {@link #hasRuntimeLimitsOf}, is no more than the number of rows the factory returns, null when no table's is: the
     * scan reads every row of its table, and a scan of a live view also the rows its table does not hold yet, and the
     * projections, sorts and windows over it return each row of their input, and the LIMITs the first or the last rows
     * of their input, up to their count, see {@link #isWithoutOffset}.
     */
    public static ScanPlan rowFloorScan(LogicalPlan plan) {
        LogicalPlan node = plan;
        while (node instanceof ProjectPlan || node instanceof SortPlan || node instanceof WindowPlan
                || node instanceof LimitPlan limit && isWithoutOffset(limit)) {
            node = boundingInput(node);
        }
        return node instanceof ScanPlan scan && scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES && !scan.isIntervalScan()
                && scan.getResidual() == null && !scan.hasDelta() ? scan : null;
    }

    /**
     * The order the factory reports it emits its rows in, by designated timestamp, see
     * {@link RecordCursorFactory#getScanDirection}, which a consumer that requires a designated timestamp trusts. The
     * order the plan proves for a column is {@link #orderOf}.
     */
    public static ScanDirection scanDirection(LogicalPlan plan) {
        return direction(derive(plan, null));
    }

    /**
     * The order the factory reports it emits its rows in, see {@link #scanDirection(LogicalPlan)}, adding to
     * {@code proof}, when it reports a direction, the steps the direction relies on: those of each join the direction
     * comes through, down the ordered inputs, see {@link #orderedInput}, and the master of each join, of the plans
     * that report one, see {@link OrderProof#addSteps}.
     */
    public static ScanDirection scanDirection(LogicalPlan plan, OrderProof proof) {
        final ScanDirection direction = scanDirection(plan);
        if (proof.isRecording() && ordered(direction) != ScanDirection.OTHER) {
            addDirectionSteps(plan, proof);
        }
        return direction;
    }

    /**
     * Whether the factory a parallel HORIZON JOIN matches the rows of its slave in serves the concurrent time frames it
     * reads, see {@link #supportsConcurrentTimeFrameCursor}: the factory under the filter the join steals from the
     * slave, see {@link PlanToFactoryRules#horizonStolenFilter}, else the slave's.
     */
    public static Capability supportsHorizonSlaveConcurrentTimeFrameCursor(LogicalPlan slave) {
        final FilterPlan filter = PlanToFactoryRules.horizonStolenFilter(slave);
        return filter != null ? supportsLeafTimeFrameCursor(filter) : supportsTimeFrameCursor(slave, null, true);
    }

    /**
     * Whether the factory a HORIZON JOIN matches the rows of its slave in serves time-frame cursors: the factory under
     * the filter the join steals from the slave, see {@link PlanToFactoryRules#horizonStolenFilter}, else the slave's.
     */
    public static Capability supportsHorizonSlaveTimeFrameCursor(LogicalPlan slave) {
        final FilterPlan filter = PlanToFactoryRules.horizonStolenFilter(slave);
        return filter != null ? supportsLeafTimeFrameCursor(filter) : supportsTimeFrameCursor(slave, null, false);
    }

    /**
     * Whether the factory under the filter the generator builds for the node serves time-frame cursors: the factory
     * of a non-fused filter's input, the page-frame scan of a fused one without its residual, or the page-frame scan
     * of a pattern scan that filters in parallel.
     */
    public static Capability supportsLeafTimeFrameCursor(FilterPlan filter) {
        final ScanPlan scan = PlanToFactoryRules.fusedScan(filter);
        if (scan == null) {
            return supportsTimeFrameCursor(filter.getChild(), null, false);
        }
        return switch (scan.getAccessPath()) {
            case PAGE_FRAMES -> supportsPageFrameTimeFrameCursor(scan, scan.isRandomAccess());
            case SYMBOL_PATTERN ->
                    scan.getIndexRead() == ScanPlan.IndexRead.COVERING ? Capability.NO : supportsPageFrameTimeFrameCursor(scan, true);
            case null -> Capability.UNKNOWN;
            default -> Capability.NO;
        };
    }

    /**
     * Whether the cursor of the factory serves a long top-K over the output column: a column of a projection that reads
     * an earlier column of the projection, not of its input, serves none.
     */
    public static Capability supportsLongTopK(LogicalPlan plan, int columnIndex) {
        return supportsLongTopK(plan, null, columnIndex);
    }

    /**
     * Whether the factory supports page-frame cursors.
     */
    public static Capability supportsPageFrameCursor(LogicalPlan plan) {
        return capability(derive(plan, null), PAGE_FRAMES);
    }

    /**
     * Whether a page-frame factory that reads the whole frames of the scan, in the direction it records, with random
     * access when {@code isRandomAccess}, serves time-frame cursors. Time frames follow the partitions of the table's
     * own designated timestamp, so a scan that designates another column has none. A table without a designated
     * timestamp has a single partition, which any timestamp follows.
     */
    public static Capability supportsPageFrameTimeFrameCursor(ScanPlan scan, boolean isRandomAccess) {
        return Capability.of(isRandomAccess && scanTimestampIndex(scan) >= 0 && scan.getScanDirection() != SortDirection.DESCENDING
                && (scan.getNativeTimestampColumnId() == -1 || scan.getOutput().getTimestampColumnId() == scan.getNativeTimestampColumnId()));
    }

    /**
     * Whether rewinding the cursor of the factory reruns a stream GROUP BY: its rows reach the cursor through operators
     * without random access, as inputs their rewind reads again, see {@link PlanToFactoryRules#isRewoundInput}, and
     * through copies that only replay them, see {@link LogicalPlan#getOutputCopy()}, which read their input again once
     * they release the rows at their limit. A copy with row ids holds its rows or fails the query.
     */
    public static Capability rewindRecomputes(LogicalPlan plan) {
        return streamInput(plan, StreamRead.REWIND);
    }

    /**
     * Whether rewinding the cursor of the factory reruns a stream GROUP BY whose rows reach the cursor without a copy,
     * see {@link #rewindRecomputes}: a copy that only replays them spares the rerun while it holds them, which is all
     * another such copy over it could do.
     */
    public static Capability rewindRecomputesUncopied(LogicalPlan plan) {
        return streamInput(plan, StreamRead.UNCOPIED_REWIND);
    }

    /**
     * Whether rewinding the cursor of the factory of the plan's own operator, without the copy its consumer may read,
     * see {@link LogicalPlan#getOutputCopy()}, reruns a stream GROUP BY whose rows reach it without a copy, see
     * {@link #rewindRecomputesUncopied}.
     */
    public static Capability rewindRecomputesUncopiedWithoutCopy(LogicalPlan plan) {
        return streamRead(plan, StreamRead.UNCOPIED_REWIND);
    }

    /**
     * Whether rewinding the cursor of the factory of the plan's own operator, without the copy its consumer may read,
     * see {@link LogicalPlan#getOutputCopy()}, reruns a stream GROUP BY, see {@link #rewindRecomputes}.
     */
    public static Capability rewindRecomputesWithoutCopy(LogicalPlan plan) {
        return streamRead(plan, StreamRead.REWIND);
    }

    /**
     * Whether the cursor of the factory lacks random access because a stream GROUP BY under it does, which a hash
     * GROUP BY would give: the rows of the stream reach the cursor through operators whose random access is their
     * input's, see {@link #randomAccessInput}, and through copies that only replay them.
     */
    public static Capability isRandomAccessLostToStream(LogicalPlan plan) {
        return streamInput(plan, StreamRead.RANDOM_ACCESS);
    }

    /**
     * Whether the cursor of the factory of the plan's own operator, without the copy its consumer may read, see
     * {@link LogicalPlan#getOutputCopy()}, lacks random access because a stream GROUP BY under it does, see
     * {@link #isRandomAccessLostToStream}.
     */
    public static Capability isRandomAccessLostToStreamWithoutCopy(LogicalPlan plan) {
        return streamRead(plan, StreamRead.RANDOM_ACCESS);
    }

    /**
     * Whether the cursor of the factory supports random access.
     */
    public static Capability supportsRandomAccess(LogicalPlan plan) {
        return capability(derive(plan, null), RANDOM_ACCESS);
    }

    /**
     * Whether the cursor of the factory of the plan's own operator, without the copy its consumer may read, see
     * {@link LogicalPlan#getOutputCopy()}, supports random access.
     */
    public static Capability supportsRandomAccessWithoutCopy(LogicalPlan plan) {
        return capability(operator(plan, null), RANDOM_ACCESS);
    }

    /**
     * Whether the factory serves shared cursors, so several consumers read the rows it computes once.
     */
    public static Capability supportsSharedCursors(LogicalPlan plan) {
        return supportsSharedCursors(plan, null);
    }

    /**
     * The head of the set operations under the column projections of a source read's source, see
     * {@link LogicalPlans#leadingBranch}, when its factory serves shared cursors: a build of the set operations again
     * for the read, see {@link ReadPlan.Algorithm#REGENERATED}, may read it through a shared cursor of the factory the
     * generator built for it once, which operator planning records, see {@link SourceReadPlan#getSharedHead()}. Null
     * when the source is no set operation or its head serves no shared cursor.
     */
    public static @Nullable LogicalPlan sharedHead(LogicalPlan source) {
        final LogicalPlan head = LogicalPlans.leadingBranch(source);
        return head != source && supportsSharedCursors(head) == Capability.YES ? head : null;
    }

    /**
     * The table the factory the join step joins to its master reports, see {@link #tableToken}: the factory under the
     * filter the step steals from its input, or the factory of its input.
     */
    public static TableToken slaveTableToken(JoinInput step) {
        return step.getAlgorithm() == JoinInput.Algorithm.TEMPORAL_STOLEN_FILTER
                ? stolenFilterLeafTableToken(PlanToFactoryRules.temporalStolenFilter(step.getInput())) : tableToken(step.getInput());
    }

    /**
     * Whether the factory of the plan's own operator, without the copy its consumer may read, see
     * {@link LogicalPlan#getOutputCopy()}, serves shared cursors.
     */
    public static Capability supportsSharedCursorsWithoutCopy(LogicalPlan plan) {
        return operatorSharedCursors(plan, null);
    }

    /**
     * Whether the factory of the plan serves the time frames that parallel WINDOW and HORIZON JOINs read from its page
     * frames, see {@link RecordCursorFactory#supportsConcurrentTimeFrameCursor()}: its time frames, unless a window join
     * pads them with empty values, which only its records hold.
     */
    public static Capability supportsConcurrentTimeFrameCursor(LogicalPlan plan) {
        return supportsTimeFrameCursor(plan, null, true);
    }

    /**
     * Whether the factory serves time-frame cursors: a forward table scan over page frames with random access, a
     * designated timestamp and no filter, or a factory that passes such a scan through.
     */
    public static Capability supportsTimeFrameCursor(LogicalPlan plan) {
        return supportsTimeFrameCursor(plan, null, false);
    }

    /**
     * The table the factory reports, see {@link RecordCursorFactory#getTableToken()}: the table of a scan whose
     * factory reads the table's page frames, which the operators that keep the scan's cursor, or read its page
     * frames, report on; null for any other factory, a copy among them. Every access path and operator choice it reads
     * is planned.
     */
    public static TableToken tableToken(LogicalPlan plan) {
        if (plan.getOutputCopy() != null) {
            return null;
        }
        return switch (plan) {
            case ScanPlan scan -> scanTableToken(scan);
            case FilterPlan filter -> {
                final ScanPlan scan = PlanToFactoryRules.fusedScan(filter);
                yield scan != null ? scanTableToken(scan) : filteredTableToken(filter.getAlgorithm(), tableToken(filter.getChild()));
            }
            case ProjectPlan project -> switch (PlanToFactoryRules.projectionFactory(project)) {
                case WINDOW, VIRTUAL -> null;
                case WINDOW_JOIN -> windowJoinTableToken((WindowJoinPlan) project.getChild());
                case SELECTION -> isPassThroughProjection(project) ? tableToken(project.getChild()) : null;
            };
            case SortPlan sort ->
                    sort.getAlgorithm() == SortPlan.Algorithm.INPUT_ORDER ? tableToken(sort.getChild()) : null;
            case LimitPlan limit -> {
                if (LogicalPlans.hasSortUnderStableProjects(limit.getChild())) {
                    yield sortedLimitTableToken(limit.getChild(), limit);
                }
                yield limit.getApplication() == LimitPlan.Application.INPUT ? tableToken(limit.getChild()) : null;
            }
            case JoinPlan join -> masterTableToken(join, join.getOrderedInputs().size());
            case WindowJoinPlan windowJoin -> windowJoinTableToken(windowJoin);
            case LatestByPlan latest -> {
                final ScanPlan scan = LogicalPlans.latestByScan(latest);
                yield scan != null ? scanTableToken(scan) : null;
            }
            case AggregatePlan _, DistinctPlan _, DomainReadPlan _, FillPlan _, FunctionSourcePlan _, GuardedReadPlan _,
                 HorizonJoinPlan _, SampleByPlan _, SetOperationPlan _, SharedReadPlan _, SourceReadPlan _,
                 WindowPlan _ -> null;
        };
    }

    /**
     * The index of the designated timestamp in the metadata of the factory, -1 for none, or {@link #UNKNOWN_TIMESTAMP}.
     */
    public static int timestampIndex(LogicalPlan plan) {
        return timestamp(plan, null, false);
    }

    /**
     * The order the input of the sort emits the sort's first key in, as the plan proves it, see {@link #orderOf}, when
     * that key is the input's designated timestamp and keeps its NULLs where the type sorts them, see
     * {@link SortPlan#getNullPlacement}; {@link ScanDirection#OTHER} for any other key. Adds to {@code proof} the steps
     * a proof relies on.
     */
    public static ScanDirection timestampKeyOrder(SortPlan sort, OrderProof proof) {
        if (sort.getNullPlacement(0) != null) {
            return ScanDirection.OTHER;
        }
        final LogicalPlan input = sort.getChild();
        final int keyIndex = input.getOutput().getColumnIndexById(sort.getColumnIds().getQuick(0));
        return keyIndex == timestampIndex(input) ? orderOf(input, keyIndex, proof) : ScanDirection.OTHER;
    }

    /**
     * The input whose designated timestamp the factory designates as its own, when it designates one: input 0 of
     * an operator that keeps its input's, the master of a join or a window join, the left branch of a set operation;
     * -1 when it designates none, or a column of its own, like a sort key, a grouping key or a sampled timestamp.
     * Answers for the input the timestamp would come from while {@link #timestampIndex} is still unknown.
     */
    public static int timestampSource(LogicalPlan plan) {
        return timestamp(plan, null, true);
    }

    /**
     * Adds to {@code proof} the steps of the joins the direction the plan reports comes through, see
     * {@link #scanDirection(LogicalPlan, OrderProof)}: down the ordered inputs, see {@link #orderedInput}, and the master of
     * each join, while the plan reports a direction.
     */
    private static void addDirectionSteps(LogicalPlan plan, OrderProof proof) {
        while (plan != null && ordered(scanDirection(plan)) != ScanDirection.OTHER) {
            if (plan instanceof JoinPlan join) {
                proof.addSteps(join, join.getOrderedInputs().size());
                plan = join.getOrderedInputs().getQuick(0).getInput();
            } else {
                plan = orderedInput(plan);
            }
        }
    }

    private static int aggregate(AggregatePlan aggregate) {
        final Capability isKeyed = Capability.of(aggregate.getGroupingExpressions().size() > 0 && !aggregate.hasGroupingSets());
        final HorizonJoinPlan horizon = PlanToFactoryRules.horizonRead(aggregate);
        if (horizon != null) {
            return computed(isKeyed, ScanDirection.FORWARD);
        }
        final PlanToFactoryRules.AggregateFactory factory = aggregate.getFactory();
        if (factory == null) {
            return properties(Capability.UNKNOWN, Capability.NO, Capability.NO, Capability.NO, ScanDirection.UNKNOWN);
        }
        if (factory == PlanToFactoryRules.AggregateFactory.POSTING_DISTINCT || factory == PlanToFactoryRules.AggregateFactory.COUNT) {
            return computed(Capability.NO, ScanDirection.FORWARD);
        }
        if (factory == PlanToFactoryRules.AggregateFactory.TIMESTAMP_ENDPOINT) {
            return computed(Capability.YES, ScanDirection.FORWARD);
        }
        if (isStream(aggregate)) {
            return computed(Capability.NO, aggregate.isStreamBackward() ? ScanDirection.BACKWARD : ScanDirection.FORWARD);
        }
        final int input = derive(aggregate.getChild(), null);
        final ScanDirection direction = switch (aggregate.getAlgorithm()) {
            case PARALLEL -> direction(input);
            case PARALLEL_STOLEN_FILTER -> stolenFilterDirection(aggregate.getChild(), input);
            case HASH_JOIN -> ScanDirection.OTHER;
            case VECTORISED, SERIAL -> ScanDirection.FORWARD;
            case null -> ScanDirection.UNKNOWN;
        };
        return computed(isKeyed, direction);
    }

    /**
     * Whether the GROUP BY serves shared cursors: the vectorised one always does; the serial and the parallel one only
     * when other consumers read the aggregate, see {@link AggregatePlan#hasSharedConsumers()}; the one over grouping
     * sets and a stream GROUP BY never do.
     */
    private static Capability aggregateSharedCursors(AggregatePlan aggregate) {
        final PlanToFactoryRules.AggregateFactory factory = aggregate.getFactory();
        if (factory == null) {
            return Capability.UNKNOWN;
        }
        if (factory != PlanToFactoryRules.AggregateFactory.GROUP_BY || aggregate.hasGroupingSets()
                || isStream(aggregate)) {
            return Capability.NO;
        }
        return switch (aggregate.getAlgorithm()) {
            case HASH_JOIN -> Capability.NO;
            case VECTORISED -> Capability.YES;
            case PARALLEL, PARALLEL_STOLEN_FILTER, SERIAL -> Capability.of(aggregate.hasSharedConsumers());
            case null -> Capability.UNKNOWN;
        };
    }

    /**
     * Count, timestamp endpoint and posting-index factories designate no timestamp, nor does the vectorised GROUP BY;
     * before order planning records the algorithm, a single key over page frames may still pick the vectorised one. A
     * stream GROUP BY designates its TIMESTAMP key where its consumer requests the rows in key order and it delivers
     * that order, see {@link #streamTimestampIndex}.
     */
    private static int aggregateTimestampIndex(AggregatePlan aggregate) {
        if (isStream(aggregate)) {
            return streamTimestampIndex(aggregate);
        }
        final int timestampIndex = aggregate.getOutput().getTimestampIndex();
        if (timestampIndex < 0) {
            return -1;
        }
        final PlanToFactoryRules.AggregateFactory factory = aggregate.getFactory();
        if (factory == null) {
            return PlanToFactoryRules.horizonRead(aggregate) != null ? timestampIndex : UNKNOWN_TIMESTAMP;
        }
        if (factory == PlanToFactoryRules.AggregateFactory.HORIZON) {
            return timestampIndex;
        }
        if (factory != PlanToFactoryRules.AggregateFactory.GROUP_BY) {
            return -1;
        }
        if (aggregate.getAlgorithm() == null && aggregate.getGroupingExpressions().size() == 1 && !aggregate.hasGroupingSets()
                && capability(derive(aggregate.getChild(), null), PAGE_FRAMES) != Capability.NO) {
            return UNKNOWN_TIMESTAMP;
        }
        return aggregate.getAlgorithm() == AggregatePlan.Algorithm.VECTORISED ? -1 : timestampIndex;
    }

    private static Capability and(Capability left, Capability right) {
        if (left == Capability.NO || right == Capability.NO) {
            return Capability.NO;
        }
        return left == Capability.YES && right == Capability.YES ? Capability.YES : Capability.UNKNOWN;
    }

    /**
     * The input whose rows bound the rows of the plan, see {@link #rowBoundScan}; null when none does.
     */
    private static LogicalPlan boundingInput(LogicalPlan plan) {
        return switch (plan) {
            case FilterPlan filter -> filter.getChild();
            case GuardedReadPlan read -> read.getOpen();
            case ProjectPlan project -> project.getChild();
            case AggregatePlan aggregate ->
                    aggregate.getGroupingExpressions().size() > 0 && !aggregate.hasGroupingSets() ? aggregate.getChild() : null;
            case DistinctPlan distinct -> distinct.getChild();
            case SortPlan sort -> sort.getChild();
            case WindowPlan window -> window.getChild();
            case ReadPlan read -> read.getTarget();
            case LimitPlan limit -> limit.getChild();
            case FillPlan _, FunctionSourcePlan _, HorizonJoinPlan _, JoinPlan _, LatestByPlan _, SampleByPlan _,
                 ScanPlan _, SetOperationPlan _, WindowJoinPlan _ -> null;
        };
    }

    private static Capability capability(int properties, int shift) {
        return switch (properties >>> shift & 3) {
            case 0 -> Capability.NO;
            case 1 -> Capability.YES;
            default -> Capability.UNKNOWN;
        };
    }

    private static Capability choose(Capability condition, Capability whenYes, Capability whenNo) {
        return switch (condition) {
            case YES -> whenYes;
            case NO -> whenNo;
            case UNKNOWN -> whenYes == whenNo ? whenYes : Capability.UNKNOWN;
        };
    }

    private static ScanDirection choose(Capability condition, ScanDirection whenYes, ScanDirection whenNo) {
        return switch (condition) {
            case YES -> whenYes;
            case NO -> whenNo;
            case UNKNOWN -> whenYes == whenNo ? whenYes : ScanDirection.UNKNOWN;
        };
    }

    private static int chooseTimestamp(Capability condition, int whenYes, int whenNo) {
        return switch (condition) {
            case YES -> whenYes;
            case NO -> whenNo;
            case UNKNOWN -> whenYes == whenNo ? whenYes : UNKNOWN_TIMESTAMP;
        };
    }

    /**
     * A factory that computes its rows, the way aggregates and LATEST BY do: no page frames, LIMIT or order advice.
     */
    private static int computed(Capability isRandomAccess, ScanDirection direction) {
        return properties(isRandomAccess, Capability.NO, Capability.NO, Capability.NO, direction);
    }

    /**
     * A copy of rows with the properties {@code input}: random access as its kind gives, in the order and with the
     * designated timestamp of its input, and nothing else a factory may offer.
     */
    private static int copied(RowCopy copy, int input) {
        return computed(Capability.of(copy.isRandomAccess()), direction(input));
    }

    /**
     * A covering index scan in place of an index scan that emits rows in {@code indexDirection}: it emits them so too
     * where its read is reversible, see {@link ScanPlan#isCoveringReadReversible}. Any other emits them forward, unless
     * its backup, the index scan that it keeps when a key may be NULL, does not.
     */
    private static int covering(ScanPlan scan, ScanDirection indexDirection) {
        final boolean hasBackup = scan.hasCoveringBackup();
        final ScanDirection direction = scan.isCoveringReadReversible() || indexDirection == ScanDirection.FORWARD ? indexDirection
                : hasBackup ? ScanDirection.OTHER : ScanDirection.FORWARD;
        final BoundExpression residual = scan.getResidual();
        if (residual == null) {
            return properties(Capability.NO, Capability.of(!hasBackup), Capability.NO, Capability.NO, direction);
        }
        final Capability isParallel = residualParallel(scan);
        return properties(isParallel, Capability.NO, and(isParallel, Capability.of(scan.getCoveredFilterLimit() != null)),
                Capability.NO, direction);
    }

    private static int derive(LogicalPlan plan, @Nullable LimitPlan sortedLimit) {
        if (sortedLimit == null && plan.isPhysicalFrozen()) {
            final int cached = plan.getCachedDerivedProperties();
            if (cached != LogicalPlan.UNSET_DERIVED_PROPERTIES) {
                if (ParanoiaState.PLAN_PARANOIA_MODE && cached != deriveUncached(plan, null)) {
                    throw new AssertionError("cached derived properties mismatch on " + plan.getClass().getSimpleName());
                }
                return cached;
            }
            final int derived = deriveUncached(plan, null);
            plan.setCachedDerivedProperties(derived);
            return derived;
        }
        return deriveUncached(plan, sortedLimit);
    }

    private static int deriveUncached(LogicalPlan plan, @Nullable LimitPlan sortedLimit) {
        final RowCopy copy = plan.getOutputCopy();
        return copy != null ? copied(copy, operator(plan, sortedLimit)) : operator(plan, sortedLimit);
    }

    private static ScanDirection direction(int properties) {
        return switch (properties >>> DIRECTION & 3) {
            case 0 -> ScanDirection.FORWARD;
            case 1 -> ScanDirection.BACKWARD;
            case 2 -> ScanDirection.OTHER;
            default -> ScanDirection.UNKNOWN;
        };
    }

    /**
     * Both DISTINCT factories emit the rows in the order of their input; only the time-series one serves random access,
     * see {@link DistinctPlan.Algorithm}.
     */
    private static int distinct(DistinctPlan distinct, int input) {
        return switch (distinct.getAlgorithm()) {
            case TIME_SERIES -> computed(Capability.YES, direction(input));
            case HASH -> computed(Capability.NO, direction(input));
            case null -> unknown(ScanDirection.UNKNOWN);
        };
    }

    /**
     * A domain read through a shared cursor of the producer's GROUP BY serves random access, scans forward and hides
     * the base chain; one that builds the producer's plan again reads it through a selection, which keeps the
     * producer's properties.
     */
    private static int domainRead(DomainReadPlan read) {
        return switch (read.getAlgorithm()) {
            case SHARED -> computed(Capability.YES, ScanDirection.FORWARD);
            case REGENERATED -> derive(read.getProducer(), null);
            case null -> unknown(ScanDirection.UNKNOWN);
        };
    }

    private static int filter(FilterPlan filter) {
        final ScanPlan scan = PlanToFactoryRules.fusedScan(filter);
        if (scan != null) {
            return scan(scan);
        }
        return filtered(filter.getAlgorithm(), derive(filter.getChild(), null), filter.getLimitCount() != null);
    }

    /**
     * The filter codegen builds over its input as {@code algorithm}, which operator planning records, says: none for a
     * constant it folds to true, the empty factory for one it folds to false, a gate for a runtime constant, else the
     * parallel filter, which absorbs a LIMIT it is given, or the serial one.
     */
    private static int filtered(@Nullable FilterPlan.Algorithm algorithm, int input, boolean hasLimit) {
        return switch (algorithm) {
            case FOLDED_TRUE -> input;
            case FOLDED_FALSE -> EMPTY;
            case GATE -> with(input, ORDER_ADVICE, Capability.NO);
            case PARALLEL ->
                    properties(Capability.YES, Capability.NO, Capability.of(hasLimit), Capability.NO, direction(input));
            case SERIAL, WINDOW_KEEP_FLAG ->
                    properties(capability(input, RANDOM_ACCESS), Capability.NO, Capability.NO, Capability.NO, direction(input));
            case null -> unknown(ScanDirection.UNKNOWN);
        };
    }

    /**
     * The table the filter codegen builds over an input that reports {@code input} reports, see {@link #filtered}: the
     * input's for a constant it folds to true, for the gate of a runtime constant and for the parallel filter, which
     * keep the input's cursor or read its page frames; none for a constant it folds to false and for the serial filter.
     */
    private static TableToken filteredTableToken(@Nullable FilterPlan.Algorithm algorithm, TableToken input) {
        return algorithm == FilterPlan.Algorithm.FOLDED_TRUE || algorithm == FilterPlan.Algorithm.GATE
                || algorithm != null && algorithm.isParallel() ? input : null;
    }

    /**
     * The timestamp index of a factory that designates input 0's timestamp, or, when {@code isSource}, that input:
     * -1 when the index says it designates none.
     */
    private static int forwarded(int timestampIndex, boolean isSource) {
        return !isSource ? timestampIndex : timestampIndex == -1 ? -1 : 0;
    }

    /**
     * The factory that reads the filtered or the open factory of an execution, which have what both have.
     */
    private static int guardedRead(GuardedReadPlan read) {
        final int filtered = derive(read.getFiltered(), null);
        final int open = derive(read.getOpen(), null);
        final ScanDirection direction = direction(open);
        return properties(and(capability(filtered, RANDOM_ACCESS), capability(open, RANDOM_ACCESS)),
                and(capability(filtered, PAGE_FRAMES), capability(open, PAGE_FRAMES)), Capability.NO, Capability.NO,
                direction(filtered) == direction ? direction
                        : direction == ScanDirection.UNKNOWN || direction(filtered) == ScanDirection.UNKNOWN ? ScanDirection.UNKNOWN : ScanDirection.OTHER);
    }

    /**
     * Whether {@code limit} counts its rows by a bind variable, without a hi, and a LIMIT that counts them by the same
     * bind variable, without a hi, lies along the inputs that bound the rows of the plan, see {@link #rowBoundScan}.
     */
    private static boolean hasRuntimeLimit(LogicalPlan plan, LimitPlan limit) {
        if (limit.getHi() != null || !(limit.getLo() instanceof BindVariableExpression variable)) {
            return false;
        }
        for (LogicalPlan node = plan; node != null; node = boundingInput(node)) {
            if (node instanceof LimitPlan other && other.getHi() == null && other.getLo() instanceof BindVariableExpression otherVariable
                    && Chars.equals(variable.getName(), otherVariable.getName())) {
                return true;
            }
        }
        return false;
    }

    private static Capability isLightLatestBy(LatestByPlan latest) {
        return latest.getAlgorithm() == null ? Capability.UNKNOWN : Capability.of(latest.ordersWinnersByKey());
    }

    /**
     * Whether the generator builds no factory for a LIMIT over no sort: YES when the input applies it, NO when a
     * LIMIT operator runs, UNKNOWN before planning.
     */
    private static Capability isLimitPassedThrough(LimitPlan limit) {
        final LimitPlan.Application application = limit.getApplication();
        return application == null ? Capability.UNKNOWN : Capability.of(application == LimitPlan.Application.INPUT);
    }

    private static boolean isJoinKnownEmpty(JoinPlan join) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        for (int i = steps.size() - 1; i > 0; i--) {
            final JoinInput step = steps.getQuick(i);
            if (!step.getJoinType().isBarrier() && isKnownEmpty(step.getInput())) {
                return true;
            }
            if (step.getJoinType().isMasterNulling()) {
                return false;
            }
        }
        return isKnownEmpty(steps.getQuick(0).getInput());
    }

    /**
     * True when the input of a markout horizon sort, see {@link SortPlan#isMarkoutHorizon}, delivers the horizon order:
     * the step the {@code markout_horizon} hint names, see {@link JoinInput#getMarkoutTimestampColumnId}, is the last
     * step of the join under the projections that compute the sort's key and runs the markout join, see
     * {@link JoinInput.Algorithm#MARKOUT}. Any other algorithm emits the rows in no more than the order of the master.
     * Adds to {@code proof}, when true, the steps of the join.
     */
    private static boolean isMarkoutHorizonDelivered(SortPlan sort, OrderProof proof) {
        if (!sort.isMarkoutHorizon() || !(LogicalPlans.skipProjects(sort.getChild()) instanceof JoinPlan join)) {
            return false;
        }
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final JoinInput last = ordered.getQuick(ordered.size() - 1);
        if (last.getMarkoutTimestampColumnId() < 0 || last.getAlgorithm() != JoinInput.Algorithm.MARKOUT) {
            return false;
        }
        proof.addSteps(join, ordered.size());
        return true;
    }

    /**
     * Whether the factory of the plan, which passes on the rows of its ordered input, see {@link #isRowPassedThrough},
     * has random access wherever that input has: any such plan but a computed projection with a function without
     * random access, see {@link #projectionRandomAccess}.
     */
    private static boolean isRandomAccessPassedThrough(LogicalPlan plan) {
        return isRowPassedThrough(plan) && !(plan instanceof ProjectPlan project
                && PlanToFactoryRules.projectionFactory(project) == PlanToFactoryRules.ProjectionFactory.VIRTUAL
                && projectionRandomAccess(project) != Capability.YES);
    }

    private static boolean isRuntimeLimit(LimitPlan limit) {
        return !(limit.getLo() instanceof ConstantExpression) || limit.getHi() != null && !(limit.getHi() instanceof ConstantExpression);
    }

    /**
     * Whether the generator builds no factory for the sort, or for the LIMIT over it: YES when the input delivers the
     * order and applies the LIMIT, NO when a sort or LIMIT operator runs, UNKNOWN before planning.
     */
    private static Capability isSortPassedThrough(SortPlan sort, @Nullable LimitPlan sortedLimit) {
        final SortPlan.Algorithm algorithm = sort.getAlgorithm();
        if (algorithm == null || sortedLimit != null && sortedLimit.getApplication() == null) {
            return Capability.UNKNOWN;
        }
        return Capability.of(sortedLimit == null ? algorithm.isInputOrder()
                : sortedLimit.getApplication() == LimitPlan.Application.INPUT && algorithm == SortPlan.Algorithm.INPUT_ORDER);
    }

    /**
     * Whether the LIMIT returns the first or the last rows of its input, up to its count, and skips none: one count,
     * which execution may know alone, or constant bounds of which one is zero, see {@link LimitBounds#isWithoutOffset}.
     */
    private static boolean isWithoutOffset(LimitPlan limit) {
        if (isRuntimeLimit(limit)) {
            return limit.getHi() == null;
        }
        final long hi = limitHi(limit);
        return LimitBounds.isWithoutOffset(limitLo(limit, hi), hi);
    }

    /**
     * Folds the steps of the join, returning the properties of its factory.
     */
    private static int join(JoinPlan join, int inputCount) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        int properties = derive(ordered.getQuick(0).getInput(), null);
        for (int i = 1; i < inputCount; i++) {
            final JoinInput step = ordered.getQuick(i);
            if (step.getMasterCopy() != null) {
                properties = copied(step.getMasterCopy(), properties);
            }
            final JoinKind joinType = step.getJoinType();
            final Capability isFollowingAdvice = capability(properties, ORDER_ADVICE);
            final ScanDirection direction = direction(properties);
            if (joinType.isRelational()) {
                final Capability isMarkout = markout(step);
                final boolean isMasterNullExtended = joinType.isMasterNulling();
                final boolean isMasterOrderLost = step.isMasterOrderLost();
                final boolean isKeyed = step.isKeyed();
                final Capability isJoinFollowingAdvice = isMasterOrderLost ? Capability.NO : isKeyed ? (isMasterNullExtended ? Capability.NO : isFollowingAdvice)
                                                                                             : isMasterNullExtended ? capability(derive(step.getInput(), null), ORDER_ADVICE) : isFollowingAdvice;
                properties = joined(choose(isMarkout, Capability.YES, isJoinFollowingAdvice),
                        choose(isMarkout, direction, isKeyed && isMasterNullExtended || isMasterOrderLost ? ScanDirection.OTHER : direction));
            } else {
                properties = joined(isFollowingAdvice, direction);
            }
            if (step.getAlgorithm() == null) {
                return unknown(ScanDirection.UNKNOWN);
            }
            if (step.getFilterAlgorithm() != null) {
                properties = filtered(step.getFilterAlgorithm(), properties, false);
            }
        }
        return properties;
    }

    /**
     * Folds the steps of the join, returning the index of the designated timestamp of its factory.
     */
    private static int joinTimestamp(JoinPlan join, int inputCount) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        int timestampIndex = timestamp(ordered.getQuick(0).getInput(), null, false);
        for (int i = 1; i < inputCount; i++) {
            final JoinInput step = ordered.getQuick(i);
            final JoinKind joinType = step.getJoinType();
            if (joinType.isRelational()) {
                timestampIndex = chooseTimestamp(markout(step), -1, LogicalPlans.isMasterTimestampKept(join, i) ? timestampIndex : -1);
            } else if (joinType.isMasterNulling()) {
                timestampIndex = -1;
            }
            if (timestampIndex >= 0 && join.isNarrowed()) {
                // the step may leave the column out, or others before it
                timestampIndex = step.getOutput().getColumnIndexById(ordered.getQuick(i - 1).getOutput().getColumnId(timestampIndex));
            }
        }
        return timestampIndex;
    }

    /**
     * A join step, which emits in the order of its master and supports neither random access nor page frames.
     */
    private static int joined(Capability isFollowingAdvice, ScanDirection direction) {
        return properties(Capability.NO, Capability.NO, Capability.NO, isFollowingAdvice, direction);
    }

    /**
     * The direction a scan that reads the rows of several keys from the index emits them in: that of its frames when it
     * merges the keys of each in the same direction, as the batch engine does backward too.
     */
    private static ScanDirection keyListDirection(ScanPlan scan) {
        return scan.getIndexOrder().isTableOrder() && scan.getScanDirection() == scan.getIndexDirection()
                ? ScanDirection.of(scan.getScanDirection()) : ScanDirection.OTHER;
    }

    private static int latestBy(LatestByPlan latest) {
        final ScanPlan scan = LogicalPlans.latestByScan(latest);
        if (scan != null) {
            if (latest.isInputOrderPreserved()
                    && scan.getAccessPath() == ScanPlan.AccessPath.LATEST_BY_VALUES
                    && scan.getIndexRead() == ScanPlan.IndexRead.COVERING) {
                return computed(Capability.NO, ScanDirection.FORWARD);
            }
            return scan(scan);
        }
        final int properties = derive(PlanToFactoryRules.latestByBase(latest), null);
        if (latest.getAlgorithm() == LatestByPlan.Algorithm.MATERIALIZED) {
            // reads its input again for the latest rows, in the input's order
            return computed(capability(properties, RANDOM_ACCESS), direction(properties));
        }
        if (latest.getAlgorithm() == LatestByPlan.Algorithm.COPY) {
            // copies each row in a single pass and emits the winners in the input's order without random access
            return computed(Capability.NO, direction(properties));
        }
        return computed(isLightLatestBy(latest), ScanDirection.FORWARD);
    }

    /**
     * A LIMIT over a factory with the given properties.
     */
    private static int limited(int input) {
        return properties(capability(input, RANDOM_ACCESS), Capability.NO, Capability.YES, Capability.NO, direction(input));
    }

    /**
     * The most rows a LIMIT returns, see {@link LimitBounds#rowCount}; -1 where only execution knows a bound
     * or a bound is NULL after {@link LimitBounds#loOf}.
     */
    private static long limitCount(LimitPlan limit) {
        if (isRuntimeLimit(limit)) {
            return -1;
        }
        final long hi = limitHi(limit);
        final long lo = limitLo(limit, hi);
        return lo == Numbers.LONG_NULL || hi == Numbers.LONG_NULL ? -1 : LimitBounds.rowCount(lo, hi);
    }

    /**
     * The hi bound of a LIMIT of constant bounds as {@link LimitBounds.Values#of} reads it: 0 for {@code LIMIT n}.
     */
    private static long limitHi(LimitPlan limit) {
        return limit.getHi() == null ? 0 : LogicalPlans.limitValue((ConstantExpression) limit.getHi());
    }

    /**
     * The lo bound of a LIMIT of constant bounds as {@link LimitBounds.Values#of} reads it, see {@link LimitBounds#loOf}.
     */
    private static long limitLo(LimitPlan limit, long hi) {
        final long lo = LogicalPlans.limitValue((ConstantExpression) limit.getLo());
        return limit.getHi() == null ? lo : LimitBounds.loOf(lo, hi);
    }

    /**
     * Whether the join step runs the markout join, UNKNOWN before operator planning records its algorithm.
     */
    private static Capability markout(JoinInput step) {
        return step.getAlgorithm() == null ? Capability.UNKNOWN : Capability.of(step.getAlgorithm() == JoinInput.Algorithm.MARKOUT);
    }

    /**
     * Whether the first {@code inputCount} ordered inputs of the join emit their rows in the order of the join's master,
     * see {@link #masterOrder(JoinInput)}.
     */
    private static Capability masterOrder(JoinPlan join, int inputCount) {
        Capability isKept = Capability.YES;
        for (int i = 1; i < inputCount; i++) {
            isKept = and(isKept, masterOrder(join.getOrderedInputs().getQuick(i)));
        }
        return isKept;
    }

    /**
     * Whether the step emits its rows in the order of its master, with the master's values: any step that neither
     * NULL-extends its master nor may emit its rows in another order, see {@link JoinInput#isMasterOrderLost}, except a
     * markout join, which emits them by the master's timestamp plus each offset. A SPLICE or key-less RIGHT or FULL step
     * still reports the direction of its timestamp, see {@link #join}, but the rows it NULL-extends break the order of
     * every master column.
     */
    private static Capability masterOrder(JoinInput step) {
        if (step.getAlgorithm() == null) {
            return Capability.UNKNOWN;
        }
        return Capability.of(step.getAlgorithm() != JoinInput.Algorithm.MARKOUT && !step.getJoinType().isMasterNulling() && !step.isMasterOrderLost());
    }

    private static int pageFrames(ScanPlan scan) {
        final ScanDirection direction = ScanDirection.of(scan.getScanDirection());
        return properties(Capability.of(scan.isRandomAccess()), Capability.YES, Capability.NO,
                Capability.of(PlanToFactoryRules.isPageFrameAdviceFollowed(scan)), direction);
    }

    /**
     * Whether a filter runs in parallel, as operator planning records it.
     */
    private static Capability parallel(@Nullable FilterPlan.Algorithm algorithm) {
        return algorithm == null ? Capability.UNKNOWN : Capability.of(algorithm.isParallel());
    }

    private static int project(ProjectPlan project, @Nullable LimitPlan sortedLimit) {
        return switch (PlanToFactoryRules.projectionFactory(project)) {
            case WINDOW -> window((WindowPlan) project.getChild());
            case WINDOW_JOIN -> windowJoin((WindowJoinPlan) project.getChild());
            case VIRTUAL -> {
                final int properties = derive(project.getChild(), sortedLimit);
                yield with(with(properties, RANDOM_ACCESS, and(capability(properties, RANDOM_ACCESS), projectionRandomAccess(project))),
                        PAGE_FRAMES, Capability.NO);
            }
            case SELECTION -> derive(project.getChild(), sortedLimit);
        };
    }

    /**
     * Whether the functions of a computed projection support random access: none is random or reads a function
     * without random access.
     */
    public static Capability projectionRandomAccess(ProjectPlan project) {
        final ObjList<BoundExpression> expressions = project.getExpressions();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if ((expressions.getQuick(i).getFunctionFlags() & (BoundExpression.RANDOM | BoundExpression.NO_RANDOM_ACCESS)) != 0) {
                return Capability.NO;
            }
        }
        return Capability.YES;
    }

    /**
     * A declaring projection designates the column it declares, the input's timestamp only when that column is it.
     */
    private static int projectionTimestamp(ProjectPlan project, @Nullable LimitPlan sortedLimit, boolean isSource) {
        final LogicalPlan input = project.getChild();
        final WindowJoinPlan windowJoin = PlanToFactoryRules.generatedWindowJoin(project);
        if (windowJoin != null) {
            final int masterIndex = timestamp(windowJoin.getMaster(), null, false);
            return forwarded(masterIndex == UNKNOWN_TIMESTAMP ? UNKNOWN_TIMESTAMP
                    : PlanToFactoryRules.windowJoinProjectionTimestampIndex(project, windowJoin.getOutput(), masterIndex), isSource);
        }
        if (isSource && project.hasTimestampDeclaration()) {
            final OutputSchema inputOutput = input.getOutput();
            return project.getExpressions().getQuick(project.getOutput().getTimestampIndex()) instanceof ColumnExpression declared
                    && declared.isDirectReference() && inputOutput.getTimestampIndex() >= 0 && declared.getColumnId() == inputOutput.getTimestampColumnId() ? 0 : -1;
        }
        final int inputIndex = timestamp(input, sortedLimit, false);
        return forwarded(inputIndex == UNKNOWN_TIMESTAMP ? UNKNOWN_TIMESTAMP : LogicalPlans.projectedTimestampIndex(project, inputIndex), isSource);
    }

    /**
     * The walk of {@link #deliveredKeys} for {@code keys} in the columns of {@code plan}, once down the plans that pass on the
     * order of their input.
     */
    private static int provedKeys(LogicalPlan plan, OrderKeys keys, OrderProof proof, int depth) {
        final LogicalPlan root = plan;
        // the keys of a sort on the way that keeps the order of its input, and the steps that these rely on
        int sorted = 0;
        int mark = proof.mark();
        int sharedReadHops = 0;
        while (keys.isOpen()) {
            final LogicalPlan input;
            keys.begin();
            switch (plan) {
                case ScanPlan scan -> {
                    if (sharedReadHops > 0 && !StorageOrderProof.isAccessPathDecided(scan)) {
                        return longer(sorted, keys.end(false), mark, proof);
                    }
                    if (StorageOrderProof.isAccessPathDecided(scan)) {
                        keys.pin(scan.getResidual(), scan);
                    }
                    keys.moveToTable(scan);
                    // the filters between the root and the scan pin the keys they compare for equality
                    return longer(sorted, scannedKeys(StorageOrderProof.orderBase(root) == scan ? root : scan, scan, keys, scanDirection(scan)), mark, proof);
                }
                case FunctionSourcePlan source -> {
                    final ScanDirection direction = ordered(source.getScanDirection());
                    if (source.getRecordName() == null && source.getOrderedColumnIndex() >= 0 && direction != ScanDirection.OTHER
                            && source.getSourceColumnIndexes().getQuick(keys.first()) == source.getOrderedColumnIndex()) {
                        keys.next(keys.first(), direction == ScanDirection.BACKWARD ? SortDirection.DESCENDING : SortDirection.ASCENDING);
                    }
                    return longer(sorted, keys.end(false), mark, proof);
                }
                case AggregatePlan aggregate -> {
                    if (isStream(aggregate)) {
                        final int key = aggregate.getStreamKeyIndex();
                        assert aggregate.getOutput().getColumnType(key) == aggregate.getGroupingExpressions().getQuick(key).getDataType();
                        keys.next(key, aggregate.isStreamBackward() ? SortDirection.DESCENDING : SortDirection.ASCENDING);
                    }
                    return longer(sorted, keys.end(false), mark, proof);
                }
                case SortPlan sort -> {
                    input = sort.getChild();
                    final int count = sortedKeys(sort, keys);
                    if (sort.getAlgorithm() == null || !sort.getAlgorithm().isInputOrder() || Math.abs(count) == keys.size()) {
                        return longer(sorted, count, mark, proof);
                    }
                    if (Math.abs(count) > Math.abs(sorted)) {
                        sorted = count;
                        mark = proof.mark();
                    }
                    keys.move(sort.getOutput(), input.getOutput(), false);
                }
                case GuardedReadPlan read -> {
                    final OrderKeys filtered = OrderKeys.scratch(depth + 1);
                    filtered.copyOf(keys);
                    final int openCount = provedKeys(read.getOpen(), keys, proof, depth + 1);
                    final int filteredCount = provedKeys(read.getFiltered(), filtered, proof, depth + 1);
                    final int count = Math.min(Math.abs(openCount), Math.abs(filteredCount));
                    return longer(sorted, openCount < 0 == filteredCount < 0 ? openCount < 0 ? -count : count : 0, mark, proof);
                }
                case SetOperationPlan operation when operation.getOperation() == SetOperationKind.UNION_ALL -> {
                    if (operation.isMerged()) {
                        keys.next(operation.getOutput().getColumnIndexById(operation.getRequestedOrderColumnId()), operation.getRequestedOrderDirection());
                    }
                    return longer(sorted, keys.end(false), mark, proof);
                }
                case LatestByPlan latest when PlanToFactoryRules.latestByScan(latest) != null -> {
                    // the latest row of each key comes in the order of the leading stored key alone: the timestamp; the LATEST
                    // ON and the filter under it pass on the scan's columns
                    final ScanPlan scan = PlanToFactoryRules.latestByScan(latest);
                    keys.move(latest.getOutput(), scan.getOutput(), false);
                    keys.moveToTable(scan);
                    final int first = scan.getStorageOrder().getKeyCount() > 0 ? scan.getStorageOrder().getColumnIndex(0) : -1;
                    keys.moveFirst(first, first);
                    return longer(sorted, scannedKeys(scan, scan, keys, scanDirection(latest)), mark, proof);
                }
                case SampleByPlan sample -> {
                    input = sample.getChild();
                    if (sample.getFrom() != null || sample.getTo() != null) {
                        keys.disablePinning();
                    }
                    keys.moveFirst(sample.getOutput().getTimestampIndex(), sample.isTimestampRequired()
                            ? timestampIndex(input) : input.getOutput().getColumnIndexById(sample.getTimestampColumnId()));
                }
                case FillPlan fill -> {
                    input = fill.getChild();
                    final int bucket = fill.getOutput().getColumnIndexById(fill.getTimestampColumnId());
                    if (fill.getAlgorithm() == FillPlan.Algorithm.SORTED) {
                        keys.next(bucket, SortDirection.ASCENDING);
                        return longer(sorted, keys.end(false), mark, proof);
                    }
                    if (fill.getFrom() != null || fill.getTo() != null) {
                        keys.disablePinning();
                    }
                    keys.moveFirst(bucket, input.getOutput().getColumnIndexById(fill.getTimestampColumnId()));
                }
                case ProjectPlan project -> {
                    input = project.getChild();
                    keys.moveThrough(project);
                }
                case DistinctPlan _, FilterPlan _, HorizonJoinPlan _, JoinPlan _, LatestByPlan _, LimitPlan _,
                     SetOperationPlan _, WindowJoinPlan _, WindowPlan _ -> {
                    input = orderedInput(plan);
                    if (input == null) {
                        return longer(sorted, keys.end(false), mark, proof);
                    }
                    if (plan instanceof JoinPlan join) {
                        proof.addSteps(join, join.getOrderedInputs().size());
                    }
                    keys.move(plan.getOutput(), input.getOutput(), plan instanceof SetOperationPlan);
                    if (plan instanceof FilterPlan filter) {
                        keys.pin(filter.getPredicate(), input);
                    }
                }
                case SharedReadPlan read -> {
                    if (++sharedReadHops > 64) {
                        return longer(sorted, keys.end(false), mark, proof);
                    }
                    input = read.getTarget();
                    keys.moveRead(read);
                }
                case DomainReadPlan _, SourceReadPlan _ -> {
                    return longer(sorted, keys.end(false), mark, proof);
                }
            }
            plan = input;
        }
        keys.begin();
        return longer(sorted, keys.end(false), mark, proof);
    }

    private static int properties(
            Capability isRandomAccess,
            Capability isPageFrameSupported,
            Capability isLimitImplemented,
            Capability isFollowingAdvice,
            ScanDirection direction
    ) {
        return isRandomAccess.ordinal() << RANDOM_ACCESS | isPageFrameSupported.ordinal() << PAGE_FRAMES
                | isLimitImplemented.ordinal() << LIMIT | isFollowingAdvice.ordinal() << ORDER_ADVICE
                | direction.ordinal() << DIRECTION;
    }

    private static Capability residualParallel(ScanPlan scan) {
        return parallel(scan.getResidualAlgorithm());
    }

    /**
     * Whether operator planning made the GROUP BY a stream GROUP BY, see {@link AggregatePlan#getStreamKeyIndex()}.
     */
    private static boolean isStream(AggregatePlan aggregate) {
        return aggregate.getAlgorithm() != null && aggregate.getStreamKeyIndex() >= 0;
    }

    private static int operator(LogicalPlan plan, @Nullable LimitPlan sortedLimit) {
        return switch (plan) {
            case ScanPlan scan -> scan(scan);
            case FunctionSourcePlan source -> source.getRecordName() != null
                    ? computed(Capability.of(source.isRandomAccess()), ScanDirection.FORWARD)
                    : properties(Capability.of(source.isRandomAccess()), Capability.of(source.isPageFrameSupported()), Capability.NO,
                    Capability.NO, source.getScanDirection());
            case FilterPlan filter -> filter(filter);
            case GuardedReadPlan read -> guardedRead(read);
            case ProjectPlan project -> project(project, sortedLimit);
            case SortPlan sort -> sortedLimit == null ? sort(sort) : sortedLimit(sort, sortedLimit);
            case LimitPlan limit -> LogicalPlans.hasSortUnderStableProjects(limit.getChild())
                    ? derive(limit.getChild(), limit) : limited(derive(limit.getChild(), null));
            case DistinctPlan distinct -> distinct(distinct, derive(distinct.getChild(), null));
            case AggregatePlan aggregate -> aggregate(aggregate);
            case DomainReadPlan read -> domainRead(read);
            case SharedReadPlan _ -> computed(Capability.YES, ScanDirection.FORWARD);
            case SourceReadPlan read -> sourceRead(read);
            case SampleByPlan sample -> computed(sampleByRandomAccess(sample), ScanDirection.FORWARD);
            case FillPlan _ -> computed(Capability.NO, ScanDirection.FORWARD);
            case LatestByPlan latest -> latestBy(latest);
            case WindowPlan window -> window(window);
            case JoinPlan join -> join(join, join.getOrderedInputs().size());
            case WindowJoinPlan windowJoin -> windowJoin(windowJoin);
            case SetOperationPlan operation -> setOperation(operation);
            case HorizonJoinPlan horizon -> computed(Capability.NO, scanDirection(horizon.getMaster()));
        };
    }

    private static Capability operatorSharedCursors(LogicalPlan plan, @Nullable LimitPlan sortedLimit) {
        return switch (plan) {
            case AggregatePlan aggregate -> aggregateSharedCursors(aggregate);
            case DomainReadPlan read -> switch (read.getAlgorithm()) {
                case SHARED -> Capability.NO;
                case REGENERATED -> aggregateSharedCursors(read.getProducer());
                case null -> Capability.UNKNOWN;
            };
            case SharedReadPlan _ -> Capability.NO;
            case SourceReadPlan read -> switch (read.getAlgorithm()) {
                case SHARED -> Capability.NO;
                case REGENERATED -> supportsSharedCursors(read.getSource().getInput(), null);
                case null -> Capability.UNKNOWN;
            };
            case FilterPlan filter -> PlanToFactoryRules.isFusedFilter(filter) ? Capability.NO
                    : wrapped(filter.getAlgorithm(), supportsSharedCursors(filter.getChild(), null));
            case ProjectPlan project ->
                    PlanToFactoryRules.projectionFactory(project) != PlanToFactoryRules.ProjectionFactory.SELECTION
                            ? Capability.NO : supportsSharedCursors(project.getChild(), sortedLimit);
            case SortPlan sort -> {
                final Capability isPassedThrough = isSortPassedThrough(sort, sortedLimit);
                yield isPassedThrough == Capability.YES ? supportsSharedCursors(sort.getChild(), null) : isPassedThrough;
            }
            case LimitPlan limit -> {
                if (LogicalPlans.hasSortUnderStableProjects(limit.getChild())) {
                    yield supportsSharedCursors(limit.getChild(), limit);
                }
                final Capability isPassedThrough = isLimitPassedThrough(limit);
                yield isPassedThrough == Capability.YES ? supportsSharedCursors(limit.getChild(), null) : isPassedThrough;
            }
            case JoinPlan join -> join.getOrderedInputs().size() == 1
                    ? supportsSharedCursors(join.getOrderedInputs().getQuick(0).getInput(), null) : Capability.NO;
            case DistinctPlan _, FillPlan _, FunctionSourcePlan _, GuardedReadPlan _, HorizonJoinPlan _, LatestByPlan _,
                 SampleByPlan _, ScanPlan _, SetOperationPlan _, WindowJoinPlan _, WindowPlan _ -> Capability.NO;
        };
    }

    private static Capability or(Capability left, Capability right) {
        if (left == Capability.YES || right == Capability.YES) {
            return Capability.YES;
        }
        return left == Capability.NO && right == Capability.NO ? Capability.NO : Capability.UNKNOWN;
    }

    /**
     * The direction when the rows follow one, else {@link ScanDirection#OTHER}.
     */
    private static ScanDirection ordered(ScanDirection direction) {
        return direction == ScanDirection.FORWARD || direction == ScanDirection.BACKWARD ? direction : ScanDirection.OTHER;
    }

    /**
     * Only the interpolating SAMPLE BY factory supports random access.
     */
    private static Capability sampleByRandomAccess(SampleByPlan sample) {
        return sample.getAlgorithm() == null ? Capability.UNKNOWN : Capability.of(sample.getAlgorithm() == SampleByPlan.Algorithm.INTERPOLATE);
    }

    /**
     * The factory codegen builds for the access path the scan records, under the residual filter it records.
     */
    private static int scan(ScanPlan scan) {
        final ScanPlan.AccessPath accessPath = scan.getAccessPath();
        if (accessPath == null) {
            return unknown(ScanDirection.of(scan.getScanDirection()));
        }
        final BoundExpression residual = scan.getResidual();
        final boolean isLiveView = scan.getTableToken().isLiveView();
        final int properties = switch (accessPath) {
            case EMPTY, UPDATE_STUB -> EMPTY;
            case PAGE_FRAMES -> {
                final int frames = scan.isLastRowsRead() ? with(pageFrames(scan), PAGE_FRAMES, Capability.NO) : pageFrames(scan);
                yield residual == null || isLiveView ? frames
                        : filtered(scan.getResidualAlgorithm(), frames, scan.getFilterLimit() != null);
            }
            case SORTED_SYMBOL_INDEX ->
                    properties(Capability.YES, Capability.NO, Capability.NO, Capability.YES, ScanDirection.FORWARD);
            case SYMBOL_INDEX -> symbolIndex(scan);
            case EXCLUDED_SYMBOL_INDEX ->
                    properties(Capability.YES, Capability.NO, Capability.NO, Capability.of(scan.isRequestedOrderDelivered()),
                            keyListDirection(scan));
            case SYMBOL_SUBQUERY ->
                    properties(Capability.YES, Capability.NO, Capability.NO, Capability.NO, ScanDirection.of(scan.getScanDirection()));
            case SYMBOL_PATTERN -> symbolPattern(scan);
            case POSTING_DISTINCT -> computed(Capability.NO, ScanDirection.FORWARD);
            case LATEST_BY_VALUE, LATEST_BY_VALUES -> scan.getIndexRead() == ScanPlan.IndexRead.COVERING
                    ? computed(Capability.NO, accessPath == ScanPlan.AccessPath.LATEST_BY_VALUE ? ScanDirection.FORWARD : ScanDirection.OTHER)
                    : computed(Capability.YES, ScanDirection.FORWARD);
            case LATEST_BY_SUBQUERY, LATEST_BY_ALL_INDEXED, LATEST_BY_STATIC_SYMBOL, LATEST_BY_SYMBOLS, LATEST_BY_ALL ->
                    computed(Capability.YES, ScanDirection.FORWARD);
        };
        return isLiveView && residual != null ? filtered(scan.getResidualAlgorithm(), properties, scan.getFilterLimit() != null) : properties;
    }

    /**
     * The table the factory of the scan reports, see {@link #tableToken}: the factory of its access path under the
     * residual filter it records, of which a covering index scan and a pattern scan that filters serially report
     * none; neither does the live-view wrapper nor the stub a client-side UPDATE reads.
     */
    private static TableToken scanTableToken(ScanPlan scan) {
        final TableToken table = scan.getTableToken();
        if (scan.isSequencedUpdate() || table.isLiveView() && !scan.isUpdate()) {
            return null;
        }
        return switch (scan.getAccessPath()) {
            case PAGE_FRAMES ->
                    scan.getResidual() == null ? table : filteredTableToken(scan.getResidualAlgorithm(), table);
            case SORTED_SYMBOL_INDEX, EXCLUDED_SYMBOL_INDEX, SYMBOL_SUBQUERY, LATEST_BY_SUBQUERY, LATEST_BY_ALL_INDEXED,
                 LATEST_BY_STATIC_SYMBOL, LATEST_BY_SYMBOLS, LATEST_BY_ALL -> table;
            case SYMBOL_INDEX -> scan.getIndexRead() == ScanPlan.IndexRead.COVERING ? null : table;
            case LATEST_BY_VALUE, LATEST_BY_VALUES ->
                    scan.getKeySubquery() == null && scan.getIndexRead() == ScanPlan.IndexRead.COVERING ? null : table;
            case SYMBOL_PATTERN ->
                    scan.getResidualAlgorithm() != null && scan.getResidualAlgorithm().isParallel() ? table : null;
            case EMPTY, UPDATE_STUB, POSTING_DISTINCT -> null;
            case null -> throw new IllegalStateException("scan access path is not planned");
        };
    }

    /**
     * Whether a page-frame scan serves time frames: it reads whole frames forward with random access, designates a
     * timestamp and carries no residual, or one the generator folds to true.
     */
    private static Capability scanTimeFrame(ScanPlan scan) {
        if (scan.getAccessPath() == null) {
            return Capability.UNKNOWN;
        }
        if (scan.getAccessPath() != ScanPlan.AccessPath.PAGE_FRAMES || scan.isLastRowsRead()) {
            return Capability.NO;
        }
        final Capability timeFrame = supportsPageFrameTimeFrameCursor(scan, scan.isRandomAccess());
        return scan.getResidual() == null ? timeFrame : wrapped(scan.getResidualAlgorithm(), timeFrame);
    }

    /**
     * The designated timestamp of the scan's factory: the scan's own, unless its access path drops it. A scan whose
     * access path is undecided keeps it, as access path planning drops it only for a consumer that does not require it.
     */
    private static int scanTimestampIndex(ScanPlan scan) {
        return scan.getAccessPath() != null && scan.isTimestampDropped() ? -1 : scan.getOutput().getTimestampIndex();
    }

    /**
     * How many of the leading {@code keys}, columns of its table, the scan delivers as it reads the table in {@code read},
     * see {@link StorageOrderProof#storedKeys}.
     */
    private static int scannedKeys(LogicalPlan top, ScanPlan scan, OrderKeys keys, ScanDirection read) {
        final ScanDirection order = ordered(read);
        if (order == ScanDirection.OTHER || !StorageOrderProof.keepsStoredOrder(scan)) {
            keys.begin();
            return keys.end(false);
        }
        return StorageOrderProof.storedKeys(top, scan, keys, order == ScanDirection.BACKWARD);
    }

    private static int setOperation(SetOperationPlan operation) {
        final int left = derive(operation.getLeft(), null);
        final int union = computed(Capability.NO, ScanDirection.FORWARD);
        return switch (operation.getOperation()) {
            case UNION_ALL ->
                    operation.isMerged() ? properties(Capability.NO, Capability.NO, Capability.NO, Capability.YES,
                            ScanDirection.of(operation.getRequestedOrderDirection())) : union;
            case UNION -> union;
            default -> computed(capability(left, RANDOM_ACCESS), direction(left));
        };
    }

    private static int sort(SortPlan sort) {
        return switch (sort.getAlgorithm()) {
            case INPUT_ORDER, TIMESTAMP_DECLARATION -> derive(sort.getChild(), null);
            case null -> unknown(ScanDirection.UNKNOWN);
            default -> sorted(sort, Capability.NO);
        };
    }

    private static int sorted(SortPlan sort, Capability isLimitImplemented) {
        return properties(Capability.YES, Capability.NO, isLimitImplemented, Capability.NO, sortedDirection(sort));
    }

    /**
     * How many of the leading {@code keys}, columns of its output, the sort delivers by its own, up to the first one that
     * moves its NULLs from where the type sorts them, see {@link SortPlan#getNullPlacement}. A key of the sort that a filter
     * above pins to one value ties all surviving rows, so the sort's following keys still order them.
     */
    private static int sortedKeys(SortPlan sort, OrderKeys keys) {
        final OutputSchema input = sort.getChild().getOutput();
        for (int i = 0, n = sort.getColumnIds().size(); i < n; i++) {
            final int column = input.getColumnIndexById(sort.getColumnIds().getQuick(i));
            if (sort.getNullPlacement(i) != null) {
                if (!keys.isPinned(column)) {
                    break;
                }
                continue;
            }
            if (!keys.next(column, sort.getDirections().getQuick(i)) && !keys.isPinned(column)) {
                break;
            }
        }
        return keys.end(false);
    }

    /**
     * The direction the sort emits its first key in: none when the key moves its NULLs from where the type sorts them,
     * see {@link SortPlan#getNullPlacement}, as the NULLs then break the key's order.
     */
    private static ScanDirection sortedDirection(SortPlan sort) {
        return sort.getNullPlacement(0) == null ? ScanDirection.of(sort.getDirections().getQuick(0)) : ScanDirection.OTHER;
    }

    /**
     * The larger count of delivered keys, {@code count} of the plan at hand or {@code sorted} of a sort above it, which relies
     * on the steps of {@code proof} before {@code mark} alone.
     */
    private static int longer(int sorted, int count, int mark, OrderProof proof) {
        return proof.holds(Math.abs(count) > Math.abs(sorted), mark) ? count : sorted;
    }

    /**
     * A sort under the LIMIT over it: the input applies the LIMIT to its own order or to the sort, a LIMIT operator
     * reads the input's order or the full sort, or the sort keeps only the rows the LIMIT selects.
     */
    private static int sortedLimit(SortPlan sort, LimitPlan limit) {
        final int input = derive(sort.getChild(), null);
        final boolean isInputOrder = sort.getAlgorithm() != null && sort.getAlgorithm().isInputOrder();
        return switch (limit.getApplication()) {
            case INPUT -> isInputOrder ? input : sorted(sort, Capability.NO);
            case OPERATOR, MASTER_SUFFIX -> isInputOrder ? limited(input) : sorted(sort, Capability.YES);
            case SORT -> sorted(sort, Capability.YES);
            case null -> unknown(ScanDirection.UNKNOWN);
        };
    }

    /**
     * The table the sorted LIMIT over the sort under {@code plan}, read through stable projections, reports: the
     * input's when the input delivers the order and applies the LIMIT, so no sort runs, and the parallel top-K's, which
     * reports the table of the page frames it reads unless it builds a projection over itself other than one that only
     * declares the timestamp the top-K designates; none for a sort.
     */
    private static TableToken sortedLimitTableToken(LogicalPlan plan, LimitPlan limit) {
        if (plan instanceof ProjectPlan project) {
            final TableToken input = sortedLimitTableToken(project.getChild(), limit);
            return isPassThroughProjection(project) ? input : null;
        }
        final SortPlan sort = (SortPlan) plan;
        return switch (sort.getAlgorithm()) {
            case PARALLEL_TOP_K, PARALLEL_FILTERED_TOP_K -> {
                final ProjectPlan projection = PlanToFactoryRules.parallelTopKProjection(sort);
                if (projection != null && !LogicalPlans.isTimestampDeclarationOnly(projection)) {
                    yield null;
                }
                final LogicalPlan source = PlanToFactoryRules.parallelTopKSource(sort);
                yield sort.getAlgorithm() == SortPlan.Algorithm.PARALLEL_TOP_K ? tableToken(source)
                        : stolenFilterLeafTableToken(PlanToFactoryRules.stolenFilter(source));
            }
            case INPUT_ORDER ->
                    limit.getApplication() == LimitPlan.Application.INPUT ? tableToken(sort.getChild()) : null;
            case null, default -> null;
        };
    }

    /**
     * A source read through a shared cursor has the random access of the factory it reads, the source's or that of a
     * copy of the source's rows, see {@link RowCopy#SHARED}, and scans forward, as a cursor that names no order does.
     * One that builds the source's plan again reads it through a selection, which keeps the source's properties, those
     * of the copy its consumer reads included.
     */
    private static int sourceRead(SourceReadPlan read) {
        return switch (read.getAlgorithm()) {
            case SHARED -> computed(supportsRandomAccess(read.getSource().getInput()), ScanDirection.FORWARD);
            case REGENERATED -> derive(read.getSource().getInput(), null);
            case null -> unknown(ScanDirection.UNKNOWN);
        };
    }

    /**
     * The direction of the factory under the filter a parallel GROUP BY or window join steals from the plan: the
     * frames of a self-filtering pattern scan, else the direction of {@code properties}, the properties of the plan.
     */
    private static ScanDirection stolenFilterDirection(LogicalPlan plan, int properties) {
        LogicalPlan filtered = plan;
        while (true) {
            if (filtered instanceof ProjectPlan project && !LogicalPlans.isComputedProjection(project)) {
                filtered = project.getChild();
            } else if (filtered instanceof FilterPlan filter && !(filter.getChild() instanceof ScanPlan)
                    && filter.getAlgorithm() == FilterPlan.Algorithm.FOLDED_TRUE) {
                filtered = filter.getChild();
            } else {
                break;
            }
        }
        if (filtered instanceof FilterPlan filter && filter.getChild() instanceof ScanPlan scan
                && scan.getAccessPath() == ScanPlan.AccessPath.SYMBOL_PATTERN && scan.getIndexRead() != ScanPlan.IndexRead.COVERING) {
            return ScanDirection.of(scan.getScanDirection());
        }
        return direction(properties);
    }

    /**
     * The table the factory under the filter a parallel consumer steals reports: the factory of a non-fused filter's
     * input, or the factory of a fused filter's access path without its residual, which the consumer applies.
     */
    private static TableToken stolenFilterLeafTableToken(FilterPlan filter) {
        final ScanPlan scan = PlanToFactoryRules.fusedScan(filter);
        if (scan == null) {
            return tableToken(filter.getChild());
        }
        final ScanPlan.AccessPath accessPath = scan.getAccessPath();
        if (accessPath != ScanPlan.AccessPath.PAGE_FRAMES && accessPath != ScanPlan.AccessPath.SYMBOL_PATTERN) {
            return scanTableToken(scan);
        }
        return scan.getTableToken().isLiveView() && !scan.isUpdate() ? null : scan.getTableToken();
    }

    /**
     * Whether the rows of the plan, as its consumer reads them, come from a stream GROUP BY, see {@link #streamRead}:
     * a copy with row ids holds them instead, and so does a copy that only replays them for a read that passes no
     * copy, {@link StreamRead#UNCOPIED_REWIND}.
     */
    private static Capability streamInput(LogicalPlan plan, StreamRead read) {
        final RowCopy copy = plan.getOutputCopy();
        return copy != null && (copy.isRandomAccess() || read == StreamRead.UNCOPIED_REWIND) ? Capability.NO : streamRead(plan, read);
    }

    /**
     * Whether the rows of the plan's own operator come from a stream GROUP BY through operators without random access:
     * for a rewind, through the inputs a rewind reads again, see {@link PlanToFactoryRules#isRewoundInput}; for
     * {@link StreamRead#RANDOM_ACCESS}, through the inputs whose random access an operator has, see
     * {@link #randomAccessInput}; both through the copies {@link #streamInput} passes.
     */
    private static Capability streamRead(LogicalPlan plan, StreamRead read) {
        final Capability isRandomAccess = supportsRandomAccessWithoutCopy(plan);
        if (isRandomAccess != Capability.NO) {
            return isRandomAccess == Capability.YES ? Capability.NO : Capability.UNKNOWN;
        }
        return switch (plan) {
            case AggregatePlan aggregate when isStream(aggregate) -> Capability.YES;
            case ReadPlan targetRead -> switch (targetRead.getAlgorithm()) {
                case SHARED -> Capability.NO;
                case REGENERATED -> streamInput(targetRead.getTarget(), read);
                case null -> Capability.UNKNOWN;
            };
            case FunctionSourcePlan _, ScanPlan _ -> Capability.NO;
            case AggregatePlan _, DistinctPlan _, FillPlan _, FilterPlan _, GuardedReadPlan _, HorizonJoinPlan _,
                 JoinPlan _, LatestByPlan _, LimitPlan _, ProjectPlan _, SampleByPlan _, SetOperationPlan _, SortPlan _,
                 WindowJoinPlan _, WindowPlan _ -> {
                if (read == StreamRead.RANDOM_ACCESS) {
                    final LogicalPlan input = randomAccessInput(plan);
                    yield input != null ? streamInput(input, read) : Capability.NO;
                }
                Capability isStreamRead = Capability.NO;
                for (int i = 0, n = PlanToFactoryRules.accessedInputCount(plan); i < n; i++) {
                    if (PlanToFactoryRules.isRewoundInput(plan, i)) {
                        isStreamRead = or(isStreamRead, streamInput(PlanToFactoryRules.accessedInput(plan, i), read));
                    }
                }
                yield isStreamRead;
            }
        };
    }

    /**
     * The TIMESTAMP key of the stream GROUP BY as its designated timestamp where it is the SAMPLE BY bucket, whose rows
     * a SAMPLE BY emits in bucket order, or where the consumer requests the rows ordered by it in the direction the
     * GROUP BY emits them; -1 otherwise. Whether a GROUP BY designates a timestamp then depends on the order its
     * consumer needs, not on whether it streams, so INSERT ... SELECT and CREATE TABLE AS see the schema of a hash
     * GROUP BY under a sort.
     */
    private static int streamTimestampIndex(AggregatePlan aggregate) {
        final int keyIndex = aggregate.getStreamKeyIndex();
        final OutputSchema output = aggregate.getOutput();
        if (!ColumnType.isTimestamp(output.getColumnType(keyIndex))) {
            return -1;
        }
        final SortDirection direction = aggregate.getRequestedDirection();
        return keyIndex == aggregate.getBucketKeyIndex() || aggregate.getRequestedOrderColumnId() == output.getColumnId(keyIndex)
                && (direction == SortDirection.DESCENDING) == aggregate.isStreamBackward() ? keyIndex : -1;
    }

    private static Capability supportsLongTopK(LogicalPlan plan, @Nullable LimitPlan sortedLimit, int columnIndex) {
        if (columnIndex < 0 || columnIndex >= plan.getOutput().getColumnCount()) {
            return Capability.UNKNOWN;
        }
        if (plan.getOutputCopy() != null) {
            return Capability.NO;
        }
        return switch (plan) {
            case ReadPlan read -> switch (read.getAlgorithm()) {
                case SHARED -> Capability.NO;
                case REGENERATED -> supportsLongTopK(read.getTarget(), null,
                        read.getTarget().getOutput().getColumnIndexById(read.getTargetColumnIds().getQuick(columnIndex)));
                case null -> Capability.UNKNOWN;
            };
            case AggregatePlan aggregate -> {
                final PlanToFactoryRules.AggregateFactory factory = aggregate.getFactory();
                if (factory == null) {
                    yield Capability.UNKNOWN;
                }
                if (factory != PlanToFactoryRules.AggregateFactory.GROUP_BY
                        || aggregate.getAlgorithm() == AggregatePlan.Algorithm.HASH_JOIN
                        || aggregate.getGroupingExpressions().size() == 0 || aggregate.hasGroupingSets() || isStream(aggregate)) {
                    yield Capability.NO;
                }
                final int type = aggregate.getOutput().getColumnType(columnIndex);
                yield Capability.of(type == ColumnType.LONG || ColumnType.isTimestamp(type));
            }
            case ProjectPlan project -> {
                final LogicalPlan input = project.getChild();
                if (PlanToFactoryRules.generatedWindow(project) != null) {
                    yield Capability.NO;
                }
                final WindowJoinPlan windowJoin = PlanToFactoryRules.generatedWindowJoin(project);
                if (windowJoin != null) {
                    yield windowJoinLongTopK(windowJoin, windowJoin.getOutput().getColumnIndexById(((ColumnExpression) project.getExpressions().getQuick(columnIndex)).getColumnId()));
                }
                if (!(project.getExpressions().getQuick(columnIndex) instanceof ColumnExpression column)) {
                    yield Capability.NO;
                }
                final int index = input.getOutput().getColumnIndexById(column.getColumnId());
                if (index < 0) {
                    yield Capability.NO;
                }
                if (!LogicalPlans.isComputedProjection(project)) {
                    yield supportsLongTopK(input, sortedLimit, index);
                }
                final int type = input.getOutput().getColumnType(index);
                if (type != ColumnType.LONG && !ColumnType.isTimestamp(type)
                        || project.hasUpdateConversions() && LogicalPlans.isUpdateCast(type, project.getUpdateTargetTypes().getQuick(columnIndex))) {
                    yield Capability.NO;
                }
                yield and(capability(project(project, sortedLimit), RANDOM_ACCESS),
                        supportsLongTopK(input, sortedLimit, index));
            }
            case FilterPlan filter -> PlanToFactoryRules.isFusedFilter(filter) ? Capability.NO
                    : filter.getAlgorithm() == FilterPlan.Algorithm.FOLDED_TRUE ? supportsLongTopK(filter.getChild(), null, columnIndex)
                      : wrapped(filter.getAlgorithm(), Capability.NO);
            case SortPlan sort -> {
                final Capability isPassedThrough = isSortPassedThrough(sort, sortedLimit);
                yield isPassedThrough == Capability.YES ? supportsLongTopK(sort.getChild(), null, columnIndex) : isPassedThrough;
            }
            case LimitPlan limit -> LogicalPlans.hasSortUnderStableProjects(limit.getChild())
                    ? supportsLongTopK(limit.getChild(), limit, columnIndex) : Capability.NO;
            case WindowJoinPlan windowJoin -> windowJoinLongTopK(windowJoin, columnIndex);
            case DistinctPlan _, FillPlan _, FunctionSourcePlan _, GuardedReadPlan _, HorizonJoinPlan _, JoinPlan _,
                 LatestByPlan _, SampleByPlan _, ScanPlan _, SetOperationPlan _, WindowPlan _ -> Capability.NO;
        };
    }

    private static Capability supportsSharedCursors(LogicalPlan plan, @Nullable LimitPlan sortedLimit) {
        final RowCopy copy = plan.getOutputCopy();
        return copy != null ? Capability.of(copy.isShared()) : operatorSharedCursors(plan, sortedLimit);
    }

    private static Capability supportsTimeFrameCursor(LogicalPlan plan, @Nullable LimitPlan sortedLimit, boolean isConcurrent) {
        if (plan.getOutputCopy() != null) {
            return Capability.NO;
        }
        return switch (plan) {
            case ScanPlan scan -> scanTimeFrame(scan);
            case FilterPlan filter ->
                    PlanToFactoryRules.fusedScan(filter) instanceof ScanPlan scan ? scanTimeFrame(scan)
                            : wrapped(filter.getAlgorithm(), supportsTimeFrameCursor(filter.getChild(), null, isConcurrent));
            case ProjectPlan project -> switch (PlanToFactoryRules.projectionFactory(project)) {
                case WINDOW, VIRTUAL -> Capability.NO;
                case WINDOW_JOIN -> windowJoinTimeFrame((WindowJoinPlan) project.getChild(), isConcurrent);
                case SELECTION -> supportsTimeFrameCursor(project.getChild(), sortedLimit, isConcurrent);
            };
            case SortPlan sort -> {
                final Capability isPassedThrough = isSortPassedThrough(sort, sortedLimit);
                yield isPassedThrough == Capability.YES ? supportsTimeFrameCursor(sort.getChild(), null, isConcurrent) : isPassedThrough;
            }
            case LimitPlan limit -> {
                if (LogicalPlans.hasSortUnderStableProjects(limit.getChild())) {
                    yield supportsTimeFrameCursor(limit.getChild(), limit, isConcurrent);
                }
                final Capability isPassedThrough = isLimitPassedThrough(limit);
                yield isPassedThrough == Capability.YES ? supportsTimeFrameCursor(limit.getChild(), null, isConcurrent) : isPassedThrough;
            }
            case JoinPlan join -> join.getOrderedInputs().size() == 1
                    ? supportsTimeFrameCursor(join.getOrderedInputs().getQuick(0).getInput(), null, isConcurrent) : Capability.NO;
            case WindowJoinPlan windowJoin -> windowJoinTimeFrame(windowJoin, isConcurrent);
            case SourceReadPlan read -> switch (read.getAlgorithm()) {
                case SHARED -> Capability.NO;
                case REGENERATED -> supportsTimeFrameCursor(read.getSource().getInput(), null, isConcurrent);
                case null -> Capability.UNKNOWN;
            };
            case AggregatePlan _, DistinctPlan _, DomainReadPlan _, FillPlan _, FunctionSourcePlan _, GuardedReadPlan _,
                 HorizonJoinPlan _, LatestByPlan _, SampleByPlan _, SetOperationPlan _, SharedReadPlan _,
                 WindowPlan _ -> Capability.NO;
        };
    }

    /**
     * The index scan: the factory of one key offers random access unless the scan suppresses it, see
     * {@link ScanPlan#isRandomAccess}, and the factory of several keys always offers it.
     */
    private static int symbolIndex(ScanPlan scan) {
        final boolean isSingleKey = scan.getIndexKeys().size() == 1;
        final ScanDirection direction = isSingleKey ? ScanDirection.of(scan.getScanDirection()) : keyListDirection(scan);
        if (scan.getIndexRead() == ScanPlan.IndexRead.COVERING) {
            return covering(scan, direction);
        }
        return properties(Capability.of(!isSingleKey || scan.isRandomAccess()), Capability.NO, Capability.NO, Capability.of(scan.isRequestedOrderDelivered()), direction);
    }

    /**
     * The adaptive pattern scan: its index route emits rows in the order of its key list read, a parallel filter
     * applies the residual within it unless a covering route reads frames, and a filter above it applies the residual
     * otherwise.
     */
    private static int symbolPattern(ScanPlan scan) {
        final ScanDirection direction = keyListDirection(scan);
        final boolean isCovering = scan.getIndexRead() == ScanPlan.IndexRead.COVERING;
        final Capability isParallel = residualParallel(scan);
        return properties(choose(isParallel, Capability.YES, Capability.of(!isCovering)), Capability.NO,
                and(isParallel, Capability.of(isCovering && scan.getCoveredFilterLimit() != null)), Capability.NO, direction);
    }

    /**
     * The designated timestamp of the factory, see {@link #timestampIndex}, or the input it comes from when
     * {@code isSource}, see {@link #timestampSource}. A sort designates its own first key, also when its input already
     * delivers that order and it builds nothing.
     */
    private static int timestamp(LogicalPlan plan, @Nullable LimitPlan sortedLimit, boolean isSource) {
        if (sortedLimit == null && !isSource && plan.isPhysicalFrozen()) {
            final int cached = plan.getCachedTimestampIndex();
            if (cached != LogicalPlan.UNSET_TIMESTAMP_INDEX) {
                if (ParanoiaState.PLAN_PARANOIA_MODE && cached != timestampUncached(plan, null, false)) {
                    throw new AssertionError("cached timestamp index mismatch on " + plan.getClass().getSimpleName());
                }
                return cached;
            }
            final int timestampIndex = timestampUncached(plan, null, false);
            plan.setCachedTimestampIndex(timestampIndex);
            return timestampIndex;
        }
        return timestampUncached(plan, sortedLimit, isSource);
    }

    private static int timestampUncached(LogicalPlan plan, @Nullable LimitPlan sortedLimit, boolean isSource) {
        return switch (plan) {
            case ProjectPlan project -> projectionTimestamp(project, sortedLimit, isSource);
            case LimitPlan limit ->
                    forwarded(timestamp(limit.getChild(), LogicalPlans.hasSortUnderStableProjects(limit.getChild()) ? limit : null,
                            false), isSource);
            case SortPlan sort -> isSource ? -1 : switch (sort.getAlgorithm()) {
                case INPUT_ORDER -> timestamp(sort.getChild(), null, false);
                case null -> UNKNOWN_TIMESTAMP;
                default -> sort.getOutput().getTimestampIndex();
            };
            case FilterPlan filter -> {
                final ScanPlan scan = PlanToFactoryRules.fusedScan(filter);
                if (scan == null) {
                    yield forwarded(timestamp(filter.getChild(), null, false), isSource);
                }
                yield forwarded(scanTimestampIndex(scan), isSource);
            }
            case GuardedReadPlan read -> {
                final int openIndex = timestamp(read.getOpen(), null, false);
                final int filteredIndex = timestamp(read.getFiltered(), null, false);
                yield forwarded(openIndex == filteredIndex ? openIndex
                        : openIndex == UNKNOWN_TIMESTAMP || filteredIndex == UNKNOWN_TIMESTAMP ? UNKNOWN_TIMESTAMP : -1, isSource);
            }
            case LatestByPlan latest -> {
                final ScanPlan scan = PlanToFactoryRules.latestByScan(latest);
                if (scan != null) {
                    yield forwarded(scanTimestampIndex(scan), isSource);
                }
                yield forwarded(chooseTimestamp(isLightLatestBy(latest), -1, timestamp(PlanToFactoryRules.latestByBase(latest), null, false)),
                        isSource);
            }
            case SetOperationPlan operation -> {
                if (operation.getOperation() == SetOperationKind.UNION_ALL) {
                    yield forwarded(operation.isMerged() ? operation.getOutput().getColumnIndexById(operation.getRequestedOrderColumnId()) : -1, isSource);
                }
                yield operation.getOperation().isUnion() || operation.isCastRequired() ? -1
                        : forwarded(timestamp(operation.getLeft(), null, false), isSource);
            }
            case WindowPlan window -> forwarded(timestamp(window.getChild(), null, false), isSource);
            case WindowJoinPlan windowJoin -> forwarded(timestamp(windowJoin.getMaster(), null, false), isSource);
            case JoinPlan join -> forwarded(joinTimestamp(join, join.getOrderedInputs().size()), isSource);
            case AggregatePlan aggregate -> isSource ? -1 : aggregateTimestampIndex(aggregate);
            case ReadPlan _ -> -1;
            case ScanPlan scan -> isSource ? -1 : scanTimestampIndex(scan);
            case DistinctPlan distinct -> forwarded(timestamp(distinct.getChild(), null, false), isSource);
            case FillPlan fill -> forwarded(fill.derivedTimestampIndex(), isSource);
            case HorizonJoinPlan horizon -> forwarded(timestamp(horizon.getMaster(), null, false), isSource);
            case SampleByPlan _, FunctionSourcePlan _ -> isSource ? -1 : plan.getOutput().getTimestampIndex();
        };
    }

    private static int unknown(ScanDirection direction) {
        return properties(Capability.UNKNOWN, Capability.UNKNOWN, Capability.UNKNOWN, Capability.UNKNOWN, direction);
    }

    private static int window(WindowPlan window) {
        final int input = derive(window.getChild(), null);
        return properties(windowRandomAccess(window), Capability.NO, Capability.NO, capability(input, ORDER_ADVICE), direction(input));
    }

    /**
     * Folds the steps of the window join: a step whose filter is constant false null-extends its master, keeping the
     * master's properties, and any other step is a serial or parallel window join, of which only the serial one follows
     * the master's advice and exposes its base chain. The page frames of the master pass through only when every step
     * pads with NULL, see {@link WindowJoinPlan#getNullExtension()}.
     */
    private static int windowJoin(WindowJoinPlan windowJoin) {
        if (windowJoin.isEmpty()) {
            return EMPTY;
        }
        final int master = derive(windowJoin.getMaster(), null);
        int properties = master;
        final ObjList<WindowJoinStep> steps = windowJoin.getSteps();
        for (int i = 0, n = steps.size(); i < n; i++) {
            final WindowJoinStep step = steps.getQuick(i);
            if (step.getNullExtension() == WindowJoinStep.NullExtension.NONE) {
                final WindowJoinStep.Algorithm algorithm = step.getAlgorithm();
                final Capability isSerial = algorithm == null ? Capability.UNKNOWN : Capability.of(algorithm == WindowJoinStep.Algorithm.SERIAL);
                final ScanDirection direction = algorithm != null && algorithm.isFilterStolen()
                        ? stolenFilterDirection(windowJoin.getMaster(), master) : direction(properties);
                properties = properties(Capability.NO, Capability.NO, Capability.NO, and(isSerial, capability(properties, ORDER_ADVICE)), direction);
            }
        }
        return windowJoin.getNullExtension() == WindowJoinStep.NullExtension.NULL_PADDING ? properties : with(properties, PAGE_FRAMES, Capability.NO);
    }

    /**
     * Whether the cursor of the window join serves a long top-K over the column at {@code columnIndex} of its
     * output: only a null-extended master does, as the master would.
     */
    private static Capability windowJoinLongTopK(WindowJoinPlan windowJoin, int columnIndex) {
        final LogicalPlan master = windowJoin.getMaster();
        return windowJoin.getNullExtension() != WindowJoinStep.NullExtension.NONE && columnIndex < master.getOutput().getColumnCount()
                ? supportsLongTopK(master, null, columnIndex) : Capability.NO;
    }

    /**
     * The table the window join factory reports: its master's when every step joins in parallel, reading the page
     * frames of the master, or of the factory under the master's filter the first step steals; none when a step
     * null-extends or joins serially, nor for an empty window join.
     */
    private static TableToken windowJoinTableToken(WindowJoinPlan windowJoin) {
        if (windowJoin.isEmpty()) {
            return null;
        }
        final ObjList<WindowJoinStep> steps = windowJoin.getSteps();
        final LogicalPlan master = windowJoin.getMaster();
        TableToken table = steps.size() > 0 && steps.getQuick(0).getAlgorithm() != null && steps.getQuick(0).getAlgorithm().isFilterStolen()
                ? stolenFilterLeafTableToken(PlanToFactoryRules.stolenFilter(master)) : tableToken(master);
        for (int i = 0, n = steps.size(); i < n; i++) {
            final WindowJoinStep step = steps.getQuick(i);
            if (step.getNullExtension() != WindowJoinStep.NullExtension.NONE || step.getAlgorithm() == WindowJoinStep.Algorithm.SERIAL) {
                table = null;
            }
        }
        return table;
    }

    /**
     * Whether the window join null-extends its master through every step, passing the master's time frames through
     * with the padded columns in its records; their concurrent form reads the page frames, which only NULL padding
     * passes through.
     */
    private static Capability windowJoinTimeFrame(WindowJoinPlan windowJoin, boolean isConcurrent) {
        final WindowJoinStep.NullExtension nullExtension = windowJoin.getNullExtension();
        return nullExtension == WindowJoinStep.NullExtension.NULL_PADDING || !isConcurrent && nullExtension == WindowJoinStep.NullExtension.EMPTY_VALUES
                ? supportsTimeFrameCursor(windowJoin.getMaster(), null, isConcurrent) : Capability.NO;
    }

    /**
     * Only the cached window factories support random access.
     */
    private static Capability windowRandomAccess(WindowPlan window) {
        return window.getAlgorithm() == null ? Capability.UNKNOWN : Capability.of(window.getAlgorithm() != WindowPlan.Algorithm.STREAMING);
    }

    private static int with(int properties, int shift, Capability value) {
        return properties & ~(3 << shift) | value.ordinal() << shift;
    }

    /**
     * The property of the factory the generator builds over an input with the property {@code input} for a predicate it
     * applies as {@code algorithm} says, see {@link #filtered}: the input's when it folds the predicate to true, none
     * when it folds it to false or when a filter or gate wraps the input, unknown before operator planning.
     */
    private static Capability wrapped(@Nullable FilterPlan.Algorithm algorithm, Capability input) {
        return switch (algorithm) {
            case FOLDED_TRUE -> input;
            case null -> Capability.UNKNOWN;
            default -> Capability.NO;
        };
    }

    /**
     * A three-valued property: the plan may leave it {@link #UNKNOWN} to codegen.
     */
    public enum Capability {
        NO, YES, UNKNOWN;

        public static Capability of(boolean value) {
            return value ? YES : NO;
        }
    }

    /**
     * The order rows come in by designated timestamp, as a factory reports it, or {@link #UNKNOWN} to the plan.
     */
    public enum ScanDirection {
        FORWARD, BACKWARD, OTHER, UNKNOWN;

        /**
         * The direction rows sorted by the designated timestamp come in.
         */
        public static ScanDirection of(SortDirection direction) {
            return direction == SortDirection.DESCENDING ? BACKWARD : FORWARD;
        }

        /**
         * The direction a factory reports as one of the {@code RecordCursorFactory.SCAN_DIRECTION_*} values.
         */
        public static ScanDirection of(int scanDirection) {
            return switch (scanDirection) {
                case RecordCursorFactory.SCAN_DIRECTION_FORWARD -> FORWARD;
                case RecordCursorFactory.SCAN_DIRECTION_BACKWARD -> BACKWARD;
                default -> OTHER;
            };
        }

        /**
         * The {@code RecordCursorFactory.SCAN_DIRECTION_*} value of a known direction.
         */
        public int factoryDirection() {
            return switch (this) {
                case FORWARD -> RecordCursorFactory.SCAN_DIRECTION_FORWARD;
                case BACKWARD -> RecordCursorFactory.SCAN_DIRECTION_BACKWARD;
                case OTHER -> RecordCursorFactory.SCAN_DIRECTION_OTHER;
                case UNKNOWN -> throw new IllegalStateException("scan direction is unknown");
            };
        }
    }

    /**
     * How a cursor reads the rows of a stream GROUP BY under it, see {@link #streamRead}.
     */
    private enum StreamRead {
        /**
         * By row id, see {@link #isRandomAccessLostToStream}.
         */
        RANDOM_ACCESS,
        /**
         * Again after a rewind, see {@link #rewindRecomputes}.
         */
        REWIND,
        /**
         * Again after a rewind, with no copy of the rows on the way, see {@link #rewindRecomputesUncopied}.
         */
        UNCOPIED_REWIND
    }
}
