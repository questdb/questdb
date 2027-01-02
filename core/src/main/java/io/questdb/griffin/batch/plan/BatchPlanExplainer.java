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

package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.join.BuildRowNumbers;
import io.questdb.griffin.batch.join.PhysicalWindowJoin;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FillMode;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.IndexOrder;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.UnaryPlan;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

import java.util.function.IntPredicate;

import static io.questdb.griffin.batch.plan.BatchOperatorLowering.isStreamed;
import static io.questdb.griffin.batch.plan.BatchOperatorLowering.listedKeys;
import static io.questdb.griffin.batch.plan.BatchSegmentPlanner.isTierRead;
import static io.questdb.griffin.batch.plan.PlanRules.isIndexRead;
import static io.questdb.griffin.batch.plan.PlanRules.isIndexedLatestBy;

/**
 * Describes the plans that {@link BatchPlanGenerator} generates, as EXPLAIN shows them.
 */
final class BatchPlanExplainer {
    private static final int DATE_LENGTH = "yyyy-MM-dd".length();
    private static final long[] MICROS_TOLERANCE_UNITS = {
            MicrosTimestampDriver.INSTANCE.fromWeeks(1),
            MicrosTimestampDriver.INSTANCE.fromDays(1),
            MicrosTimestampDriver.INSTANCE.fromHours(1),
            MicrosTimestampDriver.INSTANCE.fromMinutes(1),
            MicrosTimestampDriver.INSTANCE.fromSeconds(1),
            MicrosTimestampDriver.INSTANCE.fromMillis(1),
            MicrosTimestampDriver.INSTANCE.fromMicros(1),
            1L
    };
    private static final int MIDNIGHT_LENGTH = "yyyy-MM-ddTHH:mm:ss".length();
    private static final long[] NANOS_TOLERANCE_UNITS = {
            NanosTimestampDriver.INSTANCE.fromWeeks(1),
            NanosTimestampDriver.INSTANCE.fromDays(1),
            NanosTimestampDriver.INSTANCE.fromHours(1),
            NanosTimestampDriver.INSTANCE.fromMinutes(1),
            NanosTimestampDriver.INSTANCE.fromSeconds(1),
            NanosTimestampDriver.INSTANCE.fromMillis(1),
            NanosTimestampDriver.INSTANCE.fromMicros(1),
            1L
    };

    private final BatchPlanGenerator generator;
    private final StringSink windowFrame = new StringSink();
    private final StringSink windowFunctions = new StringSink();
    private final StringSink windowOrderBy = new StringSink();
    private final StringSink windowPartitionBy = new StringSink();

    BatchPlanExplainer(BatchPlanGenerator generator) {
        this.generator = generator;
    }

    /**
     * The label of the stage in which each driver finds groups of rows of {@code output}, which merge later.
     */
    static ExplainNode partialGroups(OutputSchema output) {
        return new ExplainNode("Partial Group By").output(output);
    }

    private static void windowDetails(ExplainNode node, StringSink functions, CharSequence partitionBy, CharSequence orderBy, CharSequence frame) {
        functions.put(']');
        node.detail("functions", functions);
        if (!Chars.equals("[]", partitionBy)) {
            node.detail("partition by", partitionBy);
        }
        if (!Chars.equals("[]", orderBy)) {
            node.detail("order by", orderBy);
        }
        node.detail("frame", frame);
        functions.clear();
    }

    /**
     * The key set of an index read as SQL: the key column compared with its values, or its key pattern.
     */
    private CharSequence keysText(ScanPlan scan) {
        if (scan.getAccessPath() == ScanPlan.AccessPath.SYMBOL_PATTERN) {
            return generator.printer.expressionText(scan.getKeyPattern());
        }
        final OutputSchema output = scan.getOutput();
        generator.sink.clear();
        generator.sink.put(output.getColumnName(output.getColumnIndexById(scan.getIndexColumnId())));
        if (scan.getAccessPath() == ScanPlan.AccessPath.SYMBOL_SUBQUERY || scan.getAccessPath() == ScanPlan.AccessPath.LATEST_BY_SUBQUERY) {
            generator.sink.put(" IN ").put(generator.printer.expressionText(scan.getKeySubquery()));
            return generator.sink;
        }
        final boolean isExcluded = scan.getAccessPath() == ScanPlan.AccessPath.EXCLUDED_SYMBOL_INDEX;
        final ObjList<BoundExpression> values = isExcluded ? scan.getExcludedKeys() : scan.getIndexKeys();
        if (values.size() == 1) {
            generator.sink.put(isExcluded ? " != " : " = ").put(generator.printer.expressionText(values.getQuick(0)));
            return generator.sink;
        }
        generator.sink.put(isExcluded ? " NOT IN (" : " IN (");
        for (int i = 0, n = values.size(); i < n; i++) {
            if (i > 0) {
                generator.sink.put(", ");
            }
            generator.sink.put(generator.printer.expressionText(values.getQuick(i)));
        }
        generator.sink.put(')');
        return generator.sink;
    }

    /**
     * Lists the functions of the window under their partition keys, order and frame, one group of details for each
     * run of functions that share them.
     */
    private ExplainNode describe(WindowPlan window, boolean isStreamed) {
        final ExplainNode node = new ExplainNode(isStreamed ? "Window" : "Cached Window");
        windowFunctions.clear();
        windowPartitionBy.clear();
        windowOrderBy.clear();
        windowFrame.clear();
        for (int i = 0, n = window.getFunctions().size(); i < n; i++) {
            final WindowSpec spec = window.getSpecs().getQuick(i);
            final boolean isSameSpec = i > 0
                    && Chars.equals(windowPartitionBy, generator.printer.partitionKeysText(spec))
                    && Chars.equals(windowOrderBy, generator.printer.windowOrderText(spec))
                    && Chars.equals(windowFrame, generator.printer.frameText(spec));
            if (i == 0 || !isSameSpec) {
                if (i > 0) {
                    windowDetails(node, windowFunctions, windowPartitionBy, windowOrderBy, windowFrame);
                }
                windowPartitionBy.clear();
                windowPartitionBy.put(generator.printer.partitionKeysText(spec));
                windowOrderBy.clear();
                windowOrderBy.put(generator.printer.windowOrderText(spec));
                windowFrame.clear();
                windowFrame.put(generator.printer.frameText(spec));
            }
            windowFunctions.put(windowFunctions.length() == 0 ? "[" : ", ").put(generator.printer.windowFunctionText(window, i));
        }
        windowDetails(node, windowFunctions, windowPartitionBy, windowOrderBy, windowFrame);
        return node;
    }

    /**
     * Prints the FILL as written in SQL: the fill of each aggregate in order, without the GROUPING() calls of grouping
     * sets, which key the fill.
     */
    private CharSequence fillText(FillPlan fill) {
        final OutputSchema input = fill.getChild().getOutput();
        generator.sink.clear();
        generator.sink.put('[');
        for (int i = 0, n = fill.getModes().size(); i < n; i++) {
            final FillMode mode = fill.getModes().getQuick(i);
            if (mode == FillMode.KEY) {
                continue;
            }
            generator.sink.put(generator.sink.length() > 1 ? ", " : "");
            switch (mode) {
                case NULL -> generator.sink.put("NULL");
                case PREV -> generator.sink.put("PREV");
                case PREV_COLUMN ->
                        generator.sink.put("PREV(").put(input.getColumnName(input.getColumnIndexById(fill.getSourceColumnIds().getQuick(i)))).put(')');
                default -> generator.sink.put(generator.printer.expressionText(fill.getValues().getQuick(i)));
            }
        }
        generator.sink.put(']');
        return generator.sink;
    }

    /**
     * Prints the grouping sets by the names of their keys.
     */
    private CharSequence groupingSetsText(AggregatePlan plan) {
        final OutputSchema output = plan.getOutput();
        final ObjList<IntList> sets = plan.getGroupingSets();
        generator.sink.clear();
        generator.sink.put('[');
        for (int s = 0, n = sets.size(); s < n; s++) {
            generator.sink.put(s > 0 ? ", (" : "(");
            final IntList set = sets.getQuick(s);
            for (int k = 0, m = set.size(); k < m; k++) {
                generator.sink.put(k > 0 ? ", " : "").put(output.getColumnName(set.getQuick(k)));
            }
            generator.sink.put(')');
        }
        generator.sink.put(']');
        return generator.sink;
    }

    /**
     * Appends {@code [lo, hi]}, with both bounds included, as the half-open interval {@code [lo, hi + 1)}, or as the
     * one timestamp it holds.
     */
    private void interval(TimestampDriver driver, long lo, long hi) {
        if (lo == hi) {
            if (lo == Numbers.LONG_NULL) {
                generator.sink.put("null");
            } else {
                timestamp(driver, lo, false);
            }
            return;
        }
        generator.sink.put('[');
        if (lo == Long.MIN_VALUE) {
            generator.sink.put("-inf");
        } else {
            timestamp(driver, lo, true);
        }
        generator.sink.put(", ");
        if (hi == Long.MAX_VALUE) {
            generator.sink.put("+inf");
        } else {
            timestamp(driver, hi + 1, true);
        }
        generator.sink.put(')');
    }

    private CharSequence limitText(LimitPlan limit) {
        generator.sink.clear();
        generator.sink.put(generator.printer.expressionText(limit.getLo()));
        if (limit.getHi() != null) {
            generator.sink.put(", ").put(generator.printer.expressionText(limit.getHi()));
        }
        return generator.sink;
    }

    /**
     * Prints the FROM and TO bounds of a SAMPLE BY as the half-open range they state.
     */
    private CharSequence rangeText(@Nullable BoundExpression from, @Nullable BoundExpression to) {
        generator.sink.clear();
        generator.sink.put('[').put(from != null ? generator.printer.expressionText(from) : "-inf").put(", ");
        generator.sink.put(to != null ? generator.printer.expressionText(to) : "+inf").put(')');
        return generator.sink;
    }

    /**
     * Prints the requested or excluded keys of a LATEST ON over a table as written in SQL.
     */
    private CharSequence requestedKeysText(ScanPlan scan, CharSequence key) {
        if (scan.getAccessPath() == ScanPlan.AccessPath.LATEST_BY_SUBQUERY) {
            generator.sink.clear();
            generator.sink.put(key).put(" IN ").put(generator.printer.expressionText(scan.getKeySubquery()));
            return generator.sink;
        }
        final ObjList<BoundExpression> values = listedKeys(scan);
        generator.sink.clear();
        generator.sink.put(key).put(values == scan.getExcludedKeys() ? " NOT IN (" : " IN (");
        for (int i = 0, n = values.size(); i < n; i++) {
            generator.sink.put(i > 0 ? ", " : "").put(generator.printer.expressionText(values.getQuick(i)));
        }
        generator.sink.put(')');
        return generator.sink;
    }

    /**
     * The conjuncts of the predicate fused into the scan that its intervals read, in the order SQL writes them: those
     * the intervals implement, and those they narrow the rows by while the residual keeps them; then the range of a
     * materialized view refresh.
     */
    private CharSequence runtimeIntervalsText(ScanPlan scan, boolean isRefreshRange) throws SqlException {
        generator.conjuncts.clear();
        final BoundExpression predicate = scan.getIntervalPredicate();
        if (predicate != null) {
            // the analysis access path planning ran on the predicate, which instantiates no bound
            generator.intervalAnalysis.analyse(predicate, scan.getNativeTimestampColumnId(), scan.getNativeTimestampType(),
                    scan.hasParquetPartitions(), scan.getDepth(), generator.expressionRewriter, true);
            LogicalPlans.collectConjuncts(predicate, generator.conjuncts);
            int boundCount = 0;
            for (int i = 0, n = generator.conjuncts.size(); i < n; i++) {
                final BoundExpression conjunct = generator.conjuncts.getQuick(i);
                if (generator.intervalAnalysis.isIntervalBound(conjunct)) {
                    generator.conjuncts.setQuick(boundCount++, conjunct);
                }
            }
            generator.conjuncts.setPos(boundCount);
        }
        generator.sink.clear();
        generator.sink.put(generator.printer.conjunctionText(generator.conjuncts));
        if (isRefreshRange) {
            if (generator.sink.length() > 0) {
                generator.sink.put(" AND ");
            }
            generator.sink.put(timestampName(scan)).put(" in refresh range");
        }
        return generator.sink;
    }

    /**
     * The name of the timestamp {@code scan} orders its rows by: its table's, which its output need not hold, or the
     * one a TIMESTAMP clause designates on its output, or null when the scan carries neither.
     */
    private @Nullable CharSequence timestampName(ScanPlan scan) {
        if (scan.getNativeTimestampColumnId() >= 0) {
            return generator.planTables.of(scan).getColumnName(scan.getNativeTimestampSourceIndex());
        }
        final OutputSchema output = scan.getOutput();
        return output.getTimestampIndex() >= 0 ? output.getColumnName(output.getTimestampIndex()) : null;
    }

    /**
     * Appends the shortest ISO form that still states {@code value} exactly: no fraction of a second unless the value
     * has one, and the date alone at midnight when {@code isDateAllowed}, as a bound of an interval, where it cannot
     * be read as the whole day.
     */
    private void timestamp(TimestampDriver driver, long value, boolean isDateAllowed) {
        generator.timestampSink.clear();
        driver.append(generator.timestampSink, value);
        int hi = generator.timestampSink.length() - 1;
        final int dot = Chars.indexOf(generator.timestampSink, 0, hi, '.');
        assert dot > 0 && generator.timestampSink.charAt(hi) == 'Z';
        while (generator.timestampSink.charAt(hi - 1) == '0') {
            hi--;
        }
        if (hi == dot + 1) {
            hi = dot;
        }
        if (isDateAllowed && hi == MIDNIGHT_LENGTH && Chars.indexOf(generator.timestampSink, DATE_LENGTH, hi, "T00:00:00") == DATE_LENGTH) {
            generator.sink.put(generator.timestampSink, 0, DATE_LENGTH);
        } else {
            generator.sink.put(generator.timestampSink, 0, hi).put('Z');
        }
    }

    /**
     * The node of {@code window}, which drivers compute, {@code isStreamed} or after they have all its rows.
     */
    ExplainNode explainWindow(WindowPlan window, boolean isStreamed) {
        return generator.subqueries.withSubqueries(describe(window, isStreamed).output(window.getOutput()), window);
    }

    /**
     * The label of the window join of {@code step}, whose rows {@code metadata} describes, which EXPLAIN shows over the
     * master and the slave, see {@link PhysicalWindowJoin#explain}.
     */
    ExplainNode explainWindowJoin(WindowJoinPlan plan, WindowJoinStep step, RecordMetadata metadata) {
        final ExplainNode node = new ExplainNode("Window Join").output(metadata)
                .detail("range", generator.printer.windowJoinRange(step)).detail("prevailing", step.isIncludePrevailing() ? "include" : "exclude");
        if (step.getMasterKeyColumnIds().size() > 0) {
            node.predicate("condition", generator.printer.joinKeysText(step));
        }
        if (step.getResidualFilter() != null) {
            node.predicate("filter", generator.printer.expressionText(step.getResidualFilter()));
        }
        node.detail("values", generator.printer.windowJoinValues(step, plan.getOutput()));
        return generator.subqueries.withSubqueries(node, step);
    }

    /**
     * The fill that {@code sample} states, an operation of its own over the groups, which show as the SAMPLE BY with its
     * stride and its range.
     */
    ExplainNode explainFill(SampleByPlan sample) {
        return new ExplainNode("Fill").detail("fill", fillText(sample)).output(sample.getOutput());
    }

    private CharSequence fillText(SampleByPlan sample) {
        final ObjList<FillMode> modes = sample.getFillModes();
        generator.sink.clear();
        generator.sink.put('[');
        for (int i = 0, n = modes.size(); i < n; i++) {
            final BoundExpression value = sample.getFillValues().getQuick(i);
            generator.sink.put(i > 0 ? ", " : "").put(value != null ? generator.printer.expressionText(value) : modes.getQuick(i).name());
        }
        generator.sink.put(']');
        return generator.sink;
    }

    ExplainNode explain(LogicalPlan plan) {
        if (plan instanceof UnaryPlan stage) {
            final ExplainNode node = BatchStageRule.of(stage).explain(this, stage).output(stage.getOutput());
            return generator.subqueries.withSubqueries(node, stage);
        }
        throw new AssertionError("no operation is lowered from " + plan.getClass().getSimpleName());
    }

    /**
     * What a blocking kernel does of {@code plan}: all of it, or the fill that a SAMPLE BY, whose own label tells it,
     * performs itself over its rows with data.
     */
    ExplainNode explainInRounds(LogicalPlan plan, int drivers) {
        final ExplainNode node = plan instanceof SampleByPlan sample ? explainFill(sample) : explain(plan);
        if (drivers > 1 && plan instanceof LatestByPlan latest && LogicalPlans.latestByScan(latest) == null) {
            node.note("hash partitions choose latest rows");
        }
        return node.workers(drivers);
    }

    ExplainNode describe(AggregatePlan aggregate) {
        final ExplainNode groupBy = new ExplainNode(BatchAggregatePlanner.canStream(aggregate) ? "Stream Group By" : "Group By");
        if (aggregate.getGroupingExpressions().size() > 0) {
            groupBy.detail("keys", generator.printer.groupingKeysText(aggregate));
        }
        if (aggregate.hasGroupingSets()) {
            groupBy.detail("grouping sets", groupingSetsText(aggregate));
        }
        groupBy.detail("values", generator.printer.aggregatesText(aggregate));
        final BuildRowNumbers numbers = generator.state.rowNumbers.get(aggregate);
        if (numbers != null && numbers.isTaken()) {
            groupBy.detail("groups", "by build row where join keys are unique" + (numbers.isJoinKey() ? " and far apart" : ""));
        }
        final LimitPlan limit = generator.lowering.groupLimit(aggregate);
        return limit != null ? groupBy.detail("limit", limitText(limit)) : groupBy;
    }

    ExplainNode explainFusedHorizonGroupBy(AggregatePlan aggregate, String modeName, boolean isMorselOrdered, int drivers) {
        final ExplainNode label = explain(aggregate);
        label.detail("fused", "FusedHorizonAggregate (mode=" + modeName + ")");
        if (isMorselOrdered) {
            label.note("merges the partial states of the morsels in scan order");
        } else if (drivers > 1) {
            label.note("merges partial groups");
        }
        return label;
    }

    ExplainNode describe(FillPlan fill) {
        final ExplainNode filling = new ExplainNode("Fill");
        generator.sink.clear();
        generator.sink.put(fill.getStride()).put(fill.getPeriodUnit());
        filling.detail("stride", generator.sink).detail("fill", fillText(fill));
        if (fill.getFrom() != null || fill.getTo() != null) {
            filling.detail("range", rangeText(fill.getFrom(), fill.getTo()));
        }
        return filling;
    }

    ExplainNode describe(DistinctPlan ignored) {
        return new ExplainNode("Distinct");
    }

    ExplainNode describe(FilterPlan filter) {
        return new ExplainNode("Filter").predicate("filter", generator.printer.expressionText(filter.getPredicate()));
    }

    ExplainNode describe(LatestByPlan latest) {
        final OutputSchema input = latest.getChild().getOutput();
        generator.sink.clear();
        generator.sink.put('[');
        for (int i = 0, n = latest.getKeyColumnIds().size(); i < n; i++) {
            if (i > 0) {
                generator.sink.put(", ");
            }
            generator.sink.put(input.getColumnName(input.getColumnIndexById(latest.getKeyColumnIds().getQuick(i))));
        }
        generator.sink.put(']');
        final ExplainNode latestBy = new ExplainNode("Latest By").detail("keys", generator.sink);
        final ScanPlan scan = LogicalPlans.latestByScan(latest);
        final int timestampIndex = input.getColumnIndexById(latest.getTimestampColumnId());
        // a table read newest first need not read its timestamp, and a deprecated LATEST BY may have none
        final CharSequence timestamp = timestampIndex >= 0 ? input.getColumnName(timestampIndex) : scan != null ? timestampName(scan) : null;
        if (timestamp != null) {
            latestBy.detail("timestamp", timestamp);
        }
        if (scan != null && !isIndexedLatestBy(scan) && (scan.getAccessPath() == ScanPlan.AccessPath.LATEST_BY_VALUE
                || scan.getAccessPath() == ScanPlan.AccessPath.LATEST_BY_VALUES || scan.getAccessPath() == ScanPlan.AccessPath.LATEST_BY_SUBQUERY)) {
            latestBy.predicate("filter", requestedKeysText(scan, input.getColumnName(input.getColumnIndexById(latest.getKeyColumnIds().getQuick(0)))));
        } else if (scan != null && scan.getWithin() != null) {
            latestBy.predicate("filter", generator.printer.expressionText(scan.getWithin()));
        }
        return scan == null ? latestBy : generator.subqueries.withSubqueries(latestBy, scan);
    }

    ExplainNode describe(LimitPlan limit) {
        return new ExplainNode("Limit").detail("limit", limitText(limit));
    }

    ExplainNode describe(ProjectPlan project) {
        return new ExplainNode("Projection").detail("columns", generator.printer.projectionText(project)).keepRows();
    }

    ExplainNode describe(SampleByPlan sample) {
        final ExplainNode sampling = new ExplainNode("Sample By").detail("stride", sample.getPeriodToken())
                .detail("keys", generator.printer.groupingKeysText(sample))
                .detail("values", generator.printer.aggregatesText(sample));
        // calendar alignment always states its offset
        if (sample.getOffset() == null) {
            sampling.detail("align", "first observation");
        } else {
            sampling.detail("align", "calendar");
            if (sample.getTimezone() != null) {
                sampling.detail("timezone", generator.printer.expressionText(sample.getTimezone()));
            }
            sampling.detail("offset", generator.printer.expressionText(sample.getOffset()));
        }
        if (sample.getFrom() != null || sample.getTo() != null) {
            sampling.detail("range", rangeText(sample.getFrom(), sample.getTo()));
        }
        return sampling;
    }

    ExplainNode describe(SortPlan sort) {
        final LimitPlan limit = generator.lowering.sortLimit(sort);
        final ExplainNode sorting = new ExplainNode(limit != null ? "Top K" : "Sort").detail("keys", generator.printer.sortKeysText(sort));
        return limit != null ? generator.subqueries.withSubqueries(sorting.detail("limit", limitText(limit)), limit) : sorting.keepRows();
    }

    ExplainNode describe(WindowPlan window) {
        return describe(window, isStreamed(window));
    }

    /**
     * {@code isCast}: whether the projection casts the column of an index to its type in {@code to}.
     */
    ExplainNode explainCast(OutputSchema schema, RecordMetadata to, IntPredicate isCast) {
        return new ExplainNode("Projection").detail("columns", generator.printer.castText(schema, to, isCast)).output(to).keepRows();
    }

    /**
     * The filter by {@code predicate} of rows of {@code output}, of a scan, of a join or a part of a filter of the plan.
     */
    ExplainNode explainFilter(BoundExpression predicate, OutputSchema output) throws SqlException {
        return generator.subqueries.withSubqueries(new ExplainNode("Filter").predicate("filter", generator.printer.expressionText(predicate)).output(output),
                predicate);
    }

    /**
     * The operation that reads the table of {@code scan}. The drivers that read it filter its rows by {@code filter}
     * unless null, so the operation shows the filter and reads the sub-queries of it.
     */
    ExplainNode explainScan(ScanPlan scan, @Nullable BoundExpression filter, boolean isRefreshRange) throws SqlException {
        final boolean isIndexRead = isIndexRead(scan.getAccessPath()) || isIndexedLatestBy(scan);
        final ExplainNode node = new ExplainNode(isIndexRead ? "Index Scan" : scan.getIntervalScan() != ScanPlan.IntervalScan.NONE ? "Interval Scan" : "Table Scan")
                .table(scan.getTableToken().getTableName())
                .output(scan.getOutput());
        if (isIndexRead && scan.getAccessPath() != ScanPlan.AccessPath.SORTED_SYMBOL_INDEX && scan.getAccessPath() != ScanPlan.AccessPath.LATEST_BY_ALL_INDEXED) {
            node.predicate("keys", keysText(scan));
        }
        if (isIndexRead && scan.getIndexRead() == ScanPlan.IndexRead.COVERING) {
            final OutputSchema output = scan.getOutput();
            node.detail("covering index", output.getColumnName(output.getColumnIndexById(scan.getIndexColumnId())));
        }
        intervalDetails(node, scan, isRefreshRange);
        if (scan.getTableToken().isLiveView()) {
            node.detail("in memory", isTierRead(scan) ? "true" : "false");
        }
        if (filter != null) {
            node.predicate("filter", generator.printer.expressionText(filter));
            generator.subqueries.claim(filter);
        }
        if (isIndexRead && scan.getIndexOrder() == IndexOrder.KEY) {
            final OutputSchema output = scan.getOutput();
            generator.sink.clear();
            generator.sink.put(output.getColumnName(output.getColumnIndexById(scan.getIndexColumnId())));
            if (scan.getRequestedOrder().getDirections().getQuick(0) == SortDirection.DESCENDING) {
                generator.sink.put(" desc");
            }
            final CharSequence timestamp = timestampName(scan);
            if (timestamp != null) {
                generator.sink.put(", ").put(timestamp);
                if (scan.getIndexDirection() == SortDirection.DESCENDING) {
                    generator.sink.put(" desc");
                }
            }
            node.detail("order", generator.sink);
        } else if (scan.getScanDirection() == SortDirection.DESCENDING) {
            // a deprecated LATEST BY reads a table without a designated timestamp from its last row
            final CharSequence timestamp = timestampName(scan);
            generator.sink.clear();
            generator.sink.put(timestamp != null ? timestamp : "backward");
            if (timestamp != null) {
                generator.sink.put(" desc");
            }
            node.detail("order", generator.sink);
        }
        return generator.subqueries.withSubqueries(node, scan);
    }

    CharSequence orderText(OutputSchema schema, int index, boolean isDescending, boolean isList) {
        generator.sink.clear();
        if (isList) {
            generator.sink.put('[');
        }
        generator.sink.put(schema.getColumnName(index));
        if (isDescending) {
            generator.sink.put(" desc");
        }
        if (isList) {
            generator.sink.put(']');
        }
        return generator.sink;
    }

    /**
     * Appends the details of the intervals {@code scan} reads, if any.
     */
    void intervalDetails(ExplainNode node, ScanPlan scan, boolean isRefreshRange) throws SqlException {
        if (scan.getIntervalScan() == ScanPlan.IntervalScan.RUNTIME) {
            node.predicate("intervals", runtimeIntervalsText(scan, isRefreshRange));
        } else if (scan.getIntervalScan() == ScanPlan.IntervalScan.STATIC) {
            final LongList intervals = scan.getStaticIntervals();
            final TimestampDriver driver = ColumnType.getTimestampDriver(scan.getNativeTimestampType());
            generator.sink.clear();
            generator.sink.put(timestampName(scan)).put(" in ");
            for (int i = 0, n = intervals.size(); i < n; i += 2) {
                if (i > 0) {
                    generator.sink.put(", ");
                }
                interval(driver, intervals.getQuick(i), intervals.getQuick(i + 1));
            }
            node.predicate("intervals", generator.sink);
        }
    }

    /**
     * Prints a TOLERANCE in {@code timestampType} units as written in SQL, in the largest unit that states it exactly.
     */
    CharSequence toleranceText(long tolerance, int timestampType) {
        final long[] units = ColumnType.isTimestampNano(timestampType) ? NANOS_TOLERANCE_UNITS : MICROS_TOLERANCE_UNITS;
        int unit = 0;
        while (tolerance % units[unit] != 0) {
            unit++;
        }
        generator.sink.clear();
        generator.sink.put(tolerance / units[unit]).put("wdhmsTUn".charAt(unit));
        return generator.sink;
    }
}
