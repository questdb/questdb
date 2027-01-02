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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.expr.ExpressionPlanData;
import io.questdb.griffin.batch.expr.NativeExpression;
import io.questdb.griffin.batch.expr.NativePredicate;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.scan.DictionaryConjuncts;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The right side of a join by time in the drivers of its left rows, as the plan describes it: rows that a build collects
 * before the join starts, or a table that the join searches in place.
 */
public sealed interface TimeSide extends QuietCloseable {

    /**
     * What EXPLAIN shows of the side of a join that {@code workers} drivers run, or 0 where its labels show their own. The
     * drivers read a table themselves, and a build has its own.
     */
    ExplainNode explain(int workers);

    /**
     * The columns of the input of the join, some of which it puts out.
     */
    RecordMetadata getMetadata();

    /**
     * The side as the kernels read it.
     */
    TimeRight getRight();

    /**
     * The side for a driver of the execution of {@code scope}, which the caller owns.
     */
    TimeSlave newSlave(ExecutionScope scope) throws SqlException;

    /**
     * The rows of {@code build}, which the join inputs of the left rows own.
     */
    record Build(PhysicalTimeBuild build, TimeRight right) implements TimeSide {

        @Override
        public void close() {
        }

        @Override
        public ExplainNode explain(int workers) {
            return build.explain();
        }

        @Override
        public RecordMetadata getMetadata() {
            return right.metadata();
        }

        @Override
        public TimeRight getRight() {
            return right;
        }

        @Override
        public TimeSlave newSlave(ExecutionScope scope) {
            return scope.get(build.getHandle()).newReader();
        }
    }

    /**
     * A table, the frames of which the drivers of an execution share by handle.
     */
    public final class Table implements TimeSide {
        // the columns of the scan that the input of the join has, or null when it has all of them
        private final @Nullable IntList columns;
        private final CairoConfiguration configuration;
        // the conjuncts of the filter that the dictionaries of the Parquet files of the table can decide
        private final ObjList<BoundExpression> dictionaryConjuncts;
        private final @Nullable BoundExpression filter;
        private final OutputSchema filterInput;
        private final Handle<FrameTable> frames = new Handle<>("time frames of a searched table");
        private final RecordMetadata metadata;
        private final ExpressionPlanData planData;
        private final TimeRight right;
        private JoinScan scan;

        private Table(CairoConfiguration configuration, JoinScan scan, ExpressionPlanData planData, @Nullable BoundExpression filter, OutputSchema filterInput,
                      ObjList<BoundExpression> dictionaryConjuncts, TimeRight right, RecordMetadata metadata, @Nullable IntList columns) {
            this.configuration = configuration;
            this.scan = scan;
            this.planData = planData;
            this.filter = filter;
            this.filterInput = filterInput;
            this.dictionaryConjuncts = dictionaryConjuncts;
            this.right = right;
            this.metadata = metadata;
            this.columns = columns;
        }

        /**
         * The rows of {@code scan}, of {@code filterInput}, that {@code filter} selects, or all when null, as {@code right}
         * describes them. {@code metadata}: the columns of the input of the join, those of the scan at {@code columns}, or all
         * of them when null. The planner lowers the filter in {@code scope}. Takes {@code scan}, unless it fails.
         */
        public static Table of(CairoConfiguration configuration, JoinScan scan, @Nullable BoundExpression filter, OutputSchema filterInput, TimeRight right,
                               RecordMetadata metadata, @Nullable IntList columns, ExecutionScope scope) throws SqlException {
            final ExpressionPlanData planData = new ExpressionPlanData();
            try {
                final NativeExpression program = filter != null ? scope.planProgram(planData, NativePredicate.expressions(filter), null, filterInput) : null;
                final ObjList<BoundExpression> dictionaryConjuncts = program != null && scan.isParquetRead()
                        ? DictionaryConjuncts.testable(filter, program) : new ObjList<>();
                return new Table(configuration, scan, planData, filter, filterInput, dictionaryConjuncts, right, metadata, columns);
            } catch (Throwable th) {
                Misc.free(planData, th);
                throw th;
            }
        }

        /**
         * Like {@link #of}, for a caller that evaluates {@code filter} in downstream pipeline stages and uses
         * {@link FrameReader} solely for Parquet dictionary skipping: avoids compiling or opening a per-driver
         * {@link FrameReader} filter when {@code scan} has no Parquet partitions or {@code filter} yields no
         * dictionary conjuncts.
         */
        public static Table ofDictionariesOnly(CairoConfiguration configuration, JoinScan scan, @Nullable BoundExpression filter, OutputSchema filterInput,
                                               TimeRight right, RecordMetadata metadata, @Nullable IntList columns, ExecutionScope scope) throws SqlException {
            final ExpressionPlanData planData = new ExpressionPlanData();
            try {
                final NativeExpression program = filter != null && scan.isParquetRead()
                        ? scope.planProgram(planData, NativePredicate.expressions(filter), null, filterInput) : null;
                final ObjList<BoundExpression> dictionaryConjuncts = program != null
                        ? DictionaryConjuncts.testable(filter, program) : new ObjList<>();
                return new Table(configuration, scan, planData, dictionaryConjuncts.size() > 0 ? filter : null, filterInput,
                        dictionaryConjuncts, right, metadata, columns);
            } catch (Throwable th) {
                Misc.free(planData, th);
                throw th;
            }
        }

        /**
         * The stages of a WINDOW JOIN step share its table, and the first of them to close frees it.
         */
        @Override
        public void close() {
            scan = Misc.free(scan);
            planData.close();
        }

        @Override
        public ExplainNode explain(int workers) {
            final ExplainNode node = scan.explain();
            return workers > 0 ? node.workers(workers) : node;
        }

        @Override
        public RecordMetadata getMetadata() {
            return metadata;
        }

        @Override
        public TimeRight getRight() {
            return right;
        }

        @Override
        public TimeSlave newSlave(ExecutionScope scope) throws SqlException {
            return newReader(scope);
        }

        /**
         * Whether an execution tells the number of the rows of the table without reading them.
         */
        boolean countsRows() {
            return filter == null && scan.countsRows();
        }

        /**
         * The conjuncts of the filter that the dictionaries of the Parquet files of the table can decide, see
         * {@link DictionaryConjuncts}, in the order of the query.
         */
        public ObjList<BoundExpression> getDictionaryConjuncts() {
            return dictionaryConjuncts;
        }

        /**
         * The frames of the table in the execution of {@code scope}, which its readers share and own.
         */
        public FrameTable getFrames(ExecutionScope scope) throws SqlException {
            return scope.shared(frames, () -> newTable(scope));
        }

        /**
         * The column of the scan that column {@code column} of the input of the join is.
         */
        public int getScanColumn(int column) {
            return columns != null ? columns.getQuick(column) : column;
        }

        /**
         * Requests a dedicated {@code TableReader} for the underlying scan, see {@link JoinScan#requirePrivateReader()}.
         */
        public void requirePrivateReader() {
            scan.requirePrivateReader();
        }

        /**
         * A reader of the frames of the table for a driver, which the caller owns.
         */
        FrameReader newReader(ExecutionScope scope) throws SqlException {
            NativePredicate predicate = null;
            final FrameTable table;
            try (QuietCloseable ignored = scope.enter(planData)) {
                predicate = filter != null ? NativePredicate.of(filter, filterInput, scope) : null;
                table = getFrames(scope);
            } catch (Throwable th) {
                Misc.free(predicate, th);
                throw th;
            }
            return new FrameReader(configuration, table, predicate, dictionaryConjuncts.size() > 0, scope.getDriverMemory());
        }

        /**
         * The rows of the table, each in one driver, that go through {@code stages}. The caller owns them. Takes the stages,
         * unless it fails.
         */
        public TableRows newRows(ExecutionScope scope, ObjList<BatchOperator> stages) throws SqlException {
            final TableRows rows = new TableRows(newReader(scope), stages, scope.getDriverMemory());
            scan.onRead(scope, rows.getSource());
            return rows;
        }

        private FrameTable newTable(ExecutionScope scope) throws SqlException {
            final TableScan rows = scan.instantiate(scope);
            try {
                return new FrameTable(rows, right, filter != null, scope.getMemory());
            } catch (Throwable th) {
                Misc.free(rows, th);
                throw th;
            }
        }
    }
}
