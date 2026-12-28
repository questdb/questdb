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


package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.SegmentSpec;
import io.questdb.griffin.batch.expr.ExpressionPlanData;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.window.PhysicalWindowStep;
import io.questdb.griffin.batch.window.WindowStep;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the {@link StreamGroupBy} of a GROUP BY, whose rows arrive in the order of a key.
 */
public final class PhysicalStreamGroupBy extends PhysicalOperator<BatchOperator> {
    private final Handle<StreamGroups> groups = new Handle<>("stream groups");
    private final boolean isInDrivers;
    private final GroupSpec spec;

    private PhysicalStreamGroupBy(ExpressionPlanData planData, GroupSpec spec, boolean isInDrivers) {
        super(planData, BatchTraits.BLOCKING);
        this.spec = spec;
        this.isInDrivers = isInDrivers;
    }

    /**
     * Adds the GROUP BY {@code plan} over rows of {@code base}, which arrive in the order of its stream key, see
     * {@link AggregatePlan#getStreamKeyIndex()}, to {@code operators}, and returns what it makes of them.
     * {@code isInDrivers}: each driver of a segment runs one.
     */
    public static GroupSpec addTo(ObjList<PhysicalOperator<?>> operators, AggregatePlan plan, RecordMetadata base, boolean isInDrivers,
                           ExecutionScope scope) throws SqlException {
        final ExpressionPlanData planData = new ExpressionPlanData();
        try {
            final GroupSpec spec = GroupSpec.ofStream(plan, base, planData, scope);
            spec.addProjection(operators, scope);
            operators.add(new PhysicalStreamGroupBy(planData, spec, isInDrivers));
            addTextLimit(operators, spec, isInDrivers);
            return spec;
        } catch (Throwable th) {
            Misc.free(planData, th);
            throw th;
        }
    }

    /**
     * Adds the grouping {@code spec} of the rows of a SAMPLE BY, see {@link GroupSpec#ofSampleBy}, to {@code operators}. {@code isInDrivers}: see {@link #addTo(ObjList, AggregatePlan, RecordMetadata, boolean, ExecutionScope)}.
     */
    public static void addTo(ObjList<PhysicalOperator<?>> operators, GroupSpec spec, boolean isInDrivers, ExecutionScope scope) throws SqlException {
        spec.addProjection(operators, scope);
        operators.add(new PhysicalStreamGroupBy(new ExpressionPlanData(), spec, isInDrivers));
        addTextLimit(operators, spec, isInDrivers);
    }

    private static void addTextLimit(ObjList<PhysicalOperator<?>> operators, GroupSpec spec, boolean isInDrivers) {
        final IntList limits = spec.textLimits();
        if (limits != null) {
            operators.getLast().joinNext();
            final WindowStep step = WindowStep.ofTextLimits(spec.getMetadata(), limits);
            operators.add(isInDrivers ? PhysicalWindowStep.inDrivers(step, true) : new PhysicalWindowStep(step, null));
        }
    }

    @Override
    protected StreamGroupBy build(ExecutionScope scope, int driver) throws SqlException {
        final StreamKey key = spec.newStreamKey(scope);
        try {
            if (!isInDrivers) {
                return new StreamGroupBy(newGroups(scope, 0, null), 0, key, true, scope.getDriverMemory());
            }
            final StreamGroups shared = scope.get(groups);
            final StreamGroupBy stage = new StreamGroupBy(shared, driver, key, false, scope.getDriverMemory());
            shared.addDriver(driver, stage);
            return stage;
        } catch (Throwable th) {
            Misc.free(key, th);
            throw th;
        }
    }

    @Override
    public void buildShared(ExecutionScope scope, SegmentSpec segment, int stage) throws SqlException {
        assert isInDrivers;
        final Handle<FirstObservation> firstHandle = spec.getFirstObservationHandle();
        final FirstObservation first = firstHandle != null ? scope.shared(firstHandle, FirstObservation::new) : null;
        final StreamGroups shared = newGroups(scope, stage + 1, first);
        try {
            segment.own(shared);
        } catch (Throwable th) {
            Misc.free(shared, th);
            throw th;
        }
        segment.addLateRows(shared, stage + 1, -1);
        scope.put(groups, shared);
    }

    private StreamGroups newGroups(ExecutionScope scope, int entryStage, @Nullable FirstObservation first) throws SqlException {
        return new StreamGroups(spec, spec.bind(scope), entryStage, scope.getMemory(), first);
    }
}
