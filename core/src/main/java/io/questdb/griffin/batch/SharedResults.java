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

package io.questdb.griffin.batch;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

/**
 * The rows that several consumers of a plan read, the result of an aggregate, which the generation computes once:
 * the generation records them before it describes the plan, see {@link #collectSharedReads}, describes the producer of
 * each shared result where it first needs it, and reads the result where each consumer reads the rows.
 */
final class SharedResults {
    private final BatchPlanGenerator generator;
    private final GenerationState state;
    // the plans whose rows several consumers read, each with the result that computes them once
    private final ObjList<LogicalPlan> sharedPlans = new ObjList<>();
    // the plans whose rows the generator reads from a shared result instead of generating them, by its columns
    private final ObjList<IntList> sharedReadColumns = new ObjList<>();
    private final IntList sharedReadResults = new IntList();
    private final ObjList<LogicalPlan> sharedReads = new ObjList<>();
    private final ObjList<SharedResultDescriptor> sharedResults = new ObjList<>();

    SharedResults(BatchPlanGenerator generator) {
        this.generator = generator;
        this.state = generator.state;
    }

    private void addSharedRead(LogicalPlan read, LogicalPlan producer, IntList columns) {
        int index = sharedPlans.indexOf(producer);
        if (index < 0) {
            index = sharedPlans.size();
            sharedPlans.add(producer);
            sharedResults.add(new SharedResultDescriptor(index + 1));
        }
        sharedReads.add(read);
        sharedReadResults.add(index);
        sharedReadColumns.add(columns);
    }

    /**
     * Describes the producer of the shared result at {@code index} once, where the generator first needs it.
     */
    private SharedResultDescriptor sharedResult(int index) throws SqlException {
        final SharedResultDescriptor result = sharedResults.getQuick(index);
        if (!result.hasProducer()) {
            result.setDescribing(true);
            final Subplan producer;
            try {
                producer = generator.subplan(sharedPlans.getQuick(index));
            } finally {
                result.setDescribing(false);
            }
            result.setProducer(producer.pipeline(), producer.metadata(), producer.node());
        }
        return result;
    }

    /**
     * Releases the generation's references on the producers of the shared results it described, which their readers
     * keep.
     */
    private void clearSharedResults() {
        Throwable failure = null;
        for (int i = 0, n = sharedResults.size(); i < n; i++) {
            failure = sharedResults.getQuick(i).release(failure);
        }
        sharedResults.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Records the rows that several consumers read, so that the generator computes them once: the master input a
     * decorrelation domain reads through a {@link io.questdb.griffin.plan.logical.SourceReadPlan}, and the domain a
     * {@link io.questdb.griffin.plan.logical.DomainReadPlan} reads. The plan a consumer would otherwise generate again
     * is not generated, nor walked.
     */
    void collectSharedReads(LogicalPlan plan) {
        if (sharedReads.indexOf(plan) >= 0) {
            return;
        }
        if (plan instanceof ReadPlan read) {
            final LogicalPlan producer = read.getTarget();
            final OutputSchema targetOutput = producer.getOutput();
            final IntList targetIds = read.getTargetColumnIds();
            final IntList columns = new IntList(targetIds.size());
            for (int i = 0, n = targetIds.size(); i < n; i++) {
                columns.add(targetOutput.getColumnIndexById(targetIds.getQuick(i)));
            }
            addSharedRead(read, producer, columns);
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            collectSharedReads(plan.inputAt(i));
        }
    }

    /**
     * Releases what the generation recorded of the rows that several consumers read, and its references on the
     * producers of the shared results it described, which their readers keep.
     */
    void clear() {
        sharedPlans.clear();
        clearSharedResults();
        sharedReads.clear();
        sharedReadResults.clear();
        sharedReadColumns.clear();
    }

    /**
     * Whether the generator reads the rows of {@code plan} from a shared result: it produces one, see
     * {@link #sharedProducer}, or it reads one, see {@link #sharedRead}.
     */
    boolean isShared(LogicalPlan plan) {
        return sharedProducer(plan) >= 0 || sharedRead(plan) >= 0;
    }

    /**
     * Whether any plan along the single-input chain from {@code plan} down to {@code target} (inclusive) is shared.
     */
    boolean isSharedUpTo(LogicalPlan plan, LogicalPlan target) {
        for (LogicalPlan current = plan; current != null; current = current.inputCount() == 1 ? current.inputAt(0) : null) {
            if (isShared(current)) {
                return true;
            }
            if (current == target) {
                return false;
            }
        }
        return false;
    }

    /**
     * Reads every column of the shared result at {@code index} where its producer stands in the plan.
     */
    Subplan producerSubplan(int index, int base) throws SqlException {
        final SharedResultDescriptor result = sharedResult(index);
        final RecordMetadata metadata = result.getMetadata();
        final IntList columns = new IntList(metadata.getColumnCount());
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            columns.add(i);
        }
        return generator.pipeline(result.newReader(columns), metadata, result.getProducerNode(), base, state.chain.size() - 1, null, null,
                new ObjList<>(), new ObjList<>());
    }

    /**
     * Reads the plan of the shared read at {@code index} from the columns of its shared result.
     */
    Subplan sharedReadSubplan(int index, int base) throws SqlException {
        final SharedResultDescriptor result = sharedResult(sharedReadResults.getQuick(index));
        final LogicalPlan read = sharedReads.getQuick(index);
        final IntList columns = sharedReadColumns.getQuick(index);
        final OutputSchema output = read.getOutput();
        final RecordMetadata producer = result.getMetadata();
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        for (int i = 0, n = columns.size(); i < n; i++) {
            assert producer.getColumnType(columns.getQuick(i)) == output.getColumnType(i) : "shared result differs from the plan its reader reads";
            metadata.add(TableColumnMetadata.copyOf(producer, columns.getQuick(i), SqlUtil.toColumnName(output.getColumnName(i))));
        }
        metadata.setTimestampIndex(PhysicalProperties.timestampIndex(read));
        return generator.pipeline(result.newReader(columns), metadata, new ExplainNode("Shared Read #" + result.getId()).output(output), base,
                state.chain.size() - 1, null, null, new ObjList<>(), new ObjList<>());
    }

    /**
     * The index of the shared read of {@code plan}, whose rows the generator reads from the columns of a shared result,
     * or -1.
     */
    int sharedRead(LogicalPlan plan) {
        return sharedReads.indexOf(plan);
    }

    /**
     * The index of the shared result {@code plan} produces, or -1, also while the producer generates.
     */
    int sharedProducer(LogicalPlan plan) {
        final int index = sharedPlans.indexOf(plan);
        return index < 0 || sharedResults.getQuick(index).isDescribing() ? -1 : index;
    }
}
