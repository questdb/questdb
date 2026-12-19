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

import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.QuietCloseable;

final class BatchLatestPredicate implements QuietCloseable {
    final IntHashSet columns = new IntHashSet();
    private final BatchExpression expression;
    private int next;
    private boolean resuming;

    BatchLatestPredicate(BoundExpression predicate, OutputSchema input, RecordMetadata metadata,
                         FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        expression = BatchExpression.compilePredicate(predicate, input, metadata, instantiator, context);
        if (expression.observesInput) {
            for (int i = 0; i < metadata.getColumnCount(); i++) {
                columns.add(i);
            }
        } else {
            final IntList ids = new IntList();
            LogicalPlans.collectInputColumnIds(predicate, input, ids);
            for (int i = 0; i < ids.size(); i++) {
                columns.add(input.getColumnIndexById(ids.getQuick(i)));
            }
        }
    }

    @Override
    public void close() {
        expression.close();
    }

    int first(BatchView batch) {
        if (!BoundExpression.isVolatile(expression.flags) && !expression.observesInput && expression.canReadAhead() && batch.getRowCount() > 1) {
            final DirectIntList matches = batch.getIntList(1);
            matches.clear();
            expression.select(batch, matches);
            return matches.size() > 0 ? matches.get(0) : -1;
        }
        expression.bind(batch);
        for (; next < batch.getRowCount(); next++) {
            if (!resuming) {
                expression.clearSavedArguments();
            }
            resuming = false;
            try {
                if (expression.get(next) != 0) {
                    final int winner = next;
                    next = 0;
                    return winner;
                }
            } catch (QueryPendingException pending) {
                resuming = true;
                throw pending;
            }
        }
        next = 0;
        return -1;
    }

    void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
        expression.open(input, context);
        next = 0;
        resuming = false;
    }

    Throwable release(Throwable failure) {
        return expression.release(failure);
    }

    /**
     * The description of the candidate predicate of a latest read through the index, which the source of each driver
     * of the read's segment evaluates: each execution builds one for each driver, with the overloads the build of the
     * plan's first execution selected. The scan declares the candidate predicate's sub-queries before the drivers build it.
     */
    static final class Descriptor extends Described<BatchLatestPredicate> {
        private final OutputSchema input;
        private final RecordMetadata metadata;
        private final BoundExpression predicate;

        /**
         * The predicate over {@code input}, the columns of the rows of {@code metadata} the scan reads.
         */
        Descriptor(BoundExpression predicate, OutputSchema input, RecordMetadata metadata) {
            this.predicate = predicate;
            this.input = input;
            this.metadata = metadata;
        }

        @Override
        BatchLatestPredicate build(ExecutionScope scope, int driver) throws SqlException {
            return new BatchLatestPredicate(predicate, input, metadata, scope.getFunctionInstantiator(), scope.getExecutionContext());
        }
    }
}
