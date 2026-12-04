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

package io.questdb.griffin.engine.join;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import org.jetbrains.annotations.Nullable;

/**
 * Thin wrapper that delegates to a shared factory's materialized data
 * via {@link RecordCursorFactory#getSharedCursor(SqlExecutionContext, int)}.
 * Multiple instances with different sharedIds share the same underlying
 * execution without re-scanning the base data.
 * <p>
 * This factory does not own {@code primaryFactory} and intentionally
 * does not override {@code _close()} — ownership belongs to the node
 * in the main factory tree that holds the primary factory directly.
 */
public class SharedRecordCursorFactory extends AbstractRecordCursorFactory {
    private final RecordCursorFactory primaryFactory;
    private final int sharedId;
    private final @Nullable String sourceName;

    public SharedRecordCursorFactory(RecordCursorFactory primaryFactory, int sharedId) {
        this(primaryFactory, sharedId, null);
    }

    /**
     * A shared cursor whose plan names the join input {@code sourceName} instead of repeating its factory, unless the
     * name is null: a decorrelation domain of a later step of the same join reads the input, see
     * {@link io.questdb.griffin.plan.logical.SourceReadPlan}, and the join's plan shows the input's factory at the
     * input's place. A domain of a nested LATERAL join reads a join input that holds the domains of the joins nested in
     * it, so repeating the input at every level would double the plan at each one.
     */
    public SharedRecordCursorFactory(RecordCursorFactory primaryFactory, int sharedId, @Nullable String sourceName) {
        super(primaryFactory.getMetadata());
        this.primaryFactory = primaryFactory;
        this.sharedId = sharedId;
        this.sourceName = sourceName;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        return primaryFactory.getSharedCursor(executionContext, sharedId);
    }

    @Override
    public boolean isRewindRecomputing() {
        return primaryFactory.isRewindRecomputing();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return primaryFactory.recordCursorSupportsRandomAccess();
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("(Shared)");
        if (sourceName == null) {
            sink.child(primaryFactory);
        } else {
            sink.attr("source").val(sourceName);
        }
    }

    // Shares a single underlying factory without exposing it through getBaseFactory(), so the
    // external-source property is propagated explicitly rather than via the fail-open default.
    //
    // This is a structural contract, not a load-bearing step in the mat-view rejection guard: as
    // noted above, the primary is always also held directly by a node in the main factory tree,
    // so that node gives the guard a second route to the same leaf and rejection does not depend
    // on this override. It exists so the factory does not misreport itself to a future consumer
    // that walks a sub-tree in isolation. Pinned by SharedRecordCursorFactoryExternalSourceTest,
    // which asserts the property on the factory directly - an end-to-end mat-view probe cannot
    // distinguish its presence from its absence.
    @Override
    public boolean usesExternalDataSource() {
        return primaryFactory.usesExternalDataSource();
    }
}
