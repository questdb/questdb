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

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.PlanSink;
import org.jetbrains.annotations.Nullable;

/**
 * A shared cursor of the factory of a join input that a decorrelation domain of a later step of the same join reads,
 * see {@link io.questdb.griffin.plan.logical.SourceReadPlan}. The join's plan shows the input's factory at the input's
 * place, so this plan names the input instead of repeating its factory: a domain of a nested LATERAL join reads a
 * join input that holds the domains of the joins nested in it, and repeating the input at every level would double
 * the plan at each one.
 */
public class SourceReadRecordCursorFactory extends SharedRecordCursorFactory {
    private final @Nullable String sourceName;

    public SourceReadRecordCursorFactory(RecordCursorFactory primaryFactory, int sharedId, @Nullable String sourceName) {
        super(primaryFactory, sharedId);
        this.sourceName = sourceName;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("(Shared)");
        if (sourceName != null) {
            sink.attr("source").val(sourceName);
        }
    }
}
