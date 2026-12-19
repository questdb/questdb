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
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.jit.CompiledFilterIRSerializer;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The compiled filters of the predicates a generation compiles, which the filters of the generation share: compiled
 * once per generation for each input a predicate reads, and the JIT code once per plan, see {@link BatchArtifactCache}.
 * The generation clears them as it ends, see {@link #clear}.
 */
final class CompiledPredicates implements FilterDescriptor.JitSource {
    // the compiled filter of each predicate the generation compiled, by the input it reads, which the filters share
    private final ObjList<CompiledPredicate> compiledPredicates = new ObjList<>();
    private final BatchPlanGenerator generator;
    private final GenerationState state;
    private CompiledFilterIRSerializer jitSerializer;

    CompiledPredicates(BatchPlanGenerator generator) {
        this.generator = generator;
        this.state = generator.state;
    }

    /**
     * The compiled filter of {@code predicate} over rows of {@code metadata}, which the caller owns, or null: compiled
     * once per generation for each input it reads, and the JIT code once per plan, see {@link BatchArtifactCache}.
     */
    @Override
    public @Nullable BatchCompiledFilter.Template compile(BoundExpression predicate, OutputSchema input, RecordMetadata metadata) throws SqlException {
        final SqlExecutionContext context = state.context();
        if (generator.updateTable != null && !context.isWalApplication()) {
            return null;
        }
        for (int i = 0, n = compiledPredicates.size(); i < n; i++) {
            final CompiledPredicate compiled = compiledPredicates.getQuick(i);
            if (compiled.predicate == predicate && compiled.input == input && compiled.metadata == metadata) {
                return compiled.template != null ? compiled.template.share() : null;
            }
        }
        if (jitSerializer == null) {
            jitSerializer = new CompiledFilterIRSerializer();
        }
        final BatchCompiledFilter.Template template = BatchCompiledFilter.compile(jitSerializer, generator.configuration, predicate, input, metadata, context, generator.artifacts);
        try {
            compiledPredicates.add(new CompiledPredicate(predicate, input, metadata, template));
        } catch (Throwable th) {
            Misc.free(template, th);
            throw th;
        }
        generator.hasCompiledFilter |= template != null;
        return template != null ? template.share() : null;
    }

    /**
     * Frees the compiled filters of the generation, which the filters it described share.
     */
    void clear() {
        Throwable failure = null;
        for (int i = 0, n = compiledPredicates.size(); i < n; i++) {
            failure = Misc.freeBestEffort(failure, compiledPredicates.getQuick(i).template);
        }
        compiledPredicates.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    private record CompiledPredicate(BoundExpression predicate, OutputSchema input, RecordMetadata metadata, @Nullable BatchCompiledFilter.Template template) {
    }
}
