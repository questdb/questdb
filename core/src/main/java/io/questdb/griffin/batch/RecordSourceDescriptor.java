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
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;

/**
 * The description of a {@link BatchRecordSource}: the pipeline whose rows, of {@code metadata}, the source delivers as
 * the fields of one RECORD column. Each execution builds the source over the pipeline it builds from the descriptor,
 * which the descriptor owns.
 */
final class RecordSourceDescriptor extends SourceDescriptor<BatchRecordSource> {
    private final PipelineDescriptor fields;
    private final RecordMetadata metadata;

    /**
     * Takes {@code fields}.
     */
    RecordSourceDescriptor(PipelineDescriptor fields, RecordMetadata metadata) {
        this.fields = fields;
        this.metadata = metadata;
    }

    @Override
    public void close() {
        Misc.free(fields);
    }

    /**
     * What EXPLAIN shows of the source: its labels over the pipeline of the fields.
     */
    @Override
    ExplainNode explain() {
        return explainOver(fields.explain(), null);
    }

    @Override
    BatchRecordSource build(ExecutionScope scope, int driver) throws SqlException {
        final BatchPipeline pipeline = fields.instantiate(scope);
        try {
            return new BatchRecordSource(pipeline, metadata);
        } catch (Throwable th) {
            Misc.free(pipeline, th);
            throw th;
        }
    }
}
