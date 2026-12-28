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


package io.questdb.griffin.batch.scan;

import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.plan.PhysicalPipeline;
import io.questdb.griffin.batch.plan.PhysicalSource;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * The description of the rows of an input that the plan proves empty, see {@link EmptyScan}: each execution builds the
 * input, which its empty source owns and never opens, and checks at each opening the reads of the tables that the
 * input's instantiation added to the execution, its table scans and its reads of tables the plan proves empty.
 */
public final class PhysicalEmptied extends PhysicalSource<BatchSource> {
    private final PhysicalPipeline input;

    /**
     * Takes {@code input}.
     */
    public PhysicalEmptied(PhysicalPipeline input) {
        this.input = input;
    }

    @Override
    public void addTo(PipelineGraph graph, int reader) {
        graph.addOptional(input, reader);
    }

    @Override
    protected void freeOwned() {
        Misc.free(input);
    }

    @Override
    protected EmptyScan build(ExecutionScope scope, int driver) throws SqlException {
        final int scanLo = scope.getTableScanCount();
        final int emptyReadLo = scope.getEmptyReadCount();
        final BatchPipeline generated = input.instantiate(scope);
        try {
            final int scanHi = scope.getTableScanCount();
            final int emptyReadHi = scope.getEmptyReadCount();
            final ObjList<PartitionFrameCursorFactory> frames = new ObjList<>(scanHi - scanLo + emptyReadHi - emptyReadLo);
            for (int i = scanLo; i < scanHi; i++) {
                frames.add(scope.getTableScan(i));
            }
            for (int i = emptyReadLo; i < emptyReadHi; i++) {
                frames.add(scope.getEmptyRead(i));
            }
            return new EmptyScan(frames, generated);
        } catch (Throwable th) {
            Misc.free(generated, th);
            throw th;
        }
    }
}
