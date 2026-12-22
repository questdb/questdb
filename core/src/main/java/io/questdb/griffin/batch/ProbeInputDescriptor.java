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
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the input of the lanes of an INTERSECT or EXCEPT that a partial aggregate reads, see
 * {@link BatchSetDirectory.ProbeInput}: the left branch, whose rows probe the tuples of the set's directory, and the
 * right branch, whose lanes build them first. Each execution builds both branches in order and, where the left branch
 * is the driver segment of a scan whose drivers probe directly, finds that segment under {@code scan}. Owns the
 * descriptors of the branches.
 */
final class ProbeInputDescriptor extends SourceDescriptor<BatchSetDirectory.ProbeInput> {
    private final PipelineDescriptor build;
    private final PipelineDescriptor left;
    private final @Nullable Handle<DriverSegment> scan;

    /**
     * {@code scan}: the segment of the left branch's scan, whose drivers probe the directory once the build finishes,
     * or null where the left branch's rows probe it in the lanes of a fan-out.
     */
    ProbeInputDescriptor(PipelineDescriptor left, PipelineDescriptor build, @Nullable Handle<DriverSegment> scan) {
        this.left = left;
        this.build = build;
        this.scan = scan;
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, left), build));
    }

    /**
     * What EXPLAIN shows of the input: its labels over the left branch, then the right one, whose tuples the build adds.
     */
    @Override
    ExplainNode explain() {
        return explainOver(left.explain(), build.explain());
    }

    @Override
    BatchSetDirectory.ProbeInput build(ExecutionScope scope, int driver) throws SqlException {
        final BatchPipeline probing = left.instantiate(scope);
        BatchPipeline building = null;
        try {
            building = build.instantiate(scope);
            return new BatchSetDirectory.ProbeInput(probing, building, scan != null ? scope.get(scan) : null);
        } catch (Throwable th) {
            Misc.free(building, th);
            Misc.free(probing, th);
            throw th;
        }
    }
}
