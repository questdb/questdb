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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.std.BitSet;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link BatchProjection} over rows of {@code base}: the projection, its output metadata and what
 * the build of the plan's first execution found out as the plan was described, the projection's traits and the
 * overloads its kernels select. Each execution builds the kernels of each driver's projection again.
 */
final class ProjectionDescriptor extends OperatorDescriptor<BatchProjection> {
    private final RecordMetadata base;
    // the result feeds a table writer, which reads the text of the casts to SYMBOL the projection computes
    private final boolean isTextResult;
    private final GenericRecordMetadata metadata = new GenericRecordMetadata();
    private final ProjectPlan project;

    ProjectionDescriptor(ProjectPlan project, RecordMetadata base, boolean isTextResult) {
        super(null);
        assert !BatchOperatorLowering.isReferencing(project);
        this.project = project;
        this.base = base;
        this.isTextResult = isTextResult;
    }

    /**
     * The casts to SYMBOL of a projection a table writer reads, which reads their text alone: legacy's writer reads the
     * text of a cast to SYMBOL, so its dictionary mints no key, and the projection writes the text.
     */
    private static @Nullable BitSet textSymbols(RecordMetadata metadata, ObjList<BatchExpression> kernels) {
        BitSet columns = null;
        for (int i = 0, n = kernels.size(); i < n; i++) {
            final BatchExpression kernel = kernels.getQuick(i);
            if (kernel != null && kernel.isSymbolCast() && ColumnType.isSymbol(metadata.getColumnType(i))) {
                if (columns == null) {
                    columns = new BitSet();
                }
                columns.set(i);
            }
        }
        return columns;
    }

    RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * The build that describes the plan lays out the output columns into the descriptor's metadata, which later builds
     * read.
     */
    @Override
    BatchProjection build(ExecutionScope scope, int driver) throws SqlException {
        final IntList inputIndexes = new IntList(project.getExpressions().size());
        final ObjList<BatchExpression> kernels = new ObjList<>(inputIndexes.capacity());
        BatchOperatorLowering.projectionColumns(project, base, isDescribed() ? new GenericRecordMetadata() : metadata, inputIndexes, null, false,
                scope.getFunctionInstantiator(), scope.getExecutionContext(), null, kernels);
        // a projection of input columns alone is a selection
        final ObjList<BatchExpression> computed = inputIndexes.contains(-1) ? kernels : null;
        return new BatchProjection(metadata, inputIndexes, computed, PlanRules.firstUnstable(project.getExpressions()) != null,
                isTextResult && computed != null ? textSymbols(metadata, computed) : null);
    }
}
