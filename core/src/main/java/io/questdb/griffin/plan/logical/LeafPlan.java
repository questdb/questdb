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


package io.questdb.griffin.plan.logical;

/**
 * A node without inputs, which tree walks and rewrites stop at: a scan of a table, the rows of a table function, or a
 * read of the rows the generator builds for another plan, see {@link ReadPlan}.
 */
public abstract sealed class LeafPlan extends LogicalPlan permits FunctionSourcePlan, ReadPlan, ScanPlan {

    @Override
    public final LogicalPlan inputAt(int index) {
        throw new IndexOutOfBoundsException("leaf has no input: " + index);
    }

    @Override
    public final int inputCount() {
        return 0;
    }

    @Override
    public final void replaceInput(int index, LogicalPlan input) {
        throw new IndexOutOfBoundsException("leaf has no input: " + index);
    }

    /**
     * A leaf defines each of its columns, reading no input.
     */
    @Override
    public final void visitOutputReads(int outputIndex, PlanExpressionVisitor visitor) {
    }
}
