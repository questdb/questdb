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

import io.questdb.griffin.model.QueryModel;
import io.questdb.std.Mutable;
import io.questdb.std.ObjectFactory;
import org.jetbrains.annotations.Nullable;

/**
 * A sub-query of the statement, shared by every {@link CursorExpression} that reads it: its plan, the first column id
 * the plan does not use, the nesting depth it bound at, whether every evaluation within one execution yields the same
 * rows, the parsed sub-query it binds and, while the statement binds, the output it bound to, which a worker clone of a
 * consumer describes the sub-query by.
 */
public final class Subquery implements Mutable {
    public static final ObjectFactory<Subquery> FACTORY = Subquery::new;
    private final OutputSchema boundOutput = new OutputSchema();
    private int depth;
    private boolean isCorrelated;
    private boolean isStable;
    private LogicalPlan root;
    private QueryModel source;

    @Override
    public void clear() {
        depth = 0;
        isCorrelated = false;
        isStable = false;
        root = null;
        source = null;
        boundOutput.clearAndTrim();
    }

    /**
     * The output of the sub-query as it bound, before the optimiser rewrote its plan.
     */
    public OutputSchema getBoundOutput() {
        return boundOutput;
    }

    public int getDepth() {
        return depth;
    }

    public LogicalPlan getRoot() {
        return root;
    }

    /**
     * The parsed sub-query of the SQL text that the plan binds. One sub-query of the text can bind several times, each
     * a sub-query of its own: the range filter, the grid and the fill of a SAMPLE BY each bind its FROM and TO.
     */
    public @Nullable QueryModel getSource() {
        return source;
    }

    /**
     * Whether the sub-query reads a column of the block whose WHERE clause reads it as a value, or of a scope enclosing
     * that block, see {@link io.questdb.griffin.SubqueryCompiler#bindSubquery}: it then yields a value per row of
     * the block, and the block joins its plan as a dependent step rather than evaluating it once.
     */
    public boolean isCorrelated() {
        return isCorrelated;
    }

    public boolean isStable() {
        return isStable;
    }

    public Subquery of(LogicalPlan root, int depth, boolean isStable) {
        return of(root, depth, isStable, null);
    }

    public Subquery of(LogicalPlan root, int depth, boolean isStable, @Nullable QueryModel source) {
        this.root = root;
        this.depth = depth;
        this.isCorrelated = false;
        this.isStable = isStable;
        this.source = source;
        boundOutput.copyFrom(root.getOutput());
        return this;
    }

    /**
     * Describes a correlated sub-query, see {@link #isCorrelated}, which no statement evaluates on its own.
     */
    public Subquery ofCorrelated(LogicalPlan root, int depth, QueryModel source) {
        of(root, depth, false, source);
        isCorrelated = true;
        return this;
    }

    public void setRoot(LogicalPlan root) {
        this.root = root;
    }
}
