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

package io.questdb.griffin.bind;

import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.RetainedCapacity;
import io.questdb.std.RetainedRoom;
import io.questdb.std.Trimmable;
import org.jetbrains.annotations.TestOnly;

/**
 * One {@link BindScope} per nesting depth of the compiler's statements: the statement binds at depth 0 and a
 * sub-query one depth deeper than the query that contains it. Queries bind one at a time at each depth, a sub-query
 * only inside the query that contains it, so the scope of a depth serves every sub-query of that depth. Generating a
 * sub-query enters the depth it bound at. Clearing the stack keeps the scopes of the depths its recent uses reached,
 * see {@link RetainedCapacity}, and of at least the first {@link #MIN_RETAINED_DEPTH} depths, and drops deeper ones.
 * It replaces a scope whose lists and sets keep more room than the recent uses of its depth needed, and than
 * {@link OutputSchema#MAX_RETAINED_CAPACITY}, with an empty one.
 */
public final class BindScopeStack implements Mutable {
    static final int MIN_RETAINED_DEPTH = 32;
    private final RetainedCapacity retainedScopeCapacity = new RetainedCapacity(MIN_RETAINED_DEPTH);
    private final ObjList<DepthScope> scopes = new ObjList<>();
    private BindScope current;
    private int depth;
    private int peakScopeCount;
    private int usedScopeCount;

    public BindScopeStack() {
        current = scopeAt(0);
    }

    @Override
    public void clear() {
        depth = 0;
        final int retainedScopeCount = retainedScopeCapacity.endUse(Math.max(peakScopeCount, usedScopeCount));
        peakScopeCount = 0;
        usedScopeCount = 1;
        if (scopes.size() > retainedScopeCount) {
            scopes.remove(retainedScopeCount, scopes.size() - 1);
        }
        for (int i = 0, n = scopes.size(); i < n; i++) {
            final DepthScope scope = scopes.getQuick(i);
            scope.room.clearAndTrim(scope);
        }
        current = scopes.getQuick(0).scope;
    }

    /**
     * Resets active scopes without ending the statement's retention window.
     */
    public void reset() {
        depth = 0;
        for (int i = 0, n = usedScopeCount; i < n; i++) {
            scopes.getQuick(i).scope.clear();
        }
        peakScopeCount = Math.max(peakScopeCount, usedScopeCount);
        current = scopes.getQuick(0).scope;
        usedScopeCount = 1;
    }

    /**
     * Lets the names of the sub-query that binds at the current depth read the columns of {@code correlationScope},
     * the inputs of the block whose WHERE clause reads the sub-query as a value, and those of the scopes in which the
     * enclosing depth {@code enclosingDepth} reads outer columns, as a LATERAL body reads the inputs before it. They
     * make the depth no LATERAL body, see {@link BindScope#hasOuterScopes}. Call after {@link #clearCurrent}.
     */
    public void addCorrelationScopes(int enclosingDepth, OutputSchema correlationScope) {
        final BindScope.OuterScope outer = current.outer();
        final BindScope enclosingScope = scopes.getQuick(enclosingDepth).scope;
        final BindScope.OuterScope enclosing = enclosingScope.outerOrNull();
        if (enclosing != null) {
            for (int i = 0, n = enclosing.scopes.size(); i < n; i++) {
                if (!enclosing.isHidden(i)) {
                    outer.push(enclosing.scopes.getQuick(i), enclosing.isLateral(i), enclosing.enclosingWithClauses.getQuick(i));
                }
            }
        }
        outer.push(correlationScope, false, enclosingScope.currentWithClauses);
        outer.correlationScopeCount = outer.scopes.size();
    }

    /**
     * Clears the current scope for the query that binds in it next.
     */
    public void clearCurrent() {
        current.clear();
    }

    public int depth() {
        return depth;
    }

    /**
     * Makes the scope of the depth current and returns the depth that was, for the caller to enter again.
     */
    public int enter(int depth) {
        final int previous = this.depth;
        this.depth = depth;
        current = scopeAt(depth);
        return previous;
    }

    /**
     * Whether a column the ids from {@code lo} on name belongs to a scope that the sub-query bound at {@code depth}
     * could correlate with, see {@link #addCorrelationScopes}.
     */
    public boolean hasCorrelationColumn(int depth, IntList columnIds, int lo) {
        final BindScope.OuterScope outer = scopes.getQuick(depth).scope.outerOrNull();
        if (outer == null) {
            return false;
        }
        for (int i = lo, n = columnIds.size(); i < n; i++) {
            final int columnId = columnIds.getQuick(i);
            for (int s = 0; s < outer.correlationScopeCount; s++) {
                if (outer.scopes.getQuick(s).getColumnIndexById(columnId) > -1) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Returns the largest room, in values, that a list or set of a scope keeps, see {@link BindScope#capacity()}.
     */
    @TestOnly
    public int getScopeCapacity() {
        int capacity = 0;
        for (int i = 0, n = scopes.size(); i < n; i++) {
            capacity = Math.max(capacity, scopes.getQuick(i).capacity());
        }
        return capacity;
    }

    @TestOnly
    public int scopeCount() {
        return scopes.size();
    }

    private BindScope scopeAt(int depth) {
        while (scopes.size() <= depth) {
            scopes.add(new DepthScope());
        }
        usedScopeCount = Math.max(usedScopeCount, depth + 1);
        return scopes.getQuick(depth).scope;
    }

    /**
     * The scope of the query binding now.
     */
    BindScope current() {
        return current;
    }

    /**
     * The scope of one depth with the room it needed in the recent uses of the depth, see {@link BindScope#capacity()}
     * and {@link BindScope#takePeakSize()}. Trimming it replaces the scope with an empty one.
     */
    private static final class DepthScope implements Trimmable {
        private final RetainedRoom room = new RetainedRoom(OutputSchema.MAX_RETAINED_CAPACITY);
        private BindScope scope = new BindScope();

        @Override
        public int capacity() {
            return scope.capacity();
        }

        @Override
        public void clear() {
            scope.clear();
        }

        @Override
        public void restoreInitialCapacity() {
            scope = new BindScope();
        }

        @Override
        public int takePeakSize() {
            return scope.takePeakSize();
        }
    }
}
