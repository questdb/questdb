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

import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.RetainedCapacity;
import org.jetbrains.annotations.TestOnly;

/**
 * One {@link BindScope} per nesting depth of the compiler's statements: the statement binds at depth 0 and a
 * sub-query one depth deeper than the query that contains it. Queries bind one at a time at each depth, a sub-query
 * only inside the query that contains it, so the scope of a depth serves every sub-query of that depth. Generating a
 * sub-query enters the depth it bound at. Clearing the stack keeps the scopes of the depths its recent uses reached,
 * see {@link RetainedCapacity}, and of at least the first {@link #MIN_RETAINED_DEPTH} depths, and drops deeper ones.
 */
public final class BindScopeStack implements Mutable {
    static final int MIN_RETAINED_DEPTH = 32;
    private final RetainedCapacity retainedScopeCapacity = new RetainedCapacity(MIN_RETAINED_DEPTH);
    private final ObjList<BindScope> scopes = new ObjList<>();
    private BindScope current;
    private int depth;
    private int peakScopeCount;
    private int usedScopeCount;

    public BindScopeStack() {
        current = scopeAt(0);
    }

    @Override
    public void clear() {
        reset();
        final int retainedScopeCount = retainedScopeCapacity.endUse(peakScopeCount);
        peakScopeCount = 0;
        if (scopes.size() > retainedScopeCount) {
            scopes.remove(retainedScopeCount, scopes.size() - 1);
        }
    }

    /**
     * Resets active scopes without ending the statement's retention window.
     */
    public void reset() {
        depth = 0;
        for (int i = 0, n = usedScopeCount; i < n; i++) {
            scopes.getQuick(i).clear();
        }
        peakScopeCount = Math.max(peakScopeCount, usedScopeCount);
        current = scopes.getQuick(0);
        usedScopeCount = 1;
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

    @TestOnly
    public Mutable aggregateScopeForTesting(int depth) {
        return scopes.getQuick(depth).aggregateOrNull();
    }

    @TestOnly
    public Mutable cursorScopeForTesting(int depth) {
        return scopes.getQuick(depth).cursorOrNull();
    }

    @TestOnly
    public boolean hasAggregateScope(int depth) {
        return scopes.getQuick(depth).hasAggregateScope();
    }

    @TestOnly
    public boolean hasCursorScope(int depth) {
        return scopes.getQuick(depth).hasCursorScope();
    }

    @TestOnly
    public boolean hasJoinScope(int depth) {
        return scopes.getQuick(depth).hasJoinScope();
    }

    @TestOnly
    public boolean hasNonTimestampReferenceIds(int depth) {
        return scopes.getQuick(depth).hasNonTimestampReferenceIds();
    }

    @TestOnly
    public boolean hasOrderOutputIndexes(int depth) {
        return scopes.getQuick(depth).hasOrderOutputIndexes();
    }

    @TestOnly
    public boolean hasOuterScope(int depth) {
        return scopes.getQuick(depth).hasOuterScope();
    }

    @TestOnly
    public boolean hasPivotScope(int depth) {
        return scopes.getQuick(depth).hasPivotScope();
    }

    @TestOnly
    public boolean hasReferenceScope(int depth) {
        return scopes.getQuick(depth).hasReferenceScope();
    }

    @TestOnly
    public boolean hasSampleByScope(int depth) {
        return scopes.getQuick(depth).hasSampleByScope();
    }

    @TestOnly
    public boolean hasSelectAliasIndexes(int depth) {
        return scopes.getQuick(depth).hasSelectAliasIndexes();
    }

    @TestOnly
    public boolean hasSubstitutionScope(int depth) {
        return scopes.getQuick(depth).hasSubstitutionScope();
    }

    @TestOnly
    public boolean hasTranslatingAliases(int depth) {
        return scopes.getQuick(depth).hasTranslatingAliases();
    }

    @TestOnly
    public boolean hasTranslatingCopyIds(int depth) {
        return scopes.getQuick(depth).hasTranslatingCopyIds();
    }

    @TestOnly
    public boolean hasWindowScope(int depth) {
        return scopes.getQuick(depth).hasWindowScope();
    }

    @TestOnly
    public Mutable joinScopeForTesting(int depth) {
        return scopes.getQuick(depth).joinOrNull();
    }

    @TestOnly
    public Mutable outerScopeForTesting(int depth) {
        return scopes.getQuick(depth).outerOrNull();
    }

    @TestOnly
    public Mutable pivotScopeForTesting(int depth) {
        return scopes.getQuick(depth).pivotOrNull();
    }

    @TestOnly
    public Mutable sampleByScopeForTesting(int depth) {
        return scopes.getQuick(depth).sampleByOrNull();
    }

    @TestOnly
    public int scopeCount() {
        return scopes.size();
    }

    @TestOnly
    public Mutable substitutionScopeForTesting(int depth) {
        return scopes.getQuick(depth).substitutionOrNull();
    }

    @TestOnly
    public Mutable windowScopeForTesting(int depth) {
        return scopes.getQuick(depth).windowOrNull();
    }

    private BindScope scopeAt(int depth) {
        while (scopes.size() <= depth) {
            scopes.add(new BindScope());
        }
        usedScopeCount = Math.max(usedScopeCount, depth + 1);
        return scopes.getQuick(depth);
    }

    /**
     * The scope of the query binding now.
     */
    BindScope current() {
        return current;
    }
}
