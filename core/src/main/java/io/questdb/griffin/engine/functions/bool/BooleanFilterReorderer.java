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

package io.questdb.griffin.engine.functions.bool;

import io.questdb.cairo.sql.Function;
import io.questdb.griffin.engine.functions.NegatableBooleanFunction;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.NotNull;

/**
 * Statically reorders boolean filter conjunctions ({@code AND}) and disjunctions ({@code OR})
 * so cheaper predicates run first and short-circuit expensive ones (such as {@code LIKE},
 * {@code ILIKE}, and regex matches).
 * <p>
 * Only a predicate that cannot fail ({@link Function#isInfallible()}) moves ahead of the
 * predicates written before it. A predicate that can fail keeps all of them ahead of it, so it
 * runs on no row that a predicate written before it rejects, and the reordered filter fails only
 * where the written one fails. The caller reorders a filter only where every column it reads holds
 * a stored value; a column that a projection computes when read can fail too.
 */
public final class BooleanFilterReorderer {

    private BooleanFilterReorderer() {
    }

    public static @NotNull Function reorder(@NotNull Function filter) {
        if (isAnd(filter)) {
            return reorderChain(filter, true);
        }
        if (isOr(filter)) {
            return reorderChain(filter, false);
        }
        if (filter instanceof NotFunctionFactory.Func notFunc) {
            final Function arg = notFunc.getArg();
            final Function reorderedArg = reorder(arg);
            if (reorderedArg != arg) {
                return new NotFunctionFactory.Func(reorderedArg);
            }
        }
        return filter;
    }

    private static void collectAndTerms(Function fn, ObjList<Function> out) {
        if (fn instanceof AndFunctionFactory.AndBooleanFunction and2) {
            collectAndTerms(and2.left, out);
            collectAndTerms(and2.right, out);
        } else if (fn instanceof AndFunctionFactory.TernaryAndBooleanFunction and3) {
            collectAndTerms(and3.left, out);
            collectAndTerms(and3.center, out);
            collectAndTerms(and3.right, out);
        } else if (fn instanceof AndFunctionFactory.QuaternaryAndBooleanFunction and4) {
            collectAndTerms(and4.func0, out);
            collectAndTerms(and4.func1, out);
            collectAndTerms(and4.func2, out);
            collectAndTerms(and4.func3, out);
        } else {
            out.add(fn);
        }
    }

    private static void collectOrTerms(Function fn, ObjList<Function> out) {
        if (fn instanceof OrFunctionFactory.MyBooleanFunction or2) {
            collectOrTerms(or2.left, out);
            collectOrTerms(or2.right, out);
        } else {
            out.add(fn);
        }
    }

    private static Function combineAnd(Function left, Function right) {
        if (left instanceof AndFunctionFactory.AndBooleanFunction leftAnd) {
            return new AndFunctionFactory.TernaryAndBooleanFunction(leftAnd.left, leftAnd.right, right);
        }
        if (left instanceof AndFunctionFactory.TernaryAndBooleanFunction leftAnd) {
            return new AndFunctionFactory.QuaternaryAndBooleanFunction(leftAnd.left, leftAnd.center, leftAnd.right, right);
        }
        return new AndFunctionFactory.AndBooleanFunction(left, right);
    }

    private static boolean isAnd(Function fn) {
        return fn instanceof AndFunctionFactory.AndBooleanFunction
                || fn instanceof AndFunctionFactory.TernaryAndBooleanFunction
                || fn instanceof AndFunctionFactory.QuaternaryAndBooleanFunction;
    }

    private static boolean isNegatedForOrder(Function fn, int complexity) {
        if (fn instanceof NotFunctionFactory.Func) {
            return true;
        }
        // Only tie-break NegatableBooleanFunction on expensive predicates (>= STRING_OP)
        // so cheap guards such as `x != 0` or `s IS NOT NULL` keep their original order.
        return complexity >= Function.COMPLEXITY_STRING_OP
                && fn instanceof NegatableBooleanFunction nbf
                && nbf.isNegated();
    }

    private static boolean isOr(Function fn) {
        return fn instanceof OrFunctionFactory.MyBooleanFunction;
    }

    private static Function reorderChain(Function root, boolean isAnd) {
        final ObjList<Function> terms = new ObjList<>();
        if (isAnd) {
            collectAndTerms(root, terms);
        } else {
            collectOrTerms(root, terms);
        }

        final int n = terms.size();
        boolean changed = false;
        for (int i = 0; i < n; i++) {
            final Function original = terms.getQuick(i);
            final Function reordered = reorder(original);
            if (reordered != original) {
                terms.setQuick(i, reordered);
                changed = true;
            }
        }

        // Stable-sort each maximal contiguous run of within-execution-stable predicates,
        // keeping per-row unstable (e.g. rnd_*) predicates pinned in place.
        int runStart = 0;
        while (runStart < n) {
            while (runStart < n && !terms.getQuick(runStart).isStableWithinExecution()) {
                runStart++;
            }
            int runEnd = runStart;
            while (runEnd < n && terms.getQuick(runEnd).isStableWithinExecution()) {
                runEnd++;
            }
            if (runEnd - runStart > 1) {
                if (sortRun(terms, runStart, runEnd, isAnd)) {
                    changed = true;
                }
            }
            runStart = runEnd;
        }

        if (!changed) {
            return root;
        }

        Function result = terms.getQuick(0);
        for (int i = 1; i < n; i++) {
            final Function next = terms.getQuick(i);
            result = isAnd ? combineAnd(result, next) : new OrFunctionFactory.MyBooleanFunction(result, next);
        }
        return result;
    }

    private static long sortKey(Function fn, boolean isAnd) {
        final int complexity = fn.getComplexity();
        final boolean negated = isNegatedForOrder(fn, complexity);
        // For AND, evaluate positive predicates before negated ones at equal complexity;
        // for OR, evaluate negated predicates before positive ones at equal complexity.
        final int negRank = isAnd ? (negated ? 1 : 0) : (negated ? 0 : 1);
        return ((long) complexity << 1) | negRank;
    }

    private static boolean sortRun(ObjList<Function> terms, int lo, int hi, boolean isAnd) {
        boolean moved = false;
        for (int i = lo + 1; i < hi; i++) {
            final Function fn = terms.getQuick(i);
            final long key = sortKey(fn, isAnd);
            // Insertion moves only fn to the left, and the terms it passes keep their order. A term
            // that can fail stays put, so every term written before it still runs before it.
            if (sortKey(terms.getQuick(i - 1), isAnd) <= key || !fn.isInfallible()) {
                continue;
            }
            int j = i - 1;
            while (j >= lo && sortKey(terms.getQuick(j), isAnd) > key) {
                terms.setQuick(j + 1, terms.getQuick(j));
                j--;
            }
            terms.setQuick(j + 1, fn);
            moved = true;
        }
        return moved;
    }
}
