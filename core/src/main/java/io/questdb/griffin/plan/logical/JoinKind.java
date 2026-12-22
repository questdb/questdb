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
 * How a join step combines its input with the rows of the inputs before it.
 */
public enum JoinKind {
    CROSS,
    INNER,
    LEFT_OUTER,
    RIGHT_OUTER,
    FULL_OUTER,
    ASOF,
    LT,
    SPLICE,
    UNNEST,
    /**
     * A key-less CROSS input of the master side of the RIGHT or FULL step it follows, which join ordering moved past
     * that step: each row the step NULL-extends on its master side joins once, with this input's columns NULL, and
     * every other row joins each row of the input. The step's master side holds no row when the input holds none.
     */
    OUTER_CROSS,
    /**
     * A key-less LEFT input of the master side of the RIGHT or FULL step it follows, directly or after INNER steps only,
     * which join ordering moved past that step: each row the step NULL-extends on its master side joins once, with
     * this input's columns NULL and without its ON clause evaluating, and every other row joins as in a LEFT step.
     */
    OUTER_LEFT,
    /**
     * Emits each row of the inputs before it once when some row of its input passes its ON condition, and none of its
     * input's columns: {@code EXISTS} and {@code IN} with a sub-query, which only the batch engine runs.
     */
    SEMI,
    /**
     * Emits each row of the inputs before it once when no row of its input passes its ON condition, and none of its
     * input's columns: {@code NOT EXISTS} and {@code NOT IN} with a sub-query, which only the batch engine runs.
     */
    ANTI;

    /**
     * True when the step does not commute with the steps around it: every kind but INNER and CROSS.
     */
    public boolean isBarrier() {
        return this != INNER && this != CROSS;
    }

    /**
     * True when the step only filters the rows of the inputs before it: it emits each of them at most once and none of
     * its own input's columns, which nothing after the step reads.
     */
    public boolean isFiltering() {
        return this == SEMI || this == ANTI;
    }

    /**
     * True when the step can emit rows whose master columns are NULL-extended.
     */
    public boolean isMasterNulling() {
        return this == RIGHT_OUTER || this == FULL_OUTER || this == SPLICE;
    }

    /**
     * True when the step can emit rows whose own or master columns are NULL-extended.
     */
    public boolean isNulling() {
        return isSlaveNulling() || isMasterNulling();
    }

    /**
     * True when the step joins each master row it does not read as NULL-extended as a LEFT join does: pairs it with
     * every slave row that passes its ON clause, and NULL-extends it when none does. A LEFT step reads no master row as
     * NULL-extended; an {@link #OUTER_LEFT} step reads so the rows its RIGHT or FULL step NULL-extended on its master
     * side, see {@link #isMasterNullExtensionRead}, and joins each of them once.
     */
    public boolean isLeft() {
        return this == LEFT_OUTER || this == OUTER_LEFT;
    }

    /**
     * True when the step reads off the RIGHT or FULL step it follows which rows that step NULL-extended on its master
     * side, see {@link LogicalPlans#masterNullingPosition}.
     */
    public boolean isMasterNullExtensionRead() {
        return this == OUTER_CROSS || this == OUTER_LEFT;
    }

    /**
     * True when the step is a LEFT, RIGHT or FULL outer join, as the query writes it or a filter after it reduces it.
     * An {@link #OUTER_LEFT} step, a LEFT step that join ordering moved past a RIGHT or FULL step, is not: a filter
     * reduces it through that step, see {@link #isMasterNullExtensionRead}, and it holds no key, so it gains none from
     * a filter, NULL-extends by no ON residual and joins by no hash join. A rule about how a step joins the master rows
     * it does not read as NULL-extended asks {@link #isLeft} instead.
     */
    public boolean isOuter() {
        return this == LEFT_OUTER || this == RIGHT_OUTER || this == FULL_OUTER;
    }

    /**
     * True when a key of the step on a master column that another key of the step already keys filters the step's
     * input on the equality of the two keys' slave columns instead, see {@link JoinInput#getKeyFilter}: LEFT, ASOF and
     * LT, which drop the input rows the filter drops. A RIGHT or FULL step keeps them.
     */
    public boolean isRepeatedKeyFiltered() {
        return this == LEFT_OUTER || this == ASOF || this == LT;
    }

    /**
     * True when the step matches rows by its ON condition alone: CROSS, INNER, the outer joins, and SEMI and ANTI,
     * which keep or drop each row of their input by whether the condition matches any row of the step.
     */
    public boolean isRelational() {
        return !isTemporal() && this != UNNEST;
    }

    /**
     * True when the step can emit rows whose own columns are NULL-extended.
     */
    public boolean isSlaveNulling() {
        return this == LEFT_OUTER || this == FULL_OUTER || this == ASOF || this == LT || this == SPLICE || isMasterNullExtensionRead();
    }

    /**
     * True when the step matches rows by designated timestamp.
     */
    public boolean isTemporal() {
        return this == ASOF || this == LT || this == SPLICE;
    }
}
