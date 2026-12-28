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

import io.questdb.cairo.ColumnType;
import io.questdb.std.ObjectFactory;

/**
 * A sub-query used as a function argument: the statement's {@link Subquery}, whose plan's output schema types the
 * consumer. Consumers may evaluate a generated copy of the sub-query each, so the expression is
 * {@link BoundExpression#STABLE_WITHIN_EXECUTION} only when the sub-query's plan proves that every evaluation within
 * one execution yields the same rows.
 */
public final class CursorExpression extends BoundExpression {
    public static final ObjectFactory<CursorExpression> FACTORY = CursorExpression::new;
    private Subquery subquery;

    @Override
    public void clear() {
        super.clear();
        subquery = null;
    }

    @Override
    public OutputSchema getCursorOutput() {
        return subquery.getRoot().getOutput();
    }

    public LogicalPlan getPlan() {
        return subquery.getRoot();
    }

    public Subquery getSubquery() {
        return subquery;
    }

    public boolean isBoolean() {
        return getDataType() == ColumnType.BOOLEAN;
    }

    public CursorExpression of(CursorExpression that) {
        return of(that.subquery, that.getDataType(), that.getFunctionFlags(), that.getPosition());
    }

    public CursorExpression of(Subquery subquery, int position) {
        return of(subquery, ColumnType.CURSOR, subquery.isStable() ? STABLE_WITHIN_EXECUTION : 0, position);
    }

    /**
     * The value of the one column of {@code cursor}'s single row as a {@code type}, which is the column's type, or a
     * timestamp type the column converts to: a scalar sub-query, see {@link io.questdb.griffin.FunctionResolver}.
     */
    public CursorExpression ofScalar(CursorExpression cursor, int type, int functionFlags) {
        return of(cursor.subquery, type, functionFlags, cursor.getPosition());
    }

    /**
     * Has the expression read {@code subquery}, which returns the same rows as the sub-query it read so far.
     */
    public void setSubquery(Subquery subquery) {
        this.subquery = subquery;
    }

    private CursorExpression of(Subquery subquery, int dataType, int functionFlags, int position) {
        configure(dataType, position, functionFlags);
        this.subquery = subquery;
        return this;
    }
}
