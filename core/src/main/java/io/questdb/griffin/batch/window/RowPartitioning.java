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

package io.questdb.griffin.batch.window;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntHashSet;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The keys that partition the rows of drivers: every row with the same values of the keys is in the same morsel. The
 * parts of the groups of an aggregation, see {@code HashGroupsInput}, start such rows, and the stages over them pass the
 * partitions on. A stage whose own keys contain them all finds each of its groups whole in one morsel, so it neither
 * partitions its rows nor merges them with those of other drivers, see {@code DriverRows#holdsGroups}.
 */
public final class RowPartitioning {
    // for each key, the ids of the columns that hold its value
    private final ObjList<IntHashSet> keys;

    private RowPartitioning(ObjList<IntHashSet> keys) {
        this.keys = keys;
    }

    /**
     * The partitioning of the groups of {@code plan} by all of its keys, the first columns of its output.
     */
    public static RowPartitioning ofGroups(AggregatePlan plan) {
        final ObjList<IntHashSet> keys = new ObjList<>();
        for (int i = 0, n = plan.getGroupingExpressions().size(); i < n; i++) {
            final IntHashSet columns = new IntHashSet();
            columns.add(plan.getOutput().getColumnId(i));
            keys.add(columns);
        }
        return new RowPartitioning(keys);
    }

    private static boolean holds(IntHashSet columns, BoundExpression expression) {
        return expression instanceof ColumnExpression column && !column.isCast() && columns.contains(column.getColumnId());
    }

    /**
     * Whether equal values of a column of type {@code left} equal the same value of one of type {@code right}, whatever
     * the value. A floating point column has values that compare equal and group apart, and a comparison of two types may
     * convert several values to one.
     */
    private static boolean isSameValue(int left, int right) {
        return left == right && left != ColumnType.DOUBLE && left != ColumnType.FLOAT || isText(left) && isText(right);
    }

    private static boolean isText(int type) {
        return ColumnType.isSymbol(type) || ColumnType.isString(type) || ColumnType.isVarchar(type);
    }

    /**
     * The rows now join {@code step}, an INNER join, which keeps those whose columns of {@code driving} equal the columns
     * of {@code built}: the other side of a key holds its value too.
     */
    public void addEqualColumns(JoinInput step, OutputSchema driving, OutputSchema built) {
        for (int i = 0, n = step.getKeys().size(); i < n; i++) {
            final JoinKey key = step.getKeys().getQuick(i);
            final boolean isMasterDriving = driving.getColumnIndexById(key.getMasterColumnId()) >= 0;
            final int drivingId = isMasterDriving ? key.getMasterColumnId() : key.getSlaveColumnId();
            final int builtId = isMasterDriving ? key.getSlaveColumnId() : key.getMasterColumnId();
            final int drivingIndex = driving.getColumnIndexById(drivingId);
            final int builtIndex = built.getColumnIndexById(builtId);
            if (drivingIndex < 0 || builtIndex < 0 || !isSameValue(driving.getColumnType(drivingIndex), built.getColumnType(builtIndex))) {
                continue;
            }
            for (int j = 0, m = keys.size(); j < m; j++) {
                if (keys.getQuick(j).contains(drivingId)) {
                    keys.getQuick(j).add(builtId);
                }
            }
        }
    }

    /**
     * Whether rows with the same values of {@code expressions} are in one morsel: they read every key.
     */
    public boolean isWithin(ObjList<BoundExpression> expressions) {
        for (int i = 0, n = keys.size(); i < n; i++) {
            boolean isRead = false;
            for (int j = 0, m = expressions.size(); j < m && !isRead; j++) {
                isRead = holds(keys.getQuick(i), expressions.getQuick(j));
            }
            if (!isRead) {
                return false;
            }
        }
        return true;
    }

    /**
     * The partitioning of the same rows as {@code expressions}, the first columns of {@code output}, compute them, or null
     * when no column holds one of the keys any more.
     */
    public @Nullable RowPartitioning through(ObjList<BoundExpression> expressions, OutputSchema output) {
        final ObjList<IntHashSet> outputKeys = new ObjList<>(keys.size());
        for (int i = 0, n = keys.size(); i < n; i++) {
            final IntHashSet columns = new IntHashSet();
            for (int j = 0, m = expressions.size(); j < m; j++) {
                if (holds(keys.getQuick(i), expressions.getQuick(j))) {
                    columns.add(output.getColumnId(j));
                }
            }
            if (columns.size() == 0) {
                return null;
            }
            outputKeys.add(columns);
        }
        return new RowPartitioning(outputKeys);
    }
}
