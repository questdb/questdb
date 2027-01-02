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

import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.HorizonJoinSlave;
import io.questdb.griffin.plan.logical.JoinDependency;
import io.questdb.griffin.plan.logical.JoinEquality;
import io.questdb.griffin.plan.logical.JoinGraph;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

/**
 * Shared keyability, demotion, equality-filter binding, and validation rules for both
 * relational/time-series joins ({@link JoinBinder}) and HORIZON joins ({@link TemporalJoinBinder}).
 */
final class JoinKeyRules {

    private JoinKeyRules() {
    }

    /**
     * Binds the equality of two columns of {@code schema} as a join key compares them, see
     * {@link LogicalPlans#keyEqualityName}, at {@code position}, using each column's reference position.
     */
    static BoundExpression bindColumnEquality(
            BindContext ctx,
            OutputSchema schema,
            int leftColumnId,
            int leftPosition,
            int rightColumnId,
            int rightPosition,
            int position,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final int leftType = schema.getColumnType(schema.getColumnIndexById(leftColumnId));
        final int rightType = schema.getColumnType(schema.getColumnIndexById(rightColumnId));
        return ctx.functionBinder.bindCall(
                LogicalPlans.keyEqualityName(leftType, rightType, executionContext.getQueryEngine()),
                position,
                ctx.planNodes.columns.next().of(leftColumnId, leftType, leftPosition),
                ctx.planNodes.columns.next().of(rightColumnId, rightType, rightPosition),
                schema,
                executionContext
        );
    }

    /**
     * Conjoins {@code keyFilter} with the equality of two columns of {@code schema} bound at {@code position}.
     */
    static BoundExpression combineKeyEqualityFilter(
            BindContext ctx,
            BoundExpression keyFilter,
            OutputSchema schema,
            int leftColumnId,
            int leftPosition,
            int rightColumnId,
            int rightPosition,
            int position,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final BoundExpression equality = bindColumnEquality(
                ctx, schema, leftColumnId, leftPosition, rightColumnId, rightPosition, position, executionContext
        );
        return ctx.expressionRewriter.combineConjunction(keyFilter, equality, position);
    }

    /**
     * Turns each key of a HORIZON JOIN step whose columns cannot key it, see {@link LogicalPlans#isJoinKeyable},
     * while those of a key on the same master column can, into a filter of the slave on the equality of the two
     * slave columns, and returns the conjunction of {@code keyFilter} and those equalities. Other unkeyable keys
     * remain for {@link #validateHorizonKeys} to reject.
     */
    static BoundExpression demoteUnkeyableHorizonKeys(
            BindContext ctx,
            HorizonJoinSlave step,
            BoundExpression keyFilter,
            OutputSchema master,
            OutputSchema slave,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final ObjList<JoinKey> keys = step.getKeys();
        for (int i = 0; i < keys.size(); ) {
            final JoinKey key = keys.getQuick(i);
            final JoinKey keyable = LogicalPlans.isJoinKeyable(master, key.getMasterColumnId(), slave, key.getSlaveColumnId())
                    ? null : findKeyableHorizonKey(keys, key.getMasterColumnId(), master, slave);
            if (keyable == null) {
                i++;
                continue;
            }
            keyFilter = combineKeyEqualityFilter(
                    ctx, keyFilter, slave, keyable.getSlaveColumnId(), keyable.getPosition(),
                    key.getSlaveColumnId(), key.getPosition(), key.getPosition(), executionContext
            );
            keys.remove(i);
        }
        return keyFilter;
    }

    /**
     * Demotes each join key whose columns cannot key the join, see {@link JoinGraphBuilder#isKeyable}, when another
     * key sharing a column can: INNER/CROSS keys derive a residual equality; slave-filtered joins conjoin a slave
     * equality filter; other outer joins move the key into the ON residual. Remaining unkeyable keys stay for
     * {@link #validateJoinKeys} to reject.
     */
    static void demoteUnkeyableJoinKeys(
            BindContext ctx,
            JoinPlan join,
            JoinGraph graph,
            ObjList<BoundExpression> onKeyEqualities,
            IntList onKeyEqualityInputs,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final BindScope scope = ctx.scope();
        final ObjList<JoinInput> inputs = join.getInputs();
        final OutputSchema joinOutput = join.getOutput();
        for (int s = 1, n = inputs.size(); s < n; s++) {
            final JoinDependency dependency = graph.getDependencies().getQuick(s);
            if (dependency == null || dependency.hasImpliedKeys()) {
                continue;
            }
            final JoinInput step = inputs.getQuick(s);
            final JoinKind type = step.getJoinType();
            final ObjList<JoinEquality> keys = dependency.getKeys();
            BoundExpression keyFilter = null;
            for (int i = 0; i < keys.size(); ) {
                final JoinEquality key = keys.getQuick(i);
                if (JoinGraphBuilder.isKeyable(join, key)) {
                    i++;
                    continue;
                }
                final int master = key.getOtherSource(s);
                final JoinEquality masterKey = findKeyableKey(join, keys, key, key.getColumnId(master));
                final JoinEquality keyable = masterKey != null ? masterKey : findKeyableKey(join, keys, key, key.getColumnId(s));
                final boolean isSlaveFiltered = masterKey != null && type.isRepeatedKeyFiltered();
                if (keyable == null || !isSlaveFiltered && !type.isRelational()) {
                    i++;
                    continue;
                }
                if (type == JoinKind.INNER || type == JoinKind.CROSS) {
                    final int keyableSide = keyable == masterKey ? s : keyable.getOtherSource(s);
                    final int side = keyable == masterKey ? s : master;
                    final JoinEquality equality = ctx.planNodes.joinEqualities.next();
                    scope.join().derivedEqualities.add(keys.indexOf(keyable) < i
                            ? equality.ofDerived(keyable, keyableSide, key, side)
                            : equality.ofDerived(key, side, keyable, keyableSide));
                } else if (isSlaveFiltered) {
                    keyFilter = combineKeyEqualityFilter(
                            ctx, keyFilter, joinOutput, key.getColumnId(s), key.getPosition(s),
                            masterKey.getColumnId(s), masterKey.getPosition(s), key.getPosition(s), executionContext
                    );
                } else {
                    if (statedOrigin(key.getOwners()) != s) {
                        throw new IllegalStateException("key of an outer join stated outside its ON clause");
                    }
                    onKeyEqualities.add(bindColumnEquality(
                            ctx, joinOutput, key.getLeftColumnId(), key.getLeftPosition(),
                            key.getRightColumnId(), key.getRightPosition(), key.getLeftPosition(), executionContext
                    ));
                    onKeyEqualityInputs.add(s);
                }
                keys.remove(i);
            }
            if (keyFilter != null) {
                step.setKeyFilter(keyFilter);
            }
        }
    }

    static int statedOrigin(IntList owners) {
        int origin = -1;
        for (int i = 0, n = owners.size(); i < n; i++) {
            final int owner = owners.getQuick(i);
            if (owner < 0) {
                return -1;
            }
            origin = Math.max(origin, owner);
        }
        return origin;
    }

    /**
     * Validates the keys of a HORIZON JOIN step; of unkeyable keys sharing a column, reports the last.
     */
    static void validateHorizonKeys(ObjList<JoinKey> keys, OutputSchema master, OutputSchema slave) throws SqlException {
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinKey key = keys.getQuick(i);
            if (!LogicalPlans.isJoinKeyable(master, key.getMasterColumnId(), slave, key.getSlaveColumnId())
                    && !hasLaterUnkeyableHorizonKey(keys, i, master, slave)) {
                throw joinColumnTypeMismatch(key.getPosition());
            }
        }
    }

    /**
     * Validates the types of the keys an input joins by, unless equalities a later INNER input implies key it, see
     * {@link JoinDependency#hasImpliedKeys}, and the equalities its ON clause states filter it instead. Of the keys
     * whose columns cannot key the input and that share a column, the error names the last; each key that can, it
     * records at its slave column, see {@link BindContext#addKey}.
     */
    static void validateJoinKeys(BindContext ctx, JoinPlan join, JoinDependency dependency) throws SqlException {
        if (dependency == null || dependency.hasImpliedKeys()) {
            return;
        }
        final ObjList<JoinEquality> keys = dependency.getKeys();
        final int slave = dependency.getSlave();
        final OutputSchema slaveOutput = join.getInputs().getQuick(slave).getSourceOutput();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinEquality key = keys.getQuick(i);
            if (JoinGraphBuilder.isKeyable(join, key)) {
                ctx.addKey(slaveOutput.getColumnType(slaveOutput.getColumnIndexById(key.getColumnId(slave))), key.getPosition(slave));
            } else if (!hasLaterUnkeyableKey(join, keys, i)) {
                throw joinColumnTypeMismatch(key.getPosition(slave));
            }
        }
    }

    private static JoinKey findKeyableHorizonKey(ObjList<JoinKey> keys, int masterColumnId, OutputSchema master, OutputSchema slave) {
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinKey key = keys.getQuick(i);
            if (key.getMasterColumnId() == masterColumnId
                    && LogicalPlans.isJoinKeyable(master, masterColumnId, slave, key.getSlaveColumnId())) {
                return key;
            }
        }
        return null;
    }

    private static JoinEquality findKeyableKey(JoinPlan join, ObjList<JoinEquality> keys, JoinEquality key, int columnId) {
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinEquality other = keys.getQuick(i);
            if (other != key && (other.getLeftColumnId() == columnId || other.getRightColumnId() == columnId)
                    && JoinGraphBuilder.isKeyable(join, other)) {
                return other;
            }
        }
        return null;
    }

    private static boolean hasLaterUnkeyableHorizonKey(ObjList<JoinKey> keys, int index, OutputSchema master, OutputSchema slave) {
        final JoinKey key = keys.getQuick(index);
        for (int i = index + 1, n = keys.size(); i < n; i++) {
            final JoinKey later = keys.getQuick(i);
            if ((later.getMasterColumnId() == key.getMasterColumnId() || later.getSlaveColumnId() == key.getSlaveColumnId())
                    && !LogicalPlans.isJoinKeyable(master, later.getMasterColumnId(), slave, later.getSlaveColumnId())) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasLaterUnkeyableKey(JoinPlan join, ObjList<JoinEquality> keys, int index) {
        final JoinEquality key = keys.getQuick(index);
        for (int i = index + 1, n = keys.size(); i < n; i++) {
            final JoinEquality later = keys.getQuick(i);
            if (sharesColumn(key, later) && !JoinGraphBuilder.isKeyable(join, later)) {
                return true;
            }
        }
        return false;
    }

    private static SqlException joinColumnTypeMismatch(int position) {
        return SqlException.$(position, "join column type mismatch");
    }

    private static boolean sharesColumn(JoinEquality a, JoinEquality b) {
        return a.getLeftColumnId() == b.getLeftColumnId() || a.getLeftColumnId() == b.getRightColumnId()
                || a.getRightColumnId() == b.getLeftColumnId() || a.getRightColumnId() == b.getRightColumnId();
    }
}
