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

import io.questdb.std.Chars;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectFactory;
import io.questdb.std.ObjectPool;

import java.util.Objects;

public final class HorizonJoinSlave implements PlanFactSource {
    public static final ObjectFactory<HorizonJoinSlave> FACTORY = HorizonJoinSlave::new;
    private final ObjectPool<JoinKey> keyPool = new ObjectPool<>(JoinKey.FACTORY, 1, 1);
    private final ObjList<JoinKey> keys = new ObjList<>();
    private CharSequence alias;
    private LogicalPlan input;
    private boolean isTableSource;
    private BoundExpression keyCheck;
    private int position;

    public void addKey(int masterId, int slaveId, int position) {
        keys.add(keyPool.next().of(masterId, slaveId, null, null, position));
    }

    void ownNames() {
        alias = Chars.toString(alias);
        for (int i = 0, n = keys.size(); i < n; i++) {
            keys.getQuick(i).ownNames();
        }
    }

    @Override
    public void clear() {
        keys.clear();
        keyPool.clear();
        alias = null;
        input = null;
        isTableSource = false;
        keyCheck = null;
        position = 0;
    }

    public CharSequence getAlias() {
        return alias;
    }

    public LogicalPlan getInput() {
        return input;
    }

    /**
     * The predicate over the master row that a row of this slave can match it, see {@link JoinInput#getKeyCheck}.
     */
    public BoundExpression getKeyCheck() {
        return keyCheck;
    }

    public ObjList<JoinKey> getKeys() {
        return keys;
    }

    public int getPosition() {
        return position;
    }

    /**
     * True when the query names a table as this slave, rather than reading a sub-query.
     */
    public boolean isTableSource() {
        return isTableSource;
    }

    public HorizonJoinSlave of(LogicalPlan input, CharSequence alias, int position) {
        this.input = Objects.requireNonNull(input);
        this.alias = alias;
        this.position = position;
        return this;
    }

    public void setTableSource(boolean isTableSource) {
        this.isTableSource = isTableSource;
    }

    public void setKeyCheck(BoundExpression keyCheck) {
        this.keyCheck = keyCheck;
    }

    void setInput(LogicalPlan input) {
        this.input = Objects.requireNonNull(input);
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        JoinKey.visitFacts(keys, visitor);
        visitor.fact("alias", alias);
        visitor.fact("isTableSource", isTableSource);
        visitor.fact("position", position);
    }

    @Override
    public void visitReads(PlanExpressionVisitor visitor) {
        JoinKey.visitReads(keys, visitor);
        keyCheck = PlanReads.expression(keyCheck, visitor);
    }
}
