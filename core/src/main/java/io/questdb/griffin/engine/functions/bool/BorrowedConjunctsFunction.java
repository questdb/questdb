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
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.std.ObjList;

/**
 * The AND of conjuncts that another filter owns, evaluated in the order given. It borrows them: the owning filter
 * initializes, rewinds, notifies and frees them, so this function does none of that. A partial JIT filter evaluates it
 * on the rows its compiled conjuncts keep, with the conjuncts the JIT declined, see
 * {@link io.questdb.jit.CompiledFilter#isPartial}.
 */
public final class BorrowedConjunctsFunction extends BooleanFunction {
    private final ObjList<Function> conjuncts;
    private final boolean isThreadSafe;

    public BorrowedConjunctsFunction(ObjList<Function> conjuncts) {
        assert conjuncts.size() > 0;
        this.conjuncts = conjuncts;
        boolean isThreadSafe = true;
        for (int i = 0, n = conjuncts.size(); i < n; i++) {
            isThreadSafe &= conjuncts.getQuick(i).isThreadSafe();
        }
        this.isThreadSafe = isThreadSafe;
    }

    @Override
    public boolean getBool(Record rec) {
        for (int i = 0, n = conjuncts.size(); i < n; i++) {
            if (!conjuncts.getQuick(i).getBool(rec)) {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean isThreadSafe() {
        return isThreadSafe;
    }

    @Override
    public void toPlan(PlanSink sink) {
        final int n = conjuncts.size();
        if (n == 1) {
            sink.val(conjuncts.getQuick(0));
            return;
        }
        sink.val('(');
        for (int i = 0; i < n; i++) {
            if (i > 0) {
                sink.val(" and ");
            }
            sink.val(conjuncts.getQuick(i));
        }
        sink.val(')');
    }
}
