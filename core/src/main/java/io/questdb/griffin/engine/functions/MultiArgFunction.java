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

package io.questdb.griffin.engine.functions;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.std.ObjList;

public interface MultiArgFunction extends Function {

    ObjList<Function> args();

    default int childrenComplexity() {
        final ObjList<Function> args = args();
        int total = 0;
        for (int i = 0, n = args.size(); i < n; i++) {
            total = Function.addComplexity(total, args.getQuick(i).getComplexity());
        }
        return total;
    }

    @Override
    default void close() {
        final ObjList<Function> args = args();
        if (args != null) {
            for (int i = 0, n = args.size(); i < n; i++) {
                final Function arg = args.getQuick(i);
                if (arg != null) {
                    arg.close();
                    args.setQuick(i, null);
                }
            }
        }
    }

    @Override
    default void cursorClosed() {
        Function.cursorClosed(args());
    }

    @Override
    default int getComplexity() {
        return Function.addComplexity(getOwnComplexity(), childrenComplexity());
    }

    @Override
    default int getOwnComplexity() {
        return UnaryFunction.defaultCompositeOwnComplexity(this);
    }

    @Override
    default void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        Function.init(args(), symbolTableSource, executionContext, null);
    }

    @Override
    default boolean isConstant() {
        ObjList<Function> args = args();
        for (int i = 0, n = args.size(); i < n; i++) {
            if (!args.getQuick(i).isConstant()) {
                return false;
            }
        }
        return true;
    }

    @Override
    default boolean isEquivalentTo(Function other) {
        if (other == this) {
            return true;
        }
        if (other != null && getClass() == other.getClass()) {
            final MultiArgFunction that = (MultiArgFunction) other;
            ObjList<Function> thatArgs = that.args();
            ObjList<Function> thisArgs = args();
            if (thisArgs != null && thatArgs != null && thatArgs.size() == thisArgs.size()) {
                for (int i = 0, n = thisArgs.size(); i < n; i++) {
                    if (!thisArgs.getQuick(i).isEquivalentTo(thatArgs.getQuick(i))) {
                        return false;
                    }
                }
                return true;
            }
        }
        return false;
    }

    @Override
    default boolean isNonDeterministic() {
        final ObjList<Function> args = args();
        for (int i = 0, n = args.size(); i < n; i++) {
            final Function function = args.getQuick(i);
            if (function.isNonDeterministic()) {
                return true;
            }
        }
        return false;
    }

    // Within-execution stability composes independently of determinism: an arg may be
    // non-deterministic yet stable (bind variable, now()), or appear deterministic through
    // isNonDeterministic() yet be unstable (a cursor arg wrapping an rnd_* projection).
    @Override
    default boolean isStableWithinExecution() {
        final ObjList<Function> args = args();
        for (int i = 0, n = args.size(); i < n; i++) {
            if (!args.getQuick(i).isStableWithinExecution()) {
                return false;
            }
        }
        return true;
    }

    @Override
    default boolean isRandom() {
        final ObjList<Function> args = args();
        for (int i = 0, n = args.size(); i < n; i++) {
            final Function function = args.getQuick(i);
            if (function.isRandom()) {
                return true;
            }
        }
        return false;
    }

    @Override
    default boolean isRuntimeConstant() {
        // never both constant and runtime constant, see Function#isRuntimeConstant()
        // walk right-to-left so left-deep chains short-circuit before visiting the left subtree
        final ObjList<Function> args = args();
        boolean hasRuntimeConstant = false;
        for (int i = args.size() - 1; i >= 0; i--) {
            final Function function = args.getQuick(i);
            if (function.isRuntimeConstant()) {
                hasRuntimeConstant = true;
            } else if (!function.isConstant()) {
                return false;
            }
        }
        return hasRuntimeConstant;
    }

    @Override
    default boolean isThreadSafe() {
        final ObjList<Function> args = args();
        for (int i = 0, n = args.size(); i < n; i++) {
            final Function function = args.getQuick(i);
            if (!function.isThreadSafe()) {
                return false;
            }
        }
        return true;
    }

    @Override
    default void offerStateTo(Function that) {
        if (that instanceof MultiArgFunction other) {
            ObjList<Function> thatArgs = other.args();
            ObjList<Function> thisArgs = args();
            if (thatArgs.size() == thisArgs.size()) {
                for (int i = 0; i < thisArgs.size(); i++) {
                    thisArgs.getQuick(i).offerStateTo(thatArgs.getQuick(i));
                }
            }
        }
    }

    @Override
    default boolean shouldMemoize() {
        final ObjList<Function> args = args();
        for (int i = 0, n = args.size(); i < n; i++) {
            final Function function = args.getQuick(i);
            if (function.shouldMemoize()) {
                return true;
            }
        }
        return false;
    }

    @Override
    default boolean supportsParallelism() {
        final ObjList<Function> args = args();
        for (int i = 0, n = args.size(); i < n; i++) {
            final Function function = args.getQuick(i);
            if (!function.supportsParallelism()) {
                return false;
            }
        }
        return true;
    }

    @Override
    default boolean supportsRandomAccess() {
        final ObjList<Function> args = args();
        for (int i = 0, n = args.size(); i < n; i++) {
            if (!args.getQuick(i).supportsRandomAccess()) {
                return false;
            }
        }
        return true;
    }

    @Override
    default void toPlan(PlanSink sink) {
        sink.val(getName()).val('(').val(args()).val(')');
    }

    @Override
    default void toTop() {
        GroupByUtils.toTop(args());
    }
}
