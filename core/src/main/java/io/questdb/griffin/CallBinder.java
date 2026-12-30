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

package io.questdb.griffin;

import io.questdb.cairo.sql.Function;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Binds new calls over bound expressions, so a stage after binding can build them without depending on the binder.
 */
public interface CallBinder {

    /**
     * Binds a call over already-bound arguments as if its SQL text had them as
     * children: the same overload selection, implicit casts, constant folding and
     * errors. A group-by name binds as an aggregate root. Arguments, their
     * columns' input and the argument list are borrowed only for this call.
     */
    BoundExpression bindCall(
            CharSequence name,
            int position,
            ObjList<? extends BoundExpression> args,
            OutputSchema input,
            SqlExecutionContext executionContext
    ) throws SqlException;

    /**
     * Binds the call over the arguments {@link #getCallArguments()} stacks from {@code base} on, which it then pops. A
     * caller pushes the arguments of its call above the size it read as {@code base}, so a call that binds while the
     * arguments of another stack, as an argument of it does, stacks its own above them.
     */
    BoundExpression bindCall(CharSequence name, int position, int base, OutputSchema input, SqlExecutionContext executionContext) throws SqlException;

    /**
     * Binds the call over the two arguments.
     */
    BoundExpression bindCall(
            CharSequence name,
            int position,
            BoundExpression left,
            BoundExpression right,
            OutputSchema input,
            SqlExecutionContext executionContext
    ) throws SqlException;

    /**
     * Binds the value an aggregate of {@code type} reports over no rows, as its factory declares it, see
     * {@link FunctionFactory#getEmptyGroupValue()}: the NULL, the zero or the true of that type.
     */
    BoundExpression bindEmptyGroupValue(
            FunctionFactory.EmptyGroupValue value,
            int type,
            int position,
            OutputSchema input,
            SqlExecutionContext executionContext
    ) throws SqlException;

    /**
     * The bound constant that holds the value of the constant {@code function}.
     */
    ConstantExpression constant(Function function, int position);

    /**
     * The call, every argument of which is a constant, folded as binding folds it where the fold keeps the value the
     * call has as a part of an instantiated expression: the bound constant of its value, or the call with the flags of
     * the function its factory builds when that function holds no value a constant can, or one a constant reads
     * otherwise, such as an infinity a DOUBLE constant reads as NULL; null when the function cannot be built or fails,
     * as it then does in every execution.
     */
    @Nullable
    BoundExpression foldConstantCall(FunctionExpression call, SqlExecutionContext executionContext);

    /**
     * The {@link NullValue} of a predicate that reads no column: unknown for a value an execution decides, which it
     * does not evaluate, so that the plan does not depend on the values bind variables hold at compile time;
     * {@link NullValue#MAY_FAIL} for a constant whose function cannot be built or fails, and true or false for any
     * other constant.
     */
    int evaluatePredicate(BoundExpression predicate, SqlExecutionContext executionContext);

    /**
     * The stack of the arguments of the calls being bound, see
     * {@link #bindCall(CharSequence, int, int, OutputSchema, SqlExecutionContext)}.
     */
    ObjList<BoundExpression> getCallArguments();

    boolean hasIntrinsicIntegerCall(CharSequence name, BoundExpression left, BoundExpression right);

    /**
     * Returns true when {@code call}'s factory still accepts its current arguments and resolves the same
     * bound data type after an expression rewrite (such as substituting a constant for a column).
     */
    boolean isBoundCallPreserved(FunctionExpression call, OutputSchema input, SqlExecutionContext executionContext);

    /**
     * Binds the window call {@code call} again under the window {@code spec} over {@code input}, as a call of that
     * window binds: returns the call itself when its flags are the ones its factory declares for the window, see
     * {@link FunctionFactory#bindWindow}, and otherwise a copy of the call with those flags. A rewrite that changes the
     * window of a call, as decorrelation partitions it by the columns of the outer row, binds the call again.
     */
    FunctionExpression rebindWindow(FunctionExpression call, WindowSpec spec, OutputSchema input, SqlExecutionContext executionContext) throws SqlException;
}
