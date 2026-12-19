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

package io.questdb.griffin.batch;

import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.ReadOnlyObjList;

/**
 * A function factory that supplies its own batch kernel, so a factory the batch engine does not know, such as an
 * extension's, runs on the batch engine. The compiler swaps the arguments of a registered swapped alias and passes
 * the alias's negation; the kernel reads its arguments through the compiler, and registers the parts it owns with
 * {@link BatchExpressionCompiler#register}. A kernel that is itself a {@link BatchKernel.State} or a {@link BatchKernel.Bound}
 * is registered. The factory compiles a kernel for every argument shape its signature accepts: the batch engine has
 * no other way to evaluate the call.
 */
public interface BatchKernelFactory<K extends BatchKernel> extends FunctionFactory {
    K compileValue(
            BatchExpressionCompiler compiler,
            OutputSchema input,
            int position,
            ReadOnlyObjList<BoundExpression> arguments,
            boolean negated
    ) throws SqlException;

    /** Whether this overload can evaluate ahead of the consumer without errors or observable effects. */
    default boolean canReadAhead() {
        return false;
    }
}
