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

import io.questdb.cairo.sql.Function;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.rnd.RndFunctionFactory;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The generator of the values of a random function, which the build of the expression creates as it prepares: the kernel
 * that draws from it follows from the type of the call alone.
 */
final class BatchRandomSource<T extends RndFunctionFactory.Generator> implements BatchKernel.Preparable, QuietCloseable {
    // null before the source prepares, and where the arguments or the configuration leave the call the constant false
    @Nullable T generator;
    private FunctionExpression call;

    BatchRandomSource(FunctionExpression call) {
        this.call = call;
    }

    @Override
    public void close() {
        generator = Misc.free(generator);
    }

    @Override
    @SuppressWarnings("unchecked")
    public void prepare(BatchExpressionCompiler compiler) throws SqlException {
        final Function function = compiler.prepareConstant(call, compiler.getInput());
        call = null;
        if (function != BooleanConstant.FALSE) {
            // the generator of a random function draws the values of its type, see RndFunctionFactory
            generator = (T) function;
        }
    }
}
