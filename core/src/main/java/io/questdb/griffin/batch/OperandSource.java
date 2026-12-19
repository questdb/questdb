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

/**
 * Where the value of an operand comes from. {@link BatchExpressionCompiler#source} classifies every operand of every
 * kernel family, and each value class reads an operand through the reader of its source: a column reader, which picks
 * how the batch holds the column when it binds; a row-independent value; the kernel the compiler lowers for a call; or
 * a function reader. The fixed-width families read all four; the text, wide, decimal and array readers read the same
 * four through readers of their own value class.
 * <p>
 * A scoped expression, which a legacy operator evaluates against the one record it holds, reads a column and a bind
 * variable through their functions: its operator, an INSERT's row of values for one, can evaluate it again for new
 * bind values without opening it, so a bind variable reads its value as each row reads it.
 */
enum OperandSource {
    /** A column of the input in its own type, read from each batch. */
    COLUMN,
    /** A constant, read at compile, or a bind variable, read when the expression opens. */
    ROW_INDEPENDENT,
    /** A call the compiler lowers to the kernel of the route its factory declares, see {@link BatchScalarCompiler#compile}. */
    KERNEL,
    /**
     * A value only a function computes, read through the function for each row: a column or a bind variable of a
     * scoped expression, a call whose waits the expression saves, a sub-query, a column of the inputs before a
     * dependent step.
     */
    FUNCTION
}
