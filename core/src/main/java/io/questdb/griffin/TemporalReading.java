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

/**
 * How a comparison reads an argument that spells an instant finer than the TIMESTAMP or DATE operand it compares the
 * argument with, as text or a constant of a finer precision does, which its factory declares for the argument, see
 * {@link FunctionFactory#getTemporalReading}. A value of the operand's type reads as itself every way.
 * <p>
 * The binder rounds a finer constant as the reading says, see {@code FunctionBinder}, the conversion of any other text,
 * runtime constant or read on every row, converts it as the reading says, see
 * {@link io.questdb.griffin.engine.functions.TemporalTextFunctionFactory}, and the comparison reads the converted value as
 * the reading says: the value of a {@link #FLOOR} or {@link #CEIL} argument is the rounded instant, and an {@link #EXACT} or
 * {@link #SYMMETRIC} argument rounds the instant down in its value and up in its ceiling, see
 * {@link io.questdb.cairo.sql.Function#getTimestampCeil}.
 */
public enum TemporalReading {
    /**
     * As the first operand value not before the instant: the exclusive upper bound of {@code <} and the inclusive lower
     * bound of {@code >=}, so {@code ts < x} holds for every {@code ts} before the first value not before {@code x}.
     */
    CEIL,
    /**
     * As the instant itself: the argument matches an operand value only when it spells that value, as {@code =} and
     * {@code !=} read it. The call compares an argument that spells no operand value as it compares two distinct
     * values.
     */
    EXACT,
    /**
     * As the last operand value not after the instant: the exclusive lower bound of {@code >} and the inclusive upper
     * bound of {@code <=}.
     */
    FLOOR,
    /**
     * As a bound that BETWEEN takes in either order: rounded up where it is the lower bound and down where it is the
     * upper one. The call holds for the operand values between its two bounds, and for none when no value lies between
     * them.
     */
    SYMMETRIC
}
