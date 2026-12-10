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

package io.questdb.test.cairo.sql;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.CharConstant;
import io.questdb.griffin.engine.functions.constants.DateConstant;
import io.questdb.griffin.engine.functions.constants.FloatConstant;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import org.junit.Assert;
import org.junit.Test;

public class FunctionTest {
    // A function that no one audited keeps the default: it may fail on a row.
    private static final Function UNAUDITED_INT = new IntFunction() {
        @Override
        public int getInt(Record rec) {
            return 0;
        }
    };
    private static final Function UNAUDITED_STRING = new StrFunction() {
        @Override
        public CharSequence getStrA(Record rec) {
            return null;
        }

        @Override
        public CharSequence getStrB(Record rec) {
            return null;
        }
    };

    @Test
    public void testIsInfallibleArg() {
        // the read tag itself, and the widenings the base classes compute
        Assert.assertTrue(Function.isInfallibleArg(new IntConstant(1), ColumnType.INT));
        Assert.assertTrue(Function.isInfallibleArg(new IntConstant(1), ColumnType.LONG));
        Assert.assertTrue(Function.isInfallibleArg(new IntConstant(1), ColumnType.DOUBLE));
        Assert.assertTrue(Function.isInfallibleArg(new DateConstant(1), ColumnType.TIMESTAMP));
        Assert.assertTrue(Function.isInfallibleArg(new TimestampConstant(1, ColumnType.TIMESTAMP_NANO), ColumnType.TIMESTAMP));
        Assert.assertTrue(Function.isInfallibleArg(new FloatConstant(1), ColumnType.DOUBLE));
        Assert.assertTrue(Function.isInfallibleArg(BooleanConstant.TRUE, ColumnType.BOOLEAN));
        // NULL reads as the NULL of any type
        Assert.assertTrue(Function.isInfallibleArg(NullConstant.NULL, ColumnType.INT));
        Assert.assertTrue(Function.isInfallibleArg(NullConstant.NULL, ColumnType.BOOLEAN));
        // narrowing reads, which the base classes do not compute
        Assert.assertFalse(Function.isInfallibleArg(new IntConstant(1), ColumnType.SHORT));
        Assert.assertFalse(Function.isInfallibleArg(new FloatConstant(1), ColumnType.TIMESTAMP));
        Assert.assertFalse(Function.isInfallibleArg(BooleanConstant.TRUE, ColumnType.INT));
        // texts parse when read as numbers, and CHAR parses although it widens to SHORT
        Assert.assertFalse(Function.isInfallibleArg(new StrConstant("1"), ColumnType.INT));
        Assert.assertFalse(Function.isInfallibleArg(new VarcharConstant("1"), ColumnType.LONG));
        Assert.assertFalse(Function.isInfallibleArg(new CharConstant('1'), ColumnType.SHORT));
        // an argument that can fail itself
        Assert.assertFalse(Function.isInfallibleArg(UNAUDITED_INT, ColumnType.INT));
    }

    @Test
    public void testIsInfallibleTextArg() {
        Assert.assertTrue(Function.isInfallibleTextArg(new StrConstant("a")));
        Assert.assertTrue(Function.isInfallibleTextArg(new VarcharConstant("a")));
        Assert.assertTrue(Function.isInfallibleTextArg(SymbolConstant.newInstance("a")));
        Assert.assertTrue(Function.isInfallibleTextArg(NullConstant.NULL));
        // neither a number nor a CHAR is text
        Assert.assertFalse(Function.isInfallibleTextArg(new IntConstant(1)));
        Assert.assertFalse(Function.isInfallibleTextArg(new CharConstant('a')));
        // a text that can fail itself
        Assert.assertFalse(Function.isInfallibleTextArg(UNAUDITED_STRING));
    }
}
