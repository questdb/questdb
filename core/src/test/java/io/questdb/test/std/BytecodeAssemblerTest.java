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

package io.questdb.test.std;

import io.questdb.std.BytecodeAssembler;
import io.questdb.std.ex.BytecodeException;
import org.junit.Assert;
import org.junit.Test;

import java.util.function.IntSupplier;

public class BytecodeAssemblerTest {
    @Test
    public void testIconstAcceptsFullShortRange() {
        final int[] inRange = {
                Short.MIN_VALUE,
                Short.MIN_VALUE + 1,
                -129,
                -128,
                -2,
                -1,
                0,
                1,
                5,
                6,
                127,
                128,
                Short.MAX_VALUE - 1,
                Short.MAX_VALUE
        };
        final BytecodeAssembler asm = new BytecodeAssembler();
        for (int value : inRange) {
            final IntSupplier supplier = compileIntSupplier(asm, value);
            Assert.assertEquals("value=" + value, value, supplier.getAsInt());
        }
    }

    @Test
    public void testIconstRejectsOutOfShortRange() {
        final int[] outOfRange = {
                Integer.MIN_VALUE,
                Short.MIN_VALUE - 1,
                Short.MAX_VALUE + 1,
                65_999,
                85_999,
                Integer.MAX_VALUE
        };
        final BytecodeAssembler asm = new BytecodeAssembler();
        for (int value : outOfRange) {
            asm.init(BytecodeAssemblerTest.class);
            asm.setupPool();
            asm.finishPool();
            try {
                asm.iconst(value);
                Assert.fail("expected BytecodeException for value=" + value);
            } catch (BytecodeException expected) {
                Assert.assertSame(BytecodeException.INSTANCE, expected);
            }
        }
    }

    private static IntSupplier compileIntSupplier(BytecodeAssembler asm, int value) {
        asm.init(BytecodeAssemblerTest.class);
        asm.setupPool();
        final int thisClass = asm.poolClass(asm.poolUtf8("io/questdb/test/std/IntSupplierTest"));
        final int objectClass = asm.poolClass(Object.class);
        final int ifaceClass = asm.poolClass(IntSupplier.class);
        final int objectInit = asm.poolMethod(objectClass, asm.getDefaultConstructorSigIndex());
        final int getAsIntName = asm.poolUtf8("getAsInt");
        final int getAsIntSig = asm.poolUtf8("()I");
        asm.finishPool();

        asm.defineClass(thisClass, objectClass);
        asm.interfaceCount(1);
        asm.putShort(ifaceClass);
        asm.fieldCount(0);
        asm.methodCount(2);
        asm.defineDefaultConstructor(objectInit);

        asm.startMethod(getAsIntName, getAsIntSig, 1, 1);
        asm.iconst(value);
        asm.ireturn();
        asm.endMethodCode();
        asm.putShort(0);
        asm.putShort(0);
        asm.endMethod();

        // class attribute count
        asm.putShort(0);
        return asm.newInstance();
    }
}
