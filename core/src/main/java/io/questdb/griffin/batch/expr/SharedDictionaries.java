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

package io.questdb.griffin.batch.expr;

import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The dictionaries of the SYMBOL results of a {@link NativeExpression} in one execution: the states of all drivers take
 * their keys from them, so that a text has one key whichever driver computes it, see
 * {@code qdbr/src/kernel/dictionary.rs}. The first state that opens makes the dictionaries, and the last that ends the
 * execution lets go of them. An execution opens its drivers one after another, and releases them once none of them runs.
 */
public final class SharedDictionaries {
    // by expression, the dictionary that other programs use too, null for one that the program has alone
    private final ObjList<Common> commons = new ObjList<>();
    private long address;
    // the expressions, from the first on, whose common dictionaries are open
    private int openCount;
    private int users;

    /**
     * Ends the use of the dictionaries by a state that called {@link #open}.
     */
    void close() {
        assert users > 0;
        if (--users == 0) {
            NativeExpressions.destroyDictionaries(address);
            address = 0;
            while (openCount > 0) {
                final Common common = commons.getQuick(--openCount);
                if (common != null) {
                    common.close();
                }
            }
        }
    }

    /**
     * The description of the dictionary of expression {@code index}, or 0 when the expression computes no SYMBOL.
     */
    long describe(int index) {
        return NativeExpressions.dictionary(address, index);
    }

    /**
     * Returns the address of the dictionaries of an execution of {@code program}, whose memory counts to
     * {@code tracker}. They stay until the caller calls {@link #close}.
     */
    long open(long program, @Nullable MemoryTracker tracker) {
        if (users++ > 0) {
            return address;
        }
        try {
            final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_FUNC_RSS, tracker);
            address = NativeExpressions.createDictionaries(program, allocator);
            for (int i = 0, n = commons.size(); i < n; i++) {
                final Common common = commons.getQuick(i);
                final long dictionary = common != null ? common.open(allocator) : 0;
                openCount = i + 1;
                if (dictionary != 0) {
                    NativeExpressions.giveDictionary(address, i, dictionary);
                }
            }
            return address;
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /**
     * Has the SYMBOL expression {@code index} take its keys from {@code common}, from the next execution on.
     */
    void share(int index, Common common) {
        assert users == 0;
        commons.extendAndSet(index, common);
    }

    /**
     * The dictionary of a SYMBOL column that several programs of an execution compute, such as a column of a UNION, which
     * a program computes in each branch: a text has one key whichever of them computes it. It lives from the time the
     * first of the programs opens until the last lets go of it.
     */
    public static final class Common {
        private long address;
        private int users;

        private void close() {
            assert users > 0;
            if (--users == 0) {
                NativeExpressions.destroyDictionary(address);
                address = 0;
            }
        }

        private long open(long allocator) {
            if (users == 0) {
                address = NativeExpressions.createDictionary(allocator);
            }
            users++;
            return address;
        }
    }
}
