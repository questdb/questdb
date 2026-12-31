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

package io.questdb.jit;

import io.questdb.cairo.SqlJitMode;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Os;

public final class JitUtil {

    private JitUtil() {
    }

    /**
     * Whether the JIT may compile a filter: the execution context enables it, the platform supports it, and the filter
     * reads the target of an UPDATE, {@code isUpdate}, only while WAL application runs the UPDATE.
     */
    public static boolean isJitApplicable(SqlExecutionContext executionContext, boolean isUpdate) {
        return executionContext.getJitMode() != SqlJitMode.JIT_MODE_DISABLED && isJitSupported()
                && (!isUpdate || executionContext.isWalApplication());
    }

    public static boolean isJitSupported() {
        return Os.arch == Os.ARCH_X86_64 || Os.arch == Os.ARCH_AARCH64;
    }
}
