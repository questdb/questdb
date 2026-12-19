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

package io.questdb.griffin.engine.functions.catalogue;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * Abstract base class for catalogue function factories that return empty results.
 */
public abstract class AbstractEmptyCatalogueFunctionFactory implements FunctionFactory {
    /**
     * The record metadata for the empty table.
     */
    private final RecordMetadata metadata;
    /**
     * The function signature.
     */
    private final String signature;

    /**
     * Constructs a new empty catalogue function factory.
     *
     * @param signature the function signature
     * @param metadata  the record metadata
     */
    public AbstractEmptyCatalogueFunctionFactory(String signature, RecordMetadata metadata) {
        this.signature = signature;
        this.metadata = metadata;
    }

    @Override
    public String getSignature() {
        return signature;
    }

    @Override
    public boolean isArgumentIgnoring() {
        return true;
    }

    @Override
    public boolean isCursor() {
        return true;
    }


    @Override
    public boolean isRuntimeConstant() {
        return true;
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
        Misc.freeObjList(args);
        final String name = signature.substring(0, signature.indexOf('('));
        return new CursorFunction(new EmptyCatalogueCursorFactory(name.startsWith("pg_catalog.") ? name.substring("pg_catalog.".length()) : name, metadata)) {
            @Override
            public boolean isRuntimeConstant() {
                return true;
            }
        };
    }
}
