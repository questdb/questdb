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
package io.questdb.test.griffin.fuzz.types;

import io.questdb.std.Rnd;
import io.questdb.test.griffin.fuzz.expr.FuzzConstant;

/**
 * VARCHAR whose values take hundreds of bytes: more than the window budgets of the runs that read explicitly hold, see
 * {@link io.questdb.test.griffin.fuzz.ExplicitReadSettings}, so a scan reads them in windows of a row, and a filter
 * that keeps few rows reads them after it, in payload windows of a row each. Its constants and literals are those of
 * {@link VarcharType}.
 */
public final class WideVarcharType implements FuzzColumnType {
    public static final WideVarcharType INSTANCE = new WideVarcharType();

    private WideVarcharType() {
    }

    @Override
    public FuzzConstant generateConstant(Rnd rnd) {
        return VarcharType.INSTANCE.generateConstant(rnd);
    }

    @Override
    public String getDdl() {
        return "VARCHAR";
    }

    @Override
    public ColumnKind getKind() {
        return ColumnKind.STRING_LIKE;
    }

    @Override
    public String getRndCall() {
        return "rnd_varchar(100, 600, 8)";
    }

    @Override
    public String randomLiteral(Rnd rnd) {
        return VarcharType.INSTANCE.randomLiteral(rnd);
    }
}
