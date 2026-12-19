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

package io.questdb.test.griffin.fuzz.expr;

import io.questdb.std.str.StringSink;
import io.questdb.test.griffin.fuzz.types.ColumnKind;

/**
 * {@code extract(part FROM arg)} over a temporal argument. Its plain spelling (see
 * {@link BindContext#plainSpelling()}) is {@code extract('part', arg)}, the call the parser
 * turns the keyword form into.
 */
public final class ExtractExpr implements FuzzExpr {
    private final FuzzExpr arg;
    private final String part;

    public ExtractExpr(String part, FuzzExpr arg) {
        this.part = part;
        this.arg = arg;
    }

    @Override
    public void appendSql(StringSink sink, BindContext ctx) {
        sink.put("extract(");
        if (BindContext.isPlainSpelling(ctx)) {
            sink.put('\'').put(part).put("', ");
        } else {
            sink.put(part).put(" FROM ");
        }
        arg.appendSql(sink, ctx);
        sink.put(')');
    }

    @Override
    public ColumnKind getKind() {
        return ColumnKind.NUMERIC;
    }

    @Override
    public boolean isConstant() {
        return arg.isConstant();
    }
}
