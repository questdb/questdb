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

public final class VarcharType implements FuzzColumnType {
    public static final VarcharType INSTANCE = new VarcharType();
    // Texts the rnd call mixes into the values. Each VARCHAR LIKE '%p%' pattern of PredicateGenerator
    // occurs in one of them, since a random 3..8 character value almost never holds a pattern of two bytes
    // or more. Most put a byte of the pattern ahead of the match, which a scan has to step past.
    public static final String[] LIKE_TEXTS = {
            "server error",              // 12 bytes, longer than an inlined value; an 'r' ahead of "error"
            "err error",                 // 9 bytes, the longest inlined value; "err" ahead of "error"
            "http://images.google.com/", // 25 bytes; a 'g' ahead of ".google."
            "https://img.google.com",    // 22 bytes; a 'g' ahead of ".google.", both near the end
            "café",                      // 5 bytes, a 2-byte char at the end
            "\uD83D\uDE00\uD83D\uDE80",  // 8 bytes, two 4-byte chars that differ only in their third byte
            "абвгд"                      // 10 bytes of 2-byte chars
    };

    private VarcharType() {
    }

    @Override
    public FuzzConstant generateConstant(Rnd rnd) {
        if (rnd.nextInt(32) == 0) {
            return FuzzConstant.nonBindable("null");
        }
        // Length 0 spells ''::VARCHAR, which EqVarcharFunctionFactory compiles to EmptyCheckFunc against a
        // VARCHAR value. A bound empty string keeps the general comparison, so the bind axis checks the two.
        String v = rnd.nextString(rnd.nextInt(7));
        return new FuzzConstant("'" + v + "'::VARCHAR", "VARCHAR", v);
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
        // length 3..8, nullRate 1:8; one value in eight empty, which a comparison with '' matches, and seven
        // in 64 one of LIKE_TEXTS
        return "CASE WHEN rnd_int(0, 7, 0) = 0 THEN ''::VARCHAR"
                + " WHEN rnd_int(0, 7, 0) = 0 THEN rnd_varchar('" + String.join("', '", LIKE_TEXTS) + "')"
                + " ELSE rnd_varchar(3, 8, 8) END";
    }

    @Override
    public String randomLiteral(Rnd rnd) {
        return generateConstant(rnd).literal();
    }
}
