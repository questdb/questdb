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

package io.questdb.test.griffin.fuzz;

import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.test.griffin.fuzz.clauses.GroupByClause;
import io.questdb.test.griffin.fuzz.clauses.SimpleClause;
import io.questdb.test.griffin.fuzz.types.DoubleType;
import io.questdb.test.griffin.fuzz.types.IntType;
import io.questdb.test.griffin.fuzz.types.SymbolType;
import io.questdb.test.griffin.fuzz.types.TimestampType;
import io.questdb.test.griffin.fuzz.types.VarcharType;
import org.junit.Assert;
import org.junit.Test;

import java.util.regex.Pattern;

/**
 * Pins the ORDER BY terms the query generators have to keep producing. A term is a column, an optional
 * direction and an optional NULLS FIRST or NULLS LAST, so a generator that stopped drawing one of the six
 * placement forms would leave that path of the sort untested while QueryFuzzTest stays green. The seed is
 * fixed so a failure is reproducible.
 */
public class OrderByShapeCoverageTest {
    private static final int CORPUS_SIZE = 2_000;
    private static final String[] FORMS = {
            "NULLS FIRST", "NULLS LAST", "ASC NULLS FIRST", "ASC NULLS LAST", "DESC NULLS FIRST", "DESC NULLS LAST"
    };

    @Test
    public void testGroupByClauseDrawsEveryForm() {
        final Rnd rnd = new Rnd(0x5eed, 0x0dd1);
        final FuzzSource source = source();
        final StringBuilder corpus = new StringBuilder();
        for (int i = 0; i < CORPUS_SIZE; i++) {
            corpus.append(GroupByClause.generate(rnd, source, null, false).sql()).append('\n');
        }
        assertEveryForm("GroupByClause", corpus.toString());
    }

    @Test
    public void testSimpleClauseDrawsEveryForm() {
        final Rnd rnd = new Rnd(0x5eed, 0x0dd2);
        final FuzzSource source = source();
        final StringBuilder corpus = new StringBuilder();
        for (int i = 0; i < CORPUS_SIZE; i++) {
            corpus.append(SimpleClause.generate(rnd, source, null, false).sql()).append('\n');
        }
        assertEveryForm("SimpleClause", corpus.toString());
    }

    private static void assertEveryForm(String clause, String corpus) {
        for (String form : FORMS) {
            // a form is a whole term: after a column, alias or position, and before a comma, LIMIT or the end
            final String guard = form.startsWith("NULLS") ? "(?<!ASC )(?<!DESC )" : "";
            final Pattern pattern = Pattern.compile("ORDER BY [^\\n]*?" + guard + form + "(?:,| LIMIT|\\n)");
            Assert.assertTrue(
                    clause + " produced no ORDER BY term with " + form + " in " + CORPUS_SIZE + " queries",
                    pattern.matcher(corpus).find()
            );
        }
    }

    private static FuzzSource source() {
        final ObjList<FuzzColumn> columns = new ObjList<>();
        columns.add(new FuzzColumn("sym", SymbolType.INSTANCE));
        columns.add(new FuzzColumn("c_int", IntType.INSTANCE));
        columns.add(new FuzzColumn("c_vc", VarcharType.INSTANCE));
        columns.add(new FuzzColumn("c_dbl", DoubleType.INSTANCE));
        columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        return FuzzSource.direct(new FuzzTable("t", columns, "ts"));
    }
}
