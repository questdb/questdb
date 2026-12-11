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
import io.questdb.test.griffin.fuzz.clauses.SimpleClause;
import io.questdb.test.griffin.fuzz.types.IntType;
import io.questdb.test.griffin.fuzz.types.TimestampType;
import org.junit.Assert;
import org.junit.Test;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Pins the LIMIT shapes of {@link SimpleClause}. A filtered LIMIT N scan sizes its dispatch from the rows it still
 * needs, a LIMIT -N scan does the same over the frames in backward order, and LIMIT lo, hi stays above the filter,
 * which dispatches as a scan without LIMIT and skips its unstarted frames when the LIMIT closes it. QueryFuzzTest
 * compares each of them across its axes only when the generator keeps producing them.
 */
public class LimitShapeCoverageTest {
    private static final int CORPUS_SIZE = 20_000;
    private static final Pattern LIMIT = Pattern.compile(" LIMIT (-?\\d+)(?:, (\\d+))?$");

    @Test
    public void testLimitShapesAboveFloors() {
        final ObjList<FuzzColumn> columns = new ObjList<>();
        columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        columns.add(new FuzzColumn("i", IntType.INSTANCE));
        final FuzzSource source = FuzzSource.direct(new FuzzTable("t", columns, "ts"));
        final Rnd rnd = new Rnd(0x5eed, 0x1137);
        int positive = 0;
        int negative = 0;
        int twoArgument = 0;
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final GeneratedQuery query = SimpleClause.generate(rnd, source, null, false);
            final Matcher matcher = LIMIT.matcher(query.sql());
            if (!matcher.find()) {
                Assert.assertTrue(query.sql(), query.deterministic());
                continue;
            }
            // A LIMIT without an ORDER BY that disambiguates every row can pick other rows on each run.
            Assert.assertFalse(query.sql(), query.deterministic());
            final int first = Integer.parseInt(matcher.group(1));
            if (matcher.group(2) != null) {
                final int hi = Integer.parseInt(matcher.group(2));
                Assert.assertTrue(query.sql(), first >= 0 && first < hi && hi <= 50);
                twoArgument++;
            } else if (first < 0) {
                Assert.assertTrue(query.sql(), first >= -50);
                negative++;
            } else {
                Assert.assertTrue(query.sql(), first >= 1 && first <= 50);
                positive++;
            }
        }
        // About 2 in 5 queries take a LIMIT: N in half of them, -N and lo, hi in a quarter each. The pinned seed draws
        // 4_153 LIMIT N, 2_043 LIMIT -N and 2_055 LIMIT lo, hi, and ten other seeds drew at least 4_021, 1_983 and
        // 1_987.
        final int floor = CORPUS_SIZE / 20;
        Assert.assertTrue("only " + positive + " LIMIT N in " + CORPUS_SIZE + " queries", positive >= floor);
        Assert.assertTrue("only " + negative + " LIMIT -N in " + CORPUS_SIZE + " queries", negative >= floor);
        Assert.assertTrue("only " + twoArgument + " LIMIT lo, hi in " + CORPUS_SIZE + " queries", twoArgument >= floor);
    }
}
