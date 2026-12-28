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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.fuzz.clauses.HashJoinGroupByClause;
import org.junit.Assert;
import org.junit.Test;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Pins the shape that {@link HashJoinGroupByClause} has to keep producing for the fused hash join
 * GROUP BY's build without scan filter copies: a RIGHT JOIN whose WHERE clause holds an equality or
 * an IN list over an indexed SYMBOL column of l, the table before the join. SqlOptimiser copies such
 * a conjunct into the scan of l, where it makes an index scan, which the fused plan's build cannot
 * walk, so the fused plan compiles its build without the copy. QueryFuzzTest compares the fused plan
 * with the ordinary one on every query of the shape, so the corpus has to hold enough of them, and
 * enough of them have to take the fused plan. The generator is random, so the assertion runs over a
 * corpus drawn from a fixed seed.
 */
public class HashJoinGroupByShapeCoverageTest extends AbstractCairoTest {
    private static final int CORPUS_SIZE = 50_000;
    private static final Pattern LEFT_TABLE = Pattern.compile(" FROM (fuzz_t\\d+) l RIGHT JOIN ");
    // Over the seed's tables, each with an indexed SYMBOL column, the 50_000-query corpus holds 207
    // such queries, 48 of which take the fused plan; the rest carry a feature that keeps the ordinary
    // plan, such as a filter on the preserved input. The floors leave a wide margin below that.
    private static final int MIN_FUSED = 5;
    private static final int MIN_QUERIES = 100;
    private static final Pattern SYMBOL_FILTER = Pattern.compile("\\(l\\.(\\w+) (?:= '|IN \\(')");
    private static final int WORKER_COUNT = 4;

    @Test
    public void testCorpusCoversIndexedSymbolFilterBeforeRightJoin() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<FuzzTable> tables = new ObjList<>();
            final ObjList<String> corpus = generateCorpus(tables);
            int queries = 0;
            int fused = 0;
            try (
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, WORKER_COUNT)
                            .with(AllowAllSecurityContext.INSTANCE, bindVariableService, null, -1, null)
            ) {
                context.setParallelGroupByEnabled(true);
                context.setParallelHashJoinGroupByEnabled(true);
                for (int i = 0, n = corpus.size(); i < n; i++) {
                    final String sql = corpus.getQuick(i);
                    if (!hasIndexedSymbolFilterBeforeRightJoin(tables, sql)) {
                        continue;
                    }
                    queries++;
                    try (RecordCursorFactory factory = engine.select(sql, context)) {
                        final TextPlanSink planSink = new TextPlanSink();
                        planSink.of(factory, context);
                        final String plan = planSink.getSink().toString();
                        // Legacy runs fused Async Hash Join Group By; batch executes vectorized Group By over Hash Join.
                        if (isBatchEngine() ? (plan.contains("Group By") && plan.contains("Hash ")) : plan.contains("Async Hash Join Group By")) {
                            fused++;
                        }
                    } catch (SqlException | CairoException | ImplicitCastException ignore) {
                        // a query that fails to compile fails on both arms of QueryFuzzTest's fused axis
                    }
                }
            }
            Assert.assertTrue(
                    "the generator produced " + queries + " RIGHT JOINs with an indexed SYMBOL filter on l in " + CORPUS_SIZE + " queries",
                    queries >= MIN_QUERIES
            );
            Assert.assertTrue("only " + fused + " of " + queries + " took the fused plan", fused >= MIN_FUSED);
        });
    }

    // Whether l is a table that joins a later table with RIGHT JOIN, and the WHERE clause compares an
    // indexed SYMBOL column of l with constants, as HashJoinGroupByClause.symbolPredicate() spells it.
    private static boolean hasIndexedSymbolFilterBeforeRightJoin(ObjList<FuzzTable> tables, String sql) {
        final Matcher table = LEFT_TABLE.matcher(sql);
        if (!table.find()) {
            return false;
        }
        final Matcher filter = SYMBOL_FILTER.matcher(sql);
        while (filter.find()) {
            if (isIndexed(tables, table.group(1), filter.group(1))) {
                return true;
            }
        }
        return false;
    }

    private static boolean isIndexed(ObjList<FuzzTable> tables, String tableName, String columnName) {
        for (int i = 0, n = tables.size(); i < n; i++) {
            final FuzzTable table = tables.getQuick(i);
            if (table.getName().equals(tableName)) {
                final ObjList<FuzzColumn> columns = table.getColumns();
                for (int j = 0, m = columns.size(); j < m; j++) {
                    if (columns.getQuick(j).getName().equals(columnName)) {
                        return columns.getQuick(j).isIndexed();
                    }
                }
            }
        }
        return false;
    }

    // The corpus over the tables of a fixed-seed fuzz run. The seed gives every table an indexed SYMBOL
    // column: fuzz_t0 indexes sym and c10, fuzz_t1 and fuzz_t2 index sym.
    private ObjList<String> generateCorpus(ObjList<FuzzTable> tables) throws SqlException {
        final Rnd rnd = new Rnd(0x5eed, 0x705c);
        final FuzzConfig config = new FuzzConfig(rnd);
        final FuzzTableFactory factory = new FuzzTableFactory(config);
        for (int i = 0; i < config.getNumTables(); i++) {
            tables.add(factory.create(rnd, "fuzz_t" + i, sql -> execute(sql), AbstractCairoTest::drainWalQueue));
        }
        final ObjList<String> corpus = new ObjList<>();
        for (int i = 0; i < CORPUS_SIZE; i++) {
            corpus.add(QueryGenerator.generate(rnd, tables, null, false, true, true, true, true, true, true, true, config).sql());
        }
        return corpus;
    }
}
