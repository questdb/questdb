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

import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.HashJoinGroupByFunctions;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.table.AsyncHashJoinGroupByRecordCursorFactory;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.fuzz.clauses.HashJoinGroupByClause;
import io.questdb.test.griffin.fuzz.expr.BindContext;
import org.junit.Assert;
import org.junit.Test;

import java.util.regex.Pattern;

/**
 * Pins the WHERE-clause shapes {@link HashJoinGroupByClause} has to keep producing for the fused hash
 * join GROUP BY's post-join filter. A WHERE conjunct over the null-extended input of an outer join runs
 * after the join: the owner compiles the conjuncts in cost order, each worker gets a copy, and the
 * owner hands every copy the SYMBOL keys that its predicates resolved, position by position. A copy
 * compiled in another order than the owner's would take the keys of another predicate of the same
 * class, and QueryFuzzTest's fused on/off axis sees that only on a corpus that puts a predicate that
 * sorts later ahead of two SYMBOL predicates of one class. The generator is random, so each assertion
 * runs over a corpus drawn from a fixed seed.
 */
public class HashJoinGroupByShapeCoverageTest extends AbstractCairoTest {
    private static final int CORPUS_SIZE = 20_000;
    // A SYMBOL predicate under NOT. Each conjunct sits in parentheses of its own.
    private static final String NEGATED_SYMBOL_PREDICATE = "\\(NOT \\(%1$s\\.\\w+ (?:I?LIKE '[^']*'|~ '[^']+'|IN \\('[^']*'(?:, '[^']*')*\\))\\)\\)";
    private static final String[] SYMBOL_PREDICATE_CLASS_NAMES = {"prefix LIKE", "prefix ILIKE", "regex match"};
    // A SYMBOL predicate of each class that takes the owner's keys and that the generator pairs: the
    // prefix LIKE and ILIKE, and the regex match. A prefix holds no other wildcard.
    private static final String[] SYMBOL_PREDICATE_CLASSES = {
            "\\(%1$s\\.\\w+ LIKE '[^%%_'\\\\]+%%'\\)",
            "\\(%1$s\\.\\w+ ILIKE '[^%%_'\\\\]+%%'\\)",
            "\\(%1$s\\.\\w+ ~ '[^']+'\\)"
    };
    private static final int WORKER_COUNT = 4;

    @Test
    public void testBindFormDrawsTheSameRandomSequence() throws Exception {
        // QueryFuzzTest regenerates a query with a BindContext from the same rnd state and needs the
        // same query shape back, so building the bind form must not draw anything extra.
        final ObjList<FuzzTable> tables = new ObjList<>();
        final FuzzConfig config = createTables(new Rnd(0x5eed, 0x4a01), tables, sql -> {
        }, () -> {
        });
        final Rnd literalRnd = new Rnd(0x5eed, 0x4a02);
        final Rnd bindRnd = new Rnd(0x5eed, 0x4a02);
        for (int i = 0; i < CORPUS_SIZE; i++) {
            final GeneratedQuery literal = generate(literalRnd, tables, null, config);
            generate(bindRnd, tables, new BindContext(new Rnd(i, i), 50), config);
            Assert.assertEquals("query " + i + ": " + literal.sql(), literalRnd.getSeed0(), bindRnd.getSeed0());
            Assert.assertEquals("query " + i + ": " + literal.sql(), literalRnd.getSeed1(), bindRnd.getSeed1());
        }
    }

    @Test
    public void testNullExtendedInputCarriesThreeConjuncts() throws Exception {
        // Three conjuncts or more over the null-extended input make a post-join filter that cost
        // order rebuilds: an AND of three or four conjuncts compiles to a node of its own, and the
        // copies pair their conjuncts with the owner's by position in it.
        final ObjList<String> corpus = generateCorpus(sql -> {
        }, () -> {
        });
        int count = 0;
        for (int i = 0, n = corpus.size(); i < n; i++) {
            final String sql = corpus.getQuick(i);
            final String alias = nullExtendedAlias(sql);
            if (alias != null && countConjunctsOver(whereConjuncts(sql), alias) >= 3) {
                count++;
            }
        }
        // The pinned seed gives 2_483, and ten seeds gave 2_406 to 2_600.
        Assert.assertTrue(
                "the generator produced " + count + " outer joins whose null-extended input carries three conjuncts in " + CORPUS_SIZE + " queries",
                count >= 1_200
        );
    }

    @Test
    public void testSymbolPredicatePairFollowsLaterSortingConjunct() throws Exception {
        final ObjList<String> corpus = generateCorpus(sql -> {
        }, () -> {
        });
        // The pinned seed gives 145, 137 and 851 queries; ten seeds gave at least 117, 131 and 793.
        final int[] floors = {50, 50, 350};
        for (int c = 0; c < SYMBOL_PREDICATE_CLASSES.length; c++) {
            final int count = countDisplacingOrders(corpus, c);
            Assert.assertTrue(
                    "the generator produced " + count + " outer joins that put a negated SYMBOL predicate ahead of two "
                            + SYMBOL_PREDICATE_CLASS_NAMES[c] + " predicates in " + CORPUS_SIZE + " queries",
                    count >= floors[c]
            );
        }
    }

    @Test
    public void testSymbolPredicatePairReachesPostJoinFilter() throws Exception {
        // The pinned shape is worth something only where the fused plan runs it as its post-join
        // filter, with a copy per worker. Every copy must hold the owner's predicates in the owner's
        // order; before an execution none has offered its keys, so the plans compare the trees alone.
        assertMemoryLeak(() -> {
            final ObjList<String> corpus = generateCorpus(sql -> execute(sql), AbstractCairoTest::drainWalQueue);
            int fused = 0;
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, WORKER_COUNT)) {
                context.with(AllowAllSecurityContext.INSTANCE, null, null, -1, null);
                context.setParallelGroupByEnabled(true);
                context.setParallelHashJoinGroupByEnabled(true);
                for (int i = 0, n = corpus.size(); i < n; i++) {
                    final String sql = corpus.getQuick(i);
                    if (!hasDisplacingOrder(sql)) {
                        continue;
                    }
                    try (RecordCursorFactory factory = engine.select(sql, context)) {
                        final TextPlanSink planSink = new TextPlanSink();
                        planSink.of(factory, context);
                        final String plan = planSink.getSink().toString();
                        if (!plan.contains("Hash Join Group By") || !plan.contains("postJoinFilter: ")) {
                            continue;
                        }
                        fused++;
                        RecordCursorFactory base = factory;
                        while (!(base instanceof AsyncHashJoinGroupByRecordCursorFactory)) {
                            base = base.getBaseFactory();
                        }
                        final HashJoinGroupByFunctions functions = ((AsyncHashJoinGroupByRecordCursorFactory) base).getAtom().getFunctions();
                        final String owner = filterPlan(functions.getFilter(-1));
                        for (int slot = 0; slot < WORKER_COUNT; slot++) {
                            Assert.assertEquals(sql + "\nslot " + slot, owner, filterPlan(functions.getFilter(slot)));
                        }
                    } catch (ImplicitCastException ignore) {
                        // a constant cast the generator draws out of range fails as it folds, as QueryRunner accepts
                    } catch (SqlException ignore) {
                        // a garbled name or a shape the engine rejects fails in both plans, as QueryRunner accepts
                    }
                }
            }
            // The pinned seed fuses 245 of them, and five seeds fused 178 to 245.
            Assert.assertTrue(
                    "only " + fused + " outer joins with a negated SYMBOL predicate ahead of a SYMBOL predicate pair took the fused plan",
                    fused >= 80
            );
        });
    }

    private static int countConjunctsOver(ObjList<String> conjuncts, String alias) {
        final Pattern own = Pattern.compile("(?<![\\w.])" + alias + "\\.");
        final Pattern other = Pattern.compile("(?<![\\w.])" + ("l".equals(alias) ? "r" : "l") + "\\.");
        int count = 0;
        for (int i = 0, n = conjuncts.size(); i < n; i++) {
            // A string literal could spell an alias, so only the text outside the quotes counts.
            final String conjunct = conjuncts.getQuick(i).replaceAll("'[^']*'", "''");
            if (own.matcher(conjunct).find() && !other.matcher(conjunct).find()) {
                count++;
            }
        }
        return count;
    }

    private static int countDisplacingOrders(ObjList<String> corpus, int predicateClass) {
        int count = 0;
        for (int i = 0, n = corpus.size(); i < n; i++) {
            final String sql = corpus.getQuick(i);
            final String alias = nullExtendedAlias(sql);
            if (alias != null && displacingOrder(alias, predicateClass).matcher(sql).find()) {
                count++;
            }
        }
        return count;
    }

    private static FuzzConfig createTables(Rnd rnd, ObjList<FuzzTable> tables, FuzzTableFactory.SqlExecutor executor, Runnable drainWal) throws Exception {
        final FuzzConfig config = new FuzzConfig(rnd);
        final FuzzTableFactory factory = new FuzzTableFactory(config);
        for (int i = 0; i < config.getNumTables(); i++) {
            tables.add(factory.create(rnd, "fuzz_t" + i, executor, drainWal));
        }
        return config;
    }

    // A negated SYMBOL predicate, then two SYMBOL predicates of the class, all over the alias.
    private static Pattern displacingOrder(String alias, int predicateClass) {
        final String pair = String.format(SYMBOL_PREDICATE_CLASSES[predicateClass], alias);
        return Pattern.compile(String.format(NEGATED_SYMBOL_PREDICATE, alias) + " AND " + pair + " AND " + pair);
    }

    private static String filterPlan(Function filter) {
        final TextPlanSink sink = new TextPlanSink();
        sink.val(filter);
        return sink.getSink().toString();
    }

    private static GeneratedQuery generate(Rnd rnd, ObjList<FuzzTable> tables, BindContext ctx, FuzzConfig config) {
        final int left = rnd.nextInt(tables.size());
        final int right = (left + 1 + rnd.nextInt(tables.size() - 1)) % tables.size();
        return HashJoinGroupByClause.generate(rnd, tables.getQuick(left), tables.getQuick(right), ctx, false, config);
    }

    // The corpus over the tables of a fixed-seed fuzz run.
    private static ObjList<String> generateCorpus(FuzzTableFactory.SqlExecutor executor, Runnable drainWal) throws Exception {
        final Rnd rnd = new Rnd(0x5eed, 0x4a03);
        final ObjList<FuzzTable> tables = new ObjList<>();
        final FuzzConfig config = createTables(rnd, tables, executor, drainWal);
        final ObjList<String> corpus = new ObjList<>();
        for (int i = 0; i < CORPUS_SIZE; i++) {
            corpus.add(generate(rnd, tables, null, config).sql());
        }
        return corpus;
    }

    private static boolean hasDisplacingOrder(String sql) {
        final String alias = nullExtendedAlias(sql);
        if (alias != null) {
            for (int c = 0; c < SYMBOL_PREDICATE_CLASSES.length; c++) {
                if (displacingOrder(alias, c).matcher(sql).find()) {
                    return true;
                }
            }
        }
        return false;
    }

    // The alias of the input an outer join null-extends: the one after a LEFT JOIN, the one before
    // a RIGHT JOIN. HashJoinGroupByClause names its inputs l and r.
    private static String nullExtendedAlias(String sql) {
        if (sql.contains(" LEFT JOIN ")) {
            return "r";
        }
        return sql.contains(" RIGHT JOIN ") ? "l" : null;
    }

    // The parenthesised conjuncts of the outermost WHERE clause, which HashJoinGroupByClause joins with AND.
    private static ObjList<String> whereConjuncts(String sql) {
        final ObjList<String> conjuncts = new ObjList<>();
        int depth = 0;
        boolean isQuoted = false;
        int where = -1;
        for (int i = 0, n = sql.length(); i < n && where < 0; i++) {
            final char c = sql.charAt(i);
            if (c == '\'') {
                isQuoted = !isQuoted;
            } else if (!isQuoted) {
                if (c == '(') {
                    depth++;
                } else if (c == ')') {
                    depth--;
                } else if (depth == 0 && sql.startsWith(" WHERE ", i)) {
                    where = i + " WHERE ".length();
                }
            }
        }
        int start = where;
        while (start >= 0 && start < sql.length() && sql.charAt(start) == '(') {
            depth = 0;
            int end = start;
            for (; end < sql.length(); end++) {
                final char c = sql.charAt(end);
                if (c == '\'') {
                    isQuoted = !isQuoted;
                } else if (!isQuoted) {
                    if (c == '(') {
                        depth++;
                    } else if (c == ')' && --depth == 0) {
                        break;
                    }
                }
            }
            conjuncts.add(sql.substring(start, end + 1));
            start = sql.startsWith(" AND ", end + 1) ? end + 1 + " AND ".length() : -1;
        }
        return conjuncts;
    }
}
