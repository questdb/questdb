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
import io.questdb.test.griffin.fuzz.clauses.EquiJoinClause;
import io.questdb.test.griffin.fuzz.clauses.GroupByClause;
import io.questdb.test.griffin.fuzz.clauses.GroupingSetsClause;
import io.questdb.test.griffin.fuzz.clauses.HashJoinGroupByClause;
import io.questdb.test.griffin.fuzz.clauses.HorizonJoinClause;
import io.questdb.test.griffin.fuzz.clauses.LatestOnClause;
import io.questdb.test.griffin.fuzz.clauses.OuterJoinClause;
import io.questdb.test.griffin.fuzz.clauses.PostingClause;
import io.questdb.test.griffin.fuzz.clauses.SampleByClause;
import io.questdb.test.griffin.fuzz.clauses.SetOperationClause;
import io.questdb.test.griffin.fuzz.clauses.SimpleClause;
import io.questdb.test.griffin.fuzz.clauses.TemporalJoinClause;
import io.questdb.test.griffin.fuzz.clauses.WindowClause;
import io.questdb.test.griffin.fuzz.clauses.WindowJoinClause;
import io.questdb.test.griffin.fuzz.expr.BindContext;

/**
 * Picks a query shape and delegates to the matching clause generator.
 * <p>
 * Shape distribution is roughly: temporal JOIN 15% (when two or more
 * tables exist), posting-index read 15% (when the table has a
 * posting-indexed symbol), SAMPLE BY 15%, set operation 5%, GROUP BY 15%,
 * equi-join GROUP BY 5% (when two or more tables exist), and the remaining
 * ~30% split between SIMPLE, LATEST ON and WINDOW. The join, posting and
 * equi-join GROUP BY bands fall through to the generic single-table shapes
 * when their precondition is not met; SAMPLE BY, LATEST ON and WINDOW
 * downgrade to SIMPLE on sources without a designated timestamp.
 * <p>
 * When window fuzzing is enabled ({@code windowEnabled}, on by default), a
 * WINDOW band is carved out of the top of the SIMPLE range ([85, 100)); when
 * LATEST ON fuzzing is enabled ({@code latestOnEnabled}, on by default), a
 * LATEST ON band is carved just below it ([78, 85)). Both carve from the
 * SIMPLE range and leave the SAMPLE BY and GROUP BY bands untouched, so
 * disabling either knob independently restores the exact prior shape
 * distribution. When equi-join GROUP BY fuzzing is enabled
 * ({@code hashJoinEnabled}, on by default), its band is carved out of the top
 * of the GROUP BY range ([65, 70)), since the shape is a GROUP BY over a join;
 * disabling it gives the band back to GROUP BY without an extra rnd draw.
 * When set-operation fuzzing is enabled ({@code setOperationEnabled}, on by
 * default), its band is carved out of the top of the SAMPLE BY range
 * ([45, 50)); disabling it gives the band back to SAMPLE BY without an extra
 * rnd draw.
 * When outer join fuzzing is enabled ({@code FuzzConfig#isOuterJoinEnabled}, on by default)
 * and two or more tables exist, outer joins take the band [40, 45) of the SAMPLE BY range,
 * see {@link OuterJoinClause}.
 * When grouping sets fuzzing is enabled ({@code groupingSetsEnabled}, on by
 * default), ROLLUP, CUBE and GROUPING SETS queries take the band [60, 65) of
 * the GROUP BY range in the same way.
 * When row-producing equi-join fuzzing is enabled ({@code equiJoinEnabled}, on by default),
 * INNER and LEFT joins on the shared key columns, alone or as stars of several joins over the
 * run's tables, take the band [70, 75) of the SIMPLE range, the shape the parallel hash join
 * runs; disabling it gives the band back to SIMPLE without an extra rnd draw.
 * <p>
 * Under {@link FuzzConfig#isEquiJoinFocusEnabled()} the pick comes from the equi-join
 * bands that are on, [65, 75) with both, so every query is an equi-join GROUP BY or a
 * row-producing equi-join. The pick stays a single rnd call, so the driver's
 * plain-spelling and bind regenerations of a query draw the same stream as its first
 * generation.
 * <p>
 * For non-join shapes the {@link FuzzSource} is usually a direct
 * reference to a real table, but occasionally wrapped in a subquery or
 * CTE, or replaced by a {@code long_sequence()} virtual table. Virtual
 * tables have no designated timestamp, so SAMPLE BY queries on them
 * fall back to SIMPLE. Posting-index read shapes always use a direct
 * real table since the planner needs the base table to pick the index.
 */
public final class QueryGenerator {

    // Out of 100.
    private static final int VIRTUAL_BASE_PCT = 10;  // real vs long_sequence
    private static final int WRAP_CTE_PCT = 10;      // of the remaining 100, wrap in CTE
    private static final int WRAP_SUBQUERY_PCT = 10; // of the remaining 100, wrap in subquery

    private QueryGenerator() {
    }

    public static GeneratedQuery generate(
            Rnd rnd,
            ObjList<FuzzTable> tables,
            BindContext ctx,
            boolean injectFaultFn,
            boolean windowEnabled,
            boolean latestOnEnabled,
            boolean horizonJoinEnabled,
            boolean windowJoinEnabled,
            boolean hashJoinEnabled,
            boolean setOperationEnabled,
            boolean groupingSetsEnabled,
            boolean equiJoinEnabled,
            FuzzConfig config
    ) {
        int pick = pickBand(rnd, config, hashJoinEnabled, equiJoinEnabled);
        FuzzTable t = tables.getQuick(rnd.nextInt(tables.size()));

        if (pick < 15 && tables.size() >= 2) {
            FuzzTable other = pickOtherTable(rnd, tables, t);
            // Joins stay on real tables: ASOF/LT/SPLICE, HORIZON and WINDOW
            // joins all need a designated timestamp on both sides which virtual
            // tables don't carry. The 15% join band is split across the
            // enabled join kinds; with both new kinds off it stays temporal-only.
            return generateJoin(rnd, t, other, ctx, injectFaultFn, horizonJoinEnabled, windowJoinEnabled);
        }

        // Posting-index read shapes (distinct key enumeration / covering read)
        // on a direct real table. tryGenerate returns null without touching rnd
        // when the table has no posting-indexed symbol, so the generic shape
        // distribution below stays unchanged in that case. Function faults skip
        // this path so test_fault() always lands in a clause that emits it;
        // PostingClause builds its own narrow SQL without a generic WHERE.
        if (pick < 30 && !injectFaultFn) {
            GeneratedQuery posting = PostingClause.tryGenerate(rnd, t, ctx);
            if (posting != null) {
                return posting.withShape(QueryShape.POSTING);
            }
        }

        // Equi-join GROUP BY: the band [65, 70) of the GROUP BY range. The check draws nothing
        // from rnd, so with the knob off, or with a single table, the query falls through to
        // the GROUP BY below exactly as it did before the band existed. The join reads direct,
        // real tables: the fused hash join GROUP BY accepts only projections down to a table,
        // so a long_sequence() or CTE source would keep the ordinary plan and leave the fused
        // on/off axis in QueryRunner with nothing to compare.
        if (hashJoinEnabled && pick >= 65 && pick < 70 && tables.size() >= 2) {
            FuzzTable other = pickOtherTable(rnd, tables, t);
            return HashJoinGroupByClause.generate(rnd, t, other, ctx, injectFaultFn, config).withShape(QueryShape.HASH_JOIN_GROUP_BY);
        }

        // Row-producing equi-join: the band [70, 75) of the SIMPLE range, checked before
        // pickSource() so that, with the knob off or a single table, the query falls through to
        // the shapes below exactly as it did before the band existed. The join reads real tables,
        // which the parallel hash join takes as page frame scans, so the parallel join axis in
        // QueryRunner has an operator to compare with the ordinary plan. Later joins of a star read
        // any of the tables.
        if (equiJoinEnabled && pick >= 70 && pick < 75 && tables.size() >= 2) {
            FuzzTable other = pickOtherTable(rnd, tables, t);
            return EquiJoinClause.generate(rnd, t, other, tables, ctx, injectFaultFn, config.isEquiJoinSwapFocusEnabled())
                    .withShape(QueryShape.EQUI_JOIN);
        }

        // Set operation: the band [45, 50) of the SAMPLE BY range. Its branches read direct, real
        // tables of their own draw, so the check comes before pickSource and draws nothing with the
        // knob off.
        if (setOperationEnabled && pick >= 45 && pick < 50) {
            return SetOperationClause.generate(rnd, tables, ctx, injectFaultFn).withShape(QueryShape.SET_OPERATION);
        }

        // Outer join: the band [40, 45) of the SAMPLE BY range, over direct, real tables of its
        // own draw. The check draws nothing from rnd, so with the knob off, or with a single
        // table, the query falls through to SAMPLE BY exactly as before the band existed.
        if (config.isOuterJoinEnabled() && pick >= 40 && pick < 45 && tables.size() >= 2) {
            return OuterJoinClause.generate(rnd, tables, t, ctx, injectFaultFn, config).withShape(QueryShape.OUTER_JOIN);
        }

        FuzzSource source = pickSource(rnd, t);
        if (pick < 50) {
            // SAMPLE BY requires a designated ts; downgrade to SIMPLE on
            // virtual-only sources.
            if (source.getTable().getTsColumnName() == null) {
                return SimpleClause.generate(rnd, source, ctx, injectFaultFn);
            }
            return SampleByClause.generate(rnd, source, ctx, injectFaultFn).withShape(QueryShape.SAMPLE_BY);
        }
        if (groupingSetsEnabled && pick >= 60 && pick < 65) {
            return GroupingSetsClause.generate(rnd, source, ctx, injectFaultFn).withShape(QueryShape.GROUPING_SETS);
        }
        if (pick < 70) {
            return GroupByClause.generate(rnd, source, ctx, injectFaultFn).withShape(QueryShape.GROUP_BY);
        }
        // pick in [70, 100) is SIMPLE. When window fuzzing is enabled, carve the
        // upper band [85, 100) into WINDOW; when LATEST ON fuzzing is enabled,
        // carve [78, 85) into LATEST ON. Both carve from the SIMPLE range and
        // leave the SAMPLE BY and GROUP BY bands untouched, so disabling either
        // knob independently restores the exact prior distribution. Window
        // functions order by the designated timestamp and LATEST ON names it, so
        // a source without one falls through to SIMPLE in both cases.
        if (windowEnabled && pick >= 85 && source.getTable().getTsColumnName() != null) {
            return WindowClause.generate(rnd, source, ctx, injectFaultFn).withShape(QueryShape.WINDOW);
        }
        if (latestOnEnabled && pick >= 78 && pick < 85 && source.getTable().getTsColumnName() != null) {
            return LatestOnClause.generate(rnd, source, ctx, injectFaultFn).withShape(QueryShape.LATEST_ON);
        }
        return SimpleClause.generate(rnd, source, ctx, injectFaultFn);
    }

    /**
     * Picks one of the enabled join kinds for the join band. Temporal
     * (ASOF/LT/SPLICE) is always available; HORIZON and WINDOW joins are added
     * when their config flags are on. The sub-pick is drawn only when more than
     * one kind is enabled. All three kinds run on real tables, directly or, for
     * a side that SPLICE or HORIZON JOIN reads by row id, through a WINDOW JOIN
     * sub-query (see {@link FuzzSource#rowIdJoinSide}), and thread
     * {@code injectFaultFn} into their master-only WHERE.
     */
    private static GeneratedQuery generateJoin(
            Rnd rnd,
            FuzzTable t,
            FuzzTable other,
            BindContext ctx,
            boolean injectFaultFn,
            boolean horizonJoinEnabled,
            boolean windowJoinEnabled
    ) {
        int kinds = 1 + (horizonJoinEnabled ? 1 : 0) + (windowJoinEnabled ? 1 : 0);
        int joinPick = kinds > 1 ? rnd.nextInt(kinds) : 0;
        if (joinPick == 0) {
            return TemporalJoinClause.generate(rnd, t, other, ctx, injectFaultFn).withShape(QueryShape.TEMPORAL_JOIN);
        }
        if (horizonJoinEnabled && joinPick == 1) {
            return HorizonJoinClause.generate(rnd, t, other, ctx, injectFaultFn).withShape(QueryShape.HORIZON_JOIN);
        }
        // The remaining slot is WINDOW: either joinPick == 2 (both kinds on) or
        // joinPick == 1 with only WINDOW enabled.
        return WindowJoinClause.generate(rnd, t, other, ctx, injectFaultFn).withShape(QueryShape.WINDOW_JOIN);
    }

    // A table other than t, with one rnd draw; the caller guarantees two or more tables.
    private static FuzzTable pickOtherTable(Rnd rnd, ObjList<FuzzTable> tables, FuzzTable t) {
        FuzzTable other = tables.getQuick(rnd.nextInt(tables.size()));
        if (other == t) {
            other = tables.getQuick((tables.indexOf(t) + 1) % tables.size());
        }
        return other;
    }

    // The band of the query's shape, out of 100: any band, or, under the equi-join focus, one of
    // the equi-join bands that are on, [65, 70) for the GROUP BY over a join and [70, 75) for the
    // row-producing join. FuzzConfig refuses the focus with both bands off.
    private static int pickBand(Rnd rnd, FuzzConfig config, boolean hashJoinEnabled, boolean equiJoinEnabled) {
        if (!config.isEquiJoinFocusEnabled()) {
            return rnd.nextInt(100);
        }
        final int lo = hashJoinEnabled ? 65 : 70;
        final int hi = equiJoinEnabled ? 75 : 70;
        assert lo < hi : "the equi-join focus with both equi-join bands off";
        return lo + rnd.nextInt(hi - lo);
    }

    private static FuzzSource pickSource(Rnd rnd, FuzzTable realTable) {
        FuzzSource base = rnd.nextInt(100) < VIRTUAL_BASE_PCT
                ? FuzzSource.longSequence(rnd)
                : FuzzSource.direct(realTable);

        int wrap = rnd.nextInt(100);
        if (wrap < WRAP_CTE_PCT) {
            return FuzzSource.cte(rnd, base, 0);
        }
        if (wrap < WRAP_CTE_PCT + WRAP_SUBQUERY_PCT) {
            return FuzzSource.subquery(rnd, base);
        }
        return base;
    }
}
