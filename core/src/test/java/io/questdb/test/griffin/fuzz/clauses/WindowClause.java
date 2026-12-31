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

package io.questdb.test.griffin.fuzz.clauses;

import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.griffin.fuzz.FuzzColumn;
import io.questdb.test.griffin.fuzz.FuzzSource;
import io.questdb.test.griffin.fuzz.FuzzTable;
import io.questdb.test.griffin.fuzz.GeneratedQuery;
import io.questdb.test.griffin.fuzz.PredicateGenerator;
import io.questdb.test.griffin.fuzz.expr.BindContext;
import io.questdb.test.griffin.fuzz.expr.ExpressionGenerator;
import io.questdb.test.griffin.fuzz.types.ColumnKind;
import io.questdb.test.griffin.fuzz.types.SymbolType;

/**
 * {@code SELECT [col AS e0, ...] winFn(arg) [IGNORE NULLS] OVER (
 * [PARTITION BY col[, col]] ORDER BY [col [ASC|DESC], ] ts [ASC|DESC] [frame]) AS w0 [, ...]
 * FROM t [WHERE p] [ORDER BY ...] [LIMIT N]}.
 * <p>
 * The clause orders the window by the designated timestamp, which the fuzz
 * tables generate with a strictly increasing {@code timestamp_sequence},
 * alone, which the window streams, or after another column, which it sorts
 * by. A total order inside each partition makes every window value
 * (including order-dependent ones such as {@code first_value} / {@code lag})
 * reproducible across runs, so the differential oracle can compare the
 * materialized result sets rather than just row counts; floating-point
 * reduction-order drift in {@code avg} / {@code sum} is absorbed by the
 * runner's FP tolerance. The ranking functions whose values depend on the
 * peers of the order alone ({@code rank}, {@code dense_rank}, {@code
 * percent_rank}, {@code cume_dist}) may also order by another column alone,
 * whose ties make peer groups. The caller routes here only when the source
 * carries a designated timestamp.
 * <p>
 * Function catalogue spans the ranking family ({@code row_number},
 * {@code rank}, {@code dense_rank}, {@code cume_dist}, {@code
 * percent_rank}, {@code ntile}), the windowed aggregates ({@code avg},
 * {@code sum}, {@code min}, {@code max}, {@code count}, {@code ksum}, the
 * moments, the covariances and {@code corr}), the moving averages over a
 * fixed alpha ({@code avg(x, 'alpha' | 'period', p)}) and the navigation
 * functions ({@code first_value}, {@code last_value}, {@code lag},
 * {@code lead}, {@code nth_value}), the moving averages that decay over the
 * designated timestamp and their volume-weighted forms, avg() of a DECIMAL
 * into a scale of its own, and the keep flags of SUBSAMPLE ({@code uniform},
 * {@code cadence}, and over the ascending timestamp {@code m4},
 * {@code minmax}, {@code lttb} and {@code sdt}). The percentiles read the whole partition
 * without ORDER BY, which every window here has, so they are left out. Ranking and lag/lead reject an
 * explicit frame, so a frame clause is only emitted for the aggregates and
 * the value-at-position navigators: frames that end before the current row,
 * at it or after it, with EXCLUDE CURRENT ROW, and time ranges over an
 * ascending timestamp. The frames where the existing engine returns wrong
 * rows (an unpartitioned frame UNBOUNDED on both sides or ending two rows or
 * more before the current one) appear only partitioned, as both engines
 * agree there. {@code first_value}, {@code last_value}, {@code lag} and
 * {@code lead} take IGNORE NULLS, {@code lag} and {@code lead} offset 0 and a
 * SYMBOL column. The argument kind is drawn from the
 * set each function supports so the typed window variants (LONG, DOUBLE,
 * TIMESTAMP, DECIMAL) all get exercised; unsupported type/frame
 * combinations are rejected by the compiler as {@code SqlException} and
 * swallowed by the oracle.
 * <p>
 * As with the other clauses, every main-{@code rnd} draw is independent of
 * the {@link BindContext}, so the literal and bind passes build the same
 * tree shape; only the constant leaves rendered through {@code ctx} differ.
 */
public final class WindowClause {

    private static final String[] RANGE_UNITS = {"MINUTE", "HOUR"};

    private WindowClause() {
    }

    public static GeneratedQuery generate(Rnd rnd, FuzzSource source, BindContext ctx, boolean injectFaultFn) {
        FuzzTable table = source.getTable();
        boolean useAlias = rnd.nextBoolean();
        String alias = useAlias ? "t0" : null;
        String qualifier = alias;

        ExpressionGenerator exprGen = new ExpressionGenerator(rnd, table.getColumns(), qualifier, 2);
        ObjList<FuzzColumn> partCandidates = partitionCandidates(table);

        StringSink sql = new StringSink();
        sql.put(source.getPrefixSql());
        sql.put("SELECT ");

        // Optional leading bare-column projections so the output carries some
        // context columns next to the window results. Aliased e0..eN-1.
        int leadCols = rnd.nextInt(3);
        int aliasIdx = 0;
        boolean first = true;
        for (int i = 0; i < leadCols && partCandidates.size() > 0; i++) {
            if (!first) {
                sql.put(", ");
            }
            first = false;
            FuzzColumn c = partCandidates.getQuick(rnd.nextInt(partCandidates.size()));
            appendColRef(sql, qualifier, c.getName());
            sql.put(" AS e").put(aliasIdx++);
        }

        int averageStart = -1;
        int averageEnd = -1;
        int nWin = 1 + rnd.nextInt(2);
        for (int i = 0; i < nWin; i++) {
            if (!first) {
                sql.put(", ");
            }
            first = false;
            WinFn fn = WinFn.VALUES[rnd.nextInt(WinFn.VALUES.length)];
            if (fn == WinFn.AVG_SCALE) {
                averageStart = sql.length();
            }
            appendWindowCall(sql, rnd, fn, exprGen, ctx, table, qualifier);
            sql.put(" OVER (");
            appendOver(sql, rnd, table, qualifier, partCandidates, fn);
            sql.put(')');
            if (fn == WinFn.AVG_SCALE) {
                averageEnd = sql.length();
            }
            sql.put(" AS w").put(i);
        }

        sql.put(" FROM ").put(source.getFromSqlWithGarble(rnd));
        if (useAlias) {
            sql.put(' ').put(alias);
        }

        PredicateGenerator.appendWhere(sql, rnd, table.getColumns(), qualifier, 2, ctx, injectFaultFn);

        // Optional outer ORDER BY over the projection aliases (e0..eN-1, w0..wM-1).
        int totalAliases = aliasIdx + nWin;
        if (rnd.nextBoolean()) {
            appendOrderBy(sql, rnd, aliasIdx, nWin, totalAliases);
        }

        boolean hasLimit = rnd.nextBoolean();
        if (hasLimit) {
            sql.put(" LIMIT ").put(1 + rnd.nextInt(50));
        }
        // Window values are deterministic (total order on ts); only a LIMIT
        // without a fully-disambiguating outer ORDER BY can pick a different
        // valid subset across runs, so it downgrades to a row-count compare.
        final GeneratedQuery query = new GeneratedQuery(sql.toString(), !hasLimit);
        if (averageStart < 0) {
            return query;
        }
        // W10: a streamed legacy window lacks getters for narrower DECIMAL results. Every output
        // row belongs to a nonempty window, and the whole-window count requires a cached plan.
        return query.withReference(new StringBuilder(query.sql())
                .insert(averageEnd, " END")
                .insert(averageStart, "CASE WHEN count() OVER () > 0 THEN ")
                .toString());
    }

    private static void appendColRef(StringSink sink, String qualifier, String name) {
        if (qualifier != null) {
            sink.put(qualifier).put('.');
        }
        sink.put(name);
    }

    private static void appendFrame(StringSink sink, Rnd rnd, boolean isTimeOrder, boolean orderAsc, boolean isPartitioned) {
        // A RANGE frame needs the designated timestamp as the only order key,
        // and a time-based one is only well-defined over an ascending order,
        // so those are offered only in these cases.
        int pick = rnd.nextInt(isTimeOrder ? (orderAsc ? 13 : 11) : 10);
        switch (pick) {
            case 0 -> sink.put(" ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");
            case 1 -> sink.put(" ROWS BETWEEN ").put(1 + rnd.nextInt(10)).put(" PRECEDING AND CURRENT ROW");
            case 2 -> sink.put(" ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING");
            case 3 -> sink.put(" ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING");
            case 4 -> {
                int hi = 1 + rnd.nextInt(4);
                sink.put(" ROWS BETWEEN ").put(hi + rnd.nextInt(6)).put(" PRECEDING AND ").put(hi).put(" PRECEDING");
            }
            case 5 ->
                    sink.put(" ROWS BETWEEN ").put(rnd.nextInt(5)).put(" PRECEDING AND ").put(1 + rnd.nextInt(5)).put(" FOLLOWING");
            // an unpartitioned frame that ends two rows or more back is one where the existing engine returns wrong rows
            case 6 ->
                    sink.put(" ROWS BETWEEN UNBOUNDED PRECEDING AND ").put(isPartitioned ? 1 + rnd.nextInt(4) : 1).put(" PRECEDING");
            case 7 ->
                    sink.put(" ROWS BETWEEN ").put(1 + rnd.nextInt(10)).put(" PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW");
            case 8 -> sink.put(" ROWS BETWEEN CURRENT ROW AND CURRENT ROW");
            case 9 -> sink.put(" ROWS BETWEEN 1 PRECEDING AND 3 PRECEDING");
            case 10 -> sink.put(" RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");
            // a frame UNBOUNDED on both sides is one where the existing engine returns wrong rows unpartitioned
            case 11 ->
                    sink.put(isPartitioned ? " RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING" : " RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");
            default -> {
                int hi = rnd.nextInt(3);
                String unit = RANGE_UNITS[rnd.nextInt(RANGE_UNITS.length)];
                sink.put(" RANGE BETWEEN ").put(hi + 1 + rnd.nextInt(6)).put(' ').put(unit).put(" PRECEDING AND ");
                if (hi == 0) {
                    sink.put("CURRENT ROW");
                } else {
                    sink.put(hi).put(' ').put(unit).put(" PRECEDING");
                }
            }
        }
    }

    private static void appendOrderBy(StringSink sink, Rnd rnd, int numLeadAliases, int numWin, int totalAliases) {
        int picks = 1 + rnd.nextInt(Math.min(2, totalAliases));
        sink.put(" ORDER BY ");
        for (int i = 0; i < picks; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            int idx = rnd.nextInt(totalAliases);
            if (idx < numLeadAliases) {
                sink.put('e').put(idx);
            } else {
                sink.put('w').put(idx - numLeadAliases);
            }
            if (rnd.nextBoolean()) {
                sink.put(rnd.nextBoolean() ? " ASC" : " DESC");
            }
        }
    }

    private static void appendOver(
            StringSink sink,
            Rnd rnd,
            FuzzTable table,
            String qualifier,
            ObjList<FuzzColumn> partCandidates,
            WinFn fn
    ) {
        int nPart = rnd.nextInt(3);
        boolean isPartitioned = nPart > 0 && partCandidates.size() > 0;
        if (isPartitioned) {
            sink.put("PARTITION BY ");
            for (int i = 0; i < nPart; i++) {
                if (i > 0) {
                    sink.put(", ");
                }
                FuzzColumn c = partCandidates.getQuick(rnd.nextInt(partCandidates.size()));
                appendColRef(sink, qualifier, c.getName());
            }
            sink.put(' ');
        }
        sink.put("ORDER BY ");
        // another column first sorts the rows; a function whose values depend
        // on the peers of the order alone may order by that column alone
        boolean isTimeOrder = fn.isTimeSeries() || partCandidates.size() == 0 || rnd.nextInt(3) > 0;
        if (!isTimeOrder) {
            FuzzColumn c = partCandidates.getQuick(rnd.nextInt(partCandidates.size()));
            appendColRef(sink, qualifier, c.getName());
            if (rnd.nextBoolean()) {
                sink.put(rnd.nextBoolean() ? " ASC" : " DESC");
            }
            if (fn.isPeerValued && rnd.nextBoolean()) {
                return;
            }
            sink.put(", ");
        }
        appendColRef(sink, qualifier, table.getTsColumnName());
        // a series of points walks the timestamps ascending
        boolean asc = fn.isTimeSeries() || rnd.nextBoolean();
        boolean explicitDir = rnd.nextBoolean();
        if (explicitDir) {
            sink.put(asc ? " ASC" : " DESC");
        }
        boolean orderAsc = !explicitDir || asc;
        // the default frame of an ORDER BY is a RANGE frame, which needs the designated timestamp as its only key
        if (fn.allowsFrame && (!isTimeOrder || rnd.nextInt(100) < 70)) {
            appendFrame(sink, rnd, isTimeOrder, orderAsc, isPartitioned);
        }
    }

    private static void appendWindowCall(
            StringSink sink,
            Rnd rnd,
            WinFn fn,
            ExpressionGenerator exprGen,
            BindContext ctx,
            FuzzTable table,
            String qualifier
    ) {
        sink.put(fn.name).put('(');
        switch (fn.arg) {
            case NONE -> {
            }
            case BUCKETS -> sink.put(1 + rnd.nextInt(8));
            case STAR_OR_NUMERIC -> {
                if (rnd.nextBoolean()) {
                    sink.put('*');
                } else {
                    exprGen.generateOfKind(pickArgKind(rnd, fn)).appendSql(sink, ctx);
                }
            }
            case NUMERIC -> exprGen.generateOfKind(pickArgKind(rnd, fn)).appendSql(sink, ctx);
            case NUMERIC_OFFSET -> {
                // a SYMBOL column, whose default can only be NULL, or a value of the kinds the function takes
                FuzzColumn symbol = rnd.nextInt(4) == 0 ? symbolColumn(rnd, table) : null;
                if (symbol != null) {
                    appendColRef(sink, qualifier, symbol.getName());
                } else {
                    exprGen.generateOfKind(pickArgKind(rnd, fn)).appendSql(sink, ctx);
                }
                // Optional offset, 0 the current row, and optional default value when an offset is present.
                if (rnd.nextBoolean()) {
                    sink.put(", ").put(rnd.nextInt(6));
                    if (rnd.nextBoolean() && symbol == null) {
                        sink.put(", ").put(rnd.nextInt(100));
                    }
                }
            }
            case NUMERIC_NTH -> {
                exprGen.generateOfKind(pickArgKind(rnd, fn)).appendSql(sink, ctx);
                sink.put(", ").put(1 + rnd.nextInt(5));
            }
            case DOUBLE -> exprGen.generateOfKind(ColumnKind.NUMERIC).appendSql(sink, ctx);
            case MOMENT -> {
                FuzzColumn col = numericColumn(rnd, table);
                if (col != null) {
                    appendColRef(sink, qualifier, col.getName());
                } else {
                    exprGen.generateOfKind(ColumnKind.NUMERIC).appendSql(sink, ctx);
                }
            }
            case MOMENT_PAIR -> {
                FuzzColumn first = numericColumn(rnd, table);
                if (first != null) {
                    appendColRef(sink, qualifier, first.getName());
                } else {
                    exprGen.generateOfKind(ColumnKind.NUMERIC).appendSql(sink, ctx);
                }
                sink.put(", ");
                FuzzColumn second = numericColumn(rnd, table);
                if (second != null) {
                    appendColRef(sink, qualifier, second.getName());
                } else {
                    exprGen.generateOfKind(ColumnKind.NUMERIC).appendSql(sink, ctx);
                }
            }
            case EMA, VWEMA -> {
                exprGen.generateOfKind(ColumnKind.NUMERIC).appendSql(sink, ctx);
                switch (rnd.nextInt(3)) {
                    case 0 -> sink.put(", 'alpha', 0.").put(1 + rnd.nextInt(9));
                    case 1 -> sink.put(", 'period', ").put(1 + rnd.nextInt(20));
                    // an alpha that decays over the distance of the designated timestamps
                    default -> sink.put(rnd.nextBoolean() ? ", 'second', " : ", 'minute', ").put(1 + rnd.nextInt(30));
                }
                if (fn.arg == Arg.VWEMA) {
                    sink.put(", ");
                    exprGen.generateOfKind(ColumnKind.NUMERIC).appendSql(sink, ctx);
                }
            }
            case DECIMAL_SCALE -> {
                exprGen.generateOfKind(ColumnKind.DECIMAL).appendSql(sink, ctx);
                sink.put(", ").put(rnd.nextInt(7));
            }
            case TARGET -> sink.put(2 + rnd.nextInt(40));
            case STRIDE -> {
                sink.put(1 + rnd.nextInt(10));
                if (rnd.nextBoolean()) {
                    sink.put(", ").put(rnd.nextInt(100));
                }
            }
            case SERIES_TARGET, SERIES_DEVIATION -> {
                appendColRef(sink, qualifier, table.getTsColumnName());
                sink.put(", ");
                exprGen.generateOfKind(ColumnKind.NUMERIC).appendSql(sink, ctx);
                if (fn.arg == Arg.SERIES_TARGET) {
                    sink.put(", ").put(2 + rnd.nextInt(40));
                } else {
                    sink.put(", ").put(rnd.nextInt(5)).put(".5");
                }
            }
        }
        sink.put(')');
        if (fn.allowsIgnoreNulls && rnd.nextInt(4) == 0) {
            sink.put(" IGNORE NULLS");
        }
    }

    private static ObjList<FuzzColumn> partitionCandidates(FuzzTable table) {
        // Non-array, non-timestamp columns make meaningful partition keys; the
        // timestamp is the window order key and partitioning by it would make
        // every row its own partition.
        ObjList<FuzzColumn> out = new ObjList<>();
        String tsCol = table.getTsColumnName();
        for (int i = 0, n = table.getColumnCount(); i < n; i++) {
            FuzzColumn c = table.getColumn(i);
            if (c.getType().getKind() == ColumnKind.ARRAY) {
                continue;
            }
            if (c.getName().equals(tsCol)) {
                continue;
            }
            out.add(c);
        }
        return out;
    }

    private static FuzzColumn numericColumn(Rnd rnd, FuzzTable table) {
        int count = 0;
        for (int i = 0, n = table.getColumnCount(); i < n; i++) {
            if (table.getColumn(i).getType().getKind() == ColumnKind.NUMERIC) {
                count++;
            }
        }
        if (count == 0) {
            return null;
        }
        int pick = rnd.nextInt(count);
        for (int i = 0, n = table.getColumnCount(); i < n; i++) {
            FuzzColumn c = table.getColumn(i);
            if (c.getType().getKind() == ColumnKind.NUMERIC && pick-- == 0) {
                return c;
            }
        }
        return null;
    }

    private static FuzzColumn symbolColumn(Rnd rnd, FuzzTable table) {
        ObjList<FuzzColumn> symbols = new ObjList<>();
        for (int i = 0, n = table.getColumnCount(); i < n; i++) {
            FuzzColumn c = table.getColumn(i);
            if (c.getType() instanceof SymbolType) {
                symbols.add(c);
            }
        }
        return symbols.size() > 0 ? symbols.getQuick(rnd.nextInt(symbols.size())) : null;
    }

    private static ColumnKind pickArgKind(Rnd rnd, WinFn fn) {
        // Bias to NUMERIC (the most broadly supported window argument); the
        // navigation/extremum functions also have TIMESTAMP and DECIMAL
        // variants worth exercising.
        int roll = rnd.nextInt(100);
        if (fn.allowsTemporalArg && roll < 15) {
            return ColumnKind.TEMPORAL;
        }
        // count() of a text: a VARCHAR, a STRING it converts or a SYMBOL
        if (fn == WinFn.COUNT && roll >= 80) {
            return ColumnKind.STRING_LIKE;
        }
        if (roll < 30) {
            return ColumnKind.DECIMAL;
        }
        return ColumnKind.NUMERIC;
    }

    // Window function catalogue. allowsFrame is false for the ranking family
    // and for lag/lead, which reject an explicit frame clause. isPeerValued:
    // the values depend on the peer groups of the order alone, so an order
    // with ties keeps them reproducible.
    private enum WinFn {
        ROW_NUMBER("row_number", Arg.NONE, false, false, false, false),
        RANK("rank", Arg.NONE, false, false, false, true),
        DENSE_RANK("dense_rank", Arg.NONE, false, false, false, true),
        CUME_DIST("cume_dist", Arg.NONE, false, false, false, true),
        PERCENT_RANK("percent_rank", Arg.NONE, false, false, false, true),
        NTILE("ntile", Arg.BUCKETS, false, false, false, false),
        AVG("avg", Arg.NUMERIC, true, false, false, false),
        SUM("sum", Arg.NUMERIC, true, false, false, false),
        MIN("min", Arg.NUMERIC, true, true, false, false),
        MAX("max", Arg.NUMERIC, true, true, false, false),
        COUNT("count", Arg.STAR_OR_NUMERIC, true, false, false, false),
        KSUM("ksum", Arg.DOUBLE, true, false, false, false),
        STDDEV("stddev", Arg.MOMENT, true, false, false, false),
        STDDEV_POP("stddev_pop", Arg.MOMENT, true, false, false, false),
        VARIANCE("variance", Arg.MOMENT, true, false, false, false),
        VAR_POP("var_pop", Arg.MOMENT, true, false, false, false),
        COVAR_POP("covar_pop", Arg.MOMENT_PAIR, true, false, false, false),
        COVAR_SAMP("covar_samp", Arg.MOMENT_PAIR, true, false, false, false),
        CORR("corr", Arg.MOMENT_PAIR, true, false, false, false),
        // a moving average takes no frame clause
        EMA("avg", Arg.EMA, false, false, false, false),
        VWEMA("avg", Arg.VWEMA, false, false, false, false),
        AVG_SCALE("avg", Arg.DECIMAL_SCALE, true, false, false, false),
        // the keep flags of SUBSAMPLE take no frame clause
        UNIFORM("uniform", Arg.TARGET, false, false, false, false),
        CADENCE("cadence", Arg.STRIDE, false, false, false, false),
        M4("m4", Arg.SERIES_TARGET, false, false, false, false),
        MINMAX("minmax", Arg.SERIES_TARGET, false, false, false, false),
        LTTB("lttb", Arg.SERIES_TARGET, false, false, false, false),
        SDT("sdt", Arg.SERIES_DEVIATION, false, false, true, false),
        FIRST_VALUE("first_value", Arg.NUMERIC, true, true, true, false),
        LAST_VALUE("last_value", Arg.NUMERIC, true, true, true, false),
        LAG("lag", Arg.NUMERIC_OFFSET, false, true, true, false),
        LEAD("lead", Arg.NUMERIC_OFFSET, false, true, true, false),
        NTH_VALUE("nth_value", Arg.NUMERIC_NTH, true, true, false, false);

        static final WinFn[] VALUES = values();
        final boolean allowsFrame;
        final boolean allowsIgnoreNulls;
        final boolean allowsTemporalArg;
        final Arg arg;
        final boolean isPeerValued;
        final String name;

        WinFn(String name, Arg arg, boolean allowsFrame, boolean allowsTemporalArg, boolean allowsIgnoreNulls, boolean isPeerValued) {
            this.name = name;
            this.arg = arg;
            this.allowsFrame = allowsFrame;
            this.allowsTemporalArg = allowsTemporalArg;
            this.allowsIgnoreNulls = allowsIgnoreNulls;
            this.isPeerValued = isPeerValued;
        }

        /**
         * Whether the function walks a series of points, which needs the timestamps of the window's order ascending.
         */
        boolean isTimeSeries() {
            return arg == Arg.SERIES_TARGET || arg == Arg.SERIES_DEVIATION;
        }
    }

    // DOUBLE: a NUMERIC value, which the function reads as a DOUBLE; DOUBLE_PAIR: two of them; EMA: one, an alpha's
    // kind and its parameter; VWEMA: those and a volume; DECIMAL_SCALE: a DECIMAL value and a scale; TARGET: a count of
    // rows; STRIDE: a stride and maybe a seed; SERIES_TARGET: the timestamp, a NUMERIC value and a count of points;
    // SERIES_DEVIATION: the timestamp, a NUMERIC value and a deviation
    private enum Arg {
        NONE, BUCKETS, NUMERIC, STAR_OR_NUMERIC, NUMERIC_OFFSET, NUMERIC_NTH, DOUBLE, MOMENT, MOMENT_PAIR, EMA, VWEMA, DECIMAL_SCALE, TARGET, STRIDE,
        SERIES_TARGET, SERIES_DEVIATION
    }
}
