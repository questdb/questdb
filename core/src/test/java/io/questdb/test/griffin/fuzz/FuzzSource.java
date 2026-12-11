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
import io.questdb.std.str.StringSink;
import io.questdb.test.griffin.fuzz.types.ColumnKind;
import io.questdb.test.griffin.fuzz.types.LongType;
import io.questdb.test.griffin.fuzz.types.SymbolType;

/**
 * A FROM-clause source: what the clause plugs in after {@code FROM }.
 * Covers real tables, virtual tables (via {@code long_sequence()}) and
 * two wrappers on either of those &mdash; inline subqueries and CTEs.
 * Wrappers are not nested (no CTE-over-CTE); the factories below are the
 * full grammar.
 * <p>
 * Inner queries inside subqueries and CTEs take one of four shapes,
 * drawn at random:
 * <ul>
 *   <li>{@code SELECT * FROM base} (default);</li>
 *   <li>{@code SELECT * FROM base WHERE p [LIMIT N]} (filtered &mdash; a
 *       NULL test of a SYMBOL column keys it, see
 *       {@link FuzzColumn#asKeyedBySource});</li>
 *   <li>{@code SELECT col AS r0, col AS r1, ts AS rts FROM base}
 *       (renaming projection &mdash; outer sees the aliases);</li>
 *   <li>{@code SELECT keyCol AS k, count() AS cnt FROM base}
 *       (aggregated &mdash; outer sees a small 2-column schema);</li>
 *   <li>{@code SELECT ts AS ts, count() AS cnt FROM base SAMPLE BY i}
 *       (sampled &mdash; the bucket stays the designated timestamp, so outer
 *       LATEST ON, windows and SAMPLE BY read the stream GROUP BY) or
 *       {@code SELECT ts AS ts, keyCol AS k, count() AS cnt FROM base SAMPLE BY i ORDER BY ts, k}
 *       (keyed &mdash; its keys share a timestamp, so it designates none).</li>
 * </ul>
 * The logical {@link FuzzTable} held by the source reflects the inner's
 * output schema so outer clauses can project, group by and compare
 * against it using the right names and kinds.
 * <p>
 * To keep the grammar bounded, a subquery or CTE always takes a
 * {@code direct} or {@code longSequence} base; no wrap-of-wrap.
 * <p>
 * More subqueries serve as a side of SPLICE JOIN and as the left-hand side of
 * HORIZON JOIN, over direct tables only (see {@link #rowIdJoinSide}): a WINDOW
 * JOIN of two tables ordered by the master's designated timestamp, whose rows
 * already arrive in that order, so ORDER BY skips its sort unless a SPLICE JOIN
 * or a single-threaded HORIZON JOIN reads them by row id; a covering-index
 * scan of one key under filters that read its page frames or pass them up: one
 * that is unstable within a cursor runs serially, so it has to copy the rows it
 * passes for those joins; and, as a side of SPLICE JOIN only, a stream GROUP BY
 * ordered by its designated timestamp under filters, which get its rows without
 * page frames or random access, so the join copies them above every filter.
 */
public final class FuzzSource {
    // Out of 100: how often rowIdJoinSide() reads a filtered covering-index scan instead of a table whose sym column has
    // a posting index with INCLUDE columns.
    private static final int ROW_ID_JOIN_SIDE_FILTERED_COVERING_PCT = 20;
    // Out of 100: how often rowIdJoinSide() reads a filtered stream GROUP BY of the table instead of the table, when the
    // caller allows it.
    private static final int ROW_ID_JOIN_SIDE_FILTERED_STREAM_PCT = 20;
    // Out of 100: how often rowIdJoinSide() reads a WINDOW JOIN sub-query instead of the table.
    private static final int ROW_ID_JOIN_SIDE_WINDOW_JOIN_PCT = 20;
    private static final String[] SAMPLE_INTERVALS = {"15m", "1h", "1d"};
    // The fuzz tables step their rows 30 minutes apart, so hour windows hold earlier rows and second windows hardly any.
    private static final String[] WINDOW_JOIN_UNITS = {" SECOND", " MINUTE", " HOUR"};
    private final String fromSql;
    private final boolean isBareIdentifier;
    private final boolean orderStable;
    private final String prefixSql;
    private final FuzzTable table;

    private FuzzSource(String prefixSql, String fromSql, FuzzTable table, boolean isBareIdentifier, boolean orderStable) {
        this.prefixSql = prefixSql;
        this.fromSql = fromSql;
        this.table = table;
        this.isBareIdentifier = isBareIdentifier;
        this.orderStable = orderStable;
    }

    /**
     * CTE that wraps the given base source. The CTE name is a bare
     * identifier and may be garbled, so occasionally the outer query
     * references a non-existent CTE.
     */
    public static FuzzSource cte(Rnd rnd, FuzzSource base, int cteIndex) {
        InnerQuery inner = buildInnerQuery(rnd, base);
        String cteName = "cte" + cteIndex;
        String prefix = "WITH " + cteName + " AS (" + inner.sql + ") ";
        FuzzTable cteTable = new FuzzTable(cteName, inner.table.getColumns(), inner.table.getTsColumnName());
        return new FuzzSource(prefix, cteName, cteTable, true, inner.orderStable);
    }

    /**
     * Plain reference to a real table. The name may be garbled by the
     * clause to exercise "table does not exist" paths.
     */
    public static FuzzSource direct(FuzzTable table) {
        return new FuzzSource("", table.getName(), table, true, true);
    }

    /**
     * Virtual table backed by {@code long_sequence(N)} &mdash; a single
     * LONG column named {@code x} and no designated timestamp. Suitable
     * for SIMPLE queries and as the base of a subquery or CTE; not for
     * SAMPLE BY / ASOF JOIN (no ts).
     */
    public static FuzzSource longSequence(Rnd rnd) {
        int len = 10 + rnd.nextInt(91); // 10..100 rows
        ObjList<FuzzColumn> cols = new ObjList<>();
        cols.add(new FuzzColumn("x", LongType.INSTANCE));
        FuzzTable virt = new FuzzTable("ls", cols, null);
        return new FuzzSource("", "long_sequence(" + len + ")", virt, false, true);
    }

    /**
     * A side of SPLICE JOIN or the left-hand side of HORIZON JOIN, which those
     * joins read by row id when they run single-threaded: the table itself, one
     * time in five a WINDOW JOIN of it with the other table (see
     * {@link #windowJoin}), when its sym column has a posting index with
     * INCLUDE columns, another time in five a filtered covering-index scan
     * (see {@link #filteredCoveringScan}), and, when
     * {@code isStreamGroupByAllowed}, a third time in five a filtered stream
     * GROUP BY of it (see {@link #filteredStreamGroupBy}).
     */
    public static FuzzSource rowIdJoinSide(Rnd rnd, FuzzTable table, FuzzTable other, boolean isStreamGroupByAllowed) {
        final int side = rnd.nextInt(100);
        if (side < ROW_ID_JOIN_SIDE_WINDOW_JOIN_PCT) {
            return windowJoin(rnd, table, other);
        }
        if (side < ROW_ID_JOIN_SIDE_WINDOW_JOIN_PCT + ROW_ID_JOIN_SIDE_FILTERED_COVERING_PCT) {
            for (int i = 0, n = table.getColumnCount(); i < n; i++) {
                final FuzzColumn column = table.getColumn(i);
                final FuzzIndex index = column.getIndex();
                // HORIZON JOIN keys on sym, so the scan reads the posting index of sym
                if (column.getName().equals("sym") && index != null && index.isPosting()
                        && index.coveringColumns() != null && index.coveringColumns().size() > 0) {
                    return filteredCoveringScan(rnd, table, column);
                }
            }
            return direct(table);
        }
        if (isStreamGroupByAllowed
                && side < ROW_ID_JOIN_SIDE_WINDOW_JOIN_PCT + ROW_ID_JOIN_SIDE_FILTERED_COVERING_PCT + ROW_ID_JOIN_SIDE_FILTERED_STREAM_PCT) {
            return filteredStreamGroupBy(rnd, table);
        }
        return direct(table);
    }

    /**
     * Inline subquery wrapping the given base. The clause must append
     * an alias after it; SQL grammar typically requires one for a
     * subquery in FROM, and the clause already offers an alias knob.
     */
    public static FuzzSource subquery(Rnd rnd, FuzzSource base) {
        InnerQuery inner = buildInnerQuery(rnd, base);
        return new FuzzSource("", "(" + inner.sql + ")", inner.table, false, inner.orderStable);
    }

    public String getFromSql() {
        return fromSql;
    }

    /**
     * Same as {@link #getFromSql} but garbles the table/CTE name with
     * the usual {@link FuzzNames#table} probability when {@code fromSql}
     * is a bare identifier. Expression-bodied sources (long_sequence,
     * subquery) are returned unchanged because substituting their body
     * would be meaningless.
     */
    public String getFromSqlWithGarble(Rnd rnd) {
        if (!isBareIdentifier) {
            return fromSql;
        }
        return FuzzNames.table(rnd, fromSql);
    }

    public String getPrefixSql() {
        return prefixSql;
    }

    public FuzzTable getTable() {
        return table;
    }

    /**
     * Returns true when {@link #getFromSql} is a table or CTE name rather than
     * an expression body such as a subquery or {@code long_sequence()}.
     */
    public boolean isBareIdentifier() {
        return isBareIdentifier;
    }

    /**
     * Returns true when iterating the source emits rows in a deterministic
     * order across runs. Real tables (timestamp-ordered) and {@code
     * long_sequence()} are stable; an aggregated CTE/subquery iterates a
     * hash map, so {@code first}/{@code last} over it is undefined.
     */
    public boolean isOrderStable() {
        return orderStable;
    }

    private static InnerQuery aggregated(Rnd rnd, FuzzSource base) {
        ObjList<FuzzColumn> baseCols = base.getTable().getColumns();
        // Search for a groupable (non-array) column; retry a few times so
        // we don't miss one behind an unlucky first draw.
        FuzzColumn key = null;
        for (int i = 0; i < baseCols.size() * 2 && key == null; i++) {
            FuzzColumn c = baseCols.getQuick(rnd.nextInt(baseCols.size()));
            ColumnKind kind = c.getType().getKind();
            if (kind.isGroupable() && kind != ColumnKind.ARRAY) {
                key = c;
            }
        }
        if (key == null) {
            return star(base);
        }
        String sql = "SELECT " + key.getName() + " AS k, count() AS cnt FROM " + base.getFromSql();
        ObjList<FuzzColumn> cols = new ObjList<>();
        cols.add(new FuzzColumn("k", key.getType()));
        cols.add(new FuzzColumn("cnt", LongType.INSTANCE));
        // No ts: aggregated output doesn't carry the bucket timestamp.
        FuzzTable newTable = new FuzzTable(base.getTable().getName(), cols, null);
        // GROUP BY iterates a hash map, so the row order is implementation-defined.
        return new InnerQuery(sql, newTable, false);
    }

    // Draw an inner-query shape. Distribution is tuned so the simple
    // star shape still dominates but filtered, renaming and aggregated
    // inner queries each appear a measurable fraction of the time.
    private static InnerQuery buildInnerQuery(Rnd rnd, FuzzSource base) {
        int shape = rnd.nextInt(11);
        if (shape < 2) {
            return aggregated(rnd, base);
        }
        if (shape < 3) {
            return sampled(rnd, base);
        }
        if (shape < 5) {
            return projected(rnd, base);
        }
        if (shape < 7) {
            return filtered(rnd, base);
        }
        return star(base);
    }

    private static InnerQuery filtered(Rnd rnd, FuzzSource base) {
        // Use a cheap built-in predicate; going through PredicateGenerator
        // from here would introduce a circular dependency on the clauses.
        ObjList<FuzzColumn> cols = base.getTable().getColumns();
        FuzzColumn col = cols.getQuick(rnd.nextInt(cols.size()));
        StringSink sb = new StringSink();
        sb.put("SELECT * FROM ").put(base.getFromSql());
        sb.put(" WHERE ").put(col.getName()).put(rnd.nextBoolean() ? " IS NULL" : " IS NOT NULL");
        if (rnd.nextBoolean()) {
            sb.put(" LIMIT ").put(10 + rnd.nextInt(91));
        }
        if (col.getType() != SymbolType.INSTANCE) {
            return new InnerQuery(sb.toString(), base.getTable(), base.isOrderStable());
        }
        // the NULL test keys a SYMBOL column, which the outer WHERE meets in the scan it reads
        final ObjList<FuzzColumn> keyed = new ObjList<>();
        for (int i = 0, n = cols.size(); i < n; i++) {
            keyed.add(cols.getQuick(i) == col ? col.asKeyedBySource() : cols.getQuick(i));
        }
        return new InnerQuery(sb.toString(), new FuzzTable(base.getTable().getName(), keyed, base.getTable().getTsColumnName()), base.isOrderStable());
    }

    /**
     * Inline subquery that reads the rows of one sym through the covering index
     * of sym for SPLICE JOIN and HORIZON JOIN, which read it by row id. The
     * scan, {@code <scan>} = {@code SELECT sym, <covered>, ts FROM t WHERE sym = 'v'},
     * offers page frames but no random access, and each of the six forms puts
     * filters over it that keep every row, so the storages stay comparable:
     * <ul>
     *   <li>{@code rnd_double() < 2.0}, a filter that is unstable within a
     *       cursor, joins a stable predicate on a covered column in the residual
     *       of the scan: {@code (<scan> AND c IS [NOT] NULL AND rnd_double() < 2.0)};</li>
     *   <li>a runtime-constant WHERE between the scan and the unstable filter
     *       passes the scan's page frames up to it:
     *       {@code (SELECT * FROM (SELECT * FROM (<scan>) WHERE now() > '1970-01-01') WHERE rnd_double() < 2.0)};</li>
     *   <li>an ORDER BY on the designated timestamp, which skips its sort when a
     *       WHERE above it may read the page frames, under the unstable filter:
     *       {@code (SELECT * FROM (<scan> ORDER BY ts) WHERE rnd_double() < 2.0)};</li>
     *   <li>the same with the runtime-constant WHERE between them:
     *       {@code (SELECT * FROM (SELECT * FROM (<scan> ORDER BY ts) WHERE now() > '1970-01-01') WHERE rnd_double() < 2.0)};</li>
     *   <li>the ORDER BY under the runtime-constant WHERE and a constant-true one,
     *       which pass the page frames up without reading them:
     *       {@code (SELECT * FROM (SELECT * FROM (<scan> ORDER BY ts) WHERE now() > '1970-01-01') WHERE 1 = 1)};</li>
     *   <li>the ORDER BY under the runtime-constant WHERE and a sub-query filter,
     *       which is stable within a cursor and reads the page frames as a
     *       parallel filter:
     *       {@code (SELECT * FROM (SELECT * FROM (<scan> ORDER BY ts) WHERE now() > '1970-01-01') WHERE (SELECT count() FROM t) >= 0)}.</li>
     * </ul>
     * Where no parallel filter reads the page frames, a filter copies the rows
     * it passes for those joins: the unstable one, or the topmost WHERE above
     * the ORDER BY. The outer query sees sym, as the key of the scan (see
     * {@link FuzzColumn#asCoveringScanKey}), the covered columns and the
     * designated timestamp.
     */
    private static FuzzSource filteredCoveringScan(Rnd rnd, FuzzTable table, FuzzColumn sym) {
        final ObjList<String> covered = sym.getIndex().coveringColumns();
        final ObjList<FuzzColumn> cols = new ObjList<>();
        cols.add(sym.asCoveringScanKey());
        for (int i = 0, n = table.getColumnCount(); i < n; i++) {
            final FuzzColumn column = table.getColumn(i);
            if (covered.contains(column.getName())) {
                cols.add(column);
            }
        }
        // the designated timestamp is the last column of a table
        cols.add(table.getColumn(table.getColumnCount() - 1));
        final StringSink scan = new StringSink();
        scan.put("SELECT ");
        for (int i = 0, n = cols.size(); i < n; i++) {
            if (i > 0) {
                scan.put(", ");
            }
            scan.put(cols.getQuick(i).getName());
        }
        scan.put(" FROM ").put(table.getName())
                .put(" WHERE ").put(sym.getName()).put(" = '").put(SymbolType.DOMAIN[rnd.nextInt(SymbolType.DOMAIN.length)]).put('\'');
        final String ordered = "(" + scan + " ORDER BY " + table.getTsColumnName() + ")";
        final String orderedUnderNow = "(SELECT * FROM " + ordered + " WHERE now() > '1970-01-01')";
        final String sql = switch (rnd.nextInt(6)) {
            case 0 ->
                    "(" + scan + " AND " + covered.getQuick(rnd.nextInt(covered.size())) + (rnd.nextBoolean() ? " IS NOT NULL" : " IS NULL")
                            + " AND rnd_double() < 2.0)";
            case 1 ->
                    "(SELECT * FROM (SELECT * FROM (" + scan + ") WHERE now() > '1970-01-01') WHERE rnd_double() < 2.0)";
            case 2 -> "(SELECT * FROM " + ordered + " WHERE rnd_double() < 2.0)";
            case 3 -> "(SELECT * FROM " + orderedUnderNow + " WHERE rnd_double() < 2.0)";
            case 4 -> "(SELECT * FROM " + orderedUnderNow + " WHERE 1 = 1)";
            default ->
                    "(SELECT * FROM " + orderedUnderNow + " WHERE (SELECT count() FROM " + table.getName() + ") >= 0)";
        };
        return new FuzzSource("", sql, new FuzzTable(table.getName(), cols, table.getTsColumnName()), false, true);
    }

    /**
     * Inline subquery that reads a stream GROUP BY of the table for SPLICE JOIN,
     * which reads it by row id. The stream, {@code <stream>} =
     * {@code (SELECT * FROM (SELECT ts AS ts, count() AS cnt FROM t SAMPLE BY i) ORDER BY ts)},
     * offers neither page frames nor random access, and its rows arrive in
     * timestamp order, so its ORDER BY skips the sort. Each of the five forms
     * puts filters over it that keep every row:
     * <ul>
     *   <li>{@code rnd_double() < 2.0}, a filter that is unstable within a cursor:
     *       {@code (SELECT * FROM <stream> WHERE rnd_double() < 2.0)};</li>
     *   <li>the unstable filter above a runtime-constant WHERE:
     *       {@code (SELECT * FROM (SELECT * FROM <stream> WHERE now() > '1970-01-01') WHERE rnd_double() < 2.0)};</li>
     *   <li>the unstable filter above another unstable filter:
     *       {@code (SELECT * FROM (SELECT * FROM <stream> WHERE rnd_double() < 3.0) WHERE rnd_double() < 2.0)};</li>
     *   <li>a sub-query filter, which is stable within a cursor, above the
     *       runtime-constant WHERE:
     *       {@code (SELECT * FROM (SELECT * FROM <stream> WHERE now() > '1970-01-01') WHERE (SELECT count() FROM t) >= 0)};</li>
     *   <li>the unstable filter above a projection of the runtime-constant WHERE:
     *       {@code (SELECT * FROM (SELECT ts, cnt * 2 AS cnt FROM (SELECT * FROM <stream> WHERE now() > '1970-01-01')) WHERE rnd_double() < 2.0)}.</li>
     * </ul>
     * None of the filters can read page frames of the stream, so none copies its
     * rows, and the join copies them above every filter. The outer query sees
     * the designated timestamp ts and the LONG cnt.
     */
    private static FuzzSource filteredStreamGroupBy(Rnd rnd, FuzzTable table) {
        final String stream = "(SELECT * FROM (SELECT " + table.getTsColumnName() + " AS ts, count() AS cnt FROM " + table.getName()
                + " SAMPLE BY " + SAMPLE_INTERVALS[rnd.nextInt(SAMPLE_INTERVALS.length)] + ") ORDER BY ts)";
        final String streamUnderNow = "(SELECT * FROM " + stream + " WHERE now() > '1970-01-01')";
        final String sql = switch (rnd.nextInt(5)) {
            case 0 -> "(SELECT * FROM " + stream + " WHERE rnd_double() < 2.0)";
            case 1 -> "(SELECT * FROM " + streamUnderNow + " WHERE rnd_double() < 2.0)";
            case 2 ->
                    "(SELECT * FROM (SELECT * FROM " + stream + " WHERE rnd_double() < 3.0) WHERE rnd_double() < 2.0)";
            case 3 -> "(SELECT * FROM " + streamUnderNow + " WHERE (SELECT count() FROM " + table.getName() + ") >= 0)";
            default ->
                    "(SELECT * FROM (SELECT ts, cnt * 2 AS cnt FROM " + streamUnderNow + ") WHERE rnd_double() < 2.0)";
        };
        final ObjList<FuzzColumn> cols = new ObjList<>();
        // the designated timestamp is the last column of a table
        cols.add(new FuzzColumn("ts", table.getColumn(table.getColumnCount() - 1).getType()));
        cols.add(new FuzzColumn("cnt", LongType.INSTANCE));
        return new FuzzSource("", sql, new FuzzTable(table.getName(), cols, "ts"), false, true);
    }

    private static InnerQuery projected(Rnd rnd, FuzzSource base) {
        ObjList<FuzzColumn> baseCols = base.getTable().getColumns();
        String origTsColName = base.getTable().getTsColumnName();

        ObjList<FuzzColumn> renamedCols = new ObjList<>();
        StringSink sb = new StringSink();
        sb.put("SELECT ");
        String newTsColName = null;
        int aliasIdx = 0;
        boolean first = true;
        for (int i = 0, n = baseCols.size(); i < n; i++) {
            FuzzColumn c = baseCols.getQuick(i);
            boolean isTs = c.getName().equals(origTsColName);
            // Drop non-ts columns with 1/3 probability; the ts column is
            // always kept so outer SAMPLE BY stays possible.
            if (!isTs && rnd.nextInt(3) == 0) {
                continue;
            }
            if (!first) {
                sb.put(", ");
            }
            first = false;
            String alias = "r" + (aliasIdx++);
            sb.put(c.getName()).put(" AS ").put(alias);
            renamedCols.add(new FuzzColumn(alias, c.getType()));
            if (isTs) {
                newTsColName = alias;
            }
        }
        if (first) {
            // Shouldn't happen (ts is always kept) but fall back safely.
            return star(base);
        }
        sb.put(" FROM ").put(base.getFromSql());
        FuzzTable newTable = new FuzzTable(base.getTable().getName(), renamedCols, newTsColName);
        return new InnerQuery(sb.toString(), newTable, base.isOrderStable());
    }

    private static InnerQuery sampled(Rnd rnd, FuzzSource base) {
        final FuzzTable baseTable = base.getTable();
        final String tsName = baseTable.getTsColumnName();
        if (tsName == null) {
            return aggregated(rnd, base);
        }
        final ObjList<FuzzColumn> baseCols = baseTable.getColumns();
        FuzzColumn ts = null;
        FuzzColumn key = null;
        for (int i = 0, n = baseCols.size(); i < n; i++) {
            if (baseCols.getQuick(i).getName().equals(tsName)) {
                ts = baseCols.getQuick(i);
            }
        }
        for (int i = 0; i < baseCols.size() * 2 && key == null; i++) {
            FuzzColumn c = baseCols.getQuick(rnd.nextInt(baseCols.size()));
            ColumnKind kind = c.getType().getKind();
            if (kind.isGroupable() && kind != ColumnKind.ARRAY && !c.getName().equals(tsName)) {
                key = c;
            }
        }
        if (ts == null || key == null) {
            return star(base);
        }
        // Keys share their bucket's timestamp and come out in hash order. A keyed shape orders them for LIMIT and
        // first(), and designates no timestamp, since windows and LATEST ON over tied timestamps depend on order.
        final boolean isKeyed = rnd.nextBoolean();
        final String interval = SAMPLE_INTERVALS[rnd.nextInt(SAMPLE_INTERVALS.length)];
        // A negative LIMIT counts its input before it reads the rows it keeps. Over the stream it reads through a copy,
        // which keeps the second read from running the aggregation again; the keyed shape's order is total, so the
        // rows it keeps are too.
        final String limit = rnd.nextInt(3) == 0 ? " LIMIT -" + (1 + rnd.nextInt(20)) : "";
        final String sql = isKeyed
                ? "SELECT " + tsName + " AS ts, " + key.getName() + " AS k, count() AS cnt FROM " + base.getFromSql()
                  + " SAMPLE BY " + interval + " ORDER BY ts, k" + limit
                : "SELECT " + tsName + " AS ts, count() AS cnt FROM " + base.getFromSql() + " SAMPLE BY " + interval + limit;
        final ObjList<FuzzColumn> cols = new ObjList<>();
        cols.add(new FuzzColumn("ts", ts.getType()));
        if (isKeyed) {
            cols.add(new FuzzColumn("k", key.getType()));
        }
        cols.add(new FuzzColumn("cnt", LongType.INSTANCE));
        return new InnerQuery(sql, new FuzzTable(baseTable.getName(), cols, isKeyed ? null : "ts"), true);
    }

    private static InnerQuery star(FuzzSource base) {
        return new InnerQuery("SELECT * FROM " + base.getFromSql(), base.getTable(), base.isOrderStable());
    }

    /**
     * Inline WINDOW JOIN subquery over two direct tables that share {@code sym}
     * and {@code k}, ordered by the master's designated timestamp:
     * {@code (SELECT t.*, count() AS wc, sum(p.k) AS ws FROM master t WINDOW JOIN
     * slave p [ON (t.sym = p.sym)] RANGE BETWEEN n unit PRECEDING AND CURRENT ROW
     * EXCLUDE PREVAILING ORDER BY t.ts)}. The outer query sees the master's
     * columns plus the two LONG aggregates.
     */
    private static FuzzSource windowJoin(Rnd rnd, FuzzTable master, FuzzTable slave) {
        final StringSink sql = new StringSink();
        sql.put("(SELECT t.*, count() AS wc, sum(p.k) AS ws FROM ").put(master.getName()).put(" t WINDOW JOIN ").put(slave.getName()).put(" p");
        if (rnd.nextBoolean()) {
            sql.put(" ON (t.sym = p.sym)");
        }
        sql.put(" RANGE BETWEEN ").put(1 + rnd.nextInt(3)).put(WINDOW_JOIN_UNITS[rnd.nextInt(WINDOW_JOIN_UNITS.length)])
                .put(" PRECEDING AND CURRENT ROW EXCLUDE PREVAILING ORDER BY t.").put(master.getTsColumnName()).put(')');
        final ObjList<FuzzColumn> cols = new ObjList<>();
        cols.addAll(master.getColumns());
        cols.add(new FuzzColumn("wc", LongType.INSTANCE));
        cols.add(new FuzzColumn("ws", LongType.INSTANCE));
        return new FuzzSource("", sql.toString(), new FuzzTable(master.getName(), cols, master.getTsColumnName()), false, true);
    }

    private record InnerQuery(String sql, FuzzTable table, boolean orderStable) {
    }
}
