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

/**
 * A single generated query plus a flag describing whether two runs of it
 * are guaranteed to return the same row content (in any order). Queries
 * that emit {@code LIMIT} without a fully-disambiguating {@code ORDER BY}
 * over a parallel GROUP BY / hash join may pick a different valid subset
 * on each run; for those, the diff-JIT oracle compares row counts and
 * exception classes only.
 * <p>
 * When the bind-variable differential variant fires for the query,
 * {@code bindSql} carries the same query rewritten with {@code :bN::TYPE}
 * placeholders, {@code bindNames} holds the placeholder names and
 * {@code bindValues} holds the matching {@code setStr} values, both in
 * emission order. {@code hasBind()} returns false when bindSql is null
 * (most queries) or no bindable constant rolled the per-constant coin
 * flip.
 * <p>
 * {@code shape} names the generator the query came from. The clause generators leave it
 * {@link QueryShape#SIMPLE}; {@link QueryGenerator} stamps the real shape on the way out, so the
 * driver can hold each generator to a minimum accepted-query rate.
 * <p>
 * {@code fencedSql}, when not null, is the same query with its filters held above a fence that
 * filter pushdown does not cross and that keeps every row, so QueryRunner can compare it with the
 * query whose filters the planner pushed down.
 * <p>
 * {@code referenceSql}, when set, is an independent rewrite of the query that must return the same
 * rows, such as the UNION ALL of plain GROUP BYs that {@code GroupingSetsClause} writes for a
 * grouping sets query. QueryRunner compares the two when both compile and run.
 * <p>
 * {@code spellingSql}, when set, is the same query in plain spelling: the searched form
 * {@code CASE WHEN x = 1 ...} for a simple CASE, {@code extract('day', ts)} for
 * {@code extract(day FROM ts)} and {@code ::TYPE} for {@code cast(x AS TYPE)}. QueryRunner
 * requires the two to agree on whether they compile, as well as on their rows.
 * <p>
 * {@code batchReferenceSql}, when set, is a rewrite of a keyed SPLICE JOIN into plain joins that must return the same
 * rows, which {@link ReleasedReference} compares with when the released build's SPLICE differs: its legacy SPLICE
 * predates the fix of questdb/questdb#8399.
 * <p>
 * {@code momentInputs} projects the keys and operands used to check covariance, skewness, a scalar regression slope or a tied discrete percentile when the engines disagree.
 * <p>
 * {@code hasEarlyStop} says the query may stop reading its source before the source ends, as a LATEST ON over SYMBOL
 * keys does once every key has a row, so a fault woven into its filter can fire on a row the query never reads.
 */
public record GeneratedQuery(
        String sql,
        boolean deterministic,
        String bindSql,
        ObjList<String> bindNames,
        ObjList<String> bindValues,
        QueryShape shape,
        String fencedSql,
        String referenceSql,
        String spellingSql,
        String batchReferenceSql,
        MomentInputs momentInputs,
        boolean hasEarlyStop
) {

    public GeneratedQuery(String sql, boolean deterministic) {
        this(sql, deterministic, null, null, null, QueryShape.SIMPLE, null, null, null, null, null, false);
    }

    public boolean hasBind() {
        return bindSql != null && bindValues != null && bindValues.size() > 0;
    }

    public GeneratedQuery withBatchReference(String batchReferenceSql) {
        return new GeneratedQuery(sql, deterministic, bindSql, bindNames, bindValues, shape, fencedSql, referenceSql, spellingSql, batchReferenceSql, momentInputs, hasEarlyStop);
    }

    public GeneratedQuery withBind(String bindSql, ObjList<String> bindNames, ObjList<String> bindValues) {
        return new GeneratedQuery(this.sql, this.deterministic, bindSql, bindNames, bindValues, this.shape, this.fencedSql, this.referenceSql, this.spellingSql, batchReferenceSql,
                momentInputs, hasEarlyStop);
    }

    public GeneratedQuery withEarlyStop() {
        return new GeneratedQuery(sql, deterministic, bindSql, bindNames, bindValues, shape, fencedSql, referenceSql, spellingSql, batchReferenceSql, momentInputs, true);
    }

    public GeneratedQuery withFencedSql(String fencedSql) {
        return new GeneratedQuery(this.sql, this.deterministic, this.bindSql, this.bindNames, this.bindValues, this.shape, fencedSql, this.referenceSql, this.spellingSql, batchReferenceSql,
                momentInputs, hasEarlyStop);
    }

    public GeneratedQuery withMomentInputs(String inputsSql, int operandCount) {
        return withMomentInputs(new MomentInputs(inputsSql, operandCount));
    }

    public GeneratedQuery withMomentInputs(MomentInputs inputs) {
        return new GeneratedQuery(sql, deterministic, bindSql, bindNames, bindValues, shape, fencedSql, referenceSql, spellingSql, batchReferenceSql, inputs, hasEarlyStop);
    }

    public GeneratedQuery withReference(String referenceSql) {
        return new GeneratedQuery(this.sql, this.deterministic, this.bindSql, this.bindNames, this.bindValues, this.shape, this.fencedSql, referenceSql, this.spellingSql, batchReferenceSql,
                momentInputs, hasEarlyStop);
    }

    public GeneratedQuery withShape(QueryShape shape) {
        return new GeneratedQuery(this.sql, this.deterministic, this.bindSql, this.bindNames, this.bindValues, shape, this.fencedSql, this.referenceSql, this.spellingSql, batchReferenceSql,
                momentInputs, hasEarlyStop);
    }

    public GeneratedQuery withSpelling(String spellingSql) {
        return new GeneratedQuery(this.sql, this.deterministic, this.bindSql, this.bindNames, this.bindValues, this.shape, this.fencedSql, this.referenceSql, spellingSql, batchReferenceSql,
                momentInputs, hasEarlyStop);
    }

    public enum ScalarCheck {
        SLOPE, DISCRETE_PERCENTILE
    }

    public record MomentInputs(String sql, int operandCount, ScalarCheck scalarCheck) {
        public MomentInputs(String sql, int operandCount) {
            this(sql, operandCount, null);
        }
    }
}
