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

package io.questdb.griffin;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.batch.BatchExecution;
import io.questdb.griffin.batch.plan.PhysicalPlan;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryModel;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.function.Consumer;

public interface SqlCompiler extends QuietCloseable, Mutable {

    /**
     * Builds another execution of {@code physicalPlan} for the prepared batch plan, see
     * {@link PreparedBatchPlan#newExecution}. {@code analysis}: what the execution measures as EXPLAIN ANALYZE runs it,
     * or null.
     */
    BatchExecution newBatchExecution(PreparedBatchPlan plan, PhysicalPlan physicalPlan, SqlExecutionContext context, @Nullable PlanAnalysis analysis)
            throws SqlException;

    /**
     * Returns the SQL of a materialized view with the explicit column names that CREATE MATERIALIZED VIEW
     * requires, for SHOW CREATE: each bare zero-argument function name that the view's refresh reads as a call
     * written with parentheses, and each generated column name, and each such call, aliased to the name the view's
     * refresh maps the column by. That is the view column the column feeds when the refresh copies the SQL by
     * position, which it does for a SQL that relies on generated names, and otherwise the column's own output
     * name. Returns null when the SQL needs no change, and when it no longer compiles or the result would not
     * feed the view's columns as the stored SQL does, so the caller shows the SQL as stored.
     *
     * @param viewDefinition   the definition of the view
     * @param viewColumnNames  the names of the view's columns, in the order the view stores them
     * @param executionContext the context to compile the SQL with, which the method leaves as it found it
     * @param sqlColumns       receives the columns that CREATE MATERIALIZED VIEW without a column list, a TIMESTAMP
     *                         clause or an INDEX clause builds from the returned SQL: the output columns of the SQL
     *                         as CREATE compiles it, with the indexes that a passthrough view's columns inherit from
     *                         the base table, and the designated timestamp; when the method returns null, those it
     *                         builds from the stored SQL as the view's refresh compiles it, or none when the stored
     *                         SQL does not compile
     */
    @Nullable
    String addExplicitColumnNames(
            MatViewDefinition viewDefinition,
            ObjList<CharSequence> viewColumnNames,
            SqlExecutionContext executionContext,
            GenericRecordMetadata sqlColumns
    );

    /**
     * Adds the bare select-list names of a materialized view's own SQL text to the sink: the unqualified column
     * references in the select lists of the text, which the view's refresh reads as calls to the zero-argument
     * functions of the same names when no column of that name exists. The models of a regular view that the SQL
     * reads are not part of the text, and the method skips them. It only parses the SQL.
     *
     * @param viewDefinition   the definition of the view
     * @param executionContext the context to parse the SQL with, which the method leaves as it found it
     * @param sink             receives the names
     * @throws SqlException when the SQL does not parse
     */
    void collectMatViewBareSelectNames(
            MatViewDefinition viewDefinition,
            SqlExecutionContext executionContext,
            LowerCaseCharSequenceHashSet sink
    ) throws SqlException;

    CompiledQuery compile(CharSequence sqlText, SqlExecutionContext ctx) throws SqlException;

    /**
     * Compiles a query whose consumer reads the update row ids of {@code rowIdTable}, as UPDATE reads the row ids of
     * its target: the scan of that table keeps them, and the query reads it under filters and projections only.
     */
    CompiledQuery compile(CharSequence sqlText, SqlExecutionContext ctx, TableToken rowIdTable) throws SqlException;

    void compileBatch(CharSequence batchText, SqlExecutionContext sqlExecutionContext, BatchCallback batchCallback) throws Exception;

    /**
     * Compiles the SQL of a materialized view as CREATE MATERIALIZED VIEW compiles it, under the caller's context, for
     * ALTER MATERIALIZED VIEW ... AS: every bare name is a column, the SQL may call no non-deterministic function and
     * read no view with a row-expiry policy, and the cursor's open checks SELECT on every table the SQL reads, with no
     * row read. The validator checks the optimised query and the columns it produces. Positions of errors point into
     * the statement that holds the SQL.
     *
     * @param executionContext the context to compile the SQL with, which the method leaves as it found it
     * @param matViewName      the name of the view, for the row-expiry policy check
     * @param sql              the SQL text
     * @param sqlPosition      the position of the SQL text in the statement
     * @param validator        checks the query
     */
    void compileMatViewSql(
            SqlExecutionContext executionContext,
            CharSequence matViewName,
            String sql,
            int sqlPosition,
            MatViewQueryValidator validator
    ) throws SqlException;

    /**
     * SPI for operation execution. Typical execution will rely on the compiler infrastructure, such paths, engine, configuration etc.
     * We use compiler to avoid cluttering the operation (which is immutable copy of user's request).
     *
     * @param op               the operation to execute
     * @param executionContext the context, required for logging and also for recompiling the operation's SQL text
     * @return true if the operation was performed, false if it was a no-op (e.g. IF EXISTS on a missing entity, or IF NOT EXISTS on an existing one)
     * @throws SqlException   in case of known, typically validation, errors
     * @throws CairoException in case of unexpected, typically runtime, errors
     */
    boolean execute(final Operation op, SqlExecutionContext executionContext) throws SqlException, CairoException;

    /**
     * Frees what the last statement still holds, such as a factory its abandoned model prepared and the compiler of
     * the legacy planner it leased, and drops the compiled query, the SQL text and every other reference to what the
     * caller now owns, without ending the statement: the compiler pool calls it on a compiler it takes back, so that an
     * idle compiler keeps no caller's factory reachable, and the next statement's {@link #clear()} ends the statement's
     * retention use.
     */
    void freeResourcesInFlight();

    /**
     * Returns the upper bound T, in the unit of the designated timestamp column, when {@code predicate} is
     * {@code <ts> < T} or {@code <ts> <= T} on that column and T references no column. T lets the row-expiry
     * cleanup classify a whole partition from its bounds, with no survivor scan. A shape that does not match,
     * or an evaluation problem, gives {@link io.questdb.std.Numbers#LONG_NULL}, and the caller then scans.
     */
    long expiryTimestampThreshold(
            SqlExecutionContext executionContext,
            RecordMetadata metadata,
            CharSequence predicate,
            CharSequence timestampColumn
    );

    /**
     * Returns true when the background cleanup job frees disk space for the EXPIRE ROWS policy
     * {@code predicate}, i.e. when physical deletion is safe: a row it classifies as expired now can never
     * re-enter the keep-set. Eligible scalar {@code WHEN} predicates qualify when they are clock-free or
     * reduce to a designated-timestamp threshold ({@code ts < now()} / {@code ts <= T}). Structural KEEP and
     * raw window policies do not: a later materialized-view refresh can remove a winner and reveal an older
     * fallback that cleanup had physically deleted. A scalar predicate that references a non-deterministic clock in a
     * non-threshold position (e.g. {@code ts > now()}) is also not monotonic because it can un-expire rows as
     * time advances.
     * <p>
     * The check is conservative — any doubt (parse/bind issue, a non-deterministic function it cannot prove
     * monotonic) returns false, so cleanup is SKIPPED and the authoritative read filter alone enforces
     * retention. Disk is not reclaimed for such a policy, but query results stay correct. {@code metadata} is
     * used to bind scalar predicates.
     */
    boolean isExpiryCleanupReclaiming(
            SqlExecutionContext executionContext,
            RecordMetadata metadata,
            CharSequence predicate
    );

    /**
     * Compiles one statement into its execution model without executing it; for a query,
     * {@link #generateSelectWithRetries} or {@link #generateSelectWithoutRetries} then generates the plan this call
     * prepared. Unlike {@link #compile}, this method, those two and {@link #generateViewExecutionModel} always plan with
     * the logical-plan planner, whatever {@link io.questdb.cairo.CairoConfiguration#isSqlLegacyPlannerEnabled()} says:
     * the {@link LegacyPlanner} builds models of its own types, which these methods neither return nor take.
     */
    ExecutionModel generateExecutionModel(CharSequence sqlText, SqlExecutionContext executionContext) throws SqlException;

    /**
     * Compiles the SELECT of a view into its factory, for the job that checks the view's state and metadata: like
     * {@link #generateExecutionModel}, it raises no compile-view events, so checking a view queues no check of the
     * views it reads. The planner the server's configuration names compiles it.
     */
    RecordCursorFactory generateViewFactory(CharSequence viewSql, SqlExecutionContext executionContext) throws SqlException;

    /**
     * Parses and optimises the SELECT of a view like {@link #generateExecutionModel}, and collects the
     * tables and columns it reads into {@code outDependencies}, replacing what the map held. The set is
     * the one CREATE VIEW records, so a caller that stores a view definition grants the view the same
     * authority CREATE VIEW would.
     */
    ExecutionModel generateViewExecutionModel(
            CharSequence viewSql,
            SqlExecutionContext executionContext,
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> outDependencies
    ) throws SqlException;

    /**
     * Parses one statement into its model, with the views it reads expanded, and plans nothing: unlike
     * {@link #generateExecutionModel}, it runs no binder, optimiser or code generator of either planner, and raises no
     * compile-view events. The model stays valid until the next call on this compiler.
     */
    ExecutionModel parseExecutionModel(CharSequence sqlText, SqlExecutionContext executionContext) throws SqlException;

    /**
     * Parses a single expression text into an {@link ExpressionNode} tree without
     * running it through the optimiser. Useful when callers persist expression
     * fragments and need to recompile them later against a known
     * {@link io.questdb.cairo.sql.RecordMetadata}.
     */
    ExpressionNode parseExpression(CharSequence expression) throws SqlException;

    /**
     * Collects the bound model's table tokens and visits its prepared table-function sources without opening them.
     */
    void collectTableDependencies(ObjList<TableToken> tables, Consumer<RecordCursorFactory> visitSource);

    /**
     * Generates the query this compiler prepared last, which {@code queryModel} is the model of: the statement
     * {@link #generateExecutionModel} or {@code compile} returned. Recompiles the statement when a table it reads
     * changed since it was prepared.
     */
    RecordCursorFactory generateSelectWithRetries(
            @Transient QueryModel queryModel,
            @Transient SqlExecutionContext executionContext,
            boolean generateProgressLogger
    ) throws SqlException;

    /**
     * Generates the query this compiler prepared last, like {@link #generateSelectWithRetries}, but retries nothing: a
     * table out of date reaches the caller, which compiles the statement again, with whatever it collected from the
     * compile, such as the dependencies of a view.
     */
    RecordCursorFactory generateSelectWithoutRetries(
            @Transient QueryModel queryModel,
            @Transient SqlExecutionContext executionContext,
            boolean generateProgressLogger
    ) throws SqlException;

    BytecodeAssembler getAsm();

    CairoEngine getEngine();

    QueryBuilder query();

    /**
     * Brings every structure the compiler keeps between statements back to its configured floor, as if the compiler
     * had cleared through two windows of empty statements, see {@link io.questdb.std.RetainedCapacity}. The compiler
     * pool calls it on a compiler that has been idle past the pool's inactive TTL, which no statement ages.
     */
    void releaseRetainedCapacity();

    /**
     * Validates and classifies the scalar EXPIRE ROWS predicate of a materialized view, binding it against
     * {@code viewMetadata}, the columns of the view, without touching any table. The predicate has to be one boolean
     * expression consuming the whole text, with no root-level aggregate and no bind variables, whose cleanup-sweep
     * keep-filter binds and whose ordering threshold on the designated timestamp is not a constant NULL. Any error is
     * rewritten as a clear SqlException at {@code position}.
     * <p>
     * A CREATE or ALTER gives {@code viewName}, the name of the view: the keep-filter of the policy then binds exactly
     * as every read of the view binds it, with qualified names resolved against the view's name, so a policy this
     * accepts binds in every read. At CREATE the view does not exist yet, and {@code viewMetadata} lists the columns
     * it is created with. The cleanup job and {@code materialized_views()} classify a stored policy with a null
     * {@code viewName}: a policy an older version stored may fail the read's rules, and refusing to classify it would
     * change what they do with it.
     */
    ExpiryValidationResult validateExpiryPolicy(
            SqlExecutionContext executionContext,
            @Nullable CharSequence viewName,
            RecordMetadata viewMetadata,
            CharSequence predicate,
            int position
    ) throws SqlException;

    /**
     * Validates the SQL of a materialized view under the caller's context, for {@link MatViewSqlValidator}: parses
     * it and, with {@code isCompiling} set, compiles it as the view's refresh reads it, then reports to the
     * validator what it found. A SQL that does not parse or compile reports its error; the method throws only an
     * authorization error, a cancellation or a timeout.
     *
     * @param viewDefinition              the definition of the view
     * @param isCompiling                 false to only parse the SQL
     * @param isReadingBareNamesAsColumns true to read every bare name as a column, as CREATE does, and fail a bare
     *                                    name of a zero-argument function with the parentheses the call needs;
     *                                    false to read bare names as the view's refresh does
     * @param executionContext            the context to compile the SQL with, which the method leaves as it found it
     * @param validator                   receives the outcome
     */
    void validateMatViewSql(
            MatViewDefinition viewDefinition,
            boolean isCompiling,
            boolean isReadingBareNamesAsColumns,
            SqlExecutionContext executionContext,
            MatViewSqlValidator validator
    ) throws SqlException;

    @TestOnly
    void setEnableJitNullChecks(boolean value);

    @TestOnly
    void setFullFatJoins(boolean fullFatJoins);

    @TestOnly
    ExpressionNode testParseExpression(CharSequence expression, QueryModel model) throws SqlException;

    @TestOnly
    void testParseExpression(CharSequence expression, ExpressionParserListener listener) throws SqlException;
}
