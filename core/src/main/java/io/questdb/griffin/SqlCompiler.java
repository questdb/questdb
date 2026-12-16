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
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.IQueryModel;
import io.questdb.griffin.model.InsertModel;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

public interface SqlCompiler extends QuietCloseable, Mutable {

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
     * Adds to the dependency map of a view the columns its {@code x IN ALL} predicates name, which the plan of the
     * view's own SELECT does not scan: the optimiser folds such a predicate out of a filter, see
     * {@code SqlOptimiser.isInAllFolded()}. A view that declares {@code OVERRIDABLE @clients := ALL} for
     * {@code WHERE client IN @clients} filters nothing by default, and a read that sets a list for the variable
     * makes the view filter on the column, as it does by default when the view declares a list. So the view lends
     * the column to every read either way, as it lends the column of any other filter, which its plan scans even
     * when the filter is false by default and the code generator folds the plan to an empty table.
     * <p>
     * This compiles the SELECT again with the predicates left in the filters, see
     * {@code SqlOptimiser.setInAllKept()}, collects what that plan scans, and adds it to the dependencies as the
     * compile that plans the SELECT adds what its plan scans, see {@link SqlUtil#collectTableColumnReads}. The view
     * lends the columns of both plans: without the predicates, a sub-query a predicate names a column of may give
     * its outer query no column, so the plan of the reads keeps the sub-query whole and scans more columns than the
     * plan with the predicates does. Nothing opens the plan of this compile, which would check the permission of the
     * principal on what it reads, so this checks that the principal may read the columns it reads from the tables
     * the SELECT reads itself. Call it as {@link #collectOtherReadDependencies} is called, on a compiler of its own,
     * with what the compile that optimised the SELECT recorded.
     * <p>
     * This also generates the plan with the predicates, and throws what generating it throws. The fold drops from
     * the plan of the view's own SELECT the predicates an {@code x IN ALL} decides, such as the other side of
     * {@code p OR client IN @clients}, which nothing compiles there, and a read that sets a list for the variable
     * compiles them. So the view is refused where the same view with a list default is refused, rather than
     * created with a filter that fails every such read.
     *
     * @param viewSql          the SELECT of the view
     * @param executionContext the context to compile the SELECT in, whose principal records the view
     * @param dependencies     the dependency map of the view, which this adds to
     * @param compileRecord    what the compile that optimised the SELECT of the view to plan it recorded
     */
    void collectInAllFilterDependencies(
            CharSequence viewSql,
            SqlExecutionContext executionContext,
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies,
            SqlUtil.ViewCompileRecord compileRecord
    ) throws SqlException;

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

    /**
     * Adds to the dependency map of a view the columns that the reads of the view read and the plan of the view's
     * own SELECT does not, see {@link SqlUtil.ViewWildcardSources#hasReadPlannedOtherwise()}. The plan of the
     * view's own SELECT reads only the columns of a sub-query, CTE or view the view selects, and those its timestamp
     * and its order need. A read that names only outputs of the view whose columns do not need such a sub-query
     * gives it no columns to keep, when only the SELECT lists above the sub-query give it columns: the SELECT
     * joins it without a key, such as with a CROSS JOIN, or an ASOF, LT or SPLICE JOIN without ON, or selects from
     * it alone. The plan of such a read computes every column of the sub-query, as the plan of
     * {@code SELECT n FROM v} does for a view {@code SELECT count() n, sum(a) s FROM (SELECT * FROM x)}. A read that
     * filters on outputs of the view scans no more than reads that name those outputs: the SELECT that defines an
     * output applies the filter to the output, and gives the model under it no column by the name of the output, see
     * {@code SqlOptimiser.propagateTopDownColumns0()}. A read
     * that counts the rows of the view drops the ORDER BY of a sub-query, and a temporal join or a SAMPLE BY that
     * took its timestamp from it takes the timestamp of the source of the sub-query instead. A read that places the
     * view on a side of a join other than the first keeps the ORDER BY of every sub-query instead, also one the plan
     * of the view's own SELECT drops because a SELECT above it orders the rows again, see
     * {@code SqlOptimiser.isOrderByCleared()}. This compiles the SELECT again, as a sub-query of a read that counts
     * its rows, with every sub-query some read leaves without columns kept whole, and either every ORDER BY a read
     * that counts the rows drops dropped, or, with isOrderByKept, every ORDER BY kept. It collects what that plan
     * reads, including a {@code *} for each wildcard it keeps whole, and adds those columns marked, see
     * {@link SqlUtil#addOtherReadDependencies}: the view lends them only to a read that sets none of its OVERRIDABLE
     * variables, which could otherwise read any of them through the view.
     * Nothing opens the plan of that read, which would check the permission of the principal on what it reads, so
     * this checks that the principal may read the columns it reads from the tables the SELECT reads itself, and it
     * adds no column that a view the SELECT reads lends to no read of the SELECT, such as one that view lends only
     * to the reads that set none of its OVERRIDABLE variables when the SELECT sets one, see
     * {@link SqlUtil#collectTableColumnReads}.
     * Call it on a compiler of its own after the SELECT of the view is optimised and before its plan is
     * generated, with what that compile recorded: this takes the values of the PIVOT IN sub-queries from it
     * rather than running them again, and finds a table out of date when it scans one of another id than that
     * compile, and a view out of date when it expands another definition of it than that compile, see
     * {@link SqlUtil.ViewCompileRecord}.
     *
     * @param viewSql          the SELECT of the view
     * @param executionContext the context to compile the SELECT in, whose principal records the view
     * @param dependencies     the dependency map of the view, which this adds to
     * @param compileRecord    what the compile that optimised the SELECT of the view to plan it recorded
     * @param isOrderByKept    whether the compile keeps the ORDER BY of every sub-query, as a read that places the
     *                         view on a side of a join other than the first does, rather than drops it, as a read
     *                         that counts the rows of the view does
     */
    void collectOtherReadDependencies(
            CharSequence viewSql,
            SqlExecutionContext executionContext,
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies,
            SqlUtil.ViewCompileRecord compileRecord,
            boolean isOrderByKept
    ) throws SqlException;

    CompiledQuery compile(CharSequence sqlText, SqlExecutionContext ctx) throws SqlException;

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
     * Closes the table-name-function factories the compiler attached to its query models and never
     * transferred to a returned {@link RecordCursorFactory}. Code generation empties the model's slot
     * as it takes ownership, so a factory the caller still holds is invisible here.
     * <p>
     * This is the narrow alternative to {@link #clear()} for a lifecycle boundary: it releases what
     * the compiler still owns without dropping the SQL text or the flyweight {@link CompiledQuery} a
     * caller may still be reading. It reports a close failure rather than throwing, so a caller can
     * always finish returning or disposing of the compiler.
     */
    void freeUntransferredTableNameFunctions();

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

    ExecutionModel generateExecutionModel(CharSequence sqlText, SqlExecutionContext executionContext) throws SqlException;

    /**
     * Parses a single expression text into an {@link ExpressionNode} tree without
     * running it through the optimiser. Useful when callers persist expression
     * fragments and need to recompile them later against a known
     * {@link io.questdb.cairo.sql.RecordMetadata}.
     */
    ExpressionNode parseExpression(CharSequence expression) throws SqlException;

    /**
     * Generates the plan of a query model. When a table the plan reads is out of date, this
     * method recompiles the model from this compiler's own SQL text and tries again, so the model
     * must come from the statement this compiler is compiling. For any other model, use
     * {@link #generateSelectWithoutRetries}.
     */
    RecordCursorFactory generateSelectWithRetries(
            @Transient IQueryModel queryModel,
            @Nullable @Transient InsertModel insertModel,
            @Transient SqlExecutionContext executionContext,
            boolean generateProgressLogger
    ) throws SqlException;

    /**
     * Generates the plan of a query model once. When a table the plan reads is out of date, this
     * method throws {@link io.questdb.cairo.sql.TableReferenceOutOfDateException} and leaves the
     * retry to the caller. Use it for a model this compiler did not parse, such as a sub-query
     * another compiler's optimiser produced: {@link #generateSelectWithRetries} would replace that
     * model with whatever statement this compiler parsed last.
     */
    RecordCursorFactory generateSelectWithoutRetries(
            @Transient IQueryModel queryModel,
            @Transient SqlExecutionContext executionContext,
            boolean generateProgressLogger
    ) throws SqlException;

    /**
     * Parses and optimises the SELECT of a view, like {@link #generateExecutionModel}, and collects its
     * dependencies: the objects it names, see {@link SqlUtil#collectTableAndColumnReferences}, and the
     * columns it reads from each table, see {@link SqlUtil#collectTableColumnReads}, those of the reads of
     * the view the plan of the SELECT does not read included, see {@link #collectOtherReadDependencies}.
     * The set is the one CREATE VIEW records, so a caller that stores a view definition grants the view
     * the same authority CREATE VIEW would.
     *
     * @param viewSql          the SELECT of the view
     * @param executionContext the context to compile the SELECT in
     * @param dependencies     the dependency map of the view, whose content this replaces
     * @return the optimised model of the SELECT
     */
    ExecutionModel generateViewExecutionModel(
            CharSequence viewSql,
            SqlExecutionContext executionContext,
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies
    ) throws SqlException;

    /**
     * Compiles the SELECT of a view as a query of its own, which requires no order of its result, and returns its
     * plan, whose metadata CREATE VIEW records for the view. The plan CREATE VIEW generates keeps the order a reader
     * of the view requires, and its metadata can differ, such as by the designated timestamp. This takes the values of
     * the PIVOT IN sub-queries from what the compile that planned the SELECT recorded, rather than running the
     * sub-queries again, and finds a view out of date when it expands another definition of it, or another set of
     * views, than that compile, see {@link SqlUtil.ViewCompileRecord}. It retries nothing: a table or a view out of
     * date reaches the caller, which compiles the SELECT again, this compile included. Call it on a compiler of its
     * own.
     *
     * @param viewSql          the SELECT of the view
     * @param executionContext the context to compile the SELECT in
     * @param compileRecord    what the compile that planned the SELECT of the view recorded
     * @return the plan of the SELECT as a query of its own, which the caller owns
     */
    RecordCursorFactory generateViewMetadataFactory(
            CharSequence viewSql,
            SqlExecutionContext executionContext,
            SqlUtil.ViewCompileRecord compileRecord
    ) throws SqlException;

    BytecodeAssembler getAsm();

    CairoEngine getEngine();

    QueryBuilder query();

    /**
     * Validates an EXPIRE ROWS predicate structurally by parsing and binding it against {@code metadata}
     * (the columns the object will have) and checking the result is a boolean expression, without touching
     * any table. Used by CREATE TABLE / CREATE MATERIALIZED VIEW to reject a bad predicate before the
     * object is created. Any parse/bind error is rewritten as a clear SqlException at {@code position}.
     */
    ExpiryValidationResult validateExpiryPredicateOnMetadata(
            SqlExecutionContext executionContext,
            RecordMetadata metadata,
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
    ExpressionNode testParseExpression(CharSequence expression, IQueryModel model) throws SqlException;

    @TestOnly
    void testParseExpression(CharSequence expression, ExpressionParserListener listener) throws SqlException;
}
