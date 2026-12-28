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

package io.questdb.legacy.griffin;

import io.questdb.PropServerConfiguration;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CairoTable;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.MetadataCache;
import io.questdb.cairo.MetadataCacheReader;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.lv.LiveViewDefinition;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.cutlass.text.Atomicity;
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.CharacterStoreEntry;
import io.questdb.griffin.DecimalUtil;
import io.questdb.griffin.ExpiryPolicyVersionChangedException;
import io.questdb.griffin.ExpiryReadPolicy;
import io.questdb.griffin.FunctionFactoryCache;
import io.questdb.griffin.GeoHashUtil;
import io.questdb.griffin.OperatorExpression;
import io.questdb.griffin.QueryVariablesText;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.json.JsonExtractTypedFunctionFactory;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.griffin.engine.groupby.TimestampSamplerFactory;
import io.questdb.griffin.engine.table.ShowCreateDatabaseRecordCursorFactory;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.model.CreateTableColumnModel;
import io.questdb.griffin.model.OrderDirection;
import io.questdb.legacy.cairo.RowExpiryUtil;
import io.questdb.legacy.griffin.engine.groupby.GroupByUtils;
import io.questdb.legacy.griffin.engine.ops.CreateLiveViewOperationBuilder;
import io.questdb.legacy.griffin.engine.ops.CreateLiveViewOperationBuilderImpl;
import io.questdb.legacy.griffin.engine.ops.CreateMatViewOperationBuilder;
import io.questdb.legacy.griffin.engine.ops.CreateMatViewOperationBuilderImpl;
import io.questdb.legacy.griffin.engine.ops.CreateTableOperationBuilder;
import io.questdb.legacy.griffin.engine.ops.CreateTableOperationBuilderImpl;
import io.questdb.legacy.griffin.engine.ops.CreateViewOperationBuilder;
import io.questdb.legacy.griffin.engine.ops.CreateViewOperationBuilderImpl;
import io.questdb.legacy.griffin.model.CompileViewModel;
import io.questdb.legacy.griffin.model.ExecutionModel;
import io.questdb.legacy.griffin.model.ExplainModel;
import io.questdb.legacy.griffin.model.ExportModel;
import io.questdb.legacy.griffin.model.ExpressionNode;
import io.questdb.legacy.griffin.model.HorizonJoinContext;
import io.questdb.legacy.griffin.model.IQueryModel;
import io.questdb.legacy.griffin.model.InsertModel;
import io.questdb.legacy.griffin.model.PivotForColumn;
import io.questdb.legacy.griffin.model.QueryColumn;
import io.questdb.legacy.griffin.model.QueryModel;
import io.questdb.legacy.griffin.model.RenameTableModel;
import io.questdb.legacy.griffin.model.ViewAuditModel;
import io.questdb.legacy.griffin.model.WindowExpression;
import io.questdb.legacy.griffin.model.WindowJoinContext;
import io.questdb.legacy.griffin.model.WithClauseModel;
import io.questdb.std.BoolList;
import io.questdb.std.BufferWindowCharSequence;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.Chars;
import io.questdb.std.Decimals;
import io.questdb.std.GenericLexer;
import io.questdb.std.IntList;
import io.questdb.std.IntLongHashMap;
import io.questdb.std.LowerCaseAsciiCharSequenceHashSet;
import io.questdb.std.LowerCaseAsciiCharSequenceIntHashMap;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceIntHashMap;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.Os;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.ArrayDeque;

import static io.questdb.cairo.SqlWalMode.*;
import static io.questdb.legacy.griffin.SqlKeywords.*;
import static io.questdb.legacy.griffin.SqlOptimiser.hasGroupByFunc;
import static io.questdb.legacy.griffin.engine.ops.CreateMatViewOperation.*;
import static io.questdb.std.GenericLexer.assertNoDotsAndSlashes;
import static io.questdb.std.GenericLexer.unquote;

public class SqlParser {
    // The most copies of declared sub-queries one statement may parse, see parseDeclaredQuery().
    // Once optimised, a copy of even a small sub-query holds 10 to 25 query models of about
    // 11 KB each, and the compiler's pool keeps them, so a statement at the cap keeps 12 to 35 MB.
    public static final int MAX_DECLARED_QUERY_COPIES = 100;
    // The most expression nodes one statement may copy for references to declared variables, as
    // countDeclaredValueNodes() counts them. A node is about 200 bytes, and the compiler's pool
    // keeps them, so a statement at the cap keeps about 25 MB.
    public static final int MAX_DECLARED_VARIABLE_NODES = 100_000;
    // The expression nodes a statement's parse may take from the compiler's pool, before the
    // allowance of MAX_EXPRESSION_NODES_PER_CHAR for its text, see checkParseBudget().
    public static final int MAX_EXPRESSION_NODES = 10_000;
    // The expression nodes a statement's parse may take for each character of the text it parses
    // once, see checkParseBudget().
    public static final int MAX_EXPRESSION_NODES_PER_CHAR = 20;
    public static final int MAX_ORDER_BY_COLUMNS = 1560;
    // The query columns a statement's parse may take from the compiler's pool, before the
    // allowance of MAX_QUERY_COLUMNS_PER_CHAR for its text, see checkParseBudget().
    public static final int MAX_QUERY_COLUMNS = 5_000;
    // The query columns a statement's parse may take for each character of the text it parses
    // once, see checkParseBudget().
    public static final int MAX_QUERY_COLUMNS_PER_CHAR = 10;
    // The query models a statement's parse may take from the compiler's pool, before the
    // allowance of MAX_QUERY_MODELS_PER_CHAR for its text, see checkParseBudget().
    public static final int MAX_QUERY_MODELS = 1_000;
    // The query models a statement's parse may take for each character of the text it parses
    // once: its own text, the variables a client declared for it outside that text and the body
    // of every view it reads, see checkParseBudget().
    public static final int MAX_QUERY_MODELS_PER_CHAR = 2;
    // The characters a statement's parse may write to the compiler's character store, before the
    // allowance of MAX_STORED_CHARS_PER_CHAR for its text, see checkParseBudget().
    public static final int MAX_STORED_CHARS = 250_000;
    // The characters a statement's parse may write to the compiler's character store for each
    // character of the text it parses once, see checkParseBudget().
    public static final int MAX_STORED_CHARS_PER_CHAR = 500;
    // The position of the first character of the variables a client declared outside the
    // statement's text, see SqlExecutionContext.getQueryVariables(). The parser reads them there,
    // see QueryVariablesText. No other text a statement parses reaches it, as that would take a
    // gigabyte of SQL: neither the statement's own text, nor the body of a view it reads, nor a
    // text the parser makes up. So a position at or past this one lies in the variables, this
    // far ahead of the offset in them.
    public static final int QUERY_VARIABLES_POSITION = 1 << 30;
    public static final ExpressionNode ZERO_OFFSET = ExpressionNode.FACTORY.newInstance().of(ExpressionNode.CONSTANT, "'00:00'", 0, 0);
    // What a token seen at paren depth 0 does to an EXPIRE ROWS clause body: CLEANUP starts the cadence
    // sub-clause, TAIL hands the token to the CREATE TABLE tail, NONE leaves it as clause content.
    private static final int EXPIRE_BOUNDARY_CLEANUP = 1;
    private static final int EXPIRE_BOUNDARY_NONE = 0;
    private static final int EXPIRE_BOUNDARY_TAIL = 2;
    private static final ExpressionNode ONE = ExpressionNode.FACTORY.newInstance().of(ExpressionNode.CONSTANT, "1", 0, 0);
    private static final LowerCaseAsciiCharSequenceHashSet columnAliasStop = new LowerCaseAsciiCharSequenceHashSet();
    private static final LowerCaseAsciiCharSequenceHashSet groupByStopSet = new LowerCaseAsciiCharSequenceHashSet();
    private static final LowerCaseAsciiCharSequenceIntHashMap joinStartSet = new LowerCaseAsciiCharSequenceIntHashMap();
    private static final LowerCaseAsciiCharSequenceHashSet pivotForStop = new LowerCaseAsciiCharSequenceHashSet();
    private static final LowerCaseAsciiCharSequenceHashSet setOperations = new LowerCaseAsciiCharSequenceHashSet();
    private static final LowerCaseAsciiCharSequenceHashSet tableAliasStop = new LowerCaseAsciiCharSequenceHashSet();
    // Lets CREATE MATERIALIZED VIEW skip the explicit column name rules, so that a test can build a view the way
    // versions before them did, see setMatViewExplicitNamesCheckSkipped().
    private static volatile boolean isMatViewExplicitNamesCheckSkipped;
    private final IntList accumulatedColumnPositions = new IntList();
    private final ObjList<QueryColumn> accumulatedColumns = new ObjList<>();
    // The result of parseAlterMatViewQuery().
    private final AlterMatViewQuery alterMatViewQuery = new AlterMatViewQuery();
    private final LowerCaseCharSequenceHashSet aliasMap = new LowerCaseCharSequenceHashSet();
    private final LowerCaseCharSequenceIntHashMap aliasSequenceMap = new LowerCaseCharSequenceIntHashMap();
    private final CairoEngine cairoEngine;
    private final CharacterStore characterStore;
    private final CharSequence column;
    private final ObjectPool<CompileViewModel> compileViewModelPool;
    private final CairoConfiguration configuration;
    private final ObjectPool<ExportModel> copyModelPool;
    private final CreateLiveViewOperationBuilderImpl createLiveViewOperationBuilder = new CreateLiveViewOperationBuilderImpl();
    private final CreateMatViewOperationBuilderImpl createMatViewOperationBuilder = new CreateMatViewOperationBuilderImpl();
    private final ObjectPool<CreateTableColumnModel> createTableColumnModelPool;
    private final CreateTableOperationBuilderImpl createTableOperationBuilder = createMatViewOperationBuilder.getCreateTableOperationBuilder();
    private final CreateViewOperationBuilderImpl createViewOperationBuilder = new CreateViewOperationBuilderImpl();
    // The sub-queries in declared values: the node each one parsed to, the model it parsed, the
    // text it parsed from, how many views the parser was expanding where it was declared, and the
    // WITH clauses in scope there, as a copy, or null for none. parseDeclaredQuery() parses a
    // sub-query again from that text, inside those views only, against those WITH clauses.
    // It also numbers the copy's generated column names from the digit the sub-query's own parse
    // began with, so that every read of the sub-query sees the same names.
    private final ObjList<ExpressionNode> declaredQueries = new ObjList<>();
    private final IntList declaredQueryDigits = new IntList();
    private final ObjList<IQueryModel> declaredQueryModels = new ObjList<>();
    private final ObjList<CharSequence> declaredQuerySources = new ObjList<>();
    private final IntList declaredQueryViewDepths = new IntList();
    private final ObjList<LowerCaseCharSequenceObjHashMap<WithClauseModel>> declaredQueryWithClauses = new ObjList<>();
    // The sub-queries parsed while parseDeclare() reads a declared value, with the digit each
    // one's parse began with. The node of a sub-query in the value reaches this parser only when
    // the value is parsed, so addDeclaredQueries() finds the node's digit here, by its model.
    private final IntList declaredValueQueryDigits = new IntList();
    private final ObjList<IQueryModel> declaredValueQueryModels = new ObjList<>();
    // Stays empty: the aliases no other column takes, see generateColumnReferenceAlias().
    private final LowerCaseCharSequenceHashSet emptyAliasMap = new LowerCaseCharSequenceHashSet();
    private final ObjectPool<ExplainModel> explainModelPool;
    private final ObjectPool<ExpressionNode> expressionNodePool;
    private final ExpressionParser expressionParser;
    private final ExpressionTreeBuilder expressionTreeBuilder;
    // The lexers from viewLexers that have parsed a view body or a copy of a declared sub-query
    // and are not reading now, each still set to the text it parsed. borrowViewLexer() hands them
    // out to parse that text again.
    private final ObjList<GenericLexer> idleViewLexers = new ObjList<>();
    private final ObjectPool<InsertModel> insertModelPool;
    // The views parseDeclaredQuery() takes off viewsBeingCompiled while it parses a copy, to put
    // back when the copy's parse returns.
    private final ObjList<CharSequence> parkedViewsBeingCompiled = new ObjList<>();
    private final LowerCaseCharSequenceHashSet pivotAliasMap = new LowerCaseCharSequenceHashSet();
    private final ObjectPool<PivotForColumn> pivotQueryColumnPool;
    // The PIVOT ... FOR ... IN (SELECT ...) sub-queries parsed inside the audited views whose
    // bodies the parser is expanding: each still lacks the audits of the views around it.
    private final ObjList<IQueryModel> pivotSubQueryModelsInAuditedView = new ObjList<>();
    private final ObjectPool<QueryColumn> queryColumnPool;
    private final ObjectPool<QueryModel> queryModelPool;
    // the variables' assignments, at QUERY_VARIABLES_POSITION, see parseQueryVariables()
    private final QueryVariablesText queryVariablesText = new QueryVariablesText();
    // One entry per reference to an audited view, in the order the parser expanded them, less the
    // ones an audited view around them shadows. A list rather than a map: the same view read twice
    // is two reads, and each records its own arguments.
    private final ObjList<ViewAuditModel> recordedViewAudits = new ObjList<>();
    // Map of view definitions encountered during query compilation.
    // Using a map ensures consistent view definitions even if views are modified concurrently.
    private final LowerCaseCharSequenceObjHashMap<ViewDefinition> recordedViews = new LowerCaseCharSequenceObjHashMap<>();
    private final LowerCaseCharSequenceIntHashMap referenceAliasSequenceMap = new LowerCaseCharSequenceIntHashMap();
    private final PostOrderTreeTraversalAlgo.Visitor rejectJoinSubQueryRef = this::rejectJoinSubQuery;
    private final ObjectPool<RenameTableModel> renameTableModelPool;
    private final PostOrderTreeTraversalAlgo.Visitor rewriteConcatRef = this::rewriteConcat;
    private final PostOrderTreeTraversalAlgo.Visitor rewriteCountAndWindowExpressionsRef = this::rewriteCountAndWindowExpressions;
    private final RewriteDeclaredVariablesInExpressionVisitor rewriteDeclaredVariablesInExpressionVisitor = new RewriteDeclaredVariablesInExpressionVisitor();
    private final PostOrderTreeTraversalAlgo.Visitor rewriteJsonExtractCastRef = this::rewriteJsonExtractCast;
    private final PostOrderTreeTraversalAlgo.Visitor rewritePgCastRef = this::rewritePgCast;
    private final PostOrderTreeTraversalAlgo.Visitor rewritePgNumericRef = this::rewritePgNumeric;
    private final ObjList<ExpressionNode> splicedArgs = new ObjList<>();
    private final ArrayDeque<ExpressionNode> sqlNodeStack = new ArrayDeque<>();
    private final IntList tableNamePositions = new IntList();
    private final LowerCaseCharSequenceHashSet tableNames = new LowerCaseCharSequenceHashSet();
    // The declared sub-queries whose parsed model a read has taken; every later read parses a copy.
    private final ObjList<ExpressionNode> takenDeclaredQueries = new ObjList<>();
    private final CharSequenceHashSet tempCharSequenceSet = new CharSequenceHashSet();
    private final ObjList<ExpressionNode> tempExprNodes = new ObjList<>();
    private final PostOrderTreeTraversalAlgo.Visitor rewriteCaseRef = this::rewriteCase;
    private final LowerCaseCharSequenceObjHashMap<WithClauseModel> topLevelWithModel = new LowerCaseCharSequenceObjHashMap<>();
    private final PostOrderTreeTraversalAlgo traversalAlgo;
    private final ObjectPool<ViewAuditModel> viewAuditModelPool;
    // Every read of an audited view, in the order the parser came to it, and never trimmed: a
    // reference adds its read when it expands the view, and a reference to a CTE that takes the
    // model the definition parsed adds the definition's reads again. So the reads of a sub-query
    // are the entries added while it parsed, wherever the models it reads were parsed. Unlike
    // recordedViewAudits, this keeps the reads an audited view shadows.
    private final ObjList<ViewAuditModel> viewAuditTrace = new ObjList<>();
    // The CTE definitions whose parse read audited views: the model each one parsed, and the
    // entries of viewAuditTrace its parse added, as a pair of indexes, the second exclusive.
    private final ObjList<IQueryModel> viewAuditWithModels = new ObjList<>();
    private final IntList viewAuditWithReads = new IntList();
    private final ObjectPool<GenericLexer> viewLexers;
    // Per view the parser is expanding, outermost first: the declarations in effect where the statement, or the body
    // of a view that reads it, reads the view. Their values reach the body of the view: one replaces the value of a
    // variable the view declares OVERRIDABLE, and one the body reads under a name the view does not declare is the
    // value it reads, see QueryModel.copyDeclsFrom().
    private final ObjList<LowerCaseCharSequenceObjHashMap<ExpressionNode>> viewReadDecls = new ObjList<>();
    // At the same index as viewReadDecls: whether a value has reached a variable of the view, or of a view it reads,
    // from those declarations or from the declarations in effect where a view it reads is read, see flagViewReads()
    // and SqlExecutionContext.TableFunctionView.isReadOverridden().
    private final BoolList viewReadOverrides = new BoolList();
    // The declarations whose values set a variable of a view they read, which flag the reads of the views around the
    // declaration only when a read takes the value, see parseDeclare() and flagDeclaredValueRead().
    private final ObjList<ExpressionNode> viewReadOverridingDecls = new ObjList<>();
    private final SqlParserCallback viewSqlParserCallback = new SqlParserCallback() {
    };
    // The views whose bodies the parser is expanding at the current parse position, outermost
    // first. A reference to a view already on it is a circular reference.
    private final ObjList<CharSequence> viewsBeingCompiled = new ObjList<>();
    private final ObjectPool<WindowExpression> windowExpressionPool;
    private final ObjectPool<WithClauseModel> withClauseModelPool;
    // The copies of WITH clauses in declaredQueryWithClauses and in the WithClauseModels of
    // withClauseModelPool, valid until clear().
    private final ObjectPool<LowerCaseCharSequenceObjHashMap<WithClauseModel>> withClausesCopyPool = new ObjectPool<>(LowerCaseCharSequenceObjHashMap::new, 4);
    // The CTE definitions: the declarations each definition parsed with, or null for none, and the
    // digit its parse began with. Every later reference parses the body with those declarations,
    // from that digit: see parseWith().
    private final ObjList<LowerCaseCharSequenceObjHashMap<ExpressionNode>> withDecls = new ObjList<>();
    private final IntList withDigits = new IntList();
    private final ObjList<WithClauseModel> withModels = new ObjList<>();
    // Number of audited views whose bodies are being expanded at the current parse position.
    private int auditedViewDepth;
    // Where the SQL text of a materialized view starts and ends in the statement, and whether parentheses enclose
    // it, see parseMatViewQuery().
    private boolean isMatViewQueryEnclosed;
    private int matViewQueryHi;
    private int matViewQueryLo;
    // Whether parseSelectClause() records where each column's expression starts and ends, see
    // setRecordingColumnExprEnds().
    private boolean isRecordingColumnExprEnds;
    private boolean copyMode = false;
    private boolean createTableMode = false;
    private boolean createViewMode = false;
    // Number of copies of declared sub-queries the statement has parsed, see
    // MAX_DECLARED_QUERY_COPIES.
    private int declaredQueryCopyCount;
    // Number of declared values parseDeclare() is reading at the current parse position.
    private int declaredValueDepth;
    // What the statement's copies of declared values cost, as countDeclaredValueNodes() counts
    // it, see MAX_DECLARED_VARIABLE_NODES.
    private int declaredVariableNodeCount;
    // The first view frame expanded inside the CTE definition or the declared value being parsed, or zero outside one.
    // The parse flags the reads of the views around the definition or the value only when a read takes it, see
    // flagViewReads().
    private int deferredViewReadFrameLo;
    private int digit;
    // Track tables currently being wrapped by the row-expiry filter, so the synthetic inner
    // "SELECT * FROM t WHERE ..." resolves "t" as a plain table instead of recursing forever.
    // The key is the caller's own spelling of the name, re-emitted verbatim into the synthetic inner query.
    // Lookups ignore case, as the table registry does: a policy subquery or a SQL view body can name the
    // table in a different case from the read, and it must still read the table without the policy rather
    // than apply the policy a second time. A case-distinct sibling table cannot exist, so no other table
    // matches the key.
    private final LowerCaseCharSequenceHashSet expiringTablesBeingExpanded = new LowerCaseCharSequenceHashSet();
    // The execution context of the current parse, consulted for the PER-TABLE read-filter decision
    // (the mat-view refresh context keeps the filter on every table except the base). Null when parse()
    // was invoked without a context; rowExpiryReadPolicy is the decision then.
    private SqlExecutionContext expiryFilterExecutionContext;
    // CairoTable whose EXPIRE ROWS predicate was last looked up from the metadata cache (null when the
    // lookup fell back to authoritative metadata). Carries the per-instance memo of derived read-filter
    // artifacts (flip eligibility, quoted column CSV); the instance's policy-relevant state (predicate,
    // timestamp, columns) is immutable per hydration, so it is safe to hold beyond the cache read lock.
    private CairoTable expiryPolicyTable;
    // The view whose new window WHEN policy validateWindowExpiryPredicate() is parsing: the only object a
    // sub-query of that policy may read. Null at CREATE, where the view does not exist yet.
    private TableToken expiryPredicateTarget;
    // Designated timestamp column of the table whose EXPIRE ROWS predicate was last looked up (set by
    // lookupExpiryPredicate), so the keep-filter rewrite can null-safely flip only timestamp comparisons.
    private CharSequence expiryTimestampColumnName;
    // Whether the CTE definition or the declared value being parsed sets a variable of a view it reads, which flags
    // the reads of the views around it once a read takes it, see deferredViewReadFrameLo.
    private boolean isDeferredViewReadOverridden;
    // Whether parse() is parsing the SELECT that CREATE LIVE VIEW stores, see checkLiveViewSelectBindVariable().
    private boolean isLiveViewSelectParse;
    private boolean isParsingExpiryPredicate;
    // For each table (by id) whose EXPIRE ROWS policy this parse read straight from the table metadata while a
    // SET/DROP EXPIRE was still in flight: the metadata version that read saw. The optimiser compares it
    // against the version the reader opens and rejects the compile if they differ, so a filter chosen from the
    // old policy is never paired with a reader on the new one. Empty unless a policy change is running at the
    // same time as this compile.
    private final IntLongHashMap pendingExpiryReadVersions = new IntLongHashMap();
    // The context-less parser path is always an ordinary/internal parse and therefore retains FILTER.
    private ExpiryReadPolicy rowExpiryReadPolicy = ExpiryReadPolicy.FILTER;
    private boolean pivotMode = false;
    // The model parseQueryVariables() parsed the client's variables into, or null: the root of
    // the statement that reads them, which parseDml0() takes. Null once taken.
    private IQueryModel queryVariablesModel;
    // the principal of the statement being parsed, see isExpandableView()
    private SecurityContext securityContext;
    // The length of the text the statement came in, with the variables a client declared for it
    // outside that text, see parseQueryVariables(), for its parse budget, see checkParseBudget().
    private int statementTextLength;
    private boolean subQueryMode = false;
    // Number of view bodies compileViewQuery() is expanding at the current parse position.
    private int viewExpansionDepth;
    // The first index of viewReadDecls a value the parser reads can reach. parseDeclaredQuery() parses a copy of a
    // sub-query the statement declared as text of the statement, which reaches none of the views it sits in.
    private int viewReadFrameLo;
    // Where the statement's text reads the outermost view compileViewQuery() is expanding.
    private int viewReferencePosition;
    // The body parseViewSql() last parsed, for a caller that inspects it before the statement runs.
    // Pooled, so it is valid only until clear().
    private IQueryModel viewSqlModel;
    // The length of the bodies of the views the statement has expanded, each counted once, for its
    // parse budget, see checkParseBudget().
    private int viewTextLength;
    // The WITH clauses a table name resolves against at the current parse position, which a
    // sub-query in an expression inherits: those of the query being parsed, which hold the ones
    // of the queries around it, or the statement's top-level WITH outside any query. The query
    // at the root of a view body inherits none, so nothing of the statement reading the view
    // reaches into the body.
    private LowerCaseCharSequenceObjHashMap<WithClauseModel> withScope;

    SqlParser(
            CairoEngine cairoEngine,
            CairoConfiguration configuration,
            CharacterStore characterStore,
            ObjectPool<ExpressionNode> expressionNodePool,
            ObjectPool<WindowExpression> windowExpressionPool,
            ObjectPool<QueryColumn> queryColumnPool,
            ObjectPool<QueryModel> queryModelPool,
            PostOrderTreeTraversalAlgo traversalAlgo
    ) {
        this.cairoEngine = cairoEngine;
        this.configuration = cairoEngine.getConfiguration();
        this.expressionNodePool = expressionNodePool;
        this.queryModelPool = queryModelPool;
        this.queryColumnPool = queryColumnPool;
        this.windowExpressionPool = windowExpressionPool;
        this.expressionTreeBuilder = new ExpressionTreeBuilder();
        this.createTableColumnModelPool = new ObjectPool<>(CreateTableColumnModel.FACTORY, configuration.getCreateTableColumnModelPoolCapacity());
        this.renameTableModelPool = new ObjectPool<>(RenameTableModel.FACTORY, configuration.getRenameTableModelPoolCapacity());
        this.withClauseModelPool = new ObjectPool<>(WithClauseModel.FACTORY, configuration.getWithClauseModelPoolCapacity());
        this.insertModelPool = new ObjectPool<>(InsertModel.FACTORY, configuration.getInsertModelPoolCapacity());
        this.compileViewModelPool = new ObjectPool<>(CompileViewModel.FACTORY, configuration.getCompileViewModelPoolCapacity());
        this.copyModelPool = new ObjectPool<>(ExportModel.FACTORY, configuration.getCopyPoolCapacity());
        this.explainModelPool = new ObjectPool<>(ExplainModel.FACTORY, configuration.getExplainPoolCapacity());
        this.pivotQueryColumnPool = new ObjectPool<>(PivotForColumn.FACTORY, configuration.getPivotColumnPoolCapacity());
        this.traversalAlgo = traversalAlgo;
        this.characterStore = characterStore;
        this.viewAuditModelPool = new ObjectPool<>(ViewAuditModel.FACTORY, configuration.getViewLexerPoolCapacity());
        this.viewLexers = new ObjectPool<>(this::createLexer, configuration.getViewLexerPoolCapacity());
        boolean tempCairoSqlLegacyOperatorPrecedence = configuration.getCairoSqlLegacyOperatorPrecedence();
        if (tempCairoSqlLegacyOperatorPrecedence) {
            this.expressionParser = new ExpressionParser(
                    OperatorExpression.getLegacyRegistry(),
                    OperatorExpression.getRegistry(),
                    expressionNodePool,
                    this,
                    characterStore,
                    windowExpressionPool
            );
        } else {
            this.expressionParser = new ExpressionParser(
                    OperatorExpression.getRegistry(),
                    null,
                    expressionNodePool,
                    this,
                    characterStore,
                    windowExpressionPool
            );
        }
        this.digit = 1;
        this.column = "column";
        this.withScope = topLevelWithModel;
    }

    public static boolean isFullSampleByPeriod(ExpressionNode n) {
        return n != null && (n.type == ExpressionNode.CONSTANT || (n.type == ExpressionNode.LITERAL && isValidSampleByPeriodLetter(n.token)));
    }

    /**
     * Whether a position lies in the variables a client declared outside the statement's text,
     * see {@link #QUERY_VARIABLES_POSITION}: its offset in them is the position less that one.
     * Only a statement sent with variables has positions that lie in them.
     */
    public static boolean isInQueryVariables(int position) {
        return position >= QUERY_VARIABLES_POSITION;
    }

    /**
     * Parses a DECIMAL[(precision[, scale])] type from the lexer.
     * The user may specify the precision and scale of the underlying DECIMAL type, if not provided, we use a default
     * precision of 18 and a scale of 3 (or 0 if precision &lt; 8) so that the underlying type will be a DECIMAL64.
     *
     * @return the concrete DECIMAL type with proper precision/scale set.
     */
    public static int parseDecimalColumnType(GenericLexer lexer) throws SqlException {
        int previousTokenPosition = lexer.lastTokenPosition();

        CharSequence tok = SqlUtil.fetchNext(lexer);
        if (tok == null || tok.charAt(0) != '(') {
            lexer.unparseLast();
            return ColumnType.DECIMAL_DEFAULT_TYPE;
        }

        tok = SqlUtil.fetchNext(lexer);
        if (tok == null || tok.charAt(0) == ')') {
            throw SqlException.$(lexer.lastTokenPosition(), "Invalid decimal type. The precision is missing");
        }
        int precision = DecimalUtil.parsePrecision(lexer.lastTokenPosition(), tok, 0, tok.length());
        int scale = precision < 8 ? 0 : 3;

        tok = SqlUtil.fetchNext(lexer);

        // The user may provide a scale value
        if (tok != null && tok.charAt(0) == ',') {
            tok = SqlUtil.fetchNext(lexer);
            if (tok == null || tok.charAt(0) == ')') {
                throw SqlException.$(lexer.lastTokenPosition(), "Invalid decimal type. The scale is missing");
            }
            scale = DecimalUtil.parseScale(lexer.lastTokenPosition(), tok, 0, tok.length());
            tok = SqlUtil.fetchNext(lexer);
        }

        if (tok == null || tok.charAt(0) != ')') {
            throw SqlException.$(lexer.lastTokenPosition(), "Invalid decimal type. Missing ')'");
        }

        if (precision <= 0) {
            throw SqlException.position(previousTokenPosition)
                    .put("Invalid decimal type. The precision (")
                    .put(precision)
                    .put(") must be greater than zero");
        }
        if (precision > Decimals.MAX_PRECISION) {
            throw SqlException.position(previousTokenPosition)
                    .put("Invalid decimal type. The precision (")
                    .put(precision)
                    .put(") must be less than ")
                    .put(Decimals.MAX_PRECISION);
        }
        if (scale < 0) {
            throw SqlException.position(previousTokenPosition)
                    .put("Invalid decimal type. The scale (")
                    .put(scale)
                    .put(") must be greater than or equal to zero");
        }
        if (scale > precision) {
            throw SqlException.position(previousTokenPosition)
                    .put("Invalid decimal type. The precision (")
                    .put(precision)
                    .put(") must be greater than or equal to the scale (")
                    .put(scale)
                    .put(")");
        }

        return ColumnType.getDecimalType(precision, scale);
    }

    /**
     * Parses a GEOHASH(precision) type from the lexer.
     * The precision is specified as a number followed by 'b' (bits) or 'c' (chars),
     * e.g. GEOHASH(5c) or GEOHASH(30b).
     *
     * @return the concrete GEOHASH type with the specified precision.
     */
    public static int parseGeoHashColumnType(GenericLexer lexer) throws SqlException {
        CharSequence tok = SqlUtil.fetchNext(lexer);
        if (tok == null || tok.charAt(0) != '(') {
            throw SqlException.position(lexer.getPosition()).put("missing GEOHASH precision");
        }

        tok = SqlUtil.fetchNext(lexer);
        if (tok != null && tok.charAt(0) != ')') {
            int geoHashBits = GeoHashUtil.parseGeoHashBits(lexer.lastTokenPosition(), 0, tok);
            tok = SqlUtil.fetchNext(lexer);
            if (tok == null || tok.charAt(0) != ')') {
                if (tok != null) {
                    throw SqlException.position(lexer.lastTokenPosition())
                            .put("invalid GEOHASH type literal, expected ')'")
                            .put(" found='").put(tok.charAt(0)).put("'");
                }
                throw SqlException.position(lexer.getPosition())
                        .put("invalid GEOHASH type literal, expected ')'");
            }
            return ColumnType.getGeoHashTypeWithBits(geoHashBits);
        } else {
            throw SqlException.position(lexer.lastTokenPosition())
                    .put("missing GEOHASH precision");
        }
    }

    /**
     * Parses a value and time unit into a TTL value. If the returned value is positive, the time unit
     * is hours. If it's negative, the time unit is months (and the actual value is positive).
     */
    public static int parseTtlHoursOrMonths(GenericLexer lexer) throws SqlException {
        CharSequence tok;
        int valuePos = lexer.getPosition();
        tok = SqlUtil.fetchNext(lexer);
        if (tok == null || Chars.equals(tok, ';')) {
            throw SqlException.$(lexer.getPosition(), "missing argument, should be <number> <unit> or <number_with_unit>");
        }
        int tokLength = tok.length();
        int unit = -1;
        int unitPos = -1;
        char unitChar = tok.charAt(tokLength - 1);
        if (tokLength > 1 && Character.isLetter(unitChar)) {
            unit = PartitionBy.ttlUnitFromString(tok, tokLength - 1, tokLength);
            if (unit != -1) {
                unitPos = valuePos;
            } else {
                try {
                    Numbers.parseLong(tok, 0, tokLength - 1);
                } catch (NumericException e) {
                    throw SqlException.$(valuePos, "invalid argument, should be <number> <unit> or <number_with_unit>");
                }
                throw SqlException.$(valuePos + tokLength - 1, "invalid time unit, expecting 'H', 'D', 'W', 'M' or 'Y', but was '")
                        .put(unitChar).put('\'');
            }
        }
        // at this point, unit == -1 means the syntax wasn't of the "1H" form, it can still be of the "1 HOUR" form
        int ttlValue;
        try {
            long ttlLong = unit == -1 ? Numbers.parseLong(tok) : Numbers.parseLong(tok, 0, tokLength - 1);
            if (ttlLong > Integer.MAX_VALUE || ttlLong < 0) {
                throw SqlException.$(valuePos, "value out of range: ").put(ttlLong)
                        .put(". Max value: ").put(Integer.MAX_VALUE);
            }
            ttlValue = (int) ttlLong;
        } catch (NumericException e) {
            throw SqlException.$(valuePos, "invalid syntax, should be <number> <unit> but was ").put(tok);
        }
        if (unit == -1) {
            unitPos = lexer.getPosition();
            tok = SqlUtil.fetchNext(lexer);
            if (tok == null) {
                throw SqlException.$(unitPos, "missing unit, 'HOUR(S)', 'DAY(S)', 'WEEK(S)', 'MONTH(S)' or 'YEAR(S)' expected");
            }
            unit = PartitionBy.ttlUnitFromString(tok, 0, tok.length());
        }
        if (unit == -1) {
            throw SqlException.$(unitPos, "invalid unit, expected 'HOUR(S)', 'DAY(S)', 'WEEK(S)', 'MONTH(S)' or 'YEAR(S)', but was '")
                    .put(tok).put('\'');
        }
        return CommonUtils.toHoursOrMonths(ttlValue, unit, valuePos);
    }

    /**
     * Parses a sub-hour partition size, {@code <n> MINUTE[S]}, whose number is {@code tok}. Returns
     * the PartitionBy constant, or -1, consuming no more tokens, when {@code tok} is not a number.
     */
    private static int parsePartitionByMinutes(GenericLexer lexer, CharSequence tok, int pos) throws SqlException {
        final int len = tok.length();
        if (len == 0) {
            return -1;
        }
        for (int i = 0; i < len; i++) {
            final char c = tok.charAt(i);
            if (c < '0' || c > '9') {
                return -1;
            }
        }
        long minutes;
        try {
            minutes = Numbers.parseLong(tok);
        } catch (NumericException e) {
            // too many digits for a long
            minutes = Long.MAX_VALUE;
        }
        final CharSequence unit = SqlUtil.fetchNext(lexer);
        if (unit == null || !(isMinuteKeyword(unit) || isMinutesKeyword(unit))) {
            throw SqlException.$(unit == null ? lexer.getPosition() : lexer.lastTokenPosition(), "'MINUTE' or 'MINUTES' expected");
        }
        final int partitionBy = PartitionBy.fromMinutes(minutes);
        if (partitionBy == -1) {
            throw SqlException.$(pos, "unsupported partition size, expected 5, 10, 15, 20 or 30 MINUTES");
        }
        return partitionBy;
    }

    /**
     * Rejects a line comment or an unterminated block comment inside captured EXPIRE ROWS text
     * ({@code [lo, hi)} of {@code content}). The captured text is stored verbatim and later embedded
     * into single-line generated SQL (the read filter, the cleanup survivor queries, SHOW CREATE
     * output), where a line comment swallows the closing tokens and fails every read of the view. A
     * terminated block comment embeds safely and stays legal, as do comment markers inside quoted
     * literals and identifiers.
     */
    private static void rejectCommentInExpiryClause(CharSequence content, int lo, int hi) throws SqlException {
        for (int i = lo; i < hi; i++) {
            final char c = content.charAt(i);
            if (c == '\'' || c == '"') {
                i++;
                while (i < hi && content.charAt(i) != c) {
                    i++;
                }
            } else if (c == '-' && i + 1 < hi && content.charAt(i + 1) == '-') {
                throw SqlException.$(i, "line comments are not supported in EXPIRE ROWS clauses");
            } else if (c == '/' && i + 1 < hi && content.charAt(i + 1) == '*') {
                // block comments nest (see SqlUtil.fetchNext), so track depth to find the real close
                int depth = 1;
                int j = i + 2;
                while (j < hi && depth > 0) {
                    final char cj = content.charAt(j);
                    if (cj == '/' && j + 1 < hi && content.charAt(j + 1) == '*') {
                        depth++;
                        j += 2;
                    } else if (cj == '*' && j + 1 < hi && content.charAt(j + 1) == '/') {
                        depth--;
                        j += 2;
                    } else {
                        j++;
                    }
                }
                if (depth > 0) {
                    throw SqlException.$(i, "unterminated block comment in EXPIRE ROWS clause");
                }
                i = j - 1;
            }
        }
    }

    private static long strideToMicros(int multiple, char unit, int position) throws SqlException {
        final long unitMicros = switch (unit) {
            case 's' -> 1_000_000L;
            case 'm' -> 60_000_000L;
            case 'h' -> 3_600_000_000L;
            case 'd' -> 86_400_000_000L;
            case 'w' -> 604_800_000_000L;
            default -> throw SqlException.$(position, "unsupported cleanup interval unit, expected s/m/h/d/w");
        };
        try {
            // int * long can overflow for absurd values (e.g. 999999999w); fail cleanly instead of
            // persisting a garbage (possibly negative) cleanup cadence.
            final long micros = Math.multiplyExact((long) multiple, unitMicros);
            if (micros <= 0) {
                throw SqlException.$(position, "cleanup interval must be positive");
            }
            return micros;
        } catch (ArithmeticException e) {
            throw SqlException.$(position, "cleanup interval is too large");
        }
    }

    /**
     * Returns {@link #EXPIRE_BOUNDARY_TAIL} once the lexer has read {@code tok} again, the first token of the
     * CREATE TABLE tail, which starts at {@code tokPos}. The tail takes {@code tok} for the last token the
     * lexer read: it reports an error about {@code tok} at {@link GenericLexer#lastTokenPosition()}, and
     * reads the token after it next. The lookahead that confirmed the boundary left the lexer one token
     * further, at the token after {@code tok}, so the lexer goes back to {@code tokPos} and reads the
     * lookahead tokens again from the text.
     */
    private static int tailBoundary(GenericLexer lexer, CharSequence tok, int tokPos) throws SqlException {
        // drop the lookahead tokens put back to the lexer, it reads them again from the text after tok
        while (lexer.hasUnparsed()) {
            lexer.next();
        }
        lexer.backTo(tokPos, null);
        final CharSequence rereadTok = SqlUtil.fetchNext(lexer);
        assert rereadTok != null && Chars.equals(rereadTok, tok) && lexer.lastTokenPosition() == tokPos;
        return EXPIRE_BOUNDARY_TAIL;
    }

    /**
     * Parses the optional row-expiry clause of CREATE TABLE:
     * {@code EXPIRE ROWS WHEN <predicate> [CLEANUP EVERY <duration>]}.
     * <p>
     * The {@code EXPIRE} keyword has already been consumed by the caller. The predicate is captured
     * as raw SQL text (everything between WHEN and CLEANUP/end-of-statement, tracking parenthesis
     * depth) and stored on the builder unvalidated. Returns the next unconsumed token.
     */
    private CharSequence parseCreateTableExpireRows(
            GenericLexer lexer,
            CreateTableOperationBuilderImpl builder,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        final ExpireRowsClause clause = parseExpireRowsClause(lexer, true, null, sqlParserCallback);
        builder.setExpiryPredicate(clause.predicate);
        builder.setExpiryCleanupIntervalMicros(clause.cleanupIntervalMicros);
        return clause.nextTok;
    }

    /**
     * Shared parser for the {@code ROWS WHEN <predicate> [CLEANUP EVERY <duration>]} body of an
     * EXPIRE clause (the {@code EXPIRE} keyword itself has already been consumed by the caller).
     * Used by both CREATE TABLE and ALTER TABLE SET EXPIRE.
     * <p>
     * The predicate is captured as raw SQL text: everything between WHEN and the next boundary,
     * tracking parenthesis depth so a boundary keyword inside parentheses doesn't terminate it.
     * {@link #expireRowsClauseBoundary} decides what ends the body. The WHEN capture consults it only at
     * parenthesis depth zero; the KEEP column-list capture consults it for every token because that grammar
     * accepts only a flat list of column names. A boundary that belongs to the CREATE TABLE tail is returned
     * to the caller in {@link ExpireRowsClause#nextTok}. Cleanup interval defaults to 1 hour when omitted.
     *
     * @param target the view an ALTER sets the policy on, the only object a sub-query of a window WHEN
     *               policy may read; null at CREATE, where the view does not exist yet
     */
    public ExpireRowsClause parseExpireRowsClause(
            GenericLexer lexer,
            boolean inCreateTable,
            @Nullable TableToken target
    ) throws SqlException {
        return parseExpireRowsClause(lexer, inCreateTable, target, null);
    }

    private ExpireRowsClause parseExpireRowsClause(
            GenericLexer lexer,
            boolean inCreateTable,
            @Nullable TableToken target,
            @Nullable SqlParserCallback sqlParserCallback
    ) throws SqlException {
        expectTok(lexer, "rows");
        CharSequence tok = tok(lexer, "'when' or 'keep'");
        final int predicateStart;
        final String predicateSql;
        boolean foundCleanup = false;

        if (isKeepKeyword(tok)) {
            // Relative retention modes (passthrough-mat-view-only, validated at create), stored encoded in
            // the predicate slot and rewritten by the read filter:
            //   KEEP LATEST [ON <ts>] PARTITION BY <cols>      -> latest row per key (LATEST ON)
            //   KEEP [<N>] HIGHEST|LOWEST ON <col> [PARTITION BY <cols>] -> group max/min (or top-N) by a column
            predicateStart = lexer.lastTokenPosition();
            tok = tok(lexer, "'latest', 'highest', 'lowest' or a row count");
            if (isLatestKeyword(tok)) {
                tok = tok(lexer, "'on' or 'partition'");
                String latestTs = "";
                if (isOnKeyword(tok)) {
                    // Optional "ON <ts>": captured and validated == the designated timestamp at create/alter
                    // (a table-input LATEST ON requires it). Stored so SHOW CREATE can round-trip it.
                    latestTs = Chars.toString(unquote(tok(lexer, "timestamp column name")));
                    tok = tok(lexer, "'partition'");
                }
                if (!isPartitionKeyword(tok)) {
                    throw SqlException.$(lexer.lastTokenPosition(), "'partition' expected");
                }
                expectTok(lexer, "by");
                final ColumnListCapture cap = captureKeepColumnList(lexer, inCreateTable, sqlParserCallback);
                if (cap.csv.isEmpty()) {
                    throw SqlException.$(cap.startPos, "EXPIRE ROWS KEEP LATEST requires a PARTITION BY column list");
                }
                predicateSql = RowExpiryUtil.encodeKeepLatest(latestTs, cap.csv);
                foundCleanup = cap.foundCleanup;
                tok = cap.nextTok;
            } else {
                // KEEP [<N>] HIGHEST|LOWEST ON <col> [PARTITION BY <cols>]. Stored structurally and desugared to
                // a window predicate at use (the designated timestamp is needed only for the top-N tiebreak).
                int n = 0;
                if (!isHighestKeyword(tok) && !isLowestKeyword(tok)) {
                    try {
                        n = Numbers.parseInt(tok);
                    } catch (NumericException e) {
                        throw SqlException.$(lexer.lastTokenPosition(), "'latest', 'highest', 'lowest' or a row count expected");
                    }
                    if (n < 1) {
                        throw SqlException.$(lexer.lastTokenPosition(), "EXPIRE ROWS KEEP <N> requires a positive row count");
                    }
                    tok = tok(lexer, "'highest' or 'lowest'");
                }
                final boolean highest = isHighestKeyword(tok);
                if (!highest && !isLowestKeyword(tok)) {
                    throw SqlException.$(lexer.lastTokenPosition(), "'highest' or 'lowest' expected");
                }
                expectTok(lexer, "on");
                final String col = Chars.toString(unquote(tok(lexer, "column name")));
                tok = optTok(lexer);
                String keysCsv = "";
                if (tok != null && isPartitionKeyword(tok)) {
                    expectTok(lexer, "by");
                    final ColumnListCapture cap = captureKeepColumnList(lexer, inCreateTable, sqlParserCallback);
                    if (cap.csv.isEmpty()) {
                        throw SqlException.$(cap.startPos, "EXPIRE ROWS KEEP ... PARTITION BY requires a column list");
                    }
                    keysCsv = cap.csv;
                    foundCleanup = cap.foundCleanup;
                    tok = cap.nextTok;
                } else if (tok != null && isCleanupKeyword(tok)) {
                    foundCleanup = true;
                }
                predicateSql = RowExpiryUtil.encodeKeepBy(n, highest, col, keysCsv);
            }
        } else {
            lexer.unparseLast();
            expectTok(lexer, "when");

            predicateStart = lexer.getPosition();
            int predicateEnd;
            int depth = 0;
            while (true) {
                tok = optTok(lexer);
                if (tok == null || Chars.equals(tok, ';')) {
                    predicateEnd = tok == null ? lexer.getPosition() : lexer.lastTokenPosition();
                    break;
                }
                if (depth == 0) {
                    final int tokPos = lexer.lastTokenPosition();
                    // The lexer hands out one shared sequence for word tokens, so the lookahead inside
                    // expireRowsClauseBoundary moves what tok reads. Copy it first: tok is the token the
                    // caller parses next, and for IN VOLUME / DEDUP UPSERT|SKIP that is the half the tail needs.
                    tok = GenericLexer.immutableOf(tok);
                    final int boundary = expireRowsClauseBoundary(lexer, tok, tokPos, inCreateTable, sqlParserCallback);
                    if (boundary != EXPIRE_BOUNDARY_NONE) {
                        predicateEnd = tokPos;
                        foundCleanup = boundary == EXPIRE_BOUNDARY_CLEANUP;
                        break;
                    }
                }
                if (Chars.equals(tok, '(')) {
                    depth++;
                } else if (Chars.equals(tok, ')')) {
                    depth--;
                    if (depth < 0) {
                        // An unexpected ')' at depth 0 closes a paren that was never opened: the predicate is
                        // malformed. Report at the offending ')' rather than swallowing the rest of the clause.
                        throw SqlException.$(lexer.lastTokenPosition(), "unbalanced parentheses in EXPIRE ROWS predicate");
                    }
                }
            }
            if (depth != 0) {
                // Reached the clause boundary / EOF with open parens still pending (e.g. CLEANUP/EOF got
                // swallowed into the predicate text). Report at the predicate start so the user sees where
                // the unbalanced expression began.
                throw SqlException.$(predicateStart, "unbalanced parentheses in EXPIRE ROWS predicate");
            }
            rejectCommentInExpiryClause(lexer.getContent(), predicateStart, predicateEnd);

            final String rawPredicate = Chars.toString(lexer.getContent(), predicateStart, predicateEnd).trim();
            if (rawPredicate.isEmpty()) {
                throw SqlException.$(predicateStart, "EXPIRE ROWS WHEN predicate is empty");
            }
            // A predicate referencing a window function (e.g. v < max(v) OVER (...)) is illegal in a plain
            // WHERE, so flag it for the projection-CASE read filter / cleanup instead.
            if (predicateHasWindowFunction(rawPredicate)) {
                validateWindowExpiryPredicate(lexer.getContent(), predicateStart, predicateEnd, target, sqlParserCallback);
                predicateSql = RowExpiryUtil.encodeWindow(rawPredicate);
            } else {
                predicateSql = rawPredicate;
            }
        }

        final long cleanupIntervalMicros;
        if (foundCleanup) {
            expectTok(lexer, "every");
            tok = tok(lexer, "cleanup interval value (e.g., 1h, 30m, 24h)");
            // Strict <digits><unit> parse, shared with SAMPLE BY intervals: a lenient parse of e.g.
            // "30ms" would read the trailing 's' as the unit and silently store a cadence the user did
            // not write. strideToMicros then restricts the unit to s/m/h/d/w and checks for overflow.
            final int unitIndex = CommonUtils.findPositiveIntervalEndIndex(tok, lexer.lastTokenPosition(), "cleanup");
            final int multiple = (int) CommonUtils.parsePositiveInterval(tok, unitIndex, lexer.lastTokenPosition(), "cleanup", Numbers.INT_NULL, ' ');
            cleanupIntervalMicros = strideToMicros(multiple, tok.charAt(unitIndex), lexer.lastTokenPosition());
            // Fetch the next clause keyword (WITH / IN / DEDUP / ';' / EOF) for the caller.
            tok = optTok(lexer);
        } else {
            cleanupIntervalMicros = RowExpiryUtil.DEFAULT_CLEANUP_INTERVAL_MICROS;
            // tok already holds the boundary token (WITH / IN / DEDUP / ';' / null) — hand it back as-is.
        }
        return new ExpireRowsClause(predicateSql, predicateStart, cleanupIntervalMicros, tok);
    }

    /**
     * Captures a normalized column list after {@code PARTITION BY} in a KEEP clause, up to ';' / EOF or the
     * next clause boundary {@link #expireRowsClauseBoundary} recognises. The normalized list preserves each
     * identifier token, including quoting and case, but omits comments and uses a comma-space separator.
     * Unlike the WHEN capture, this method requires identifiers separated by commas. Name resolution alone
     * is insufficient: unquoted {@code k limit 1} could match a column name but add a LIMIT when the read
     * query parses the stored text. Shared by KEEP LATEST and KEEP HIGHEST/LOWEST.
     */
    private ColumnListCapture captureKeepColumnList(
            GenericLexer lexer,
            boolean inCreateTable,
            @Nullable SqlParserCallback sqlParserCallback
    ) throws SqlException {
        final int startPos = lexer.getPosition();
        int end;
        boolean foundCleanup = false;
        boolean hasColumn = false;
        boolean isColumnExpected = true;
        final StringSink csv = new StringSink();
        CharSequence tok;
        while (true) {
            tok = optTok(lexer);
            if (tok == null || Chars.equals(tok, ';')) {
                end = tok == null ? lexer.getPosition() : lexer.lastTokenPosition();
                break;
            }
            final int tokPos = lexer.lastTokenPosition();
            tok = GenericLexer.immutableOf(tok);
            final int boundary = expireRowsClauseBoundary(lexer, tok, tokPos, inCreateTable, sqlParserCallback);
            if (boundary != EXPIRE_BOUNDARY_NONE) {
                end = tokPos;
                foundCleanup = boundary == EXPIRE_BOUNDARY_CLEANUP;
                break;
            }
            if (isColumnExpected) {
                validateIdentifier(lexer, tok);
                if (hasColumn) {
                    csv.putAscii(", ");
                }
                csv.put(tok);
                hasColumn = true;
                isColumnExpected = false;
            } else {
                if (!Chars.equals(tok, ',')) {
                    throw SqlException.$(tokPos, "',' expected");
                }
                isColumnExpected = true;
            }
        }
        if (hasColumn && isColumnExpected) {
            throw SqlException.$(end, "column name expected");
        }
        rejectCommentInExpiryClause(lexer.getContent(), startPos, end);
        final ColumnListCapture capture = new ColumnListCapture();
        capture.csv = csv.toString();
        capture.foundCleanup = foundCleanup;
        capture.nextTok = tok;
        capture.startPos = startPos;
        return capture;
    }

    /**
     * Whether {@code predicate} references a window function, detected by an {@code OVER (} token sequence.
     * Window functions are illegal in a plain WHERE, so such a predicate is routed to the projection-CASE
     * read filter. Re-lexes the predicate text only (no binding/metadata needed).
     */
    private boolean predicateHasWindowFunction(String predicate) throws SqlException {
        final GenericLexer probe = viewLexers.next();
        probe.of(predicate);
        boolean prevOver = false;
        CharSequence tok;
        while ((tok = SqlUtil.fetchNext(probe)) != null) {
            if (prevOver && Chars.equals(tok, '(')) {
                return true;
            }
            prevOver = isOverKeyword(tok);
        }
        return false;
    }

    public static ExpressionNode recursiveReplace(ExpressionNode node, ReplacingVisitor visitor) throws SqlException {
        if (node == null) {
            return null;
        }

        switch (node.paramCount) {
            case 0:
                break;
            case 1:
                node.rhs = recursiveReplace(node.rhs, visitor);
                break;
            case 2:
                node.lhs = recursiveReplace(node.lhs, visitor);
                node.rhs = recursiveReplace(node.rhs, visitor);
                break;
            default:
                for (int i = 0; i < node.paramCount; i++) {
                    ExpressionNode arg = node.args.get(i);
                    node.args.set(i, recursiveReplace(arg, visitor));
                }
                break;
        }

        // Traverse window context expressions (partition by, order by, frame bounds)
        if (node.windowExpression != null) {
            WindowExpression wc = node.windowExpression;
            ObjList<ExpressionNode> partitionBy = wc.getPartitionBy();
            for (int i = 0, n = partitionBy.size(); i < n; i++) {
                partitionBy.set(i, recursiveReplace(partitionBy.get(i), visitor));
            }
            ObjList<ExpressionNode> orderBy = wc.getOrderBy();
            for (int i = 0, n = orderBy.size(); i < n; i++) {
                orderBy.set(i, recursiveReplace(orderBy.get(i), visitor));
            }
            ExpressionNode loExpr = wc.getRowsLoExpr();
            if (loExpr != null) {
                wc.setRowsLoExpr(recursiveReplace(loExpr, visitor), wc.getRowsLoExprPos());
            }
            ExpressionNode hiExpr = wc.getRowsHiExpr();
            if (hiExpr != null) {
                wc.setRowsHiExpr(recursiveReplace(hiExpr, visitor), wc.getRowsHiExprPos());
            }
        }

        return visitor.visit(node);
    }

    /**
     * Lets CREATE MATERIALIZED VIEW skip the explicit column name rules, so that a test can build a view whose SQL
     * relies on generated column names or calls a zero-argument function without parentheses, as the versions
     * before the rules stored it. The parse then applies the older alias check, and the compile reads a bare
     * zero-argument function name as a call.
     */
    @TestOnly
    public static void setMatViewExplicitNamesCheckSkipped(boolean isSkipped) {
        isMatViewExplicitNamesCheckSkipped = isSkipped;
    }

    public static void validateMatViewEveryUnit(char unit, int pos) throws SqlException {
        if (unit != 'M' && unit != 'y' && unit != 'w' && unit != 'd' && unit != 'h' && unit != 'm') {
            throw SqlException.position(pos).put("unsupported interval unit: ").put(unit)
                    .put(", supported units are 'm', 'h', 'd', 'w', 'y', 'M'");
        }
    }

    public static void validateMatViewPeriodDelay(int length, char lengthUnit, int delay, char delayUnit, int pos) throws SqlException {
        if (delay < 0) {
            throw SqlException.position(pos).put("delay cannot be negative");
        }

        final int lengthSeconds = matViewPeriodLengthSeconds(length, lengthUnit, pos);
        final int delaySeconds = matViewPeriodDelaySeconds(delay, delayUnit, pos);
        if (delaySeconds >= lengthSeconds) {
            throw SqlException.position(pos).put("delay cannot be equal to or greater than length");
        }
    }

    private static SqlException err(GenericLexer lexer, @Nullable CharSequence tok, @NotNull String msg) {
        return SqlException.parserErr(lexer.lastTokenPosition(), tok, msg);
    }

    private static SqlException errUnexpected(GenericLexer lexer, CharSequence token) {
        return SqlException.unexpectedToken(lexer.lastTokenPosition(), token);
    }

    private static SqlException errUnexpected(GenericLexer lexer, CharSequence token, @NotNull CharSequence extraMessage) {
        return SqlException.unexpectedToken(lexer.lastTokenPosition(), token, extraMessage);
    }

    // The error for a token that opens no assignment in the variables a client declared outside the
    // statement's text, see parseQueryVariables(). No statement follows the variables, so the error
    // names what belongs where the token sits: an assignment, or after a value a comma or the end of
    // the variables. DECLARE, which can open the text a client sends but not the variables, gets an
    // error of its own.
    private static SqlException errUnexpectedInVariables(GenericLexer lexer, CharSequence token, boolean isAfterValue) {
        if (isDeclareKeyword(token)) {
            return SqlException.$(lexer.lastTokenPosition(), "variables are the assignments of a DECLARE block, without the DECLARE keyword");
        }
        return errUnexpected(lexer, token, isAfterValue ? "',' or end of variables expected" : "variable assignment expected, such as @name := value");
    }

    // The name the row-expiry read filter resolves a table reference by: unquoted, without the no-rowid
    // marker. The marker only turns off random access, and the optimiser and the code generator strip it
    // before they open the table, so a reference spelled with it reads the same table as the bare name.
    private static CharSequence expiryLookupName(CharSequence tableNameToken) {
        final CharSequence unquotedName = unquote(tableNameToken);
        return Chars.startsWith(unquotedName, IQueryModel.NO_ROWID_MARKER)
                ? unquotedName.subSequence(IQueryModel.NO_ROWID_MARKER.length(), unquotedName.length())
                : unquotedName;
    }

    private static SqlException expiryPredicateForeignRead(int position) {
        return SqlException.$(position, "EXPIRE ROWS predicate can read only the view the policy is set on");
    }

    // The position of the SQL's first reference to the regular view of the given name that the parse expanded, or -1.
    // Walks the models as SqlUtil.findTableNamePosition() does, but not into the body of another expanded view, whose
    // positions point into that view's own SQL.
    private static int findExpandedViewPosition(IQueryModel model, CharSequence viewName) {
        IQueryModel m = model;
        do {
            final ExpressionNode viewNameExpr = m.getOriginatingViewNameExpr();
            if (viewNameExpr != null) {
                return Chars.equalsIgnoreCase(viewNameExpr.token, viewName) ? viewNameExpr.position : -1;
            }

            final ObjList<IQueryModel> joinModels = m.getJoinModels();
            for (int i = 0, n = joinModels.size(); i < n; i++) {
                final IQueryModel joinModel = joinModels.getQuick(i);
                if (joinModel != m) {
                    final int position = findExpandedViewPosition(joinModel, viewName);
                    if (position > -1) {
                        return position;
                    }
                }
            }

            final IQueryModel unionModel = m.getUnionModel();
            if (unionModel != null) {
                final int position = findExpandedViewPosition(unionModel, viewName);
                if (position > -1) {
                    return position;
                }
            }

            m = m.getNestedModel();
        } while (m != null);
        return -1;
    }

    /**
     * Whether the client sent variables with the text the lexer parses, see
     * {@link SqlExecutionContext#getQueryVariables()}.
     * <p>
     * The variables belong to the text the client sent them with, as a DECLARE block belongs to
     * the text it opens. A compile of that text parses it again on a retry, which reads them
     * again, but also parses SQL of its own with the same context: the body of a view that ALTER
     * VIEW defines, the query that checks an EXPIRE ROWS policy. Those texts are stored or made
     * up, and no DECLARE block of the statement reaches them, so the variables do not either.
     */
    private static boolean hasQueryVariables(GenericLexer lexer, SqlExecutionContext executionContext) {
        final CharSequence variables = executionContext.getQueryVariables();
        return variables != null
                && variables.length() > 0
                && Chars.equalsNc(lexer.getContent(), executionContext.getQueryVariablesSqlText());
    }

    private static boolean isJsonUnnestSupportedType(int type) {
        int tag = ColumnType.tagOf(type);
        return tag == ColumnType.BOOLEAN
                || tag == ColumnType.SHORT
                || tag == ColumnType.INT
                || tag == ColumnType.LONG
                || tag == ColumnType.DATE
                || tag == ColumnType.DOUBLE
                || tag == ColumnType.STRING
                || tag == ColumnType.VARCHAR
                || tag == ColumnType.TIMESTAMP;
    }

    private static boolean isLexerWhitespace(char c) {
        return c == ' ' || c == '\t' || c == '\n' || c == '\r';
    }

    private static boolean isValidSampleByPeriodLetter(CharSequence token) {
        if (token.length() != 1) return false;
        return switch (token.charAt(0)) {
            // nanos
            // micros
            // millis
            // seconds
            // minutes
            // hours
            // days
            // weeks
            // months
            // years
            case 'n', 'U', 'T', 's', 'm', 'h', 'd', 'w', 'M', 'y' -> true;
            default -> false;
        };
    }

    private static boolean isZeroOffsetToken(CharSequence token) {
        return Chars.equals(token, ZERO_OFFSET.token)
                || Chars.equals(token, "'+00:00'")
                || Chars.equals(token, "'-00:00'");
    }

    // The error of a column without an explicit alias that validateMatViewQuery() refuses. It quotes the select item
    // as the statement wrote it, at the item's first character, so that following the hint gives the item a name: a
    // computed column, such as a call, an expression or a constant, in full, and a plain column reference as
    // matViewReferenceAliasRequired() does. A wildcard cannot take an alias. Without the statement's text, the error
    // names the column's generated name at its expression.
    private static SqlException matViewAliasRequired(QueryColumn column, @Nullable CharSequence statementText) {
        final ExpressionNode ast = column.getAst();
        final int exprStart = column.getExprStartPosition();
        // parseMatViewQuery() records every select item of the statement's text; only the parse of the select list
        // generates an alias
        assert statementText == null || exprStart > -1;
        if (statementText == null || exprStart < 0) {
            return SqlException
                    .position(ast.position)
                    .put("column '").put(column.getName()).put("' requires an explicit alias. Use: ")
                    .put(column.getName()).put(" AS your_column_name");
        }
        final int exprEnd = column.getExprEndPosition();
        if (ast.isWildcard()) {
            // the parse names every wildcard after the first one of a select list apart from it
            return SqlException
                    .position(exprStart)
                    .put("a select list of a materialized view takes one wildcard, list the columns of ")
                    .put(statementText, exprStart, exprEnd).put(" by name");
        }
        if (ast.type == ExpressionNode.LITERAL) {
            return matViewReferenceAliasRequired(column, statementText);
        }
        return SqlException
                .position(exprStart)
                .put("column '").put(statementText, exprStart, exprEnd).put("' requires an explicit alias. Use: ")
                .put(statementText, exprStart, exprEnd).put(" AS your_column_name");
    }

    // The error of a plain column reference that findColumnWithGeneratedName() returns: its generated name is not the
    // name of the column it references. The message names that column in full, and the hint repeats the select item
    // as the statement wrote it, at the item's first character, so that following the hint names the same column.
    private static SqlException matViewReferenceAliasRequired(QueryColumn column, CharSequence statementText) {
        final ExpressionNode ast = column.getAst();
        final int exprStart = column.getExprStartPosition();
        final int exprEnd = column.getExprEndPosition();
        assert ast.type == ExpressionNode.LITERAL && !ast.isWildcard() && exprStart > -1 && exprEnd > exprStart;
        final CharSequence token = ast.token;
        return SqlException
                .position(exprStart)
                .put("column '").put(token, Chars.indexOfLastUnquoted(token, '.') + 1, token.length())
                .put("' requires an explicit alias. Use: ")
                .put(statementText, exprStart, exprEnd).put(" AS your_column_name");
    }

    /**
     * Returns true when the parsed query names its columns: in every select model of its own text, each column
     * without an explicit alias is a wildcard, or a plain column reference that the parser named after its
     * column, whose name is at most 64 characters long, see
     * {@link #isNamedAfterReferencedColumn(CharSequence, CharSequence)}. Such names do not depend on the server
     * version, so a materialized view whose SQL names its columns maps them to its own columns by name. Any other
     * unaliased column has a generated name, a duplicate name's suffix included. Wildcards and plain references
     * carry names up from subqueries, CTEs and join branches, so the walk covers those too. A model expanded
     * from a regular view is not part of the text; its columns reach the query as plain columns.
     * <p>
     * The answer depends on the {@code cairo.sql.column.alias.*} settings in effect: under the expression alias
     * rules, the default, a {@code cairo.sql.column.alias.generated.max.size} below the length of a referenced
     * column's name cuts the reference's name, which then counts as generated. Refresh asks again on every compile
     * of the view's SQL, and nothing stores the answer, so changing these settings across that length, with a
     * restart, switches an existing view between by-name and positional copy. A view whose columns differ from its
     * SQL then gets the wrong values or turns invalid under positional copy, or NULL in a view column that holds
     * the cut name under by-name copy. A SQL that aliases each column it references, as in
     * {@code location_name AS location_name}, names its columns under any settings.
     */
    static boolean isNamingItsColumns(@Nullable IQueryModel model) {
        return findColumnWithGeneratedName(model) == null;
    }

    /**
     * Returns the first column of the parsed query that has a generated name, see {@link #isNamingItsColumns}, or
     * null when the query names its columns.
     */
    private static @Nullable QueryColumn findColumnWithGeneratedName(@Nullable IQueryModel model) {
        for (IQueryModel m = model; m != null; m = m.getNestedModel()) {
            if (m.getViewNameExpr() != null) {
                // the regular view's own models sit below this one, as its nested, join and union models
                return null;
            }
            final ObjList<QueryColumn> columns = m.getBottomUpColumns();
            for (int i = 0, n = columns.size(); i < n; i++) {
                final QueryColumn column = columns.getQuick(i);
                if (column.getAliasPosition() != QueryColumn.SYNTHESIZED_ALIAS_POSITION) {
                    continue;
                }
                final ExpressionNode ast = column.getAst();
                if (ast.type != ExpressionNode.LITERAL) {
                    return column;
                }
                if (!ast.isWildcard() && !isNamedAfterReferencedColumn(column.getAlias(), ast.token)) {
                    return column;
                }
            }
            final ObjList<IQueryModel> joinModels = m.getJoinModels();
            for (int i = 0, n = joinModels.size(); i < n; i++) {
                final IQueryModel joinModel = joinModels.getQuick(i);
                if (joinModel != m) {
                    final QueryColumn column = findColumnWithGeneratedName(joinModel);
                    if (column != null) {
                        return column;
                    }
                }
            }
            final QueryColumn column = findColumnWithGeneratedName(m.getUnionModel());
            if (column != null) {
                return column;
            }
        }
        return null;
    }

    private static CreateLiveViewOperationBuilder parseCreateLiveViewExt(
            GenericLexer lexer,
            SqlExecutionContext executionContext,
            SqlParserCallback sqlParserCallback,
            CharSequence tok,
            CreateLiveViewOperationBuilderImpl builder
    ) throws SqlException {
        CharSequence nextToken = (tok == null || Chars.equals(tok, ';')) ? null : tok;
        return sqlParserCallback.parseCreateLiveViewExt(lexer, executionContext, builder, nextToken);
    }

    private static CreateMatViewOperationBuilder parseCreateMatViewExt(
            GenericLexer lexer,
            SqlExecutionContext executionContext,
            SqlParserCallback sqlParserCallback,
            CharSequence tok,
            CreateMatViewOperationBuilder builder
    ) throws SqlException {
        CharSequence nextToken = (tok == null || Chars.equals(tok, ';')) ? null : tok;
        return sqlParserCallback.parseCreateMatViewExt(lexer, executionContext, builder, nextToken);
    }

    private static CreateTableOperationBuilder parseCreateTableExt(
            GenericLexer lexer,
            SqlExecutionContext executionContext,
            SqlParserCallback sqlParserCallback,
            CharSequence tok,
            CreateTableOperationBuilder builder
    ) throws SqlException {
        CharSequence nextToken = (tok == null || Chars.equals(tok, ';')) ? null : tok;
        return sqlParserCallback.parseCreateTableExt(lexer, executionContext, builder, nextToken);
    }

    private static CreateViewOperationBuilder parseCreateViewExt(
            GenericLexer lexer,
            SqlExecutionContext executionContext,
            SqlParserCallback sqlParserCallback,
            CharSequence tok,
            CreateViewOperationBuilder builder
    ) throws SqlException {
        CharSequence nextToken = (tok == null || Chars.equals(tok, ';')) ? null : tok;
        return sqlParserCallback.parseCreateViewExt(lexer, executionContext, builder, nextToken);
    }

    private static ExpressionNode rejectExpiryBindVariable(ExpressionNode node) throws SqlException {
        if (node.type == ExpressionNode.BIND_VARIABLE) {
            throw SqlException.$(node.position, "invalid EXPIRE ROWS predicate: bind variables are not supported");
        }
        return node;
    }

    private static void rejectValueList(ExpressionNode node) throws SqlException {
        if (node != null && node.type == ExpressionNode.VALUE_LIST) {
            throw SqlException.$(node.position, "declared list can only be used on the right-hand side of IN");
        }
    }

    // The checks of TIMESTAMP(col) against the columns CREATE TABLE, or the column list of CREATE MATERIALIZED VIEW,
    // defines.
    private static void validateCreateTableTimestamp(CreateTableOperationBuilderImpl builder, ExpressionNode timestamp) throws SqlException {
        final CreateTableColumnModel model = builder.getColumnModel(timestamp.token);
        if (model == null) {
            throw SqlException.position(timestamp.position)
                    .put("invalid designated timestamp column [name=").put(timestamp.token).put(']');
        }
        if (!ColumnType.isTimestamp(model.getColumnType())) {
            throw SqlException
                    .position(timestamp.position)
                    .put("TIMESTAMP column expected [actual=").put(ColumnType.nameOf(model.getColumnType()))
                    .put(", columnName=").put(timestamp.token)
                    .put(']');
        }
    }

    private static void validateShowTransactions(GenericLexer lexer) throws SqlException {
        CharSequence tok = SqlUtil.fetchNext(lexer);
        if (tok != null && isIsolationKeyword(tok)) {
            tok = SqlUtil.fetchNext(lexer);
            if (tok != null && isLevelKeyword(tok)) {
                return;
            }
            throw SqlException.position(tok != null ? lexer.lastTokenPosition() : lexer.getPosition()).put("expected 'level'");
        }
        throw SqlException.position(tok != null ? lexer.lastTokenPosition() : lexer.getPosition()).put("expected 'isolation'");
    }

    private void addConcatArgs(ObjList<ExpressionNode> args, ExpressionNode leaf) {
        if (leaf.type != ExpressionNode.FUNCTION || !isConcatKeyword(leaf.token)) {
            args.add(leaf);
            return;
        }

        // Nested CONCAT. Expand it from CONCAT(x, CONCAT(y, z)) into CONCAT(x, y, z).
        // A CONCAT with three or more arguments keeps them in args. Below that, the parser
        // stores them in rhs (last argument) and lhs (first argument) instead, and a
        // single-argument CONCAT sets rhs only, leaving lhs null.
        if (leaf.args.size() > 0) {
            args.addAll(leaf.args);
        } else if (leaf.paramCount == 2) {
            args.add(leaf.rhs);
            args.add(leaf.lhs);
        } else if (leaf.paramCount == 1) {
            args.add(leaf.rhs);
        } else {
            // CONCAT() carries no operand to fold. Keep the node itself, so that FunctionParser
            // rejects it at its own position rather than the parent silently swallowing it.
            args.add(leaf);
        }
    }

    /**
     * Records the sub-queries in a declared value, with the text they parsed from and the digit
     * their parse began with, for {@link #parseDeclaredQuery} to parse again.
     *
     * @param valueQueriesLo the first entry of {@link #declaredValueQueryModels} that the value's
     *                       parse added
     */
    private void addDeclaredQueries(ExpressionNode node, CharSequence source, int valueQueriesLo) {
        if (node == null) {
            return;
        }
        if (node.type == ExpressionNode.QUERY) {
            // A value built on another variable, `@y := @x`, holds that variable's sub-query node,
            // which its own declaration has recorded, with its own text: a view body can build on
            // a caller's variable, and the body's text is not the caller's.
            if (!declaredQueries.contains(node)) {
                int index = declaredValueQueryModels.size() - 1;
                while (index >= valueQueriesLo && declaredValueQueryModels.getQuick(index) != node.queryModel) {
                    index--;
                }
                assert index >= valueQueriesLo : "parseAsSubQuery() records every sub-query parsed for a declared value";
                declaredQueries.add(node);
                declaredQueryDigits.add(declaredValueQueryDigits.getQuick(index));
                declaredQueryModels.add(node.queryModel);
                declaredQuerySources.add(source);
                declaredQueryViewDepths.add(viewsBeingCompiled.size());
                // A copy, because the query that declares the value can go on to define CTEs of
                // its own, after the DECLARE block, in the same map.
                LowerCaseCharSequenceObjHashMap<WithClauseModel> withClauses = null;
                if (withScope.size() > 0) {
                    withClauses = withClausesCopyPool.next();
                    withClauses.putAll(withScope);
                }
                declaredQueryWithClauses.add(withClauses);
            }
            return;
        }
        addDeclaredQueries(node.lhs, source, valueQueriesLo);
        addDeclaredQueries(node.rhs, source, valueQueriesLo);
        for (int i = 0, n = node.args.size(); i < n; i++) {
            addDeclaredQueries(node.args.getQuick(i), source, valueQueriesLo);
        }
    }

    private void assertNotDot(GenericLexer lexer, CharSequence tok) throws SqlException {
        if (Chars.indexOfLastUnquoted(tok, '.') != -1) {
            throw SqlException.$(lexer.lastTokenPosition(), "'.' is not allowed here");
        }
    }

    /**
     * Hands the views expanded while parsing the statement, and the audits collected from the
     * audited ones, to the statement's query model.
     * <p>
     * This sits at the single parse entry point rather than in {@code parseSelect}, because a read
     * of a view is a read whichever statement performs it: {@code INSERT INTO ... SELECT} and
     * {@code CREATE TABLE AS SELECT} build their query model through {@code parseDml}, and
     * {@code UPDATE ... FROM} through {@code parseDmlUpdate}; none of them reach
     * {@code parseSelect}. Recording there left the statements that copy rows out of an audited
     * view as the ones leaving no record. It also left
     * their plans without the check that each view is still the definition they compiled, so a
     * plan cached by its text, as PGWire caches an {@code INSERT ... SELECT}, went on serving the
     * body a view had when the plan compiled, without the audit the view gained when re-created
     * {@code WITH AUDIT}.
     */
    private void attachViewReads(ExecutionModel model) {
        if (recordedViews.size() == 0 && recordedViewAudits.size() == 0) {
            return;
        }
        // EXPLAIN carries the statement it explains; the reads belong to that statement's model.
        final ExecutionModel target = model.getModelType() == ExecutionModel.EXPLAIN
                ? ((ExplainModel) model).getInnerExecutionModel()
                : model;
        final IQueryModel queryModel = target.getQueryModel();
        if (queryModel != null) {
            queryModel.recordViews(recordedViews);
            queryModel.recordViewAudits(recordedViewAudits);
        }
    }

    /**
     * Borrows a lexer for a lookahead and sets it to read {@code content} from {@code from}. The
     * lookaheads read with a lexer of their own because the parse's lexer cannot be rewound
     * cleanly: {@code goToPosition} moves the read offset but leaves the unparsed-token deque and
     * the lookahead slots holding whatever a scan consumed, which then surfaces as a spurious parse
     * error in the statement that follows.
     * <p>
     * The view lexer pool configures the borrowed lexer as it does every SQL lexer, and the
     * lookaheads read it through {@link SqlUtil#fetchNext}, as the parse does. So a lookahead
     * tokenises quoted text and skips comments exactly as the parse will, down to block comments
     * that nest, a {@code --} comment that ends at a lone carriage return and a quoted comment
     * terminator inside a block comment. The caller releases the lexer back to the pool before it
     * returns.
     */
    private GenericLexer borrowLookaheadLexer(CharSequence content, int from) {
        final GenericLexer lookahead = viewLexers.next();
        lookahead.of(content);
        lookahead.goToPosition(from);
        return lookahead;
    }

    /**
     * Returns a lexer set to read {@code source} from {@code position}: the body of a view, for
     * {@link #compileViewQuery} to expand the view from, or the text a sub-query was declared in,
     * for {@link #parseDeclaredQuery} to parse a copy of the sub-query from. The caller adds the
     * lexer to {@link #idleViewLexers} when its parse returns, however it ends.
     * <p>
     * A lexer cannot go back to its pool when the parse returns: the tokens of the model it parsed
     * are windows over the lexer's text, and the pool sets the lexer to other text for whoever
     * takes it next. The lexer can read the same text again, though, and the tokens it has handed
     * out stay as they are. So a parse takes a lexer that an earlier parse of the same text has
     * finished with, and only a parse that finds none, because every lexer set to that text is
     * still reading, takes one from the pool. A lexer that is reading is not on the list, so a
     * view expanded inside its own body, or a copy parsed inside another, never takes the lexer
     * of the parse around it.
     * <p>
     * A statement then holds, for each text it parses from, as many lexers as it has parses of
     * that text nested in one another, however many times it reads a view or a declared
     * sub-query: one for the body of a view that is not expanded inside itself, and one for each
     * level of copies nested in one another. A lexer for every expansion and every copy would make
     * the lexers a statement holds grow with the number of its reads, which doubles with every
     * level of sub-queries that read one another twice, and the pool never shrinks: it lives as
     * long as the compiler does. The copies still parse query models of their own, so
     * {@link #parseDeclaredQuery} also bounds how many a statement parses.
     */
    private GenericLexer borrowViewLexer(CharSequence source, int position) {
        GenericLexer lexer = null;
        for (int i = idleViewLexers.size() - 1; i > -1; i--) {
            // The same text is the same object: the statement's text, or the body of a view, which
            // every expansion of that view reads from the one definition the statement recorded.
            // Equal text in another object takes a lexer of its own, which costs nothing else.
            if (idleViewLexers.getQuick(i).getContent() == source) {
                lexer = idleViewLexers.getQuick(i);
                idleViewLexers.remove(i);
                // drop the tokens the earlier parse read past its end and put back
                while (lexer.hasUnparsed()) {
                    lexer.next();
                }
                break;
            }
        }
        if (lexer == null) {
            // set to this text until clear(), so it outlives the models parsed with it
            lexer = viewLexers.next();
            lexer.of(source);
        }
        // also drops the token an earlier parse read ahead of its last one
        lexer.backTo(position, null);
        return lexer;
    }

    /**
     * Refuses to parse more of the statement once its parse has taken more from the compiler's
     * pools and character store than its budget allows. The budget has four parts, each a base
     * plus an allowance for every character of the text the statement parses once, its own text,
     * the variables a client declared for it outside that text and the body of every view it
     * expands:
     * <ul>
     *     <li>query models: {@link #MAX_QUERY_MODELS}, plus {@link #MAX_QUERY_MODELS_PER_CHAR};</li>
     *     <li>expression nodes: {@link #MAX_EXPRESSION_NODES}, plus
     *     {@link #MAX_EXPRESSION_NODES_PER_CHAR};</li>
     *     <li>query columns: {@link #MAX_QUERY_COLUMNS}, plus
     *     {@link #MAX_QUERY_COLUMNS_PER_CHAR};</li>
     *     <li>characters written to the character store: {@link #MAX_STORED_CHARS}, plus
     *     {@link #MAX_STORED_CHARS_PER_CHAR}.</li>
     * </ul>
     * <p>
     * Text parsed once takes models, nodes and columns in proportion to its length. A reference to
     * a CTE after the one that takes the definition's model, every expansion of a view and every
     * read of a declared sub-query after the first parse such text again, with everything it reads,
     * so definitions that read one another more than once multiply what the parse takes: CTEs,
     * views or declared sub-queries that read the one before them twice double it with every
     * level, and reads of the three kinds inside one another multiply it as well. A copy takes as
     * many nodes and columns as its text holds, but often only one or two models, so a short
     * statement that copies a dense text many times takes far more nodes than models.
     * <p>
     * A reference to a declared variable takes a copy of the variable's value, not of its own few
     * characters. A column without an alias writes its alias to the character store: the whole
     * expression with expression aliases, and a copy of the column's token for each repeated name
     * without them. So the copied columns that read a long declared literal write that literal to
     * the store again, column by column, and a copied text can write far more characters than it
     * holds.
     * <p>
     * Every re-parse, expansion and copy checks all four parts before it starts. So the parse takes
     * at most its budget, plus what the texts the parser is reading at that moment take when parsed
     * once.
     * There, a reference to a declared variable copies the whole value:
     * {@link #MAX_DECLARED_VARIABLE_NODES} caps the nodes of those copies, but nothing caps the
     * characters the aliases of the copies write before the next check, and they grow with the
     * number of references times the length of the value. A statement that never reaches a check,
     * one that reads no CTE and no declared sub-query more than once, and no view, has only that
     * cap.
     * <p>
     * The budget bounds the parse, not the memory the compiler keeps. The optimiser and the code
     * generator take more from the same pools and the same store once the parse is done, several
     * times the models the parse took for a statement that reads views or CTEs many times, and
     * the pools and the store keep their capacity while the compiler lives.
     * <p>
     * The error names the first part the parse has spent, models before nodes before columns
     * before characters. It points at the reference that would parse the text again, or, for a
     * copy of a declared sub-query, at the sub-query itself, see {@link #parseDeclaredQuery}.
     * Inside the body of a view, where a position means nothing in the statement's text, it points
     * at the statement's read of the outermost view the parser is expanding instead.
     *
     * @param referencePosition the reference that would parse the text again, or the declared
     *                          sub-query a copy would parse
     */
    private void checkParseBudget(int referencePosition) throws SqlException {
        final long textLength = (long) statementTextLength + viewTextLength;
        final int models = queryModelPool.getPos();
        final long maxModels = MAX_QUERY_MODELS + MAX_QUERY_MODELS_PER_CHAR * textLength;
        final int nodes = expressionNodePool.getPos();
        final long maxNodes = MAX_EXPRESSION_NODES + MAX_EXPRESSION_NODES_PER_CHAR * textLength;
        final int columns = queryColumnPool.getPos();
        final long maxColumns = MAX_QUERY_COLUMNS + MAX_QUERY_COLUMNS_PER_CHAR * textLength;
        final int chars = characterStore.length();
        final long maxChars = MAX_STORED_CHARS + MAX_STORED_CHARS_PER_CHAR * textLength;
        if (models > maxModels || nodes > maxNodes || columns > maxColumns || chars > maxChars) {
            final SqlException e = SqlException.$(viewExpansionDepth > 0 ? viewReferencePosition : referencePosition, "statement is too complex to parse [");
            if (models > maxModels) {
                e.put("models=").put(models).put(", max=").put(maxModels);
            } else if (nodes > maxNodes) {
                e.put("nodes=").put(nodes).put(", max=").put(maxNodes);
            } else if (columns > maxColumns) {
                e.put("columns=").put(columns).put(", max=").put(maxColumns);
            } else {
                e.put("chars=").put(chars).put(", max=").put(maxChars);
            }
            throw e.put(']');
        }
    }

    private void clearRecordedViews() {
        recordedViews.clear();
        recordedViewAudits.clear();
        viewAuditTrace.clear();
        viewAuditWithModels.clear();
        viewAuditWithReads.clear();
        pivotSubQueryModelsInAuditedView.clear();
        viewAuditModelPool.clear();
        viewsBeingCompiled.clear();
        parkedViewsBeingCompiled.clear();
        expiringTablesBeingExpanded.clear();
        auditedViewDepth = 0;
        viewExpansionDepth = 0;
        viewReadDecls.clear();
        viewReadFrameLo = 0;
        viewReadOverrides.clear();
        viewReadOverridingDecls.clear();
        viewReferencePosition = 0;
        viewTextLength = 0;
        deferredViewReadFrameLo = 0;
        isDeferredViewReadOverridden = false;
    }

    /**
     * Expands an audited view and records the read, after dropping the reads made inside its body
     * that its own row covers.
     * <p>
     * The principal asked for this view; the views it is built from are how it is built. So an
     * audited view read inside the body records no row of its own when this view's row covers it:
     * every parameter the inner view declares {@code OVERRIDABLE AUDITED} is one this view declares
     * {@code AUDITED}. Those are the parameters a caller can set, and an override passes into the
     * inner view through this one, so a read the row does not cover keeps its own row, and the
     * value the caller chose stays in the trail. Parameters that are {@code AUDITED} but not
     * {@code OVERRIDABLE} do not count: a caller cannot set them, and this view could not re-declare
     * them if it wanted to.
     * <p>
     * Only the outermost audited view shadows. Every read inside it, however deep and through
     * whatever views that are not audited, is checked against that view, whose row is always
     * recorded. A view that is not audited never shadows, or wrapping an audited view in a plain
     * one would erase its trail. The outcome follows from the view definitions alone, so a query
     * text always records the same set of reads, whatever it binds.
     */
    private IQueryModel compileAuditedViewQuery(
            TableToken viewToken,
            ViewDefinition viewDefinition,
            int viewPosition,
            LowerCaseCharSequenceObjHashMap<ExpressionNode> decls
    ) throws SqlException {
        final boolean isOutermost = auditedViewDepth == 0;
        // Everything recorded from here until the body's parse returns was read inside this view.
        final int firstInnerAudit = recordedViewAudits.size();
        final int firstInnerPivotSubQuery = pivotSubQueryModelsInAuditedView.size();
        auditedViewDepth++;
        final IQueryModel viewModel;
        try {
            viewModel = compileViewQuery(viewDefinition, viewPosition, decls);
        } finally {
            auditedViewDepth--;
        }
        if (isOutermost) {
            shadowCoveredViewAudits(firstInnerAudit, viewModel.getAuditedDecls());
        }
        recordViewAudit(viewToken, viewModel);
        recordViewAuditOnPivotSubQueries(firstInnerPivotSubQuery, isOutermost);
        return viewModel;
    }

    /**
     * Expands a reference to a view: parses the body the statement recorded for the view, as the
     * nested model of {@code model}.
     * <p>
     * Every reference expands the body anew, and the expansion expands every view the body reads.
     * So views that read the one before them twice double the query models with every level: a
     * 22-character statement reading a nine-level chain ran out of a 1.5 GB heap. The first
     * expansion of a view adds the length of its body to the text the statement's parse budget
     * grows with, and every expansion first checks that budget, see {@link #checkParseBudget}.
     * <p>
     * Every expansion numbers the generated names of the body's unaliased constants from a
     * {@link #digit} of 1, as CREATE VIEW does when it parses the body as a statement of its own.
     * So every read of the view exposes the names its metadata lists, wherever the statement reads
     * it. The expansion then moves the digit it found on as far as the body's parse moved the
     * digit from 1, so the reader's own later constants keep the names they get when the
     * statement reads the view first, and a text that reads the view names its own columns the
     * same on every parse: the body of a CTE that a later reference parses again, or a declared
     * sub-query that a later read copies, see {@link #parseWith} and {@link #parseDeclaredQuery}.
     */
    private void compileViewQuery(IQueryModel model, TableToken viewToken, int viewPosition) throws SqlException {
        if (isParsingOwnExpiryPredicateText()) {
            throw expiryPredicateForeignRead(viewPosition);
        }
        final CharSequence viewName = viewToken.getTableName();

        // Detect cycle: if we're already compiling this view, it's a circular reference
        for (int i = 0, n = viewsBeingCompiled.size(); i < n; i++) {
            if (Chars.equalsIgnoreCase(viewsBeingCompiled.getQuick(i), viewName)) {
                throw SqlException.$(viewPosition, "circular view reference detected: ").put(viewName);
            }
        }

        // Check if we already have this view definition (ensures consistent snapshot during compilation)
        ViewDefinition viewDefinition = recordedViews.get(viewName);
        if (viewDefinition == null) {
            viewDefinition = cairoEngine.getViewGraph().getViewDefinition(viewToken);
            if (viewDefinition == null) {
                throw SqlException.viewDoesNotExist(viewPosition, viewName);
            }
            recordedViews.put(viewName, viewDefinition);
            viewTextLength += viewDefinition.getViewSql().length();
        }
        checkParseBudget(viewPosition);

        // The body names its columns as CREATE VIEW named them, whatever the reader parsed before.
        final int readDigit = digit;
        digit = 1;

        // Track that we're compiling this view
        viewsBeingCompiled.add(viewName);
        // The values of the declarations in effect where the view is read reach its body, see compileViewQuery() below.
        viewReadDecls.add(model.getDecls());
        viewReadOverrides.add(false);
        if (viewExpansionDepth++ == 0) {
            viewReferencePosition = viewPosition;
        }
        try {
            final IQueryModel viewModel = viewDefinition.isAudited()
                    ? compileAuditedViewQuery(viewToken, viewDefinition, viewPosition, model.getDecls())
                    : compileViewQuery(viewDefinition, viewPosition, model.getDecls());
            viewModel.copyDeclsFrom(model, false);
            model.setNestedModel(viewModel);
            model.setNestedModelIsSubQuery(true);
            if (model.getAlias() == null) {
                model.setAlias(literal(viewName, viewPosition));
            }
        } finally {
            // the body's parse moved the digit from 1 to where it is now
            digit = readDigit + digit - 1;
            viewExpansionDepth--;
            viewReadDecls.popLast();
            viewReadOverrides.setPos(viewReadOverrides.size() - 1);
            viewsBeingCompiled.popLast();
        }
    }

    private IQueryModel compileViewQuery(
            ViewDefinition viewDefinition,
            int viewPosition,
            LowerCaseCharSequenceObjHashMap<ExpressionNode> decls
    ) throws SqlException {
        final GenericLexer viewLexer = borrowViewLexer(viewDefinition.getViewSql(), 0);
        final IQueryModel viewModel;
        try {
            viewModel = parseAsSubQuery(viewLexer, null, false, viewSqlParserCallback, decls, true, true);
        } finally {
            idleViewLexers.add(viewLexer);
        }
        // The views the body reads were expanded with it, and the body has read the values it takes from the
        // declarations in effect where each view the parser is expanding is read, see flagDeclaredValueRead(). Every
        // branch of a set operation takes the value of a variable its own DECLARE block marks OVERRIDABLE, see
        // parseDml(), so the variables of every branch count, not only those of the first.
        for (IQueryModel branch = viewModel; branch != null; branch = branch.getUnionModel()) {
            flagOverridableVariablesSet(branch.getOverridableDecls());
        }
        // The scans of a view the body reads in its FROM clause read through the outermost such view, see
        // setViewNameExpr(), whose flag counts the values that reach any of them, see flagViewReads(). So do those of a
        // view a sub-query of an expression of the body reads, other than the sub-query of a PIVOT IN list, see
        // SqlOptimiser.optimiseExpressionModels(). A view a sub-query of an expression of the statement, or of such a
        // PIVOT IN list, reads keeps its own name and flag, which count the values that reach it or a view it reads.
        final boolean isReadOverridden = viewReadOverrides.getLast();
        final ExpressionNode viewExpr = literal(viewDefinition.getViewToken().getTableName(), viewPosition);
        // the definition the model is expanded from, whose dependencies the view's authority covers,
        // see TableUtils.getTableFunctionView()
        viewExpr.tableFunctionView = new SqlExecutionContext.TableFunctionView(viewDefinition, isReadOverridden);
        viewModel.setOriginatingViewNameExpr(viewExpr);
        viewModel.setViewNameExpr(viewExpr);
        return viewModel;
    }

    /**
     * Rewrites a table reference that carries an EXPIRE ROWS policy into a nested
     * {@code SELECT * FROM "t" WHERE <keep-filter>} sub-query, so expired rows become invisible to
     * all reads. Mirrors {@link #compileViewQuery(IQueryModel, TableToken, int)} and the
     * expiring-view draft's expandExpiringView. The caller MUST have already added {@code tableName}
     * to {@link #expiringTablesBeingExpanded} so the synthetic inner {@code FROM "t"} resolves as a
     * plain table rather than re-expanding (infinite recursion).
     * <p>
     * Every synthetic sub-query here parses with no declarations in scope. The keep-filter is enforcement
     * text that DDL validated on its own terms, so the declarations a read happens to carry must stay out
     * of it: column names may legally start with {@code '@'}, and a declared name matching one substitutes
     * a reader-supplied expression into the filter. Under a policy such as {@code ts < @c} the filter would
     * then compare against whatever the query declared instead of against the column, and the read would
     * hand itself expired rows. Declarations still reach everything the caller wrote around the reference,
     * which keeps {@code DECLARE @x := 5 SELECT * FROM mv WHERE v > @x} working: the caller's own model
     * holds them.
     */
    private void expandExpiringTable(
            IQueryModel model,
            CharSequence tableName,
            String predicate,
            CharSequence designatedTimestampColumn,
            int position,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        // Captured before any nested parse: sub-query parsing recurses back into table resolution, which
        // overwrites the lookup fields when it meets another policied table.
        final CairoTable policyTable = expiryPolicyTable;
        if (RowExpiryUtil.isKeepLatest(predicate)) {
            // Relative "KEEP LATEST" retention (passthrough mat views): hide all but the latest row per key
            // by rewriting the reference into "SELECT * FROM "t" LATEST ON "<ts>" PARTITION BY <cols>". The
            // PARTITION BY list is stored as raw text (quoting preserved); the timestamp is always the
            // table's designated timestamp. LATEST ON cannot share a query level with WHERE, so isolating it
            // in this inner sub-query is exactly right: any outer predicate filters the already-latest rows.
            final CharSequence keys = RowExpiryUtil.keepLatestKeys(predicate);
            final String latestSql = "SELECT * FROM " + RowExpiryUtil.quoteIdentifier(tableName) + " LATEST ON "
                    + RowExpiryUtil.quoteIdentifier(designatedTimestampColumn) + " PARTITION BY " + keys;
            final GenericLexer latestLexer = viewLexers.next();
            latestLexer.of(latestSql);
            final IQueryModel latestSubQuery = parseAsSubQuery(latestLexer, null, false, sqlParserCallback, null, true);
            model.setNestedModel(latestSubQuery);
            model.setNestedModelIsSubQuery(true);
            if (model.getAlias() == null) {
                model.setAlias(literal(tableName, position));
            }
            return;
        }

        if (RowExpiryUtil.isKeepBy(predicate) || RowExpiryUtil.isWindow(predicate)) {
            // Window-based retention (keep-max/min, top-N, or an explicit window WHEN). The keep-filter
            // references a window function, illegal in a plain WHERE, so compute it as a boolean column in an
            // inner projection over the WHOLE view and filter on it in the outer query. Base columns are
            // enumerated so the synthetic keep column never leaks through the caller's SELECT *.
            //
            // The inner "SELECT *, CASE ..." projection drops the designated-timestamp property (the extra
            // synthetic column makes it a general projection, not a passthrough), so re-assert it with a
            // timestamp("<ts>") clause on the sub-query -- otherwise a downstream timestamp-requiring operator
            // over a window-policied view (ASOF/LT/SPLICE JOIN) fails to compile with "TIMESTAMP column is
            // required but not provided". The scalar and KEEP LATEST rewrites keep the designation naturally
            // (SELECT * / LATEST ON), so only this branch needs it.
            final String windowPredicate = RowExpiryUtil.windowPredicate(predicate, designatedTimestampColumn);
            // The cache-miss path (policyTable == null, the brief pre-hydration window) derives the quoted
            // column CSV from authoritative metadata.
            final String columnsCsv = policyTable != null ? buildQuotedColumnList(policyTable) : buildQuotedColumnList(tableName);
            final String windowSql = "SELECT " + columnsCsv + " FROM (SELECT *, CASE WHEN ("
                    + windowPredicate + ") THEN false ELSE true END " + RowExpiryUtil.KEEP_COLUMN + " FROM "
                    + RowExpiryUtil.quoteIdentifier(tableName) + ") timestamp("
                    + RowExpiryUtil.quoteIdentifier(designatedTimestampColumn) + ") WHERE " + RowExpiryUtil.KEEP_COLUMN;
            final GenericLexer windowLexer = viewLexers.next();
            windowLexer.of(windowSql);
            final IQueryModel windowSubQuery = parseAsSubQuery(windowLexer, null, false, sqlParserCallback, null, true);
            markExpiryWindowBarrier(windowSubQuery);
            model.setExpiryWindowBarrier(true);
            model.getExpiryWindowPartitionBy().addAll(windowSubQuery.getExpiryWindowPartitionBy());
            model.setNestedModel(windowSubQuery);
            model.setNestedModelIsSubQuery(true);
            if (model.getAlias() == null) {
                model.setAlias(literal(tableName, position));
            }
            return;
        }

        // Quote the table name so names that need quoting (or look like keywords) parse correctly. The
        // reference becomes "SELECT * FROM "t" WHERE <keep-filter>" so only rows that have NOT expired are
        // visible. The keep-filter is parsed inline (so the sub-query model processes it like any WHERE);
        // see keepFilterWhereText for the NULL-operand and partition-pruning details.
        // The flip verdict is a pure function of (predicate, designated timestamp): the probe parse and the
        // filter parse both run with no declarations in scope, so no query can steer it.
        final boolean flip = isTimestampFlippablePredicate(predicate, designatedTimestampColumn, sqlParserCallback);
        final String syntheticSql = "SELECT * FROM " + RowExpiryUtil.quoteIdentifier(tableName) + " WHERE "
                + keepFilterWhereText(predicate);

        final GenericLexer subLexer = viewLexers.next();
        subLexer.of(syntheticSql);

        final IQueryModel subQuery = parseAsSubQuery(subLexer, null, false, sqlParserCallback, null, true);
        if (!flip) {
            markExpiryKeepFilter(subQuery);
        }
        // Mark the physical read, not a projection that the optimiser may collapse. This provenance
        // scopes LATEST ON hoisting to scalar-expiry expansion, including flippable timestamp policies.
        // isExpiryKeepFilter cannot serve this purpose: it deliberately excludes those policies.
        for (IQueryModel m = subQuery; m != null; m = m.getNestedModel()) {
            if (m.getTableNameExpr() != null) {
                m.setScalarExpiryRead(true);
                break;
            }
        }
        model.setNestedModel(subQuery);
        model.setNestedModelIsSubQuery(true);
        if (model.getAlias() == null) {
            model.setAlias(literal(tableName, position));
        }
    }

    /**
     * Marks the query blocks of the keep-filter sub-query, i.e. the {@code SELECT * FROM "t" WHERE NOT (...)}
     * just parsed, so that {@code SqlOptimiser.optimiseBooleanNot} leaves their WHERE as written. The NOT
     * has to survive to keep the rows whose predicate is not TRUE; see {@link #keepFilterWhereText}.
     * <p>
     * Every block in the chain is marked rather than only the one holding the WHERE today, so that a
     * rewrite moving the filter between these blocks cannot quietly expose it to the inversion. All of them
     * are the parser's own, and the caller's predicates only reach them at {@code moveWhereInsideSubQueries},
     * which runs long after {@code optimiseBooleanNot} - so a NOT the caller wrote is still inverted.
     * <p>
     * The flip form is never marked: turning its {@code NOT (ts < T)} into a bare {@code ts >= T} is what
     * lets {@code WhereClauseParser} read a timestamp interval out of it and skip whole partitions.
     */
    private static void markExpiryKeepFilter(IQueryModel model) {
        for (IQueryModel m = model; m != null; m = m.getNestedModel()) {
            m.setExpiryKeepFilter(true);
        }
    }

    private void markExpiryWindowBarrier(IQueryModel model) {
        tempExprNodes.clear();
        collectExpiryWindowExpressions(model);
        model.setExpiryWindowBarrier(true);
        if (tempExprNodes.size() == 0) {
            return;
        }

        final ObjList<ExpressionNode> semanticKeys = model.getExpiryWindowPartitionBy();
        final ObjList<ExpressionNode> firstKeys = tempExprNodes.getQuick(0).windowExpression.getPartitionBy();
        semanticKeys.addAll(firstKeys);
        for (int i = 1, n = tempExprNodes.size(); i < n && semanticKeys.size() > 0; i++) {
            final ObjList<ExpressionNode> keys = tempExprNodes.getQuick(i).windowExpression.getPartitionBy();
            if (!sameSemanticKeys(semanticKeys, keys)) {
                // A raw policy may contain windows over different partitions. No predicate can cross that
                // barrier unless it preserves every window, so leave the semantic key set empty.
                semanticKeys.clear();
            }
        }
    }

    private void collectExpiryWindowExpressions(IQueryModel model) {
        if (model == null) {
            return;
        }
        final ObjList<QueryColumn> columns = model.getBottomUpColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            collectExpiryWindowExpressions(columns.getQuick(i).getAst());
        }
        collectExpiryWindowExpressions(model.getNestedModel());
        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            collectExpiryWindowExpressions(joinModels.getQuick(i));
        }
        collectExpiryWindowExpressions(model.getUnionModel());
    }

    private void collectExpiryWindowExpressions(ExpressionNode node) {
        sqlNodeStack.clear();
        while (!sqlNodeStack.isEmpty() || node != null) {
            if (node != null) {
                if (node.windowExpression != null) {
                    tempExprNodes.add(node);
                }
                for (int i = 0, n = node.args.size(); i < n; i++) {
                    sqlNodeStack.add(node.args.getQuick(i));
                }
                if (node.rhs != null) {
                    sqlNodeStack.push(node.rhs);
                }
                node = node.lhs;
            } else {
                node = sqlNodeStack.poll();
            }
        }
    }

    private static boolean sameSemanticKeys(ObjList<ExpressionNode> a, ObjList<ExpressionNode> b) {
        if (a.size() != b.size()) {
            return false;
        }
        for (int i = 0, n = a.size(); i < n; i++) {
            if (!ExpressionNode.compareNodesExact(a.getQuick(i), b.getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Builds the quoted, comma-separated column list of the given cached table, for the window
     * read-filter's outer projection (so the synthetic {@link RowExpiryUtil#KEEP_COLUMN} is not exposed
     * through SELECT *).
     */
    private static String buildQuotedColumnList(CairoTable table) {
        final StringSink sink = new StringSink();
        final ObjList<CharSequence> names = table.getColumnNames();
        for (int i = 0, n = names.size(); i < n; i++) {
            if (i > 0) {
                sink.putAscii(',');
            }
            sink.put(RowExpiryUtil.quoteIdentifier(names.getQuick(i)));
        }
        return sink.toString();
    }

    /**
     * Name-based variant of {@link #buildQuotedColumnList(CairoTable)}: reads from the in-memory metadata
     * cache, falling back to the authoritative table metadata on a cache miss -- exactly as
     * {@link #lookupExpiryPredicate} does. The two MUST agree: the read path reaches this only after
     * {@code lookupExpiryPredicate} returned a (window/keep-by) predicate, which itself uses the fallback,
     * so during the brief startup window before the cache hydrates the predicate is non-null while the
     * cache has no entry; without the same fallback here the column list would be empty and the rewrite
     * would emit {@code SELECT  FROM (...)} and fail every read of the view until hydration caught up.
     */
    private String buildQuotedColumnList(CharSequence tableName) {
        final StringSink sink = new StringSink();
        final TableToken tt = cairoEngine.getTableTokenIfExists(tableName);
        if (tt == null) {
            return sink.toString();
        }
        try (MetadataCacheReader metadataRO = cairoEngine.getMetadataCache().readLock()) {
            final CairoTable table = metadataRO.getTable(tt);
            if (table != null) {
                return buildQuotedColumnList(table);
            }
        }
        // Cache miss (brief startup window before MetadataCache hydration): fall back to the authoritative
        // table metadata so the column list matches the predicate that lookupExpiryPredicate already resolved.
        try (TableMetadata metadata = cairoEngine.getTableMetadata(tt)) {
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                if (i > 0) {
                    sink.putAscii(',');
                }
                sink.put(RowExpiryUtil.quoteIdentifier(metadata.getColumnName(i)));
            }
        } catch (CairoException ignore) {
            // Table concurrently dropped/renamed: getTableMetadata throws on open (before the loop), so the
            // sink is empty; return that empty list and the caller's read fails closed rather than exposing
            // rows (same posture as lookupExpiryPredicate treating this as "no policy").
        }
        return sink.toString();
    }

    /**
     * Returns the inverse of an ordering-comparison operator ({@code <}->{@code >=}, {@code <=}->{@code >},
     * {@code >}->{@code <=}, {@code >=}->{@code <}), so {@code NOT(a <op> b)} can be rewritten as the bare
     * {@code a <inverse> b} that {@link WhereClauseParser} can prune partitions on. Returns null for any
     * other operator (the caller then keeps the {@code NOT(...)} wrap, which is always correct).
     */
    private static CharSequence invertOrderingOperator(CharSequence op) {
        if (Chars.equals(op, '<')) {
            return ">=";
        }
        if (Chars.equals(op, "<=")) {
            return ">";
        }
        if (Chars.equals(op, '>')) {
            return "<=";
        }
        if (Chars.equals(op, ">=")) {
            return "<";
        }
        return null;
    }

    /**
     * Returns the keep-filter WHERE-clause text for an EXPIRE ROWS predicate — the rows that have NOT
     * expired. A row expires only when the predicate is TRUE, so the keep-filter keeps every row whose
     * predicate result is anything else. The text is {@code NOT (predicate)} either way; what the caller
     * varies is whether it marks the query block, which decides what
     * {@code SqlOptimiser.optimiseBooleanNot} is allowed to do with that {@code NOT}:
     * <ul>
     *     <li>{@code flip} (a designated-timestamp ordering comparison, see
     *     {@link #isTimestampFlippablePredicate}): the block is left unmarked, so the optimiser turns the
     *     {@code NOT} into the inverted bare comparison (e.g. {@code NOT(ts < now())} -> {@code ts >= now()}),
     *     which is what lets {@link WhereClauseParser} extract a timestamp interval and prune partitions.
     *     Safe because the timestamp is never NULL.</li>
     *     <li>otherwise: {@code markExpiryKeepFilter} marks the block and the optimiser leaves the
     *     {@code NOT} alone, which keeps the not-TRUE rows of EVERY predicate shape. Letting the rewrite
     *     run would be unsafe: it turns {@code NOT(a < b)} into the inverted bare comparison {@code a >= b},
     *     and a comparison and its inversion BOTH evaluate to false on a NULL/NaN operand, so the inverted
     *     filter drops rows the policy must keep ({@code NOT(v < 2.0)} would become {@code v >= 2.0}, which
     *     hides NULL rows). {@code (predicate) IS NOT TRUE} is unreliable for composite booleans such as
     *     {@code IN}, and a {@code CASE} wrap, while correct, is not JIT-serializable, so it would cost the
     *     caller's own filter its machine-code compilation as well.</li>
     * </ul>
     * <p>
     * What happens to a row whose predicate operand is NULL follows QuestDB's two-valued comparison
     * semantics, which the keep-filter reports rather than overrides: a comparison against NULL is FALSE,
     * so {@code v < 2.0} keeps a row whose {@code v} is NULL, while a predicate that is TRUE on a NULL
     * operand expires it. {@code NOT (v >= 2.0)} is such a predicate ({@code NULL >= 2.0} is FALSE, so the
     * {@code NOT} is TRUE), and so are {@code v != 2.0} and {@code v IS NULL}. {@code v < 2.0} and
     * {@code NOT (v >= 2.0)} therefore express DIFFERENT policies for NULL rows although they read as the
     * same rule, and the expired NULL rows are physically deleted by the cleanup sweep, which keeps the same
     * rows through a {@code CASE} wrap of its own ({@link RowExpiryUtil#buildRowExpiryKeepFilter} explains
     * why the sweep spells it differently). {@code MatViewExpireRowsTest.testExpireScalarNullRowsFollowPredicateTruthValue}
     * pins this across the spellings.
     */
    private static String keepFilterWhereText(String predicate) {
        return "NOT (" + predicate.trim() + ")";
    }

    /**
     * Whether the predicate is a designated-timestamp ordering comparison whose other operand references
     * no column — i.e. the {@code ts < now()} shape, for which {@code NOT(predicate)} can be safely flipped
     * to a bare comparison for partition pruning. Parses the predicate purely to inspect it (the node is
     * discarded). Returns false for everything else, which leaves the {@code NOT} un-inverted - always
     * correct, just unable to prune.
     * <p>
     * The other operand must be provably non-NULL ({@link #isNullSafeOrderingFlip}), and it must also be a
     * bound that {@link WhereClauseParser} can turn into a timestamp ({@link #isTimestampIntervalBound}),
     * because the flipped comparison goes to it for interval extraction.
     * <p>
     * The probe parses with no declarations in scope, the same way the keep-filter itself does (see
     * {@link #expandExpiringTable}), so it inspects exactly the tree the filter will carry. That is what
     * the premise {@link #isOperandProvablyNonNull} rests on for arithmetic: the expression it judges is
     * the DDL-validated one, whose constant threshold
     * {@code SqlCompilerImpl.rejectUnusableConstantExpiryThreshold} has already evaluated and proven non-NULL.
     */
    private boolean isTimestampFlippablePredicate(
            String predicate,
            CharSequence designatedTimestampColumn,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        if (designatedTimestampColumn == null) {
            return false;
        }
        final GenericLexer probeLexer = viewLexers.next();
        probeLexer.of(predicate);
        final ExpressionNode pred = expr(probeLexer, (IQueryModel) null, sqlParserCallback, null);
        return pred != null && pred.type == ExpressionNode.OPERATION && pred.paramCount == 2
                && invertOrderingOperator(pred.token) != null
                && isNullSafeOrderingFlip(pred.lhs, pred.rhs, designatedTimestampColumn)
                && isTimestampIntervalBound(isDesignatedTimestamp(pred.lhs, designatedTimestampColumn) ? pred.rhs : pred.lhs);
    }

    /**
     * Whether {@code NOT(a <op> b)} can be safely rewritten to the flipped bare comparison {@code a <inv> b}.
     * QuestDB comparisons are two-valued: a NULL operand makes BOTH {@code a < b} and {@code a >= b} false, so
     * {@code NOT(a < b)} (which is true when an operand is NULL) is NOT equivalent to {@code a >= b} (false)
     * unless both operands are guaranteed non-null. The flip is therefore allowed only when one operand is the
     * designated timestamp column (never NULL) and the other is <i>provably</i> non-NULL per
     * {@link #isOperandProvablyNonNull} (a non-null literal, a wall-clock function such as now(), or one of a
     * few timestamp functions applied to non-null operands) — exactly the {@code ts < now()} shape the
     * partition-pruning optimisation targets. Every other shape (including a column-free but possibly-NULL
     * constant like {@code cast(null as timestamp)}) keeps the un-inverted {@code NOT}, which is always
     * correct (it just does not prune). Without this guard, a policy like {@code EXPIRE ROWS WHEN v < 2.0} on
     * a nullable column would hide (and the cleanup job would delete) rows whose {@code v} is NULL even though
     * they never expired.
     */
    private static boolean isNullSafeOrderingFlip(ExpressionNode a, ExpressionNode b, CharSequence designatedTimestampColumn) {
        if (a == null || b == null || designatedTimestampColumn == null) {
            return false;
        }
        return (isDesignatedTimestamp(a, designatedTimestampColumn) && isOperandProvablyNonNull(b))
                || (isDesignatedTimestamp(b, designatedTimestampColumn) && isOperandProvablyNonNull(a));
    }

    private static boolean isDesignatedTimestamp(ExpressionNode node, CharSequence designatedTimestampColumn) {
        // Case-sensitive exact match against the actual column name: a non-match merely skips the flip
        // (keeps the always-correct NOT(...)), so being strict here can only cost a pruning opportunity.
        return node.type == ExpressionNode.LITERAL && Chars.equals(node.token, designatedTimestampColumn);
    }

    /**
     * Conservative "this expression can never evaluate to NULL" test, gating the null-unsafe timestamp flip
     * (see {@link #isNullSafeOrderingFlip}). Only an allowlist is treated as provably non-null: a non-null
     * constant literal; the nullary clock functions ({@link SqlKeywords#isClockFunctionKeyword}); and the
     * timestamp functions {@link #isNullPreservingTimestampExpr} lists ({@code dateadd}, {@code date_trunc},
     * {@code timestamp_floor}, {@code to_timezone}, {@code to_utc}) applied to provably-non-null operands;
     * and constant arithmetic ({@link #isConstantArithmetic}). Everything else — a column (LITERAL), bind
     * variable, the NULL literal, {@code cast(...)}, {@code to_timestamp(...)}, arithmetic with a clock or
     * column under it, or any unknown function — counts as possibly-NULL, so the flip falls back to the
     * always-correct un-inverted {@code NOT}. Being conservative here costs a partition-pruning opportunity,
     * never correctness. Note that "references no column" is not enough on its own: a column-free constant
     * such as {@code cast(null as timestamp)} is still NULL, and flipping {@code NOT(ts < NULL)} to
     * {@code ts >= NULL} would wrongly hide every row.
     */
    private static boolean isOperandProvablyNonNull(ExpressionNode node) {
        if (node == null) {
            return false;
        }
        if (node.type == ExpressionNode.CONSTANT) {
            // NaN is how QuestDB spells a NULL DOUBLE/FLOAT, so it is a NULL constant even though it is
            // not the "null" keyword. Every policy that could reach here with a NaN is already rejected
            // at DDL time by rejectUnusableConstantExpiryThreshold; refusing it here as well keeps this
            // method correct on its own terms instead of relying on that shield.
            return !SqlKeywords.isNullKeyword(node.token) && !SqlKeywords.isNanKeyword(node.token);
        }
        if (node.type == ExpressionNode.FUNCTION || node.type == ExpressionNode.OPERATION) {
            if (SqlKeywords.isClockFunctionKeyword(node.token)) {
                return true;
            }
            if (isArithmeticOperator(node.token)) {
                // Arithmetic can overflow onto the NULL sentinel, so it is trusted only as a compile-time
                // constant, which SqlCompilerImpl.rejectUnusableConstantExpiryThreshold has already evaluated
                // and proven non-NULL at DDL time. A clock under the operator makes the subtree a runtime
                // constant, which that check cannot answer for, so it stays possibly-NULL here. The DDL
                // premise covers every tree that reaches this point: the probe parse carries no
                // declarations, so this is the stored predicate, and the check spans all four orientations
                // the flip accepts.
                return isConstantArithmetic(node);
            }
            if (!isNullPreservingTimestampExpr(node.token)) {
                return false;
            }
            // null-preserving: non-null iff every operand is non-null (and there is at least one operand).
            boolean hasOperand = false;
            if (node.lhs != null) {
                if (!isOperandProvablyNonNull(node.lhs)) {
                    return false;
                }
                hasOperand = true;
            }
            if (node.rhs != null) {
                if (!isOperandProvablyNonNull(node.rhs)) {
                    return false;
                }
                hasOperand = true;
            }
            for (int i = 0, n = node.args.size(); i < n; i++) {
                if (!isOperandProvablyNonNull(node.args.getQuick(i))) {
                    return false;
                }
                hasOperand = true;
            }
            return hasOperand;
        }
        return false;
    }

    /**
     * Whether the token names a timestamp function that returns NULL only when one of its operands is NULL.
     * The caller uses this to decide that the whole subtree is non-null when all of its operands are.
     * <p>
     * The arithmetic operators {@code +}, {@code -} and {@code *} are not on the list, even though they do
     * return NULL for a NULL operand. QuestDB stores a NULL TIMESTAMP or LONG as the value
     * {@link io.questdb.std.Numbers#LONG_NULL} ({@code Long.MIN_VALUE}), and Java integer arithmetic wraps
     * around on overflow without reporting it, so two non-null operands can add up to a NULL:
     * {@code 4611686018427387904 * 2} wraps to exactly {@code Long.MIN_VALUE}. INT arithmetic overflows onto
     * {@link io.questdb.std.Numbers#INT_NULL} three orders of magnitude sooner, at {@code 2147483647 + 1}.
     * <p>
     * If such a subtree counted as non-null, the flip would turn {@code NOT(ts < X)} into {@code ts >= X} for
     * a NULL {@code X}. That comparison is false for every row, so the view reads as empty, while the cleanup
     * sweep's {@code CASE} spelling keeps every row on disk. Reads and cleanup then disagree, and nothing
     * reports it.
     * <p>
     * {@link #isOperandProvablyNonNull} accepts arithmetic by a different route: a subtree whose leaves are
     * all constants is a compile-time constant, and
     * {@code SqlCompilerImpl.rejectUnusableConstantExpiryThreshold} evaluates exactly that at DDL time and
     * refuses to store a policy whose threshold comes out NULL. Naming the operators here as well would
     * extend the same trust to a subtree with a clock under it, whose value depends on the read-time clock
     * and which DDL therefore cannot evaluate.
     * <p>
     * The functions on the list shift a timestamp by an amount scaled to a time unit, so no realistic input
     * reaches the NULL value. That is a judgement about the inputs, not a proof: a carefully chosen
     * {@code dateadd} stride could wrap onto it as well. To make the check sound, evaluate the constant
     * subtree and reject the result when it equals {@code Long.MIN_VALUE}. Do that before adding to the list.
     * <p>
     * The one shape this costs is {@code ts < <clock> - c}, e.g. {@code ts < now() - 3_600_000_000L}, which
     * keeps the un-inverted {@code NOT} and scans every partition. Proving that one non-null needs a range
     * argument rather than an evaluation: for {@code c >= 0}, {@code t - c} lands on {@code Long.MIN_VALUE}
     * only when {@code t == Long.MIN_VALUE + c}, so bounding {@code c} bounds the clock values that would
     * have to occur. {@code ts < dateadd('h', -1, now())} expresses the same policy and does prune.
     */
    private static boolean isNullPreservingTimestampExpr(CharSequence token) {
        return Chars.equalsIgnoreCase(token, "dateadd")
                || Chars.equalsIgnoreCase(token, "date_trunc")
                || Chars.equalsIgnoreCase(token, "timestamp_floor")
                || Chars.equalsIgnoreCase(token, "to_timezone")
                || Chars.equalsIgnoreCase(token, "to_utc");
    }

    private static boolean isArithmeticOperator(CharSequence token) {
        return token != null && token.length() == 1
                && (token.charAt(0) == '+' || token.charAt(0) == '-' || token.charAt(0) == '*');
    }

    /**
     * Whether every leaf under this node is a non-null constant, with only {@code +}, {@code -} and
     * {@code *} between them. That makes the subtree a compile-time constant, which is the only arithmetic
     * {@link #isOperandProvablyNonNull} accepts, because DDL validation evaluates such a threshold and
     * refuses to store it when it comes out NULL.
     * <p>
     * A signed numeric literal is the one-operator case: the parser builds the {@code -1} stride of
     * {@code dateadd('h', -1, now())} as a one-operand {@code -} over the constant {@code 1}. Reading that
     * as possibly-NULL would drop the flip for every retention window, which is the shape the whole
     * optimisation is for.
     */
    private static boolean isConstantArithmetic(ExpressionNode node) {
        if (node == null) {
            return false;
        }
        if (node.type == ExpressionNode.CONSTANT) {
            // NaN is the NULL DOUBLE/FLOAT and null-in -> null-out holds for arithmetic, so a NaN leaf
            // makes the whole subtree NULL; see the matching check in isOperandProvablyNonNull.
            return !SqlKeywords.isNullKeyword(node.token) && !SqlKeywords.isNanKeyword(node.token);
        }
        if (node.type != ExpressionNode.OPERATION || !isArithmeticOperator(node.token)) {
            return false;
        }
        return (node.lhs != null || node.rhs != null)
                && (node.lhs == null || isConstantArithmetic(node.lhs))
                && (node.rhs == null || isConstantArithmetic(node.rhs));
    }

    /**
     * Whether every leaf under this node is an integer literal, with only {@code +}, {@code -} and
     * {@code *} between them. Such a subtree binds as INT or LONG, which {@link WhereClauseParser} can
     * convert to a timestamp; one fractional leaf makes it DOUBLE, which it cannot.
     */
    private static boolean isIntegerConstantArithmetic(ExpressionNode node) {
        if (node == null) {
            return false;
        }
        if (node.type == ExpressionNode.CONSTANT) {
            return isLongLiteral(node.token);
        }
        if (node.type != ExpressionNode.OPERATION || !isArithmeticOperator(node.token)) {
            return false;
        }
        return (node.lhs != null || node.rhs != null)
                && (node.lhs == null || isIntegerConstantArithmetic(node.lhs))
                && (node.rhs == null || isIntegerConstantArithmetic(node.rhs));
    }

    private static boolean isLongLiteral(CharSequence token) {
        try {
            Numbers.parseLong(token);
            return true;
        } catch (NumericException e) {
            return false;
        }
    }

    /**
     * Whether {@link WhereClauseParser} can turn this operand into a timestamp bound, which it has to do
     * once the flip hands it the bare {@code ts <op> bound}. For a constant bound it parses the token text,
     * as a date string or as a long; for any other bound it requires a type it can convert to a timestamp.
     * A DOUBLE or FLOAT threshold such as {@code 1.5e15} fails both, and so does a one-character literal
     * such as {@code '5'}, which binds as CHAR. The flipped filter would then fail every read with
     * "Invalid date", while the un-inverted {@code NOT} evaluates the comparison row by row, as the cleanup
     * sweep does.
     * <p>
     * The rules mirror the parse and the type check, and may be stricter: rejecting a bound that would have
     * worked only costs partition pruning. The caller has already applied {@link #isOperandProvablyNonNull},
     * so a function here is a clock or timestamp function, and those return a TIMESTAMP.
     */
    private static boolean isTimestampIntervalBound(ExpressionNode node) {
        if (node.type == ExpressionNode.CONSTANT) {
            // FunctionParser.createConstant binds a quoted token of length 3 as CHAR and a longer one as
            // STRING. DDL validation casts a STRING threshold to a timestamp and rejects one that is not a
            // date, while a CHAR binds as a number and reaches the read without being parsed as a date.
            return (Chars.isQuoted(node.token) && node.token.length() > 3) || isLongLiteral(node.token);
        }
        if (isArithmeticOperator(node.token)) {
            return isIntegerConstantArithmetic(node);
        }
        return true;
    }

    /**
     * Returns the EXPIRE ROWS predicate for the given table token, or null if the token is null, is not a
     * materialized view (the only object type that can carry a policy), or carries no policy. Uses the
     * in-memory metadata cache
     * ({@link io.questdb.cairo.MetadataCache#readLock()} + map lookup): a shared read lock plus a
     * hash-map get, no pool borrow, no file I/O on a cache hit. See class/PR notes for the
     * cache-miss caveat.
     */
    private String lookupExpiryPredicate(TableToken tableToken, ExpiryReadPolicy expiryReadPolicy) {
        expiryPolicyTable = null;
        expiryTimestampColumnName = null;
        final MetadataCache metadataCache = cairoEngine.getMetadataCache();
        if (expiryReadPolicy == ExpiryReadPolicy.REJECT && metadataCache.isExpiryPolicyUpdatePending(tableToken)) {
            throw ExpiryPolicyVersionChangedException.INSTANCE;
        }
        final MetadataCache.ExpiryPolicyInfo policy;
        try {
            policy = metadataCache.lookupExpiryPolicy(tableToken);
        } catch (CairoException e) {
            if (expiryReadPolicy == ExpiryReadPolicy.REJECT && metadataCache.isExpiryPolicyUpdatePending(tableToken)) {
                throw ExpiryPolicyVersionChangedException.INSTANCE;
            }
            throw e;
        }
        if (expiryReadPolicy == ExpiryReadPolicy.REJECT && policy.isPending()) {
            throw ExpiryPolicyVersionChangedException.INSTANCE;
        }
        expiryPolicyTable = policy.getCachedTable();
        expiryTimestampColumnName = policy.getTimestampName();
        if (policy.isPending()) {
            pendingExpiryReadVersions.put(tableToken.getTableId(), policy.getMetadataVersion());
        }
        return policy.getPredicate();
    }

    /**
     * Adds to {@link #declaredVariableNodeCount} what a copy of a declared value costs: each node
     * and each window {@link ExpressionNode#deepCloneSharingQueries} copies, and each sub-query it
     * shares. A shared sub-query takes no node, but the copy refers to it, and a value can refer to
     * a sub-query any number of times at the cost of one node: a call with 400 arguments that each
     * read the same sub-query variable copies as one node holding 400 references.
     * <p>
     * The count runs before the copy, so a reference the budget refuses copies nothing, and it
     * stops once it passes the budget, so counting a large value takes no longer than the copies
     * the budget allows.
     */
    private void countDeclaredValueNodes(ExpressionNode node) {
        if (node == null || declaredVariableNodeCount > MAX_DECLARED_VARIABLE_NODES) {
            return;
        }
        declaredVariableNodeCount++;
        if (node.type == ExpressionNode.QUERY) {
            return;
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            countDeclaredValueNodes(node.args.getQuick(i));
        }
        countDeclaredValueNodes(node.lhs);
        countDeclaredValueNodes(node.rhs);
        final WindowExpression window = node.windowExpression;
        if (window != null) {
            declaredVariableNodeCount++;
            final ObjList<ExpressionNode> partitionBy = window.getPartitionBy();
            for (int i = 0, n = partitionBy.size(); i < n; i++) {
                countDeclaredValueNodes(partitionBy.getQuick(i));
            }
            final ObjList<ExpressionNode> orderBy = window.getOrderBy();
            for (int i = 0, n = orderBy.size(); i < n; i++) {
                countDeclaredValueNodes(orderBy.getQuick(i));
            }
            countDeclaredValueNodes(window.getAnchorExpression());
            countDeclaredValueNodes(window.getPendingSubsample());
            countDeclaredValueNodes(window.getRowsLoExpr());
            countDeclaredValueNodes(window.getRowsHiExpr());
        }
    }

    private CharSequence createColumnAlias(
            CharSequence token,
            int type,
            LowerCaseCharSequenceHashSet aliasToColumnMap
    ) {
        return SqlUtil.createColumnAlias(
                characterStore,
                unquote(token),
                Chars.indexOfLastUnquoted(token, '.'),
                aliasToColumnMap,
                aliasSequenceMap,
                type != ExpressionNode.LITERAL
        );
    }

    private CharSequence createConstColumnAlias(LowerCaseCharSequenceHashSet aliasToColumnMap) {
        final CharacterStoreEntry characterStoreEntry = characterStore.newEntry();

        characterStoreEntry.put(column);
        int len = characterStoreEntry.length();
        characterStoreEntry.put(digit);

        while (aliasToColumnMap.contains(characterStoreEntry.toImmutable())) {
            characterStoreEntry.trimTo(len);
            digit++;
            characterStoreEntry.put(digit);
        }
        return characterStoreEntry.toImmutable();
    }

    private GenericLexer createLexer() {
        final GenericLexer lexer = new GenericLexer(configuration.getSqlLexerPoolCapacity());
        SqlCompilerImpl.configureLexer(lexer);
        return lexer;
    }

    private @NotNull CreateTableColumnModel ensureCreateTableColumnModel(CharSequence columnName, int columnNamePos) {
        CreateTableColumnModel touchUpModel = getCreateTableColumnModel(columnName);
        if (touchUpModel != null) {
            return touchUpModel;
        }
        try {
            return newCreateTableColumnModel(columnName, columnNamePos);
        } catch (SqlException e) {
            throw new AssertionError("createColumnModel should never fail here", e);
        }
    }

    private boolean expectBoolean(GenericLexer lexer) throws SqlException {
        CharSequence tok = tok(lexer, "'true' or 'false'");
        if (isTrueKeyword(tok)) {
            return true;
        } else if (isFalseKeyword(tok)) {
            return false;
        } else {
            throw errUnexpected(lexer, tok);
        }
    }

    private void expectBy(GenericLexer lexer) throws SqlException {
        if (isByKeyword(tok(lexer, "'by'"))) {
            return;
        }
        throw SqlException.$((lexer.lastTokenPosition()), "'by' expected");
    }

    private double expectDouble(GenericLexer lexer) throws SqlException {
        CharSequence tok = GenericLexer.unquote(expectStringLiteral(lexer).token);
        boolean negative;
        if (Chars.equals(tok, '-')) {
            negative = true;
            tok = tok(lexer, "number");
        } else {
            negative = false;
        }
        try {
            double result = Numbers.parseDouble(tok);
            return negative ? -result : result;
        } catch (NumericException e) {
            throw err(lexer, tok, "bad number");
        }
    }

    private ExpressionNode expectExpr(GenericLexer lexer, SqlParserCallback sqlParserCallback, LowerCaseCharSequenceObjHashMap<ExpressionNode> decls) throws SqlException {
        final ExpressionNode n = expr(lexer, null, sqlParserCallback, decls);
        if (n != null) {
            return n;
        }
        throw SqlException.$(lexer.hasUnparsed() ? lexer.lastTokenPosition() : lexer.getPosition(), "Expression expected");
    }

    private ExpressionNode expectExpr(GenericLexer lexer, SqlParserCallback sqlParserCallback) throws SqlException {
        return expectExpr(lexer, sqlParserCallback, null);
    }

    private int expectInt(GenericLexer lexer) throws SqlException {
        CharSequence tok = tok(lexer, "integer");
        boolean negative;
        if (Chars.equals(tok, '-')) {
            negative = true;
            tok = tok(lexer, "integer");
        } else {
            negative = false;
        }
        try {
            int result = Numbers.parseInt(tok);
            return negative ? -result : result;
        } catch (NumericException e) {
            throw err(lexer, tok, "bad integer");
        }
    }

    /**
     * Parses an interval literal like "5s", "-2m", "+10h". Handles optional leading sign.
     */
    private ExpressionNode expectIntervalLiteral(GenericLexer lexer) throws SqlException {
        CharSequence tok = tok(lexer, "interval");
        int pos = lexer.lastTokenPosition();

        // Check for optional sign
        if (Chars.equals(tok, '-') || Chars.equals(tok, '+')) {
            char sign = tok.charAt(0);
            CharSequence valueTok = tok(lexer, "interval value");
            // Combine sign with value: "-" + "2s" -> "-2s"
            CharacterStoreEntry entry = characterStore.newEntry();
            entry.put(sign).put(valueTok);
            return expressionNodePool.next().of(ExpressionNode.CONSTANT, entry.toImmutable(), 0, pos);
        }

        return expressionNodePool.next().of(ExpressionNode.CONSTANT, GenericLexer.immutableOf(tok), 0, pos);
    }

    private ExpressionNode expectLiteral(GenericLexer lexer) throws SqlException {
        return expectLiteral(lexer, null);
    }

    private ExpressionNode expectLiteral(GenericLexer lexer, @Nullable LowerCaseCharSequenceObjHashMap<ExpressionNode> decls) throws SqlException {
        CharSequence tok = tok(lexer, "literal");
        int pos = lexer.lastTokenPosition();
        assertNameIsQuotedOrNotAKeyword(tok, pos);
        validateLiteral(pos, tok);
        final ExpressionNode literal = rewriteDeclaredVariables(nextLiteral(GenericLexer.immutableOf(GenericLexer.unquote(tok)), pos), decls, null);
        // A column name goes here, and a declared sub-query has none.
        if (literal.type == ExpressionNode.QUERY) {
            throw SqlException.$(literal.position, "query is not allowed here");
        }
        return literal;
    }

    private long expectLong(GenericLexer lexer) throws SqlException {
        CharSequence tok = tok(lexer, "long integer");
        boolean negative;
        if (Chars.equals(tok, '-')) {
            negative = true;
            tok = tok(lexer, "long integer");
        } else {
            negative = false;
        }
        try {
            long result = Numbers.parseLong(tok);
            return negative ? -result : result;
        } catch (NumericException e) {
            throw err(lexer, tok, "bad long integer");
        }
    }

    private void expectObservation(GenericLexer lexer) throws SqlException {
        if (isObservationKeyword(tok(lexer, "'observation'"))) {
            return;
        }
        throw SqlException.$((lexer.lastTokenPosition()), "'observation' expected");
    }

    private void expectOffset(GenericLexer lexer) throws SqlException {
        if (isOffsetKeyword(tok(lexer, "'offset'"))) {
            return;
        }
        throw SqlException.$((lexer.lastTokenPosition()), "'offset' expected");
    }

    /**
     * Parses the partitioning unit after PARTITION BY: a single word, such as DAY, or a
     * sub-hour size written as {@code <n> MINUTE[S]}, such as {@code 15 MINUTES}. The returned
     * literal's token is a name {@link PartitionBy#fromString(CharSequence)} accepts.
     */
    private ExpressionNode expectPartitionByLiteral(GenericLexer lexer) throws SqlException {
        final CharSequence tok = tok(lexer, "partition unit");
        final int pos = lexer.lastTokenPosition();
        final int partitionBy = parsePartitionByMinutes(lexer, tok, pos);
        if (partitionBy != -1) {
            return nextLiteral(PartitionBy.toString(partitionBy), pos);
        }
        lexer.unparseLast();
        return expectLiteral(lexer);
    }

    private void expectSample(GenericLexer lexer, IQueryModel model, SqlParserCallback sqlParserCallback) throws SqlException {
        final ExpressionNode n = expr(lexer, null, sqlParserCallback, model.getDecls());
        if (isFullSampleByPeriod(n)) {
            model.setSampleBy(n);
            return;
        }

        // this is complex expression of sample by period. It must follow time unit interval
        // lets preempt the problem where time unit interval is missing, and we hit keyword instead
        final int pos = lexer.lastTokenPosition();
        final CharSequence tok = tok(lexer, "time interval unit");

        if (isValidSampleByPeriodLetter(tok)) {
            model.setSampleBy(n, SqlUtil.nextLiteral(expressionNodePool, tok, pos));
            return;
        }
        throw SqlException.$(pos, "one letter sample by period unit expected");
    }

    private ExpressionNode expectStringLiteral(GenericLexer lexer) throws SqlException {
        CharSequence tok = tok(lexer, "literal");
        int pos = lexer.lastTokenPosition();
        assertNameIsQuotedOrNotAKeyword(tok, pos);
        return nextLiteral(GenericLexer.immutableOf(tok), pos);
    }

    private CharSequence expectTableNameOrSubQuery(GenericLexer lexer) throws SqlException {
        return tok(lexer, "table name or sub-query");
    }

    private void expectTo(GenericLexer lexer) throws SqlException {
        if (isToKeyword(tok(lexer, "'to'"))) {
            return;
        }
        throw SqlException.$((lexer.lastTokenPosition()), "'to' expected");
    }

    private void expectTok(GenericLexer lexer, CharSequence tok, CharSequence expected) throws SqlException {
        if (tok == null || !Chars.equalsLowerCaseAscii(tok, expected)) {
            throw SqlException.position(lexer.lastTokenPosition()).put('\'').put(expected).put("' expected");
        }
    }

    private void expectTok(GenericLexer lexer, CharSequence expected) throws SqlException {
        CharSequence tok = optTok(lexer);
        if (tok == null) {
            throw SqlException.position(lexer.getPosition()).put('\'').put(expected).put("' expected");
        }
        expectTok(lexer, tok, expected);
    }

    private void expectTok(GenericLexer lexer, char expected) throws SqlException {
        CharSequence tok = optTok(lexer);
        if (tok == null) {
            throw SqlException.position(lexer.getPosition()).put('\'').put(expected).put("' expected");
        }
        expectTok(tok, lexer.lastTokenPosition(), expected);
    }

    private void expectTok(CharSequence tok, int pos, char expected) throws SqlException {
        if (tok == null || !Chars.equals(tok, expected)) {
            throw SqlException.position(pos).put('\'').put(expected).put("' expected");
        }
    }

    private void expectZone(GenericLexer lexer) throws SqlException {
        if (isZoneKeyword(tok(lexer, "'zone'"))) {
            return;
        }
        throw SqlException.$((lexer.lastTokenPosition()), "'zone' expected");
    }

    /**
     * Checks that all columns in the combined GROUP BY list do not mix
     * qualified (t.a) and unqualified (a) references to the same column.
     * The grouping set machinery deduplicates by raw token text, so
     * mixed forms would create separate entries and incorrect sets.
     */
    private static void checkMixedQualification(ObjList<ExpressionNode> groupByColumns) throws SqlException {
        // O(N²) but N is the number of GROUP BY columns, bounded at ~31 by the
        // GROUPING_ID bitmask width. Not worth a HashSet for such small N.
        for (int i = 0, n = groupByColumns.size(); i < n; i++) {
            ExpressionNode a = groupByColumns.getQuick(i);
            for (int j = i + 1; j < n; j++) {
                ExpressionNode b = groupByColumns.getQuick(j);
                if (isSameColumnMixedQualification(a.token, b.token)) {
                    throw SqlException.$(b.position, "mixing qualified and unqualified references to the same column");
                }
            }
        }
    }

    /**
     * Validates that all nodes in the list are column references (LITERAL).
     * Rejects expressions in ROLLUP/CUBE/GROUPING SETS to avoid ambiguity
     * in set membership resolution.
     */
    private static void ensureColumnReferences(ObjList<ExpressionNode> columns) throws SqlException {
        for (int i = 0, n = columns.size(); i < n; i++) {
            ExpressionNode node = columns.getQuick(i);
            if (node.type != ExpressionNode.LITERAL) {
                throw SqlException.$(node.position, GroupByUtils.EXPRESSION_GROUPING_KEY_MESSAGE);
            }
        }
    }

    private static void guardAgainstLatestOnWithGroupingSets(QueryModel model, int kwPos) throws SqlException {
        if (model.getLatestBy().size() > 0) {
            throw SqlException.$(kwPos, "LATEST ON is not supported with GROUPING SETS, ROLLUP, or CUBE");
        }
    }

    /**
     * Returns true if two column tokens refer to the same column but one
     * is qualified (t.col) and the other is not (col).
     */
    private static boolean isSameColumnMixedQualification(CharSequence a, CharSequence b) {
        int aDot = Chars.indexOf(a, '.');
        int bDot = Chars.indexOf(b, '.');
        if ((aDot < 0) == (bDot < 0)) {
            // Both qualified or both unqualified - no mixed issue
            return false;
        }
        // One is qualified, the other is not. Compare the column name
        // part of the qualified token with the full unqualified token.
        if (aDot >= 0) {
            return Chars.equalsIgnoreCase(b, a, aDot + 1, a.length());
        } else {
            return Chars.equalsIgnoreCase(a, b, bDot + 1, b.length());
        }
    }

    private static void expandCube(QueryModel model, int startIdx, int cubeColumnCount, int position, int maxGroupingSets) throws SqlException {
        // 2^N subsets, from the full set (all bits set) down to empty set (0)
        int totalSets = 1 << cubeColumnCount;
        if (totalSets > maxGroupingSets) {
            throw SqlException.$(position, "CUBE produces too many grouping sets (")
                    .put(totalSets).put(", maximum ").put(maxGroupingSets).put(')');
        }
        for (int mask = totalSets - 1; mask >= 0; mask--) {
            IntList set = new IntList();
            for (int bit = 0; bit < cubeColumnCount; bit++) {
                if ((mask & (1 << (cubeColumnCount - 1 - bit))) != 0) {
                    set.add(startIdx + bit);
                }
            }
            model.addGroupingSet(set);
        }
    }

    /**
     * Expands CUBE with composite plain columns prepended to every set.
     * GROUP BY a, CUBE(b, c) -> sets: (a,b,c), (a,b), (a,c), (a).
     */
    private static void expandCubeComposite(QueryModel model, int plainCount, int rollupStart, int cubeColumnCount, int position, int maxGroupingSets) throws SqlException {
        int totalSets = 1 << cubeColumnCount;
        if (totalSets > maxGroupingSets) {
            throw SqlException.$(position, "CUBE produces too many grouping sets (")
                    .put(totalSets).put(", maximum ").put(maxGroupingSets).put(')');
        }
        for (int mask = totalSets - 1; mask >= 0; mask--) {
            IntList set = new IntList();
            // Add all plain columns first
            for (int i = 0; i < plainCount; i++) {
                set.add(i);
            }
            for (int bit = 0; bit < cubeColumnCount; bit++) {
                if ((mask & (1 << (cubeColumnCount - 1 - bit))) != 0) {
                    set.add(rollupStart + bit);
                }
            }
            model.addGroupingSet(set);
        }
    }

    /**
     * Expands ROLLUP into grouping sets. ROLLUP(a, b, c) generates:
     * (a,b,c), (a,b), (a), ().
     *
     * @param model             query model to add grouping sets to
     * @param startIdx          index of the first ROLLUP column in model.groupBy
     * @param rollupColumnCount number of ROLLUP columns
     */
    private static void expandRollup(QueryModel model, int startIdx, int rollupColumnCount, int position, int maxGroupingSets) throws SqlException {
        int totalSets = rollupColumnCount + 1;
        if (totalSets > maxGroupingSets) {
            throw SqlException.$(position, "ROLLUP produces too many grouping sets (")
                    .put(totalSets).put(", maximum ").put(maxGroupingSets).put(')');
        }
        // N+1 sets: from all columns down to empty set
        for (int setSize = rollupColumnCount; setSize >= 0; setSize--) {
            IntList set = new IntList();
            for (int j = 0; j < setSize; j++) {
                set.add(startIdx + j);
            }
            model.addGroupingSet(set);
        }
    }

    /**
     * Expands ROLLUP with composite plain columns prepended to every set.
     * GROUP BY a, ROLLUP(b, c) -> sets: (a,b,c), (a,b), (a).
     */
    private static void expandRollupComposite(QueryModel model, int plainCount, int rollupStart, int rollupColumnCount, int position, int maxGroupingSets) throws SqlException {
        int totalSets = rollupColumnCount + 1;
        if (totalSets > maxGroupingSets) {
            throw SqlException.$(position, "ROLLUP produces too many grouping sets (")
                    .put(totalSets).put(", maximum ").put(maxGroupingSets).put(')');
        }
        for (int setSize = rollupColumnCount; setSize >= 0; setSize--) {
            IntList set = new IntList();
            // Add all plain columns first
            for (int i = 0; i < plainCount; i++) {
                set.add(i);
            }
            for (int j = 0; j < setSize; j++) {
                set.add(rollupStart + j);
            }
            model.addGroupingSet(set);
        }
    }

    /**
     * Decides what {@code tok}, read while capturing an EXPIRE ROWS clause body, does to that body: it
     * either ends it (CLEANUP starts the cadence sub-clause; WITH / IN VOLUME / DEDUP UPSERT|SKIP or an
     * edition-specific suffix belong to the CREATE TABLE tail) or is content of it. The WHEN caller only
     * invokes this method at parenthesis depth zero; the KEEP column-list caller invokes it for every token.
     * <p>
     * Three of the four words are ambiguous where they appear, so each is a boundary only in a pair the
     * grammar continues with, confirmed by one token of lookahead: {@code CLEANUP} and {@code DEDUP} are
     * legal column names, and {@code IN} is also how a predicate spells {@code <col> IN (...)}. {@code WITH}
     * is a reserved keyword whose tail is an open-ended parameter list, so it ends the body on its own. The
     * lookahead token goes back to the lexer either way: a confirmed boundary is re-read by the clause tail,
     * a rejected one is body content the capture loop must still see. At a tail boundary the lexer also
     * reads {@code tok} again, see {@link #tailBoundary}, so that the tail reports an error about
     * {@code tok} at {@code tok} and not at the lookahead token after it.
     * <p>
     * The {@code WHEN <predicate>} capture and the {@code PARTITION BY <columns>} capture both come here,
     * so a column named {@code cleanup} or {@code dedup} reads the same way in every mode, and CREATE and
     * ALTER agree on where a clause ends (ALTER has no tail to hand a token to, so only CLEANUP ends its
     * body).
     *
     * @return one of {@link #EXPIRE_BOUNDARY_NONE}, {@link #EXPIRE_BOUNDARY_CLEANUP},
     * {@link #EXPIRE_BOUNDARY_TAIL}
     */
    private int expireRowsClauseBoundary(
            GenericLexer lexer,
            CharSequence tok,
            int tokPos,
            boolean inCreateTable,
            @Nullable SqlParserCallback sqlParserCallback
    ) throws SqlException {
        if (isCleanupKeyword(tok) && isNextTokKeyword(lexer, "every")) {
            return EXPIRE_BOUNDARY_CLEANUP;
        }
        if (!inCreateTable) {
            return EXPIRE_BOUNDARY_NONE;
        }
        if (isWithKeyword(tok)) {
            return tailBoundary(lexer, tok, tokPos);
        }
        if (isInKeyword(tok) && isNextTokKeyword(lexer, "volume")) {
            return tailBoundary(lexer, tok, tokPos);
        }
        if ((isDedupKeyword(tok) || isDeduplicateKeyword(tok))
                && (isNextTokKeyword(lexer, "upsert") || isNextTokKeyword(lexer, "skip"))) {
            return tailBoundary(lexer, tok, tokPos);
        }
        if (sqlParserCallback != null && sqlParserCallback.isExpireRowsClauseBoundary(lexer, tok)) {
            return tailBoundary(lexer, tok, tokPos);
        }
        return EXPIRE_BOUNDARY_NONE;
    }

    // Returns where the last token in [lo, hi) of content ends, where hi starts a token or ends the content, or lo
    // when the range has no token. Reads the text as the parse does, so a comment or whitespace before hi is not
    // part of the result.
    private int findTokensEnd(CharSequence content, int lo, int hi) throws SqlException {
        final GenericLexer lookahead = viewLexers.next();
        try {
            lookahead.of(content, lo, hi);
            int end = lo;
            CharSequence tok;
            while ((tok = SqlUtil.fetchNext(lookahead)) != null) {
                end = lookahead.lastTokenPosition() + tok.length();
            }
            return end;
        } finally {
            viewLexers.release(lookahead);
        }
    }

    // Flags the reads of the views the parser is expanding, see flagViewReads(), when the declarations in effect where
    // one of them is read give a value to one of the variables, which the innermost of them declares OVERRIDABLE. A
    // view declares few variables, while the declarations in effect where it is read hold those of the statement and of
    // every view around the read, so this looks each variable up in the declarations, rather than each declaration up
    // in the variables.
    private void flagOverridableVariablesSet(LowerCaseCharSequenceHashSet variableNames) {
        if (variableNames.size() == 0) {
            return;
        }
        for (int i = 0, n = variableNames.getKeyCount(); i < n; i++) {
            final CharSequence variableName = variableNames.getKey(i);
            if (variableName != null && isDeclaredWhereViewIsRead(variableName)) {
                flagViewReads();
                return;
            }
        }
    }

    // Flags the reads of the views the parser is expanding, see flagViewReads(), when a read takes, under the name, the
    // value decl: a value whose parse set a variable of a view the value reads, see parseDeclare(), or one that the
    // declarations in effect where one of the views is read hold, which the body of the innermost of them reads under
    // a variable the view declares OVERRIDABLE, or under a name the view does not declare, which its body takes from
    // where it is read unchecked, see QueryModel.copyDeclsFrom(). The read takes the value in an expression, see
    // RewriteDeclaredVariablesInExpressionVisitor, or in place of a table, such as one named like the variable, see
    // parseFromClause() and parseSelectFrom().
    private void flagDeclaredValueRead(CharSequence name, @Nullable ExpressionNode decl) {
        if (decl == null) {
            return;
        }
        if (viewReadOverridingDecls.contains(decl)) {
            flagViewReads();
            return;
        }
        for (int i = viewReadFrameLo, n = viewReadDecls.size(); i < n; i++) {
            if (viewReadDecls.getQuick(i).get(name) == decl) {
                flagViewReads();
                return;
            }
        }
    }

    // Flags the read of every view the parser is expanding, from viewReadFrameLo on, as one that sets a variable of
    // the view or of a view it reads: a value has reached the body of the innermost of them, which each of them reads.
    // An outer view counts it also when the body of a view it reads, rather than the statement, supplies the value.
    // The scans of the views its FROM clause reads, and those of the sub-queries of its expressions other than PIVOT IN
    // lists, read through the outer view, see setViewNameExpr() and SqlOptimiser.optimiseExpressionModels(), and a scan
    // outside the innermost view counts the value too: the value can change which columns of another source the outer
    // view returns, as a set operation matches its branches by position, so the columns the innermost view returns
    // decide which columns of the other branches fill the outputs of the outer view. The dependencies of the outer view
    // may also predate the variable: when a view it reads declares the variable OVERRIDABLE only after they were
    // recorded, they lend, marked, columns that a read setting the variable has to read with the permission of the
    // reader, see ViewDefinition.OTHER_READ_COLUMN_PREFIX.
    private void flagViewReads() {
        if (viewReadFrameLo < deferredViewReadFrameLo) {
            isDeferredViewReadOverridden = true;
        }
        // Views expanded inside a CTE definition or a declared value need their flags now; the enclosing views need
        // them only if a read takes the definition or the value. Keep looking up declarations in all reachable frames
        // while deferring those flags.
        for (int i = Math.max(viewReadFrameLo, deferredViewReadFrameLo), n = viewReadOverrides.size(); i < n; i++) {
            viewReadOverrides.setQuick(i, true);
        }
    }

    private void generateColumnAlias(GenericLexer lexer, QueryColumn qc, boolean hasFrom) throws SqlException {
        CharSequence token = qc.getAst().token;
        if (qc.getAst().isWildcard() && !hasFrom) {
            throw err(lexer, null, "'from' expected");
        }

        CharSequence alias;
        if (configuration.isColumnAliasExpressionEnabled()) {
            CharacterStoreEntry entry = characterStore.newEntry();
            qc.getAst().toSink(entry);
            alias = SqlUtil.createExprColumnAlias(
                    characterStore,
                    entry.toImmutable(),
                    aliasMap,
                    aliasSequenceMap,
                    configuration.getColumnAliasGeneratedMaxSize(),
                    qc.getAst().type != ExpressionNode.LITERAL
            );
        } else {
            if (qc.getAst().type == ExpressionNode.CONSTANT && Chars.indexOfLastUnquoted(token, '.') != -1) {
                alias = createConstColumnAlias(aliasMap);
            } else {
                CharSequence tokenAlias = qc.getAst().token;
                if (qc.isWindowExpression() && ((WindowExpression) qc).isIgnoreNulls()) {
                    CharacterStoreEntry cse = characterStore.newEntry();
                    cse.put(tokenAlias);
                    cse.put("_ignore_nulls");
                    tokenAlias = cse.toImmutable();
                }
                alias = createColumnAlias(tokenAlias, qc.getAst().type, aliasMap);
            }
        }
        qc.setAlias(alias, QueryColumn.SYNTHESIZED_ALIAS_POSITION);
        aliasMap.add(alias);
    }

    // Returns the name generateColumnAlias() gives a plain column reference when no other column of its select list
    // takes that name. A reference whose generated name differs from it was renamed for another column's sake.
    private CharSequence generateColumnReferenceAlias(ExpressionNode ast) {
        assert ast.type == ExpressionNode.LITERAL;
        referenceAliasSequenceMap.clear();
        if (configuration.isColumnAliasExpressionEnabled()) {
            final CharacterStoreEntry entry = characterStore.newEntry();
            ast.toSink(entry);
            return SqlUtil.createExprColumnAlias(
                    characterStore,
                    entry.toImmutable(),
                    emptyAliasMap,
                    referenceAliasSequenceMap,
                    configuration.getColumnAliasGeneratedMaxSize(),
                    false
            );
        }
        return SqlUtil.createColumnAlias(
                characterStore,
                unquote(ast.token),
                Chars.indexOfLastUnquoted(ast.token, '.'),
                emptyAliasMap,
                referenceAliasSequenceMap,
                false
        );
    }

    private @Nullable CreateTableColumnModel getCreateTableColumnModel(CharSequence columnName) {
        return createTableOperationBuilder.getColumnModel(columnName);
    }

    // Resolves the name of an existing object the statement acts on. An object the principal may not see
    // resolves like a missing one, so that neither a kind check nor its metadata can disclose it.
    private @Nullable TableToken getVisibleTableTokenIfExists(CharSequence tableName) {
        final TableToken tableToken = cairoEngine.getTableTokenIfExists(tableName);
        return tableToken != null && (securityContext == null || securityContext.isTableVisible(tableToken)) ? tableToken : null;
    }

    private boolean isCurrentRow(GenericLexer lexer, CharSequence tok) throws SqlException {
        if (isCurrentKeyword(tok)) {
            tok = tok(lexer, "'row'");
            if (isRowKeyword(tok)) {
                return true;
            }
            throw SqlException.$(lexer.lastTokenPosition(), "'row' expected");
        }
        return false;
    }

    // whether the declarations where one of the views the parser is expanding is read give the variable a value
    private boolean isDeclaredWhereViewIsRead(CharSequence variableName) {
        for (int i = viewReadFrameLo, n = viewReadDecls.size(); i < n; i++) {
            if (viewReadDecls.getQuick(i).contains(variableName)) {
                return true;
            }
        }
        return false;
    }

    private boolean isExcludePrevailing(GenericLexer lexer, CharSequence tok) throws SqlException {
        if (isExcludeKeyword(tok)) {
            tok = tok(lexer, "'prevailing'");
            if (isPrevailingKeyword(tok)) {
                return true;
            }
            throw SqlException.$(lexer.lastTokenPosition(), "'prevailing' expected");
        }
        return false;
    }

    // Whether a FROM or JOIN reference to the object should expand as a view. A view the principal
    // may not see stays unexpanded: it reaches the optimiser as a plain table reference, which fails
    // there exactly like a missing table does, at the same stage and echoing the name as spelled in
    // the statement. Only references the statement itself makes are subject to the check; the
    // objects a view reads are accessed through the view, so references inside a view definition
    // being expanded always resolve.
    private boolean isExpandableView(@Nullable TableToken tableToken) {
        if (tableToken == null || !tableToken.isView()) {
            return false;
        }
        return viewsBeingCompiled.size() > 0 || securityContext == null || securityContext.isTableVisible(tableToken);
    }

    private boolean isFieldTerm(CharSequence tok) {
        return Chars.equals(tok, ')') || Chars.equals(tok, ',');
    }

    /**
     * Whether the WITH clause whose CTEs follow {@code from} heads a statement that ignores the
     * client's variables, see parse0(): an UPDATE, or an INSERT of the rows VALUES lists, which
     * reads no query. Reads past the CTEs, skipping their bodies by their brackets, to the
     * statement after them, past the options, the target and the column list of an INSERT to its
     * rows. It reads with a lexer of its own, see {@link #borrowLookaheadLexer}: the statement's
     * lexer can already hold the token glued to WITH, such as the opener of a comment, which a
     * scan from that lexer's position would miss, to read the comment's text as the CTE's name. A
     * WITH clause of another shape reads them; parseWithClauses() or parseInsert() reports what
     * is wrong with it, an unclosed quote the scan runs into included, so that the first error in
     * the text is the one reported.
     *
     * @param from the offset just past the WITH keyword
     */
    private boolean isIgnoringVariablesAfterWith(CharSequence content, int from) {
        final GenericLexer lookahead = borrowLookaheadLexer(content, from);
        try {
            CharSequence tok;
            do {
                // the CTE's name
                if (SqlUtil.fetchNext(lookahead) == null) {
                    return false;
                }
                tok = SqlUtil.fetchNext(lookahead);
                if (tok == null || !isAsKeyword(tok)) {
                    return false;
                }
                tok = SqlUtil.fetchNext(lookahead);
                if (tok == null || !Chars.equals(tok, '(')) {
                    return false;
                }
                int depth = 1;
                while (depth > 0) {
                    tok = SqlUtil.fetchNext(lookahead);
                    if (tok == null) {
                        return false;
                    }
                    if (Chars.equals(tok, '(')) {
                        depth++;
                    } else if (Chars.equals(tok, ')')) {
                        depth--;
                    }
                }
                tok = SqlUtil.fetchNext(lookahead);
            } while (tok != null && Chars.equals(tok, ','));
            if (tok == null) {
                return false;
            }
            if (isUpdateKeyword(tok)) {
                return true;
            }
            if (isInsertKeyword(tok)) {
                // Neither the options, nor the target, nor a column name can be SELECT or VALUES
                // unless quoted, so the first of the two that follows names the INSERT's rows.
                while ((tok = SqlUtil.fetchNext(lookahead)) != null) {
                    if (isValuesKeyword(tok)) {
                        return true;
                    }
                    if (isSelectKeyword(tok)) {
                        return false;
                    }
                }
            }
            return false;
        } catch (SqlException e) {
            // An unclosed quote, which the parse reports when it reads the same text, unless it
            // finds an earlier error.
            return false;
        } finally {
            viewLexers.release(lookahead);
        }
    }

    private boolean isIncludePrevailing(GenericLexer lexer, CharSequence tok) throws SqlException {
        if (isIncludeKeyword(tok)) {
            tok = tok(lexer, "'prevailing'");
            if (isPrevailingKeyword(tok)) {
                return true;
            }
            throw SqlException.$(lexer.lastTokenPosition(), "'prevailing' expected");
        }
        return false;
    }

    /**
     * Looks past a run of {@code AUDITED} and {@code OVERRIDABLE} words, starting just after the
     * first of them, to decide whether they mark a declaration. A variable name after them makes
     * them markers. So does {@code SELECT}, or {@code :=} straight after them or after one more
     * token - text that a query opening with a table name cannot continue with. There the
     * declaration lacks its variable, or the variable its {@code @}, and the marker loop reports
     * that. Anything else leaves the words to the query, where the first names a table and the
     * next, if any, its alias.
     */
    private boolean isMarkedDeclarationAhead(CharSequence content, int from) {
        final GenericLexer lookahead = borrowLookaheadLexer(content, from);
        try {
            CharSequence tok = SqlUtil.fetchNext(lookahead);
            while (tok != null && (isAuditedKeyword(tok) || isOverridableKeyword(tok))) {
                tok = SqlUtil.fetchNext(lookahead);
            }
            if (tok == null) {
                return false;
            }
            if (tok.charAt(0) == '@' || isSelectKeyword(tok) || Chars.equals(tok, ":=")) {
                return true;
            }
            tok = SqlUtil.fetchNext(lookahead);
            return tok != null && Chars.equals(tok, ":=");
        } catch (SqlException e) {
            // An unclosed quote, which the parse reports when it reads the same text.
            return false;
        } finally {
            viewLexers.release(lookahead);
        }
    }

    // Returns true when a column without an explicit alias needs one in a materialized view's SQL, see
    // validateMatViewQuery(): a column whose generated name is not a valid column name, and, under the explicit name
    // rules, a computed column or a plain column reference whose name another column of its select list took. The
    // expression alias rules name a prefixed wildcard, such as b.*, "*" with protective quotes.
    private boolean isMatViewAliasRequired(QueryColumn column, boolean isExplicitNameRequired) {
        final CharSequence name = column.getName();
        final ExpressionNode ast = column.getAst();
        if (ast.isWildcard()) {
            return !Chars.equals(name, '*') && !Chars.equals(name, "\"*\"");
        }
        return !TableUtils.isValidColumnName(name, configuration.getMaxFileNameLength())
                || isExplicitNameRequired && (ast.type != ExpressionNode.LITERAL || !Chars.equals(name, generateColumnReferenceAlias(ast)));
    }

    // True while the parse is in the text of the window WHEN policy that validateWindowExpiryPredicate()
    // checks, and not in the current policy or a view body that a read of the view expands.
    private boolean isParsingOwnExpiryPredicateText() {
        return isParsingExpiryPredicate && viewExpansionDepth == 0 && expiringTablesBeingExpanded.size() == 0;
    }

    /**
     * Reports whether the token after the one just read is {@code keyword}, and hands it back to the lexer
     * so the caller sees it again. {@code keyword} is lower case.
     */
    private boolean isNextTokKeyword(GenericLexer lexer, CharSequence keyword) throws SqlException {
        final CharSequence next = optTok(lexer);
        if (next == null) {
            return false;
        }
        final boolean isKeyword = Chars.equalsLowerCaseAscii(next, keyword);
        lexer.unparseLast();
        return isKeyword;
    }

    private boolean isUnboundedPreceding(GenericLexer lexer, CharSequence tok) throws SqlException {
        if (isUnboundedKeyword(tok)) {
            tok = tok(lexer, "'preceding'");
            if (isPrecedingKeyword(tok)) {
                return true;
            }
            throw SqlException.$(lexer.lastTokenPosition(), "'preceding' expected");
        }
        return false;
    }

    private boolean isUnexpectedRightParenInTopLevelSelect(CharSequence tok) {
        return Chars.equals(tok, ')') && !(subQueryMode || createTableMode || copyMode || createViewMode);
    }

    /**
     * Looks ahead from {@code from}, just after {@code :=} or at the start of a list member, to
     * decide whether what follows is a value list rather than a parenthesised scalar. Only a comma directly inside the outermost brackets makes
     * it a list - commas nested in a function call or an inner bracket belong to that call. The
     * lookahead reads tokens, as {@link #borrowLookaheadLexer} describes, so a comma inside quoted
     * text or a comment is never mistaken for a separator.
     */
    private boolean isValueListAhead(CharSequence content, int from) {
        final GenericLexer lookahead = borrowLookaheadLexer(content, from);
        try {
            CharSequence tok = SqlUtil.fetchNext(lookahead);
            if (tok == null || !Chars.equals(tok, '(')) {
                return false;
            }
            // A bracketed subquery is not a list. Its select list, ORDER BY and GROUP BY put commas
            // at the very depth a separator sits at, so without this a subquery would be read as a
            // list and reported as a misused one, rather than getting the error that describes what
            // was actually written. A subquery may open with its own DECLARE, whose declarations
            // are comma-separated too.
            tok = SqlUtil.fetchNext(lookahead);
            if (tok == null || isSelectKeyword(tok) || isWithKeyword(tok) || isDeclareKeyword(tok)) {
                return false;
            }
            // An empty bracket pair is a list with nothing in it, never a scalar. Claiming it here
            // costs nothing - it is invalid either way - and buys an error that names the mistake
            // instead of the arity complaint the scalar parse produces for the same text.
            if (Chars.equals(tok, ')')) {
                return true;
            }
            int depth = 1;
            do {
                if (Chars.equals(tok, '(') || Chars.equals(tok, '[')) {
                    depth++;
                } else if (Chars.equals(tok, ')') || Chars.equals(tok, ']')) {
                    if (--depth == 0) {
                        // closed the outermost bracket without meeting a separator
                        return false;
                    }
                } else if (depth == 1 && Chars.equals(tok, ',')) {
                    return true;
                }
                tok = SqlUtil.fetchNext(lookahead);
            } while (tok != null);
            return false;
        } catch (SqlException e) {
            // An unclosed quote, which the parse reports when it reads the same text.
            return false;
        } finally {
            viewLexers.release(lookahead);
        }
    }

    private ExpressionNode literal(GenericLexer lexer, CharSequence name) {
        return literal(name, lexer.lastTokenPosition());
    }

    private ExpressionNode literal(CharSequence name, int position) {
        // this can never be null in its current contexts
        // every time this function is called is after lexer.unparse(), which ensures non-null token.
        return expressionNodePool.next().of(ExpressionNode.LITERAL, unquote(name), 0, position);
    }

    private @NotNull CreateTableColumnModel newCreateTableColumnModel(
            CharSequence columnName,
            int columnNamePos
    ) throws SqlException {
        if (createTableOperationBuilder.getColumnModel(columnName) != null) {
            throw SqlException.duplicateColumn(columnNamePos, columnName);
        }
        CreateTableColumnModel model = createTableColumnModelPool.next();
        model.setColumnNamePos(columnNamePos);
        createTableOperationBuilder.addColumnModel(columnName, model);
        return model;
    }

    private ExpressionNode nextLiteral(CharSequence token, int position) {
        return SqlUtil.nextLiteral(expressionNodePool, token, position);
    }

    /**
     * Returns the offset of the first token at or after {@code from}, or the length of
     * {@code content} when no token follows. It skips comments as the parse does, see
     * {@link #borrowLookaheadLexer}.
     */
    private int nextTokenPosition(CharSequence content, int from) {
        final GenericLexer lookahead = borrowLookaheadLexer(content, from);
        try {
            return SqlUtil.fetchNext(lookahead) != null ? lookahead.lastTokenPosition() : content.length();
        } catch (SqlException e) {
            // An unclosed quote, which is where the next token starts.
            return lookahead.lastTokenPosition();
        } finally {
            viewLexers.release(lookahead);
        }
    }

    private CharSequence notTermTok(GenericLexer lexer) throws SqlException {
        CharSequence tok = tok(lexer, "')' or ','");
        if (isFieldTerm(tok)) {
            throw err(lexer, tok, "missing column definition");
        }
        return tok;
    }

    private CharSequence optTok(GenericLexer lexer) throws SqlException {
        CharSequence tok = SqlUtil.fetchNext(lexer);
        if (tok == null || (subQueryMode && Chars.equals(tok, ')') && !pivotMode)) {
            return null;
        }
        return tok;
    }

    private CharSequence optTokAfterGroupingSets(GenericLexer lexer) throws SqlException {
        CharSequence tok = optTok(lexer);
        if (tok != null && Chars.equals(tok, ',')) {
            throw SqlException.$(lexer.lastTokenPosition(),
                    "grouping items after ROLLUP, CUBE, or GROUPING SETS are not supported");
        }
        return tok;
    }

    private ExecutionModel parse0(GenericLexer lexer, SqlExecutionContext executionContext, SqlParserCallback sqlParserCallback) throws SqlException {
        // Capture the read-filter toggle for this whole parse (the row-expiry cleanup job disables it).
        // The context is also kept for the per-table refinement: the mat-view refresh context keeps the
        // filter on every table except the base.
        rowExpiryReadPolicy = executionContext.getExpiryReadPolicy();
        expiryFilterExecutionContext = executionContext;
        // ANCHOR is a live-view-only clause. A live-view re-compile (the refresh
        // worker, the startup graph build, CREATE's own validating compile of the
        // stored SELECT) parses the view's SELECT as a plain query with this flag
        // set; parseCreateLiveView turns it on for the CREATE body itself, where
        // the flag is still false. Every other statement rejects the clause.
        expressionParser.setAnchorAllowed(executionContext.isLiveViewCompile());
        securityContext = executionContext.getSecurityContext();
        // The client's variables reach the statements that read them: queries, and the query of
        // an INSERT. Statements that keep their text for later never parse them, because the text
        // is all that is parsed again: CREATE TABLE AS compiles its query again when it executes,
        // views and materialized views keep their query as their definition, and the WAL applies
        // an UPDATE from its text. Parsing them for such a statement would fail it on variables
        // it does not read, and would record the views their values read as views the statement
        // reads.
        queryVariablesModel = null;
        final CharSequence tok = tok(lexer, "'create', 'rename' or 'select'");

        if (isExplainKeyword(tok)) {
            int format = parseExplainOptions(lexer, tok);
            ExecutionModel model = parseExplain(lexer, executionContext, sqlParserCallback);
            ExplainModel explainModel = explainModelPool.next();
            explainModel.setFormat(format);
            explainModel.setModel(model);
            return explainModel;
        }

        if (isSelectKeyword(tok)) {
            return parseSelect(lexer, sqlParserCallback, parseQueryVariables(lexer, executionContext, sqlParserCallback));
        }

        if (isCreateKeyword(tok)) {
            return parseCreate(lexer, executionContext, sqlParserCallback);
        }

        if (isUpdateKeyword(tok)) {
            return parseUpdate(lexer, sqlParserCallback, null);
        }

        if (isRenameKeyword(tok)) {
            return parseRenameStatement(lexer);
        }

        if (isInsertKeyword(tok)) {
            return parseInsert(lexer, sqlParserCallback, null, executionContext);
        }

        if (isCopyKeyword(tok)) {
            return parseCopy(lexer, sqlParserCallback);
        }

        if (isWithKeyword(tok)) {
            return parseWith(lexer, executionContext, sqlParserCallback);
        }

        if (isCompileKeyword(tok)) {
            return parseCompileView(lexer);
        }

        if (isFromKeyword(tok)) {
            throw SqlException.$(lexer.lastTokenPosition(), "Did you mean 'select * from'?");
        }

        return parseSelect(lexer, sqlParserCallback, parseQueryVariables(lexer, executionContext, sqlParserCallback));
    }

    /**
     * @param isTopLevel whether the query is a view body, which opens with its own top-level
     *                   DECLARE block, rather than a sub-query of the query being parsed
     */
    private IQueryModel parseAsSubQuery(
            GenericLexer lexer,
            @Nullable LowerCaseCharSequenceObjHashMap<WithClauseModel> withClauses,
            boolean useTopLevelWithClauses,
            SqlParserCallback sqlParserCallback,
            LowerCaseCharSequenceObjHashMap<ExpressionNode> decls,
            boolean overrideDeclare,
            boolean isTopLevel
    ) throws SqlException {
        IQueryModel model;
        final int digitLo = digit;
        this.subQueryMode = true;
        try {
            model = parseDml(lexer, withClauses, lexer.getPosition(), useTopLevelWithClauses, sqlParserCallback, decls, overrideDeclare, isTopLevel);
        } finally {
            this.subQueryMode = false;
        }
        // A sub-query parsed while the parser expands a view is text of that view, and a sub-query of an expression
        // there reads its tables through the view, see IQueryModel.isWrittenInView(). parseDeclaredQuery() parses a
        // copy of a declared sub-query with the views expanded since the declaration parked, so the copy of one the
        // statement declared is text of the statement, wherever a view reads it.
        model.setWrittenInView(viewsBeingCompiled.size() > 0);
        if (declaredValueDepth > 0) {
            // for addDeclaredQueries(), should a declared value hold this sub-query
            declaredValueQueryModels.add(model);
            declaredValueQueryDigits.add(digitLo);
        }
        return model;
    }

    private IQueryModel parseAsSubQueryAndExpectClosingBrace(
            GenericLexer lexer,
            LowerCaseCharSequenceObjHashMap<WithClauseModel> withClauses,
            boolean useTopLevelWithClauses,
            SqlParserCallback sqlParserCallback,
            LowerCaseCharSequenceObjHashMap<ExpressionNode> decls
    ) throws SqlException {
        final IQueryModel model = parseAsSubQuery(lexer, withClauses, useTopLevelWithClauses, sqlParserCallback, decls, false);
        expectTok(lexer, ')');
        return model;
    }

    private ExecutionModel parseCompileView(GenericLexer lexer) throws SqlException {
        expectTok(lexer, "view");

        CharSequence tok = tok(lexer, "view name");
        final TableToken tt = getVisibleTableTokenIfExists(unquote(tok));
        if (tt == null) {
            throw SqlException.viewDoesNotExist(lexer.lastTokenPosition(), tok);
        }
        if (!tt.isView()) {
            throw SqlException.$(lexer.lastTokenPosition(), "view expected, got table");
        }

        final CompileViewModel model = compileViewModelPool.next();
        model.setTableNameExpr(nextLiteral(unquote(tok), lexer.lastTokenPosition()));

        tok = optTok(lexer);
        if (tok != null && !Chars.equals(tok, ';')) {
            throw errUnexpected(lexer, tok);
        }

        final IQueryModel queryModel = queryModelPool.next();
        model.setQueryModel(queryModel);

        compileViewQuery(queryModel, tt, lexer.lastTokenPosition());
        return model;
    }

    private ExecutionModel parseCopy(GenericLexer lexer, SqlParserCallback sqlParserCallback) throws SqlException {
        @Nullable ExpressionNode target = null;
        @Nullable CharSequence selectText = null;
        CharSequence tok = tok(lexer, "copy source");
        int startOfSelect = 0;

        if (tok.length() == 1 && tok.charAt(0) == '(') {
            startOfSelect = lexer.getPosition();
            copyMode = true;
            try {
                parseDml(lexer, startOfSelect, sqlParserCallback);
                final int endOfSelect = lexer.getPosition() - 1;
                selectText = lexer.getContent().subSequence(startOfSelect, endOfSelect);
                expectTok(lexer, ')');
            } finally {
                copyMode = false;
            }
        } else {
            lexer.unparseLast();
            target = expectExpr(lexer, sqlParserCallback);
        }

        tok = tok(lexer, "'from' or 'to' or 'cancel'");

        ExportModel model = copyModelPool.next();
        if (isCancelKeyword(tok)) {
            model.setCancel(true);
            model.setTarget(target);

            tok = optTok(lexer);
            // no more tokens or ';' should indicate end of statement
            if (tok == null || Chars.equals(tok, ';')) {
                return model;
            }

            throw errUnexpected(lexer, tok);
        }

        if (isFromKeyword(tok) || isToKeyword(tok)) {
            tok = GenericLexer.immutableOf(tok);
            final ExpressionNode fileName = expectExpr(lexer, sqlParserCallback);
            if (fileName.token.length() < 3 && Chars.startsWith(fileName.token, '\'')) {
                throw SqlException.$(fileName.position, "file name expected");
            }

            model.setTarget(target);
            model.setSelectText(selectText, startOfSelect);
            model.setFileName(fileName);
        }

        if (isFromKeyword(tok)) {
            if (Chars.isBlank(configuration.getSqlCopyInputRoot())) {
                throw SqlException.$(lexer.lastTokenPosition(), "COPY is disabled ['cairo.sql.copy.root' is not set?]");
            }
            if (selectText != null) {
                throw SqlException.$(startOfSelect, "subqueries are not supported for `COPY-FROM`");
            }

            model.setType(ExportModel.COPY_TYPE_FROM);

            tok = optTok(lexer);
            if (tok != null && isWithKeyword(tok)) {
                tok = tok(lexer, "copy option");
                while (tok != null && !isSemicolon(tok)) {
                    if (isHeaderKeyword(tok)) {
                        model.setHeader(isTrueKeyword(tok(lexer, "'true' or 'false'")));
                        tok = optTok(lexer);
                    } else if (isPartitionKeyword(tok)) {
                        expectTok(lexer, "by");
                        tok = tok(lexer, "year month day hour none");
                        int partitionBy = parsePartitionByMinutes(lexer, tok, lexer.lastTokenPosition());
                        if (partitionBy < 0) {
                            partitionBy = PartitionBy.fromString(tok);
                        }
                        if (partitionBy < 0) {
                            throw SqlException.$(lexer.getPosition(), "'NONE', 'HOUR', 'DAY', 'WEEK', 'MONTH', 'YEAR' or '<n> MINUTES' expected");
                        }
                        model.setPartitionBy(partitionBy);
                        tok = optTok(lexer);
                    } else if (isTimestampKeyword(tok)) {
                        tok = tok(lexer, "timestamp column name expected");
                        CharSequence columnName = GenericLexer.immutableOf(unquote(tok));
                        if (!TableUtils.isValidColumnName(columnName, configuration.getMaxFileNameLength())) {
                            throw SqlException.$(lexer.getPosition(), "timestamp column name contains invalid characters");
                        }
                        model.setTimestampColumnName(columnName);
                        tok = optTok(lexer);
                    } else if (isFormatKeyword(tok)) {
                        tok = tok(lexer, "timestamp format expected");
                        CharSequence format = GenericLexer.immutableOf(unquote(tok));
                        model.setTimestampFormat(format);
                        tok = optTok(lexer);
                    } else if (isOnKeyword(tok)) {
                        expectTok(lexer, "error");
                        tok = tok(lexer, "skip_column skip_row abort");
                        if (Chars.equalsIgnoreCase(tok, "skip_column")) {
                            model.setAtomicity(Atomicity.SKIP_COL);
                        } else if (Chars.equalsIgnoreCase(tok, "skip_row")) {
                            model.setAtomicity(Atomicity.SKIP_ROW);
                        } else if (Chars.equalsIgnoreCase(tok, "abort")) {
                            model.setAtomicity(Atomicity.SKIP_ALL);
                        } else {
                            throw SqlException.$(lexer.getPosition(), "invalid 'on error' copy option found");
                        }
                        tok = optTok(lexer);
                    } else if (isDelimiterKeyword(tok)) {
                        tok = tok(lexer, "timestamp character expected");
                        CharSequence delimiter = GenericLexer.immutableOf(unquote(tok));
                        if (delimiter == null || delimiter.length() != 1) {
                            throw SqlException.$(lexer.getPosition(), "delimiter is empty or contains more than 1 character");
                        }
                        char delimiterChar = delimiter.charAt(0);
                        if (delimiterChar > 127) {
                            throw SqlException.$(lexer.getPosition(), "delimiter is not an ascii character");
                        }
                        model.setDelimiter((byte) delimiterChar);
                        tok = optTok(lexer);
                    } else {
                        throw SqlException.$(lexer.lastTokenPosition(), "unexpected option");
                    }
                }
            } else if (tok != null && !isSemicolon(tok)) {
                throw SqlException.$(lexer.lastTokenPosition(), "'with' expected");
            }
            return model;
        }

        if (isToKeyword(tok)) {
            // Disable COPY TO when export root is not configured
            if (Chars.isBlank(configuration.getSqlCopyExportRoot())) {
                throw SqlException.$(lexer.lastTokenPosition(), "COPY TO is disabled ['cairo.sql.copy.export.root' is not set?]");
            }

            tok = optTok(lexer);
            model.setType(ExportModel.COPY_TYPE_TO);
            if (tok == null || isSemicolon(tok)) {
                return model;
            }
            if (!isWithKeyword(tok)) {
                throw SqlException.$(lexer.lastTokenPosition(), "'with' expected");
            }
            tok = tok(lexer, "copy option");
            while (tok != null && !isSemicolon(tok)) {
                final int optionCode = ExportModel.getExportOption(tok);
                switch (optionCode) {
                    case ExportModel.COPY_OPTION_FORMAT:
                        // only support parquet for now
                        tok = tok(lexer, "'parquet'");
                        if (isParquetKeyword(tok)) {
                            model.setFormat(ExportModel.COPY_FORMAT_PARQUET);
                            model.setParquetDefaults(configuration);
                        } else {
                            throw SqlException.$(lexer.lastTokenPosition(), "unsupported format, only 'parquet' is supported");
                        }
                        break;
                    case ExportModel.COPY_OPTION_PARTITION_BY:
                        final ExpressionNode partitionByExpr = expectPartitionByLiteral(lexer);
                        final int partitionBy = PartitionBy.fromString(partitionByExpr.token);
                        if (partitionBy < 0) {
                            throw SqlException.$(lexer.lastTokenPosition(), "invalid partition by option: ").put(partitionByExpr.token);
                        }
                        model.setPartitionBy(partitionBy);
                        break;
                    case ExportModel.COPY_OPTION_SIZE_LIMIT:
                        // todo: add this when table writer has appropriate support for it
                        throw SqlException.$(lexer.lastTokenPosition(), "size limit is not yet supported");
                    case ExportModel.COPY_OPTION_COMPRESSION_CODEC:
                        ExpressionNode codecExpr = expectLiteral(lexer);
                        int codec = ParquetCompression.getCompressionCodec(codecExpr.token);
                        if (codec < 0) {
                            SqlException e = SqlException.$(codecExpr.position, "invalid compression codec[").put(codecExpr.token).put("], expected one of: ");
                            ParquetCompression.addCodecNamesToException(e);
                            throw e;
                        }
                        model.setCompressionCodec(codec);
                        break;
                    case ExportModel.COPY_OPTION_COMPRESSION_LEVEL:
                        model.setCompressionLevel(expectInt(lexer), lexer.lastTokenPosition());
                        break;
                    case ExportModel.COPY_OPTION_ROW_GROUP_SIZE:
                        model.setRowGroupSize(expectInt(lexer));
                        break;
                    case ExportModel.COPY_OPTION_DATA_PAGE_SIZE:
                        model.setDataPageSize(expectInt(lexer));
                        break;
                    case ExportModel.COPY_OPTION_RAW_ARRAY_ENCODING:
                        model.setRawArrayEncoding(expectBoolean(lexer));
                        break;
                    case ExportModel.COPY_OPTION_STATISTICS_ENABLED:
                        model.setStatisticsEnabled(expectBoolean(lexer));
                        break;
                    case ExportModel.COPY_OPTION_PARQUET_VERSION:
                        int parquetVersion = expectInt(lexer);
                        if (parquetVersion != ExportModel.PARQUET_VERSION_V1 && parquetVersion != ExportModel.PARQUET_VERSION_V2) {
                            throw SqlException.$(lexer.lastTokenPosition(), "invalid parquet version: ").put(parquetVersion).put(", expected 1 or 2");
                        }
                        model.setParquetVersion(parquetVersion);
                        break;
                    case ExportModel.COPY_OPTION_BLOOM_FILTER_COLUMNS:
                        ExpressionNode bloomFilterColumnsExpr = expectStringLiteral(lexer);
                        model.setBloomFilterColumns(GenericLexer.unquote(bloomFilterColumnsExpr.token), Chars.isQuoted(bloomFilterColumnsExpr.token) ? bloomFilterColumnsExpr.position + 1 : bloomFilterColumnsExpr.position);
                        break;
                    case ExportModel.COPY_OPTION_BLOOM_FILTER_FPP:
                        double fpp = expectDouble(lexer);
                        if (!Double.isFinite(fpp) || fpp <= 0 || fpp >= 1) {
                            throw SqlException.$(lexer.lastTokenPosition(), "bloom_filter_fpp must be between 0 and 1 (exclusive)");
                        }
                        model.setBloomFilterFpp(fpp);
                        break;
                    case ExportModel.COPY_OPTION_UNKNOWN:
                        throw SqlException.$(lexer.lastTokenPosition(), "unrecognised option [option=")
                                .put(tok).put(']');
                }
                tok = optTok(lexer);
            }
            return model;
        }
        throw errUnexpected(lexer, tok);
    }

    private ExecutionModel parseCreate(
            GenericLexer lexer,
            SqlExecutionContext executionContext,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        CharSequence tok = tok(lexer, "'atomic' or 'table' or 'batch' or 'materialized' or 'view' or 'or replace'");
        if (isOrKeyword(tok)) {
            // we need to skip OR REPLACE, it is handled in an executor
            expectTok(lexer, "replace");
            tok = tok(lexer, "'view'");
        }
        if (isViewKeyword(tok)) {
            return parseCreateView(lexer, executionContext, sqlParserCallback);
        }
        if (isLiveKeyword(tok)) {
            if (!configuration.isLiveViewEnabled()) {
                throw SqlException.$(lexer.lastTokenPosition(), "live views are disabled");
            }
            // A view created with no refresh worker would never seed, never drain and never serve
            // a row, while WalPurgeJob would have to hold the base WAL from its genesis seqTxn
            // forever on its behalf. Refuse it here rather than hand back a view that only looks
            // created. buildViewGraphs applies the same predicate to views already on disk.
            if (configuration.getLiveViewRefreshWorkerCount() < 1) {
                throw SqlException.$(lexer.lastTokenPosition(), "live view refresh is disabled, set ")
                        .put(PropertyKey.LIVE_VIEW_REFRESH_WORKER_COUNT.getPropertyPath())
                        .put(" to a positive value");
            }
            // The CREATE body is the one place ANCHOR is written by hand, and it
            // parses with isLiveViewCompile() still false (only the later re-compile
            // of the stored SELECT sets that). Restore the flag afterwards so a
            // failed CREATE cannot leave ANCHOR enabled for the next expr() call.
            expressionParser.setAnchorAllowed(true);
            try {
                return parseCreateLiveView(lexer, executionContext, sqlParserCallback);
            } finally {
                expressionParser.setAnchorAllowed(executionContext.isLiveViewCompile());
            }
        }
        if (isMaterializedKeyword(tok)) {
            if (!configuration.isMatViewEnabled()) {
                throw SqlException.$(lexer.lastTokenPosition(), "materialized views are disabled");
            }
            return parseCreateMatView(lexer, executionContext, sqlParserCallback);
        }
        return parseCreateTable(lexer, tok, executionContext, sqlParserCallback);
    }

    private ExecutionModel parseCreateLiveView(
            GenericLexer lexer,
            SqlExecutionContext executionContext,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        final CreateLiveViewOperationBuilderImpl builder = createLiveViewOperationBuilder;
        builder.clear();

        expectTok(lexer, "view");

        // optional IF NOT EXISTS
        CharSequence tok = tok(lexer, "live view name");
        if (isIfKeyword(tok)) {
            expectTok(lexer, "not");
            expectTok(lexer, "exists");
            builder.setIgnoreIfExists(true);
            tok = tok(lexer, "live view name");
        }

        // view name - apply the same normalization as CREATE TABLE / MATERIALIZED
        // VIEW: strip a leading public. schema, reject an unquoted keyword name, and
        // reject dots/slashes. Without this the live-view path diverged (accepting
        // keyword names and a public. prefix that the other CREATE paths normalize).
        tok = sansPublicSchema(tok, lexer);
        assertNameIsQuotedOrNotAKeyword(tok, lexer.lastTokenPosition());
        final String liveViewName = Chars.toString(assertNoDotsAndSlashes(GenericLexer.unquote(tok), lexer.lastTokenPosition()));
        builder.setViewName(liveViewName);
        builder.setViewNamePosition(lexer.lastTokenPosition());

        // FLUSH EVERY <duration> -- required
        tok = tok(lexer, "'flush'");
        if (!isFlushKeyword(tok)) {
            throw SqlException.position(lexer.lastTokenPosition()).put("'flush every <duration>' expected");
        }
        expectTok(lexer, "every");
        CharSequence flushTok = tok(lexer, "flush every duration");
        int flushPos = lexer.lastTokenPosition();
        long flushValue = LiveViewDefinition.parseDurationValue(flushTok, flushPos);
        char flushUnit = LiveViewDefinition.parseDurationUnit(flushTok, flushPos);
        long flushMicros = LiveViewDefinition.toMicrosChecked(flushValue, flushUnit, flushPos);
        if (flushValue == 0 || flushMicros < 100_000) {
            throw SqlException.$(flushPos, "live view FLUSH EVERY must be at least 100ms");
        }
        builder.setFlushEveryInterval(flushValue);
        builder.setFlushEveryIntervalUnit(flushUnit);

        // Defaults: IN MEMORY = FLUSH EVERY; PARTITION BY = base table's scheme.
        // IN MEMORY is the user-facing knob for the in-memory tier's retention
        // window. Parsed, bounded by cairo.live.view.in.memory.max, and persisted
        // into _lv.
        long inMemoryValue = flushValue;
        char inMemoryUnit = flushUnit;
        long inMemoryMicros = flushMicros;
        boolean inMemorySpecified = false;
        boolean partitionBySpecified = false;
        boolean startFromSpecified = false;

        // Clauses: IN MEMORY <duration>, PARTITION BY <unit>, START FROM <start>.
        // Any of the three may appear, in any order, before AS, but each at most
        // once - a repeat is rejected so a typo'd second clause does not silently
        // overwrite the first. START FROM is the only mandatory one; the check for
        // it sits below, once AS terminates the clause list.
        tok = tok(lexer, "'in', 'partition', 'start', or 'as'");
        while (true) {
            if (isInKeyword(tok)) {
                if (inMemorySpecified) {
                    throw SqlException.$(lexer.lastTokenPosition(), "live view IN MEMORY clause specified more than once");
                }
                expectTok(lexer, "memory");
                CharSequence memTok = tok(lexer, "in memory duration");
                int memPos = lexer.lastTokenPosition();
                inMemoryValue = LiveViewDefinition.parseDurationValue(memTok, memPos);
                inMemoryUnit = LiveViewDefinition.parseDurationUnit(memTok, memPos);
                inMemoryMicros = LiveViewDefinition.toMicrosChecked(inMemoryValue, inMemoryUnit, memPos);
                if (inMemoryMicros < flushMicros) {
                    SqlException ex = SqlException.position(memPos)
                            .put("live view IN MEMORY must be at least FLUSH EVERY (")
                            .put(flushValue)
                            .put(displayDurationUnit(flushUnit))
                            .put(')');
                    throw ex;
                }
                if (inMemoryMicros > configuration.getLiveViewInMemoryMaxMicros()) {
                    SqlException ex = SqlException.position(memPos)
                            .put("live view IN MEMORY must be at most cairo.live.view.in.memory.max (");
                    appendDurationFromMicros(ex, configuration.getLiveViewInMemoryMaxMicros());
                    ex.put(')');
                    throw ex;
                }
                inMemorySpecified = true;
                builder.setInMemoryInterval(inMemoryValue);
                builder.setInMemoryIntervalUnit(inMemoryUnit);
                tok = tok(lexer, "next clause or 'as'");
            } else if (isPartitionKeyword(tok)) {
                if (partitionBySpecified) {
                    throw SqlException.$(lexer.lastTokenPosition(), "live view PARTITION BY clause specified more than once");
                }
                expectTok(lexer, "by");
                tok = tok(lexer, "year month week day hour");
                int partPos = lexer.lastTokenPosition();
                int partitionBy = parsePartitionByMinutes(lexer, tok, partPos);
                if (partitionBy < 0) {
                    partitionBy = PartitionBy.fromString(tok);
                }
                if (partitionBy < 0) {
                    throw SqlException.$(partPos, "'HOUR', 'DAY', 'WEEK', 'MONTH', 'YEAR' or '<n> MINUTES' expected");
                }
                // The LV's on-disk tier is a WAL-backed table, and WAL tables
                // require a partition scheme. Explicit PARTITION BY NONE would
                // fail downstream with a confusing "WAL is only supported for
                // partitioned tables" error; reject up front with an LV-specific
                // message instead.
                if (partitionBy == PartitionBy.NONE) {
                    throw SqlException.$(partPos,
                            "live view PARTITION BY NONE is not supported; live views must be partitioned");
                }
                builder.setPartitionBy(partitionBy);
                partitionBySpecified = true;
                tok = tok(lexer, "next clause or 'as'");
            } else if (isStartKeyword(tok)) {
                if (startFromSpecified) {
                    throw SqlException.$(lexer.lastTokenPosition(), "live view START FROM clause specified more than once");
                }
                expectTok(lexer, "from");
                tok = tok(lexer, "'now', 'beginning' or a timestamp literal");
                final int startPos = lexer.lastTokenPosition();
                if (isNowKeyword(tok)) {
                    builder.setStartFromNow();
                    startFromSpecified = true;
                    tok = tok(lexer, "next clause or 'as'");
                    // NOW is grammar, not the now() function: the view resolves it to a single
                    // clock reading at CREATE and persists that. Reject the call syntax rather
                    // than letting the '(' fall through to a bare "'as' expected".
                    if (Chars.equals(tok, '(')) {
                        throw SqlException.$(lexer.lastTokenPosition(), "live view START FROM NOW does not take arguments");
                    }
                } else if (isBeginningKeyword(tok)) {
                    builder.setStartFromBeginning();
                    startFromSpecified = true;
                    tok = tok(lexer, "next clause or 'as'");
                } else if (isNullKeyword(tok)) {
                    throw SqlException.$(startPos, "live view START FROM does not accept NULL");
                } else if (tok.length() > 1 && tok.charAt(0) == '\'' && tok.charAt(tok.length() - 1) == '\'') {
                    // Single quotes only: a double-quoted or back-quoted token is an identifier
                    // in QuestDB SQL, and the boundary is a constant, not a name.
                    //
                    // The literal is parsed at CREATE, not here: its precision follows the base
                    // table's designated timestamp type (MICRO or NANO), which the parser cannot
                    // see. CairoEngine.createLiveView resolves it against the base's driver.
                    builder.setStartFromTimestamp(Chars.toString(GenericLexer.unquote(tok)), startPos);
                    startFromSpecified = true;
                    tok = tok(lexer, "next clause or 'as'");
                } else {
                    throw SqlException.$(startPos, "'now', 'beginning' or a quoted timestamp literal expected");
                }
            } else if (isBackfillKeyword(tok)) {
                throw SqlException.$(lexer.lastTokenPosition(), "live view BACKFILL is not supported, use START FROM BEGINNING");
            } else {
                break;
            }
        }

        if (!inMemorySpecified) {
            // IN MEMORY defaults to FLUSH EVERY when omitted, so the same
            // cairo.live.view.in.memory.max cap that bounds the explicit clause
            // must bound the default too. Otherwise a large FLUSH EVERY (which
            // has no upper bound of its own) silently retains more than the cap
            // in the in-memory tier.
            if (inMemoryMicros > configuration.getLiveViewInMemoryMaxMicros()) {
                SqlException ex = SqlException.position(flushPos)
                        .put("live view FLUSH EVERY must be at most cairo.live.view.in.memory.max (");
                appendDurationFromMicros(ex, configuration.getLiveViewInMemoryMaxMicros());
                ex.put(") because IN MEMORY defaults to FLUSH EVERY");
                throw ex;
            }
            builder.setInMemoryInterval(inMemoryValue);
            builder.setInMemoryIntervalUnit(inMemoryUnit);
        }

        // expect AS
        if (!isAsKeyword(tok)) {
            throw SqlException.position(lexer.lastTokenPosition()).put("'as' expected");
        }

        // START FROM decides which base rows the view ever contains, and the answer
        // differs by orders of magnitude between NOW and BEGINNING. There is no
        // defensible default, so the clause is mandatory: point at the AS that closed
        // the clause list, which is where the missing clause belongs.
        if (!startFromSpecified) {
            throw SqlException.$(lexer.lastTokenPosition(),
                    "live view requires a START FROM clause, one of 'START FROM NOW', 'START FROM BEGINNING' or 'START FROM <timestamp>'");
        }

        // parse SELECT
        int selectStart = lexer.getPosition();
        tok = tok(lexer, "'(' or 'select'");
        boolean hasParens = Chars.equals(tok, '(');
        if (hasParens) {
            // Skip past the opening parenthesis so the captured SELECT text stays
            // balanced; otherwise the stored SQL keeps the leading '(' but drops
            // the trailing ')', and recompiling it later fails with "')' expected".
            selectStart = lexer.getPosition();
        } else {
            lexer.unparseLast();
        }
        final ExpiryReadPolicy previousExpiryReadPolicy = executionContext.getExpiryReadPolicy();
        final CharSequence previousMaterializingViewName = executionContext.getExpiryMaterializingViewName();
        final IQueryModel queryModel;
        executionContext.setExpiryReadPolicy(ExpiryReadPolicy.REJECT, liveViewName);
        try {
            queryModel = parseDml(lexer, lexer.getPosition(), sqlParserCallback);
        } finally {
            executionContext.setExpiryReadPolicy(previousExpiryReadPolicy, previousMaterializingViewName);
        }
        if (hasParens) {
            expectTok(lexer, ")");
        }
        // A live view freezes its output schema at CREATE, but persists the SELECT text
        // verbatim and recompiles it whenever the base metadata drifts. A wildcard in the
        // top-level projection would re-expand against the new base metadata, so a base
        // ADD COLUMN - which the view otherwise treats as transparent - would widen the
        // projection past the frozen on-disk schema and the row copier would write the new
        // column into the slot of the one after it. Reject it at CREATE, mirroring the ban
        // SAMPLE BY carries for exactly the same reason (see SqlOptimiser.rewriteSampleBy).
        // The top-level projection is the only one to check: it alone fixes the view's schema,
        // and a subquery in FROM - the one shape that could hide another projection - is
        // already rejected below ("live view requires a single base table in FROM clause").
        //
        // The same walk records where each projection item sits in the CREATE statement, one
        // per output column: CairoEngine.createLiveView compiles the SELECT text on its own, so
        // its positions are relative to the SELECT, and it reports an output column of a type
        // no table can store at the position recorded here.
        final ObjList<QueryColumn> projection = queryModel.getColumns();
        for (int i = 0, n = projection.size(); i < n; i++) {
            final ExpressionNode ast = projection.getQuick(i).getAst();
            if (ast.isWildcard()) {
                throw SqlException.$(ast.position, "wildcard column select is not allowed in live view queries");
            }
            builder.addSelectColumnPosition(ast.position);
        }
        // Trim whitespace between the query and any wrapping parentheses so the
        // captured SELECT text round-trips cleanly. SHOW CREATE LIVE VIEW re-emits
        // the definition as "AS (\n<sql>\n)"; without trimming, re-parsing that
        // output would fold the surrounding newlines into the stored SQL and
        // accumulate more whitespace on every round-trip.
        final CharSequence content = lexer.getContent();
        int selectTextStart = selectStart;
        int selectTextEnd = lexer.getPosition() - (hasParens ? 1 : 0);
        while (selectTextStart < selectTextEnd && isLexerWhitespace(content.charAt(selectTextStart))) {
            selectTextStart++;
        }
        while (selectTextEnd > selectTextStart && isLexerWhitespace(content.charAt(selectTextEnd - 1))) {
            selectTextEnd--;
        }
        builder.setSelectSql(Chars.toString(content, selectTextStart, selectTextEnd), selectTextStart);
        builder.setSelectModel(queryModel);

        // extract base table name from query model
        IQueryModel from = queryModel.getNestedModel() != null ? queryModel.getNestedModel() : queryModel;
        if (from.getTableName() == null) {
            throw SqlException.$(selectStart, "live view requires a single base table in FROM clause");
        }
        builder.setBaseTableName(Chars.toString(from.getTableName()));
        // Position of the base table name in the source SQL; engine-side
        // validation rules that reject based on the base table (DEDUP keys,
        // missing designated timestamp, live-on-live) point at this offset.
        final ExpressionNode baseNameExpr = from.getTableNameExpr();
        builder.setBaseTableNamePosition(baseNameExpr != null ? baseNameExpr.position : selectStart);

        // Validate ORDER BY on each named window: CREATE-time validation requires
        // the ORDER BY column to be the base table's designated timestamp,
        // ascending. Caught at parse time so the LV never reaches the engine with a
        // shape its WAL-row-order processing can't honor.
        validateLiveViewWindowOrderBy(queryModel, from.getTableName());

        // Validate ANCHOR usage on each named window. Inline anchor expressions
        // attached to anonymous OVER (...) clauses inside SELECT columns are also
        // captured by the parser but live in the SELECT-column WindowExpressions;
        // we walk the named-window map here.
        validateLiveViewAnchors(queryModel);

        // Enforce the bare-unbounded-window rule, which validateLiveViewAnchors
        // used to carry: a PARTITION-BY-keyed window over the default frame needs
        // an ANCHOR to bound its per-partition state. Resolved per window-function
        // call rather than per window definition, because the state the rule is
        // about belongs to the calls.
        rejectBareUnboundedWindows(queryModel);

        // Defense-in-depth lead() reject. The factory-side check inside
        // CairoEngine only fires when the planner picks a window factory
        // that exposes lead - a future planner path that bypasses both
        // CachedWindowRecordCursorFactory and WindowRecordCursorFactory
        // would silently accept lead-only LVs. Surface it at the parser
        // level too. Runs before the finite-influence gate so a lead() over
        // the default frame is named for what actually disqualifies it: lead
        // reads forward and ignores the frame entirely, so "bound the frame"
        // would be advice that cannot help.
        rejectLeadInSelect(queryModel);

        // Enforce the finite-influence scope cut: unanchored ranking functions
        // (row_number / rank / dense_rank) and unbounded frame starts have no
        // finite forward influence and are rejected at CREATE. Runs after
        // validateLiveViewAnchors so the named-window anchor kinds it inspects
        // are already validated.
        validateLiveViewFiniteInfluence(queryModel);

        // Capture the (at most one) anchored named WINDOW for persistence in _lv.
        // The runtime side reads this back to compile the anchor expression and
        // build the LiveViewWindow without re-parsing the SELECT.
        builder.setAnchorSpec(captureAnchoredWindow(queryModel));

        // Hand any trailing token to the edition grammar hook, as CREATE TABLE / VIEW /
        // MATERIALIZED VIEW already do. Enterprise consumes OWNED BY '<principal>' here; the OSS
        // default rejects whatever is left over, which is what a bare trailing token did before
        // this hook existed. SHOW CREATE LIVE VIEW emits no OWNED BY clause: QuestDB records no owner.
        tok = optTok(lexer);
        return parseCreateLiveViewExt(lexer, executionContext, sqlParserCallback, tok, builder);
    }

    private LiveViewDefinition.LvAnchorSpec captureAnchoredWindow(IQueryModel queryModel) throws SqlException {
        LowerCaseCharSequenceObjHashMap<WindowExpression> named = queryModel.getNamedWindows();
        ObjList<CharSequence> keys = named.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            CharSequence keyCs = keys.getQuick(i);
            WindowExpression w = named.get(keyCs);
            if (w == null || w.getAnchorKind() == WindowExpression.ANCHOR_KIND_NONE) {
                continue;
            }
            // Per validateLiveViewAnchors, at most one anchored window survives.
            String windowName = Chars.toString(keyCs);
            byte anchorKind = w.getAnchorKind();
            String anchorExpressionSql = null;
            int anchorExpressionPosition = w.getAnchorPosition();
            if (anchorKind == WindowExpression.ANCHOR_KIND_EXPRESSION) {
                ExpressionNode expr = w.getAnchorExpression();
                if (expr != null) {
                    StringSink anchorSink = Misc.getThreadLocalSink();
                    expr.toSink(anchorSink);
                    anchorExpressionSql = anchorSink.toString();
                    anchorExpressionPosition = expr.position;
                }
            } else if (anchorKind == WindowExpression.ANCHOR_KIND_DAILY) {
                // Desugar ANCHOR DAILY 'HH:MM' [tz] into the equivalent
                // timestamp_floor / timestamp_floor_utc expression so the runtime
                // path that compiles ANCHOR EXPRESSION can drive resetPartition
                // dispatch identically. The original DAILY fields stay persisted
                // for round-tripping in SHOW CREATE LIVE VIEW.
                anchorExpressionSql = desugarDailyAnchor(w);
            }
            ObjList<String> partitionColumnNames = new ObjList<>(w.getPartitionBy().size());
            for (int j = 0, k = w.getPartitionBy().size(); j < k; j++) {
                ExpressionNode pNode = w.getPartitionBy().getQuick(j);
                if (pNode.type != ExpressionNode.LITERAL) {
                    throw SqlException.$(pNode.position,
                            "live view ANCHOR currently requires PARTITION BY to reference base columns directly");
                }
                partitionColumnNames.add(Chars.toString(pNode.token));
            }
            return new LiveViewDefinition.LvAnchorSpec(
                    windowName,
                    anchorKind,
                    anchorExpressionSql,
                    anchorExpressionPosition,
                    w.getAnchorDailyTimeUs(),
                    w.getAnchorDailyTimeZone() == null ? null : Chars.toString(w.getAnchorDailyTimeZone()),
                    w.getAnchorPosition(),
                    partitionColumnNames
            );
        }
        return null;
    }

    /**
     * Builds the desugared {@code timestamp_floor} / {@code timestamp_floor_utc}
     * expression text equivalent to {@code ANCHOR DAILY 'HH:MM' [tz]}. The runtime
     * side feeds this through the same {@code ensureAnchorFunction} path that
     * {@code ANCHOR EXPRESSION} uses, so the actual reset dispatch is identical.
     * <ul>
     *     <li>UTC midnight (no tz or {@code 'UTC'}): {@code timestamp_floor('1d', <ts>)} — a UTC tz at zero offset adds no information, so the two forms collapse into the same desugared expression.</li>
     *     <li>No-tz non-midnight: {@code timestamp_floor('1d', <ts>, '1970-01-01THH:MM:00.000000Z'::timestamp)}.</li>
     *     <li>Tz-aware: {@code timestamp_floor_utc('1d', <ts>, '1970-01-01THH:MM:00.000000Z'::timestamp, '+00:00', '<tz>')}
     *     using the UTC-encoded variant so DST fall-back keeps bucket distinctness.</li>
     * </ul>
     * <p>
     * A day-or-larger period whose anchor time lands in the hour a DST fall-back repeats
     * (e.g. {@code ANCHOR DAILY '02:30' 'Europe/Berlin'}) makes the floor non-monotone: an
     * anchor value can recur after a later one. A live view segment is one maximal run of
     * adjacent rows sharing an anchor value, so the second run opens its own accumulator
     * ({@code LiveViewWindow.processRow} resets on inequality). SAMPLE BY over the same floor
     * differs by design: its hash aggregation rejoins both runs into one bucket.
     */
    private static String desugarDailyAnchor(WindowExpression w) throws SqlException {
        ObjList<ExpressionNode> orderBy = w.getOrderBy();
        if (orderBy.size() == 0) {
            throw SqlException.$(w.getAnchorPosition(), "ANCHOR DAILY requires ORDER BY <timestamp column>");
        }
        ExpressionNode tsNode = orderBy.getQuick(0);
        if (tsNode.type != ExpressionNode.LITERAL) {
            throw SqlException.$(tsNode.position, "ANCHOR DAILY requires ORDER BY a base timestamp column");
        }
        long timeUs = w.getAnchorDailyTimeUs();
        CharSequence tz = w.getAnchorDailyTimeZone();
        // A 'UTC' tz at zero offset is a no-op: tz='UTC' and tz=null produce
        // the same buckets and the same desugared form. Collapse the UTC
        // case into the no-tz branch so the persisted anchor expression
        // skips the unnecessary timestamp_floor_utc call on the hot path.
        final boolean tzIsUtc = tz != null && Chars.equalsIgnoreCase("UTC", tz);
        StringSink sink = Misc.getThreadLocalSink();
        if ((tz == null || tzIsUtc) && timeUs == 0) {
            sink.put("timestamp_floor('1d', ").put(tsNode.token).put(')');
        } else if (tz == null) {
            sink.put("timestamp_floor('1d', ").put(tsNode.token).put(", '1970-01-01T");
            putHHMM(sink, timeUs);
            sink.put(":00.000000Z'::timestamp)");
        } else {
            sink.put("timestamp_floor_utc('1d', ").put(tsNode.token).put(", '1970-01-01T");
            putHHMM(sink, timeUs);
            sink.put(":00.000000Z'::timestamp, '+00:00', '").put(tz).put("')");
        }
        return sink.toString();
    }

    /**
     * Renders a duration in microseconds onto an asserted-wording error message,
     * picking the largest unit that divides cleanly. Mirrors the user-facing
     * grammar units accepted by {@link LiveViewDefinition#parseDurationUnit} so
     * the rendered string can be copy-pasted back into a CREATE.
     */
    private static void appendDurationFromMicros(SqlException ex, long micros) {
        if (micros > 0 && micros % Micros.HOUR_MICROS == 0) {
            ex.put(micros / Micros.HOUR_MICROS).put('h');
        } else if (micros > 0 && micros % Micros.MINUTE_MICROS == 0) {
            ex.put(micros / Micros.MINUTE_MICROS).put('m');
        } else if (micros > 0 && micros % Micros.SECOND_MICROS == 0) {
            ex.put(micros / Micros.SECOND_MICROS).put('s');
        } else if (micros > 0 && micros % Micros.MILLI_MICROS == 0) {
            ex.put(micros / Micros.MILLI_MICROS).put("ms");
        } else {
            ex.put(micros).put("us");
        }
    }

    /**
     * Maps the internal duration-unit char ({@code 's'}, {@code 'm'}, {@code 'h'},
     * {@code 'd'}, {@code 'T'} for milliseconds) back to the grammar string a user
     * would type. Used to render values in CREATE-time error messages.
     */
    private static String displayDurationUnit(char unit) {
        return switch (unit) {
            case 's' -> "s";
            case 'm' -> "m";
            case 'h' -> "h";
            case 'd' -> "d";
            case 'T' -> "ms";
            default -> String.valueOf(unit);
        };
    }

    private static int positionOfWindow(WindowExpression w, ExpressionNode fallback) {
        if (w.getAnchorPosition() > 0) {
            return w.getAnchorPosition();
        }
        if (w.getPartitionBy().size() > 0) {
            return w.getPartitionBy().getQuick(0).position;
        }
        if (w.getOrderBy().size() > 0) {
            return w.getOrderBy().getQuick(0).position;
        }
        return fallback != null ? fallback.position : 0;
    }

    private static void putHHMM(StringSink sink, long timeUs) {
        long totalSeconds = timeUs / 1_000_000;
        long hours = totalSeconds / 3600;
        long minutes = (totalSeconds % 3600) / 60;
        if (hours < 10) {
            sink.put('0');
        }
        sink.put(hours);
        sink.put(':');
        if (minutes < 10) {
            sink.put('0');
        }
        sink.put(minutes);
    }

    /**
     * Validates the ORDER BY clause of every named WINDOW in a live-view SELECT
     * against the requirement that windows order rows by the base table's
     * designated timestamp ascending. The base table is resolved via
     * {@link CairoEngine#getTableTokenIfExists(CharSequence)}; if the base can't
     * be resolved (e.g. concurrent DROP, mistyped name) this validator skips the
     * column-name match so the engine surfaces the primary "base does not exist"
     * error rather than a misleading ORDER-BY message.
     */
    private void validateLiveViewWindowOrderBy(IQueryModel queryModel, CharSequence baseTableName) throws SqlException {
        LowerCaseCharSequenceObjHashMap<WindowExpression> named = queryModel.getNamedWindows();
        if (named.size() == 0) {
            return;
        }
        String designatedTsName = null;
        if (baseTableName != null) {
            // the error below names the designated timestamp, which must not disclose an invisible table
            final TableToken baseToken = getVisibleTableTokenIfExists(baseTableName);
            if (baseToken != null) {
                try (MetadataCacheReader metaRO = cairoEngine.getMetadataCache().readLock()) {
                    final CairoTable baseTable = metaRO.getTable(baseToken);
                    if (baseTable != null) {
                        CharSequence n = baseTable.getTimestampName();
                        if (n != null) {
                            designatedTsName = Chars.toString(n);
                        }
                    }
                }
            }
        }
        if (designatedTsName == null) {
            return;
        }

        ObjList<CharSequence> keys = named.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            WindowExpression w = named.get(keys.getQuick(i));
            if (w == null) {
                continue;
            }
            ObjList<ExpressionNode> orderBy = w.getOrderBy();
            IntList orderDir = w.getOrderByDirection();
            int fallbackPos = w.getAnchorPosition();
            if (fallbackPos <= 0 && w.getPartitionBy().size() > 0) {
                fallbackPos = w.getPartitionBy().getQuick(0).position;
            }
            if (orderBy.size() == 0) {
                throw SqlException.$(fallbackPos,
                        "live view named WINDOW must ORDER BY ").put(designatedTsName);
            }
            if (orderBy.size() > 1) {
                throw SqlException.$(orderBy.getQuick(1).position,
                                "live view named WINDOW must ORDER BY a single column (")
                        .put(designatedTsName).put(')');
            }
            ExpressionNode tsNode = orderBy.getQuick(0);
            if (tsNode.type != ExpressionNode.LITERAL
                    || !Chars.equalsIgnoreCase(tsNode.token, designatedTsName)) {
                throw SqlException.$(tsNode.position,
                        "live view named WINDOW must ORDER BY ").put(designatedTsName);
            }
            if (orderDir.size() > 0
                    && orderDir.getQuick(0) == IQueryModel.ORDER_DIRECTION_DESCENDING) {
                throw SqlException.$(tsNode.position,
                        "live view named WINDOW must ORDER BY ").put(designatedTsName).put(" ASC");
            }
        }
    }

    private static void validateLiveViewAnchors(IQueryModel queryModel) throws SqlException {
        LowerCaseCharSequenceObjHashMap<WindowExpression> named = queryModel.getNamedWindows();
        ObjList<CharSequence> keys = named.keys();
        int anchoredCount = 0;
        for (int i = 0, n = keys.size(); i < n; i++) {
            WindowExpression w = named.get(keys.getQuick(i));
            if (w == null) {
                continue;
            }
            if (w.getAnchorKind() == WindowExpression.ANCHOR_KIND_NONE) {
                // An unanchored window is this validator's business only through the
                // bare-unbounded rule, which reads the calls over the window rather
                // than the definition and so runs in rejectBareUnboundedWindows.
                continue;
            }
            anchoredCount++;
            if (anchoredCount > 1) {
                // The LiveViewWindow runtime supports a single anchored WINDOW per
                // LV. Multi-window LVs with different anchors would need per-WINDOW
                // dispatch of resetPartition, which is not implemented yet.
                throw SqlException.$(w.getAnchorPosition(),
                        "live view supports at most one anchored WINDOW in V1");
            }
            if (w.getPartitionBy().size() == 0) {
                // resetPartition is keyed on the partition; the LiveViewWindow
                // anchor map cannot be built without at least one partition
                // column, so the per-partition reset would never dispatch and
                // window state would silently never reset at anchor boundaries.
                throw SqlException.$(w.getAnchorPosition(),
                        "live view anchored WINDOW requires PARTITION BY");
            }
            if (w.isNonDefaultFrame()) {
                throw SqlException.$(w.getAnchorPosition(),
                        "ANCHOR is incompatible with bounded frames; use a separate WINDOW without ANCHOR for ROWS / RANGE windows");
            }
            if (w.getAnchorKind() == WindowExpression.ANCHOR_KIND_EXPRESSION) {
                ExpressionNode expr = w.getAnchorExpression();
                if (expr != null && expr.type == ExpressionNode.CONSTANT) {
                    throw SqlException.$(expr.position,
                            "ANCHOR EXPRESSION must not be a constant");
                }
                walkAnchorExpressionForPurity(expr);
            }
        }

        // Inline OVER (...) clauses attached to SELECT-column function calls.
        // A column may either be an inline WindowExpression itself (e.g. SELECT
        // sum(price) OVER (...) FROM t) or carry a nested inline OVER inside an
        // arithmetic / function tree (e.g. sum(price) OVER (...) + 1). Walk both.
        // One check fires here, the inline-ANCHOR reject: the runtime AnchorSpec
        // is captured only from named WINDOW clauses, so an inline anchor parses
        // but never wires through to the reset path - reject up front and
        // point the user at the named-window form.
        ObjList<QueryColumn> columns = queryModel.getBottomUpColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            QueryColumn qc = columns.getQuick(i);
            if (qc.isWindowExpression()) {
                validateInlineWindow((WindowExpression) qc, qc.getAst());
            }
            walkInlineWindows(qc.getAst());
        }
    }

    /**
     * Enforces the bare-unbounded-window rule: a window carrying the default frame
     * ({@code RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW}, spelled or left
     * implicit) together with a {@code PARTITION BY} keeps per-partition state for a
     * partition count that grows without bound, so it must carry an ANCHOR to reset.
     * Bounded frames stay allowed without one; so does a single-partition window
     * ({@code OVER ()}), whose state is O(1).
     * <p>
     * The rule reads the calls over a window rather than the window itself, because
     * the state it is about is the calls'.
     * {@link #hasStatelessCurrentRowShape} names the one family that keeps none:
     * {@code last_value} respecting nulls over a frame ending at the current row,
     * whose {@code computeNext} reads the row it was handed and whose partitioned
     * implementation is constructed with no map at all. A window every call of which
     * is that family is admitted; one call that is not takes the reject for the whole
     * window, since a single growing map is enough.
     * <p>
     * The carve-out additionally requires the window to ORDER BY. An unordered
     * default RANGE frame makes every row a peer of every other and compiles to the
     * whole-partition {@code last_value} - a per-partition map after all - so it keeps
     * this reject rather than being handed on to a downstream one.
     * <p>
     * A named window no call references keeps the reject too. Vacuously, every one of
     * its zero calls is stateless, but admitting a definition on the strength of
     * having no user would relax more than the shape this carve-out proves.
     * <p>
     * The same unreferenced-definition rule covers anchored windows, for a different
     * reason. An ANCHOR bounds the state of the calls over its window, so a definition
     * no call references anchors nothing: the runtime would capture the anchor spec,
     * find no function for {@code resetPartition} to dispatch to, and fail every refresh
     * cycle until the flush-retry budget invalidates the view. Refusing it at CREATE
     * reports the mistake where the user can still fix it, and keeps the runtime's
     * "an anchored window always has at least one function" invariant load-bearing.
     */
    private static void rejectBareUnboundedWindows(IQueryModel queryModel) throws SqlException {
        final LowerCaseCharSequenceObjHashMap<WindowExpression> named = queryModel.getNamedWindows();
        final ObjList<QueryColumn> columns = queryModel.getBottomUpColumns();
        // Named definitions a stateless call has vouched for. Collected during the
        // walk and read after it, because a definition is only cleared by its calls.
        final ObjList<WindowExpression> vouchedFor = new ObjList<>();
        // Named definitions some call resolves to, whether or not that call clears the
        // bare-unbounded rule. Read after the walk by the unreferenced-definition arms.
        final ObjList<WindowExpression> referenced = new ObjList<>();
        for (int i = 0, n = columns.size(); i < n; i++) {
            QueryColumn qc = columns.getQuick(i);
            if (qc.isWindowExpression()) {
                rejectBareUnboundedWindowCall(qc.getAst(), (WindowExpression) qc, named, vouchedFor, referenced);
            }
            // Window calls nested in an arithmetic / function tree carry their OVER
            // clause on the function node itself; walk for those too.
            walkForBareUnboundedWindow(qc.getAst(), named, vouchedFor, referenced);
        }
        ObjList<CharSequence> keys = named.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            WindowExpression w = named.get(keys.getQuick(i));
            if (w == null) {
                continue;
            }
            if (w.getAnchorKind() != WindowExpression.ANCHOR_KIND_NONE) {
                if (referenced.indexOf(w) < 0) {
                    throw SqlException.$(positionOfWindow(w, null), "live view anchored WINDOW '")
                            .put(keys.getQuick(i))
                            .put("' is not referenced by any window function; an ANCHOR bounds the state of the calls over its window, so it has nothing to reset. A window inheriting from it, e.g. WINDOW w2 AS (")
                            .put(keys.getQuick(i))
                            .put(" ORDER BY ts), does not carry its ANCHOR either - the call has to name it directly, e.g. OVER ")
                            .put(keys.getQuick(i));
                }
                continue;
            }
            if (isBareUnboundedWindow(w) && vouchedFor.indexOf(w) < 0) {
                throw bareUnboundedWindowReject(positionOfWindow(w, null));
            }
        }
    }

    /**
     * Recursive AST walk for the nested case of {@link #rejectBareUnboundedWindows}:
     * a window function with an inline {@code OVER (...)} embedded inside a larger
     * expression carries its window on {@code node.windowExpression}.
     */
    private static void walkForBareUnboundedWindow(
            ExpressionNode node,
            LowerCaseCharSequenceObjHashMap<WindowExpression> named,
            ObjList<WindowExpression> vouchedFor,
            ObjList<WindowExpression> referenced
    ) throws SqlException {
        if (node == null) {
            return;
        }
        if (node.windowExpression != null) {
            rejectBareUnboundedWindowCall(node, node.windowExpression, named, vouchedFor, referenced);
        }
        if (node.paramCount < 3) {
            walkForBareUnboundedWindow(node.lhs, named, vouchedFor, referenced);
            walkForBareUnboundedWindow(node.rhs, named, vouchedFor, referenced);
        } else if (node.args != null) {
            for (int i = 0, n = node.paramCount; i < n; i++) {
                walkForBareUnboundedWindow(node.args.getQuick(i), named, vouchedFor, referenced);
            }
        }
    }

    /**
     * Applies the bare-unbounded-window rule to one window call, recording the
     * definition in {@code vouchedFor} when the call clears it. See
     * {@link #rejectBareUnboundedWindows}.
     */
    private static void rejectBareUnboundedWindowCall(
            ExpressionNode fn,
            WindowExpression window,
            LowerCaseCharSequenceObjHashMap<WindowExpression> named,
            ObjList<WindowExpression> vouchedFor,
            ObjList<WindowExpression> referenced
    ) throws SqlException {
        if (fn == null || fn.type != ExpressionNode.FUNCTION || fn.token == null) {
            return;
        }
        // Record the definition this call resolves to before the anchored short-circuit
        // below: an anchored definition is exempt from the bare-unbounded rule but still
        // has to have a user, and this is the only walk that sees the calls.
        if (window != null && window.isNamedWindowReference()) {
            final WindowExpression def = named.get(window.getWindowName());
            if (def != null && referenced.indexOf(def) < 0) {
                referenced.add(def);
            }
        }
        if (isAnchoredWindow(window, named)) {
            return;
        }
        // A named reference carries neither frame nor PARTITION BY of its own, so
        // both halves of the shape are read off the definition it resolves to.
        final WindowExpression frame = resolveFrameWindow(window, named);
        if (frame == null || !isBareUnboundedWindow(frame)) {
            return;
        }
        if (frame.getOrderBy().size() > 0 && hasStatelessCurrentRowShape(fn, window, named)) {
            vouchedFor.add(frame);
            return;
        }
        throw bareUnboundedWindowReject(positionOfWindow(frame, fn));
    }

    /**
     * Reports whether {@code window} is a PARTITION-BY-keyed window over the default
     * frame - the shape {@link #rejectBareUnboundedWindows} governs. Takes the
     * definition a named reference resolves to, not the reference.
     */
    private static boolean isBareUnboundedWindow(WindowExpression window) {
        return !window.isNonDefaultFrame() && window.getPartitionBy().size() > 0;
    }

    private static SqlException bareUnboundedWindowReject(int position) {
        return SqlException.$(position,
                "live view unbounded window must have an ANCHOR clause; bare unbounded windows are not supported. Add an ANCHOR to bound per-partition state, e.g. ANCHOR EXPRESSION timestamp_floor('1d', ts)");
    }

    /**
     * Parser-side half of the finite-influence scope cut (see
     * {@code io.questdb.cairo.lv.LiveViewCheckpointContracts.DependencyKind}).
     * The localized out-of-order repair the checkpoint timeline relies on can
     * only bound its work when every window function has a finite forward
     * influence boundary {@code H}. Two shapes have none, and both are rejected
     * at CREATE, naming the function:
     * <ul>
     *     <li>Ranking functions - {@code row_number()}, {@code rank()},
     *     {@code dense_rank()} - running unanchored: an out-of-order row shifts
     *     every following row's rank without bound.</li>
     *     <li>Any window function over a frame starting at UNBOUNDED PRECEDING:
     *     an out-of-order row joins the frame of every following row, so it can
     *     move every later value the function produces. That is plainly true of
     *     an accumulator, and true of the value functions too - a row inserted
     *     below a partition's current earliest row becomes the
     *     {@code first_value} of every frame above it, and shifts what
     *     {@code nth_value} counts to.</li>
     * </ul>
     * The rule reads the frame rather than the function, so a window function
     * added later is covered without being listed anywhere. It still costs the
     * shapes whose influence is in fact finite, and two of those are now proven
     * and carved out, both of them {@code last_value} respecting nulls:
     * {@link #hasHighBoundStateExtent} admits {@code ROWS ... AND K PRECEDING},
     * which accumulates nothing, so its state is the {@code K} values behind it
     * and a late row moves only the {@code K} outputs above it; and
     * {@link #hasStatelessCurrentRowShape} admits a frame ending at
     * {@code CURRENT ROW}, which reads the row it is handed and moves nothing at
     * all. Every other unbounded start keeps the reject, because an unproven
     * bound means a late row replays the whole history rather than an interval,
     * and a frame the planner can bound is the price of admission.
     * <p>
     * The anchored, per-segment-reset forms have a finite {@code H} (the
     * segment end) and stay eligible; they route through the fixed-anchor
     * dependency kind.
     * <p>
     * Partitioned-but-unanchored ranking (e.g. {@code row_number() OVER
     * (PARTITION BY sym ORDER BY ts)}) is already turned away by
     * {@link #rejectBareUnboundedWindows}; this closes the remaining
     * single-partition {@code OVER ()} / {@code OVER (ORDER BY ts)} hole, which
     * that rule deliberately leaves open for O(1)-state single-partition
     * windows. The frame reject closes that same
     * hole plus the one an explicit frame opens: a window declaring
     * {@code ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW} is a non-default
     * frame, so the bare-unbounded rule skips it however it is partitioned.
     */
    private static void validateLiveViewFiniteInfluence(IQueryModel queryModel) throws SqlException {
        LowerCaseCharSequenceObjHashMap<WindowExpression> named = queryModel.getNamedWindows();
        ObjList<QueryColumn> columns = queryModel.getBottomUpColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            QueryColumn qc = columns.getQuick(i);
            if (qc.isWindowExpression()) {
                rejectUnboundedInfluence(qc.getAst(), (WindowExpression) qc, named);
            }
            // Window calls nested in an arithmetic / function tree carry their
            // OVER clause on the function node itself; walk for those too.
            walkForUnboundedInfluence(qc.getAst(), named);
        }
    }

    /**
     * Recursive AST walk for the nested case of {@link #validateLiveViewFiniteInfluence}:
     * a window function with an inline {@code OVER (...)} embedded inside a larger
     * expression carries its window on {@code node.windowExpression}.
     */
    private static void walkForUnboundedInfluence(
            ExpressionNode node,
            LowerCaseCharSequenceObjHashMap<WindowExpression> named
    ) throws SqlException {
        if (node == null) {
            return;
        }
        if (node.windowExpression != null) {
            rejectUnboundedInfluence(node, node.windowExpression, named);
        }
        if (node.paramCount < 3) {
            walkForUnboundedInfluence(node.lhs, named);
            walkForUnboundedInfluence(node.rhs, named);
        } else if (node.args != null) {
            for (int i = 0, n = node.paramCount; i < n; i++) {
                walkForUnboundedInfluence(node.args.getQuick(i), named);
            }
        }
    }

    /**
     * Applies both finite-influence rejects to one window call. See
     * {@link #validateLiveViewFiniteInfluence}.
     */
    private static void rejectUnboundedInfluence(
            ExpressionNode fn,
            WindowExpression window,
            LowerCaseCharSequenceObjHashMap<WindowExpression> named
    ) throws SqlException {
        if (fn == null || fn.type != ExpressionNode.FUNCTION || fn.token == null) {
            return;
        }
        rejectUnanchoredRanking(fn, window, named);
        rejectUnboundedFrameStart(fn, window, named);
    }

    /**
     * Throws when {@code fn} reads from an unbounded frame start over a window
     * no anchor resets. See {@link #validateLiveViewFiniteInfluence}.
     */
    private static void rejectUnboundedFrameStart(
            ExpressionNode fn,
            WindowExpression window,
            LowerCaseCharSequenceObjHashMap<WindowExpression> named
    ) throws SqlException {
        if (isAnchoredWindow(window, named)
                || !hasUnboundedFrameStart(window, named)
                || hasHighBoundStateExtent(fn, window, named)
                || hasStatelessCurrentRowShape(fn, window, named)) {
            return;
        }
        throw SqlException.$(fn.position, "live view select cannot use ")
                .put(fn.token)
                .put("() over a frame starting at UNBOUNDED PRECEDING; it has no finite out-of-order influence boundary, ")
                .put("so a late row would replay the whole history. ")
                .put("Bound the frame, e.g. ROWS BETWEEN 1000 PRECEDING AND CURRENT ROW, or add an ANCHOR to reset per segment, ")
                .put("e.g. WINDOW w AS (PARTITION BY <key> ORDER BY <ts> ANCHOR EXPRESSION timestamp_floor('1d', <ts>))");
    }

    /**
     * Reports whether the frame governing {@code window} starts at UNBOUNDED
     * PRECEDING. A frame start is bounded only when it names a row or time
     * offset ({@code N PRECEDING}) or the current row; the parser leaves that
     * offset in {@code rowsLoExpr}, so a PRECEDING start with no expression is
     * the unbounded one. This is also the shape a window declaring no frame
     * carries, since the SQL default is RANGE BETWEEN UNBOUNDED PRECEDING AND
     * CURRENT ROW, and the shape {@code CUMULATIVE} desugars to.
     */
    private static boolean hasUnboundedFrameStart(
            WindowExpression window,
            LowerCaseCharSequenceObjHashMap<WindowExpression> named
    ) {
        final WindowExpression frame = resolveFrameWindow(window, named);
        if (frame == null) {
            // An unresolvable reference carries no frame this parse can read;
            // the default it would inherit is unbounded, so treat it as such.
            return true;
        }
        return frame.getRowsLoKind() == WindowExpression.PRECEDING && frame.getRowsLoExpr() == null;
    }

    /**
     * Reports whether {@code fn} is the one call whose state the frame's <b>end</b>
     * bounds rather than its start, and which therefore keeps a finite forward
     * influence over an unbounded frame start: {@code last_value} respecting
     * nulls over {@code ROWS BETWEEN ... AND K PRECEDING}.
     * <p>
     * It emits the row {@code K} back and accumulates nothing, so its state is
     * the {@code K} values behind the current row however far back the frame
     * says it starts, and a late row shifts only the {@code K} outputs above it.
     * That is what the repair planner reads as the descriptor's state extent,
     * and the compiler applies the same three narrowings this does.
     * {@code IGNORE NULLS} scans the whole frame for the last non-null, so it is
     * bounded by the frame's start like an accumulator; and a frame end at the
     * current row leaves no ring at all - it compiles to a stateless per-row
     * projection, a family whose admission needs a stateless window function to
     * be able to declare itself.
     * <p>
     * A RANGE end keeps the reject for a reason of its own: it is a timestamp
     * offset rather than a row, so it names no row for the state to be. The
     * emitted value is the newest base row at or below {@code t - V}, which an
     * unbounded start lets reach arbitrarily far back, and a row inserted at
     * {@code m} moves every output from {@code m + V} up to the {@code + V} of
     * whichever base row supersedes it next. Both distances are the data's
     * rather than the lag's, so no bound follows from {@code V} - rows at 0s,
     * 100s and 200s under a one-second lag move the output at 100s from a change
     * at 50s. The bounded RANGE start needs none of this: its own width bounds
     * the state and the forward influence alike.
     * <p>
     * The shape is read syntactically, because the parser has neither folded
     * frame bound expressions to numbers nor picked a factory yet. So a couple
     * of spellings pass here and are turned away further on for carrying no
     * checkpoint surface: {@code AND 0 PRECEDING}, which folds to the stateless
     * family, and a window with no {@code PARTITION BY}, whose ROWS-frame
     * implementation has no checkpoint state whatever its frame starts at. For
     * those this decides which reject names them, not whether they are one.
     */
    private static boolean hasHighBoundStateExtent(
            ExpressionNode fn,
            WindowExpression window,
            LowerCaseCharSequenceObjHashMap<WindowExpression> named
    ) {
        // IGNORE NULLS lives on the call rather than on the named definition, so
        // the two halves are read from the windows that carry them.
        if (window.isIgnoreNulls() || !Chars.equalsLowerCaseAscii(fn.token, "last_value")) {
            return false;
        }
        final WindowExpression frame = resolveFrameWindow(window, named);
        return frame != null
                && frame.getFramingMode() == WindowExpression.FRAMING_ROWS
                && ((frame.getRowsHiKind() == WindowExpression.PRECEDING && frame.getRowsHiExpr() != null)
                // EXCLUDE CURRENT ROW is the same shape with the smallest lag: the runtime
                // rewrites the frame end to one row below the current one before any factory
                // sees it, so the ring holds a single value.
                || (frame.getRowsHiKind() == WindowExpression.CURRENT
                && frame.getExclusionKind() == WindowExpression.EXCLUDE_CURRENT_ROW));
    }

    /**
     * Reports whether {@code fn} is the call that reads no history at all over an
     * unbounded frame start: {@code last_value} respecting nulls over a frame
     * ending at {@code CURRENT ROW}.
     * <p>
     * Its whole {@code computeNext} is a read of the argument off the row it was
     * handed, so it accumulates nothing, keeps nothing, and moves no output but
     * the changed row's own. That holds however far back the frame says it
     * starts - an unbounded start and a bounded one compile to one class - which
     * is what makes the reject an over-rejection here rather than a scope cut.
     * <p>
     * The two narrowings match the family the factory dispatches to.
     * {@code IGNORE NULLS} keeps the last non-null across rows and so is bounded
     * by the frame's start like an accumulator. {@code EXCLUDE CURRENT ROW}
     * rewrites the frame end to one row below the current one before any factory
     * sees it, which is a ring of one value rather than no ring, and
     * {@link #hasHighBoundStateExtent} is what admits that shape.
     * <p>
     * Read syntactically like its sibling, so a spelling that folds to some other
     * family passes here and is turned away downstream instead: a {@code RANGE}
     * default frame with no {@code ORDER BY} makes every row a peer of every
     * other and compiles to the whole-partition or whole-result-set
     * {@code last_value}, whose influence really is unbounded, and the
     * per-function checkpoint gate or the factory-shape one names it. This
     * decides which reject such a query gets, not whether it is one.
     * <p>
     * A PARTITION-BY-keyed window carrying the default frame - {@code OVER
     * (PARTITION BY <key> ORDER BY <ts>)} and its explicit {@code RANGE BETWEEN
     * UNBOUNDED PRECEDING AND CURRENT ROW} spelling, which
     * {@code WindowExpression.isNonDefaultFrame()} reads as the same thing - answers
     * to the bare-unbounded-window rule as well, and this predicate is what clears
     * it there too: {@link #rejectBareUnboundedWindows} admits such a window when
     * every call over it has this shape, on the strength of the same no-map
     * implementation. It adds one narrowing of its own, an ORDER BY, because an
     * unordered default RANGE frame compiles to the whole-partition family instead.
     */
    private static boolean hasStatelessCurrentRowShape(
            ExpressionNode fn,
            WindowExpression window,
            LowerCaseCharSequenceObjHashMap<WindowExpression> named
    ) {
        if (window.isIgnoreNulls() || !Chars.equalsLowerCaseAscii(fn.token, "last_value")) {
            return false;
        }
        final WindowExpression frame = resolveFrameWindow(window, named);
        return frame != null
                && frame.getRowsHiKind() == WindowExpression.CURRENT
                && frame.getExclusionKind() != WindowExpression.EXCLUDE_CURRENT_ROW;
    }

    /**
     * Resolves the window whose frame governs {@code window}: an {@code OVER w}
     * reference carries no frame of its own and takes the named definition's.
     * <p>
     * Base-window inheritance ({@code WINDOW w2 AS (w1 ...)}) is not followed,
     * because a live view cannot reach it: the optimizer expands an inherited
     * window into a cached, multi-pass factory, which the live-view eligibility
     * gate turns away before this frame ever matters. Were that to change, an
     * inheriting window would read as its own default frame - unbounded - and
     * be rejected, which is the conservative direction.
     */
    private static WindowExpression resolveFrameWindow(
            WindowExpression window,
            LowerCaseCharSequenceObjHashMap<WindowExpression> named
    ) {
        if (window == null) {
            return null;
        }
        return window.isNamedWindowReference() ? named.get(window.getWindowName()) : window;
    }

    /**
     * Throws when {@code fn} is a ranking window function ({@code row_number} /
     * {@code rank} / {@code dense_rank}) whose window {@code window} is not
     * anchored. See {@link #validateLiveViewFiniteInfluence}.
     */
    private static void rejectUnanchoredRanking(
            ExpressionNode fn,
            WindowExpression window,
            LowerCaseCharSequenceObjHashMap<WindowExpression> named
    ) throws SqlException {
        if (!isRankingFunctionToken(fn.token)) {
            return;
        }
        if (isAnchoredWindow(window, named)) {
            return;
        }
        throw SqlException.$(fn.position, "live view select cannot use ")
                .put(fn.token)
                .put("() without an anchored WINDOW; it has no finite out-of-order influence boundary. ")
                .put("Add an ANCHOR to reset per segment, e.g. WINDOW w AS (PARTITION BY <key> ORDER BY <ts> ANCHOR EXPRESSION timestamp_floor('1d', <ts>))");
    }

    /**
     * Resolves whether {@code window} carries an ANCHOR clause. A named-window
     * reference ({@code OVER w}) inherits the anchor kind of its definition in
     * {@code named}; an inline window carries its own.
     */
    private static boolean isAnchoredWindow(
            WindowExpression window,
            LowerCaseCharSequenceObjHashMap<WindowExpression> named
    ) {
        if (window == null) {
            return false;
        }
        if (window.isNamedWindowReference()) {
            WindowExpression def = named.get(window.getWindowName());
            return def != null && def.getAnchorKind() != WindowExpression.ANCHOR_KIND_NONE;
        }
        return window.getAnchorKind() != WindowExpression.ANCHOR_KIND_NONE;
    }

    private static boolean isRankingFunctionToken(CharSequence token) {
        return token != null
                && (Chars.equalsLowerCaseAscii(token, "row_number")
                || Chars.equalsLowerCaseAscii(token, "rank")
                || Chars.equalsLowerCaseAscii(token, "dense_rank"));
    }

    /**
     * Walks the SELECT columns and inline OVER trees looking for any
     * {@code lead(...)} function call. The factory-side reject inside
     * {@code CairoEngine} only fires when the planner picks a window factory
     * exposing lead; a future planner change could bypass both factories for
     * a lead-only query. This walk is the parser-level safety net.
     */
    private static void rejectLeadInSelect(IQueryModel queryModel) throws SqlException {
        ObjList<QueryColumn> columns = queryModel.getBottomUpColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            walkForLeadCall(columns.getQuick(i).getAst());
        }
    }

    private static void validateInlineWindow(WindowExpression w, ExpressionNode fallback) throws SqlException {
        // An OVER <named-window> reference inherits all checks from the named
        // definition (already validated upstream in this method).
        if (w.isNamedWindowReference()) {
            return;
        }
        // Inline OVER (... ANCHOR ...) parses but the runtime AnchorSpec is
        // captured only from named WINDOW clauses, so an inline anchor would
        // silently never reset. Reject up front and direct the user at the
        // named-window form.
        if (w.getAnchorKind() != WindowExpression.ANCHOR_KIND_NONE) {
            throw SqlException.$(positionOfWindow(w, fallback),
                    "ANCHOR is only supported on named WINDOW clauses; declare the window with WINDOW <name> AS (...) and reference it from the SELECT");
        }
        // The bare-unbounded reject an inline window also answers to lives in
        // rejectBareUnboundedWindows, which reads the call the window belongs to.
    }

    /**
     * Recursive AST walk implementing the parser-side half of the anchor-expression
     * validator. Rejects subqueries, bind variables, and function calls that the planner
     * would later resolve to runtime-state ({@code now}, {@code current_timestamp},
     * {@code systimestamp}) or random ({@code rnd_*}) functions. The function-property
     * checks (constant-fold, isGroupBy, isRandom, isRuntimeConstant, isNonDeterministic)
     * are Pass 2; they need the compiled {@code io.questdb.cairo.sql.Function} tree
     * and live in {@code CairoEngine.validateAnchorPurity} (called at CREATE time
     * after the SELECT factory has been compiled).
     */
    private static void walkAnchorExpressionForPurity(ExpressionNode node) throws SqlException {
        if (node == null) {
            return;
        }
        if (node.type == ExpressionNode.QUERY) {
            throw SqlException.$(node.position, "ANCHOR EXPRESSION must not contain subqueries");
        }
        if (node.type == ExpressionNode.BIND_VARIABLE) {
            throw SqlException.$(node.position, "ANCHOR EXPRESSION must not reference bind variables");
        }
        if (node.type == ExpressionNode.FUNCTION) {
            CharSequence token = node.token;
            if (token != null) {
                if (Chars.startsWithLowerCase(token, "rnd_")) {
                    throw SqlException.$(node.position,
                            "ANCHOR EXPRESSION must be deterministic; ").put(token).put("() is not allowed");
                }
                if (SqlKeywords.isNowKeyword(token)
                        || isCurrentTimestampToken(token)
                        || isSystimestampToken(token)) {
                    throw SqlException.$(node.position,
                            "ANCHOR EXPRESSION must be deterministic; ").put(token).put("() is not allowed");
                }
            }
        }
        if (node.lhs != null) {
            walkAnchorExpressionForPurity(node.lhs);
        }
        if (node.rhs != null) {
            walkAnchorExpressionForPurity(node.rhs);
        }
        if (node.args != null) {
            for (int i = 0, n = node.args.size(); i < n; i++) {
                walkAnchorExpressionForPurity(node.args.getQuick(i));
            }
        }
    }

    /**
     * Recursive AST walk for the parser-side lead() reject. Any function
     * node whose token equals "lead" is rejected at its position with the
     * same wording the factory-side reject in CairoEngine uses.
     */
    private static void walkForLeadCall(ExpressionNode node) throws SqlException {
        if (node == null) {
            return;
        }
        if (node.type == ExpressionNode.FUNCTION && node.token != null
                && Chars.equalsLowerCaseAscii(node.token, "lead")) {
            throw SqlException.$(node.position, "lead() is not supported in live views; use lag() for lookback");
        }
        if (node.paramCount < 3) {
            walkForLeadCall(node.lhs);
            walkForLeadCall(node.rhs);
        } else if (node.args != null) {
            for (int i = 0, n = node.paramCount; i < n; i++) {
                walkForLeadCall(node.args.getQuick(i));
            }
        }
    }

    private static void walkInlineWindows(ExpressionNode node) throws SqlException {
        if (node == null) {
            return;
        }
        if (node.windowExpression != null) {
            validateInlineWindow(node.windowExpression, node);
        }
        if (node.paramCount < 3) {
            walkInlineWindows(node.lhs);
            walkInlineWindows(node.rhs);
        } else if (node.args != null) {
            for (int i = 0, n = node.paramCount; i < n; i++) {
                walkInlineWindows(node.args.getQuick(i));
            }
        }
    }

    private static boolean isCurrentTimestampToken(CharSequence token) {
        return token.length() == 17
                && (token.charAt(0) | 32) == 'c'
                && (token.charAt(1) | 32) == 'u'
                && (token.charAt(2) | 32) == 'r'
                && (token.charAt(3) | 32) == 'r'
                && (token.charAt(4) | 32) == 'e'
                && (token.charAt(5) | 32) == 'n'
                && (token.charAt(6) | 32) == 't'
                && token.charAt(7) == '_'
                && (token.charAt(8) | 32) == 't'
                && (token.charAt(9) | 32) == 'i'
                && (token.charAt(10) | 32) == 'm'
                && (token.charAt(11) | 32) == 'e'
                && (token.charAt(12) | 32) == 's'
                && (token.charAt(13) | 32) == 't'
                && (token.charAt(14) | 32) == 'a'
                && (token.charAt(15) | 32) == 'm'
                && (token.charAt(16) | 32) == 'p';
    }

    private static boolean isSystimestampToken(CharSequence token) {
        return token.length() == 12
                && (token.charAt(0) | 32) == 's'
                && (token.charAt(1) | 32) == 'y'
                && (token.charAt(2) | 32) == 's'
                && (token.charAt(3) | 32) == 't'
                && (token.charAt(4) | 32) == 'i'
                && (token.charAt(5) | 32) == 'm'
                && (token.charAt(6) | 32) == 'e'
                && (token.charAt(7) | 32) == 's'
                && (token.charAt(8) | 32) == 't'
                && (token.charAt(9) | 32) == 'a'
                && (token.charAt(10) | 32) == 'm'
                && (token.charAt(11) | 32) == 'p';
    }

    // Where each named column of the outermost SELECT of a materialized view's SQL starts in the statement, for the
    // errors that the checks of the compile report, which see the optimised query. Wildcard columns have no entry.
    private static void collectMatViewColumnPositions(IQueryModel queryModel, LowerCaseCharSequenceIntHashMap sink) {
        final ObjList<QueryColumn> columns = queryModel.getColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final QueryColumn column = columns.getQuick(i);
            if (!column.getAst().isWildcard()) {
                sink.put(Chars.toString(SqlUtil.toColumnName(column.getAlias())), column.getAst().position);
            }
        }
    }

    // The SAMPLE BY time zone, or offset, of a materialized view's SQL, as CREATE MATERIALIZED VIEW stores it, or null.
    private static @Nullable String getMatViewSampleBy(IQueryModel queryModel, boolean isTimeZone) {
        final ExpressionNode node = getMatViewSampleByNode(queryModel, isTimeZone);
        return node != null ? unquote(node.token).toString() : null;
    }

    // A bare table name, a query with no select list of its own, parses to a model without a nested model.
    private static @Nullable ExpressionNode getMatViewSampleByNode(IQueryModel queryModel, boolean isTimeZone) {
        final IQueryModel nestedModel = queryModel.getNestedModel();
        if (nestedModel == null) {
            return null;
        }
        return isTimeZone ? nestedModel.getSampleByTimezoneName() : nestedModel.getSampleByOffset();
    }

    // The position of the SAMPLE BY time zone, or offset, of a materialized view's SQL, or the given default when the
    // SQL has none.
    private static int getMatViewSampleByPosition(IQueryModel queryModel, boolean isTimeZone, int defaultPosition) {
        final ExpressionNode node = getMatViewSampleByNode(queryModel, isTimeZone);
        return node != null ? node.position : defaultPosition;
    }

    private ExecutionModel parseCreateMatView(
            GenericLexer lexer,
            SqlExecutionContext executionContext,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        final CreateMatViewOperationBuilderImpl mvOpBuilder = createMatViewOperationBuilder;
        final CreateTableOperationBuilderImpl tableOpBuilder = mvOpBuilder.getCreateTableOperationBuilder();
        mvOpBuilder.clear(); // clears tableOpBuilder too
        tableOpBuilder.setDefaultSymbolCapacity(configuration.getDefaultSymbolCapacity());
        tableOpBuilder.setMaxUncommittedRows(configuration.getMaxUncommittedRows());
        tableOpBuilder.setWalEnabled(true); // mat view is always WAL-enabled

        expectTok(lexer, "view");
        CharSequence tok = tok(lexer, "view name or 'if'");
        if (isIfKeyword(tok)) {
            if (isNotKeyword(tok(lexer, "'not'")) && isExistsKeyword(tok(lexer, "'exists'"))) {
                tableOpBuilder.setIgnoreIfExists(true);
                tok = tok(lexer, "view name");
            } else {
                throw SqlException.$(lexer.lastTokenPosition(), "'if not exists' expected");
            }
        }
        tok = sansPublicSchema(tok, lexer);
        assertNameIsQuotedOrNotAKeyword(tok, lexer.lastTokenPosition());
        final String matViewName = Chars.toString(assertNoDotsAndSlashes(unquote(tok), lexer.lastTokenPosition()));
        tableOpBuilder.setTableNameExpr(nextLiteral(matViewName, lexer.lastTokenPosition()));

        tok = tok(lexer, "'(' or 'as' or 'with' or 'refresh'");
        if (Chars.equals(tok, '(')) {
            // The view's columns, in CREATE TABLE's grammar. Refresh fills them from the query's columns by name.
            mvOpBuilder.setHasColumnList(true);
            parseCreateTableColumns(lexer, true);
            tok = tok(lexer, "'as' or 'with' or 'refresh'");
        }
        CharSequence baseTableName = null;
        int baseTableNamePos = 0;
        if (isWithKeyword(tok)) {
            expectTok(lexer, "base");
            tok = tok(lexer, "base table");
            baseTableName = sansPublicSchema(tok, lexer);
            assertNameIsQuotedOrNotAKeyword(baseTableName, lexer.lastTokenPosition());
            baseTableName = unquote(baseTableName);
            baseTableNamePos = lexer.lastTokenPosition();
            tok = tok(lexer, "'as' or 'refresh'");
        }

        boolean refreshDefined = false;
        int refreshType = MatViewDefinition.REFRESH_TYPE_IMMEDIATE;
        boolean deferred = false;
        if (isRefreshKeyword(tok)) {
            refreshDefined = true;
            tok = tok(lexer, "'immediate' or 'manual' or 'period' or 'every' or 'as'");
            int every = 0;
            char everyUnit = 0;
            // 'incremental' is obsolete, replaced with 'immediate'
            if (isIncrementalKeyword(tok)) {
                tok = tok(lexer, "'as'");
            } else if (isImmediateKeyword(tok)) {
                tok = tok(lexer, "'deferred' or 'period' or 'as'");
            } else if (isManualKeyword(tok)) {
                refreshType = MatViewDefinition.REFRESH_TYPE_MANUAL;
                tok = tok(lexer, "'deferred' or 'period' or 'as'");
            } else if (isEveryKeyword(tok)) {
                tok = tok(lexer, "interval");
                every = CommonUtils.getStrideMultiple(tok, lexer.lastTokenPosition());
                everyUnit = CommonUtils.getStrideUnit(tok, lexer.lastTokenPosition());
                validateMatViewEveryUnit(everyUnit, lexer.lastTokenPosition());
                refreshType = MatViewDefinition.REFRESH_TYPE_TIMER;
                tok = tok(lexer, "'deferred' or 'start' or 'period' or 'as'");
            }

            if (isDeferredKeyword(tok)) {
                deferred = true;
                if (refreshType == MatViewDefinition.REFRESH_TYPE_TIMER) {
                    tok = tok(lexer, "'start' or 'period' or 'as'");
                } else {
                    tok = tok(lexer, "'period' or 'as'");
                }
            }

            // Timer uses microsecond precision for start time calculation
            if (isPeriodKeyword(tok)) {
                expectTok(lexer, "(");
                tok = tok(lexer, "'length' or 'sample'");
                if (isLengthKeyword(tok)) {
                    // REFRESH ... PERIOD(LENGTH <interval> [TIME ZONE '<timezone>'] [DELAY <interval>])
                    tok = tok(lexer, "LENGTH interval");
                    final int length = CommonUtils.getStrideMultiple(tok, lexer.lastTokenPosition());
                    final char lengthUnit = CommonUtils.getStrideUnit(tok, lexer.lastTokenPosition());
                    validateMatViewPeriodLength(length, lengthUnit, lexer.lastTokenPosition());
                    final TimestampSampler periodSamplerMicros = TimestampSamplerFactory.getInstance(
                            MicrosTimestampDriver.INSTANCE,
                            length,
                            lengthUnit,
                            lexer.lastTokenPosition()
                    );
                    tok = tok(lexer, "'time zone' or 'delay' or ')'");

                    TimeZoneRules tzRulesMicros = null;
                    String tz = null;
                    if (isTimeKeyword(tok)) {
                        expectTok(lexer, "zone");
                        tok = tok(lexer, "TIME ZONE name");
                        if (Chars.equals(tok, ')') || isDelayKeyword(tok)) {
                            throw SqlException.position(lexer.lastTokenPosition()).put("TIME ZONE name expected");
                        }
                        tz = unquote(tok).toString();
                        try {
                            tzRulesMicros = MicrosTimestampDriver.INSTANCE.getTimezoneRules(DateLocaleFactory.EN_LOCALE, tz);
                        } catch (CairoException e) {
                            throw SqlException.position(lexer.lastTokenPosition()).put(e.getFlyweightMessage());
                        }
                        tok = tok(lexer, "'delay' or ')'");
                    }

                    int delay = 0;
                    char delayUnit = 0;
                    if (isDelayKeyword(tok)) {
                        tok = tok(lexer, "DELAY interval");
                        delay = CommonUtils.getStrideMultiple(tok, lexer.lastTokenPosition());
                        delayUnit = CommonUtils.getStrideUnit(tok, lexer.lastTokenPosition());
                        validateMatViewPeriodDelay(length, lengthUnit, delay, delayUnit, lexer.lastTokenPosition());
                        tok = tok(lexer, "')'");
                    }

                    // Period timer start is at the boundary of the current period.
                    final long nowMicros = configuration.getMicrosecondClock().getTicks();
                    final long nowLocalMicros = tzRulesMicros != null ? nowMicros + tzRulesMicros.getOffset(nowMicros) : nowMicros;
                    final long startUs = periodSamplerMicros.round(nowLocalMicros);

                    mvOpBuilder.setTimer(tz, startUs, every, everyUnit);
                    mvOpBuilder.setPeriodLength(length, lengthUnit, delay, delayUnit);
                } else if (isSampleKeyword(tok)) {
                    // REFRESH ... PERIOD(SAMPLE BY INTERVAL)
                    expectTok(lexer, "by");
                    expectTok(lexer, "interval");
                    tok = tok(lexer, "')'");

                    mvOpBuilder.setTimer(null, 0, every, everyUnit);
                    // Set length to -1 to define the period later, once we parse the query.
                    mvOpBuilder.setPeriodLength(-1, (char) 0, 0, (char) 0);
                } else {
                    throw SqlException.position(lexer.lastTokenPosition()).put("'length' or 'sample' expected");
                }

                if (!Chars.equals(tok, ')')) {
                    throw SqlException.position(lexer.lastTokenPosition()).put("')' expected");
                }
                tok = tok(lexer, "'as'");
            } else if (!isAsKeyword(tok)) {
                // REFRESH EVERY <interval> [START '<datetime>' [TIME ZONE '<timezone>']]
                if (refreshType != MatViewDefinition.REFRESH_TYPE_TIMER) {
                    throw SqlException.$(lexer.lastTokenPosition(), "'as' expected");
                }
                // Use the current time as the start timestamp if it wasn't specified.
                long startUs = configuration.getMicrosecondClock().getTicks();
                String tz = null;
                if (isStartKeyword(tok)) {
                    tok = tok(lexer, "START timestamp");
                    try {
                        startUs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral(GenericLexer.unquote(tok));
                    } catch (NumericException e) {
                        throw SqlException.$(lexer.lastTokenPosition(), "invalid START timestamp value");
                    }
                    tok = tok(lexer, "'time zone' or 'as'");

                    if (isTimeKeyword(tok)) {
                        expectTok(lexer, "zone");
                        tok = tok(lexer, "TIME ZONE name");
                        tz = unquote(tok).toString();
                        tok = tok(lexer, "'as'");
                    }
                }
                mvOpBuilder.setTimer(tz, startUs, every, everyUnit);
            } else if (refreshType == MatViewDefinition.REFRESH_TYPE_TIMER) {
                // REFRESH EVERY <interval> AS
                // Don't forget to set timer params.
                final long startUs = configuration.getMicrosecondClock().getTicks();
                mvOpBuilder.setTimer(null, startUs, every, everyUnit);
            }
        }
        mvOpBuilder.setRefreshType(refreshType);
        mvOpBuilder.setDeferred(deferred);

        boolean enclosedInParentheses;
        if (isAsKeyword(tok)) {
            // Parse SELECT for the sake of basic SQL validation.
            // It'll be compiled and optimized later, at the execution phase.
            final IQueryModel queryModel = parseMatViewQuery(lexer, executionContext, sqlParserCallback, matViewName);
            final int startOfQuery = matViewQueryLo;
            final int endOfQuery = matViewQueryHi;
            enclosedInParentheses = isMatViewQueryEnclosed;

            tableNames.clear();
            tableNamePositions.clear();
            SqlUtil.collectAllTableNames(queryModel, tableNames, tableNamePositions);

            // Find base table name if not set explicitly.
            if (baseTableName == null) {
                if (tableNames.size() < 1) {
                    throw SqlException.$(startOfQuery, "missing base table, materialized views have to be based on a table");
                }
                if (tableNames.size() > 1) {
                    throw SqlException.$(startOfQuery, "query references multiple tables (views are expanded to their underlying physical tables), use 'WITH BASE' to explicitly select the base table");
                }
                baseTableName = Chars.toString(tableNames.getAny());
                baseTableNamePos = tableNamePositions.getQuick(0);
            }

            mvOpBuilder.setBaseTableNamePosition(baseTableNamePos);
            final String baseTableNameStr = Chars.toString(baseTableName);
            mvOpBuilder.setBaseTableName(baseTableNameStr);

            // Basic validation - check all nested models that read from the base table for window functions, unions, FROM-TO, or FILL.
            if (!tableNames.contains(baseTableNameStr)) {
                final TableToken baseTableToken = getVisibleTableTokenIfExists(baseTableNameStr);
                if (baseTableToken != null && baseTableToken.isView()) {
                    throw SqlException.position(baseTableNamePos)
                            .put("base table should be a physical table, cannot be a view: ").put(baseTableName);
                }
                throw SqlException.position(baseTableNamePos)
                        .put("base table is not referenced in materialized view query: ").put(baseTableName);
            }
            // Refresh fills a column list from the query's columns by name, which a query that relies on generated
            // column names does not allow: refresh copies such a query by position.
            validateMatViewQuery(queryModel, baseTableNameStr, mvOpBuilder.hasColumnList() || !isMatViewExplicitNamesCheckSkipped, lexer.getContent());
            if (mvOpBuilder.hasColumnList()) {
                final QueryColumn columnWithGeneratedName = findColumnWithGeneratedName(queryModel);
                if (columnWithGeneratedName != null) {
                    throw matViewReferenceAliasRequired(columnWithGeneratedName, lexer.getContent());
                }
            }
            collectMatViewColumnPositions(queryModel, mvOpBuilder.getColumnPositions());

            mvOpBuilder.setTimeZone(getMatViewSampleBy(queryModel, true));
            mvOpBuilder.setTimeZoneOffset(getMatViewSampleBy(queryModel, false));

            final String matViewSql = Chars.toString(lexer.getContent(), startOfQuery, endOfQuery);
            tableOpBuilder.setSelectText(matViewSql, startOfQuery);
            tableOpBuilder.setSelectModel(queryModel); // transient model, for toSink() purposes only

            if (enclosedInParentheses) {
                expectTok(lexer, ')');
            } else {
                // We expect nothing more when there are no parentheses. Trailing clauses such as
                // EXPIRE ROWS / TIMESTAMP / PARTITION BY / TTL are only recognised when the SELECT is
                // wrapped in parentheses ("AS ( SELECT ... ) EXPIRE ROWS ..."); without them the SELECT
                // parser greedily consumes the trailing EXPIRE keyword as a table alias and reports the
                // following token (ROWS) as unexpected, which still signals the malformed statement.
                tok = optTok(lexer);
                if (tok != null && !Chars.equals(tok, ';')) {
                    throw SqlException.unexpectedToken(lexer.lastTokenPosition(), tok);
                }
                return mvOpBuilder;
            }
        } else {
            if (refreshDefined) {
                throw SqlException.position(lexer.lastTokenPosition()).put("'as' expected");
            }
            throw SqlException.position(lexer.lastTokenPosition()).put("'refresh' or 'as' expected");
        }

        // Optional clauses that go after the parentheses.

        while ((tok = optTok(lexer)) != null && Chars.equals(tok, ',')) {
            tok = tok(lexer, "'index'");
            if (isIndexKeyword(tok)) {
                // with a column list, the clause names a listed column, as in CREATE TABLE
                parseCreateTableIndexDef(lexer, mvOpBuilder.hasColumnList());
            } else {
                throw errUnexpected(lexer, tok);
            }
        }

        final ExpressionNode timestamp = parseTimestamp(lexer, tok);
        if (timestamp != null) {
            if (mvOpBuilder.hasColumnList()) {
                validateCreateTableTimestamp(tableOpBuilder, timestamp);
            }
            tableOpBuilder.setTimestampExpr(timestamp);
            tok = optTok(lexer);
        }

        final ExpressionNode partitionByExpr = parseCreateTablePartition(lexer, tok);
        int partitionBy = -1;
        if (partitionByExpr != null) {
            partitionBy = PartitionBy.fromString(partitionByExpr.token);
            if (partitionBy == -1) {
                throw SqlException.$(partitionByExpr.position, "'HOUR', 'DAY', 'WEEK', 'MONTH', 'YEAR' or '<n> MINUTES' expected");
            }
            if (!PartitionBy.isPartitioned(partitionBy)) {
                throw SqlException.position(partitionByExpr.position).put("materialized view has to be partitioned");
            }
            tableOpBuilder.setPartitionByExpr(partitionByExpr);
            tok = optTok(lexer);
        }

        tok = sqlParserCallback.parseTtlSettings(lexer, tok, partitionBy, tableOpBuilder, true);

        // Optional: EXPIRE ROWS WHEN <predicate> [CLEANUP EVERY <duration>]. Mirrors CREATE TABLE:
        // it sits after the TTL/partition clauses and feeds the SAME CreateTableOperationBuilder
        // fields (which the underlying CreateTableOperation persists to _meta), exactly like TTL.
        // The predicate is captured here as raw text and validated structurally before the view is
        // created (SqlCompilerImpl.validateCreateExpiryPredicate, against the SELECT's output columns).
        if (tok != null && isExpireKeyword(tok)) {
            tok = parseCreateTableExpireRows(lexer, tableOpBuilder, sqlParserCallback);
        }

        if (tok != null && isInKeyword(tok)) {
            parseInVolume(lexer, tableOpBuilder);
            tok = optTok(lexer);
        }

        return parseCreateMatViewExt(lexer, executionContext, sqlParserCallback, tok, mvOpBuilder);
    }

    private ExecutionModel parseCreateTable(
            GenericLexer lexer,
            CharSequence tok,
            SqlExecutionContext executionContext,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        CreateTableOperationBuilderImpl builder = createTableOperationBuilder;
        builder.clear();
        builder.setDefaultSymbolCapacity(configuration.getDefaultSymbolCapacity());
        CharSequence tableName;
        // default to non-atomic, batched, creation
        builder.setBatchSize(configuration.getInsertModelBatchSize());
        boolean atomicSpecified = false;
        boolean batchSpecified = false;
        boolean isDirectCreate = true;

        // if it's a CREATE ATOMIC, we don't accept BATCH
        if (isAtomicKeyword(tok)) {
            atomicSpecified = true;
            builder.setBatchSize(-1);
            expectTok(lexer, "table");
            tok = tok(lexer, "table name or 'if'");
        } else if (isBatchKeyword(tok)) {
            batchSpecified = true;

            long val = expectLong(lexer);
            if (val > 0) {
                builder.setBatchSize(val);
            } else {
                throw SqlException.$(lexer.lastTokenPosition(), "batch size must be positive integer");
            }

            tok = tok(lexer, "table or o3MaxLag");
            if (isO3MaxLagKeyword(tok)) {
                int pos = lexer.getPosition();
                builder.setBatchO3MaxLag(SqlUtil.expectMicros(tok(lexer, "lag value"), pos));
                expectTok(lexer, "table");
            }
            tok = tok(lexer, "table name or 'if'");
        } else if (isTableKeyword(tok)) {
            tok = tok(lexer, "table name or 'if'");
        } else {
            throw SqlException.$(lexer.lastTokenPosition(), "'atomic' or 'table' or 'batch' expected");
        }

        if (isIfKeyword(tok)) {
            if (isNotKeyword(tok(lexer, "'not'")) && isExistsKeyword(tok(lexer, "'exists'"))) {
                builder.setIgnoreIfExists(true);
                tableName = tok(lexer, "table name");
            } else {
                throw SqlException.$(lexer.lastTokenPosition(), "'if not exists' expected");
            }
        } else {
            tableName = tok;
        }
        tableName = sansPublicSchema(tableName, lexer);
        assertNameIsQuotedOrNotAKeyword(tableName, lexer.lastTokenPosition());

        builder.setTableNameExpr(nextLiteral(
                assertNoDotsAndSlashes(unquote(tableName), lexer.lastTokenPosition()), lexer.lastTokenPosition()
        ));

        tok = tok(lexer, "'(' or 'as'");

        if (Chars.equals(tok, '(')) {
            tok = tok(lexer, "like");
            if (isLikeKeyword(tok)) {
                builder.setBatchSize(-1);
                parseCreateTableLikeTable(lexer);
                tok = optTok(lexer);
                return parseCreateTableExt(lexer, executionContext, sqlParserCallback, tok, builder);
            } else {
                lexer.unparseLast();
                parseCreateTableColumns(lexer, false);
            }
        } else if (isAsKeyword(tok)) {
            isDirectCreate = false;
            parseCreateTableAsSelect(lexer, sqlParserCallback);
        } else {
            throw errUnexpected(lexer, tok);
        }

        // if not CREATE ... AS SELECT, make it atomic
        if (isDirectCreate) {
            builder.setBatchSize(-1);
            builder.setBatchO3MaxLag(-1);

            // if we use atomic or batch keywords, then throw an error
            if (atomicSpecified || batchSpecified) {
                throw SqlException.$(
                        lexer.lastTokenPosition(),
                        "'atomic' or 'batch' keywords can only be used in CREATE ... AS SELECT statements."
                );
            }
        }

        while ((tok = optTok(lexer)) != null && Chars.equals(tok, ',')) {
            tok = tok(lexer, "'index' or 'cast'");
            if (isIndexKeyword(tok)) {
                parseCreateTableIndexDef(lexer, isDirectCreate);
            } else if (isCastKeyword(tok)) {
                parseCreateTableCastDef(lexer);
            } else {
                throw errUnexpected(lexer, tok);
            }
        }

        ExpressionNode timestamp = parseTimestamp(lexer, tok);
        if (timestamp != null) {
            if (isDirectCreate) {
                validateCreateTableTimestamp(builder, timestamp);
            }
            builder.setTimestampExpr(timestamp);
            tok = optTok(lexer);
        }

        int walSetting = WAL_NOT_SET;
        boolean formatSeen = false;

        final ExpressionNode partitionByExpr = parseCreateTablePartition(lexer, tok);
        if (partitionByExpr != null) {
            // timestamp may be inferred from select query.
            if (builder.getSelectText() == null && builder.getTimestampExpr() == null) {
                throw SqlException.$(partitionByExpr.position, "partitioning is possible only on tables with designated timestamps");
            }
            final int partitionBy = PartitionBy.fromString(partitionByExpr.token);
            if (partitionBy == -1) {
                throw SqlException.$(partitionByExpr.position, "'NONE', 'HOUR', 'DAY', 'WEEK', 'MONTH', 'YEAR' or '<n> MINUTES' expected");
            }
            builder.setPartitionByExpr(partitionByExpr);
            tok = optTok(lexer);

            tok = sqlParserCallback.parseTtlSettings(lexer, tok, partitionBy, builder, false);

            // FORMAT can appear before WAL: ... PARTITION BY DAY FORMAT PARQUET WAL ...
            if (tok != null && isFormatKeyword(tok)) {
                tok = parseCreateTableFormat(lexer, builder);
                formatSeen = true;
            }

            if (tok != null) {
                if (isWalKeyword(tok)) {
                    if (!PartitionBy.isPartitioned(builder.getPartitionByFromExpr())) {
                        throw SqlException.position(lexer.lastTokenPosition())
                                .put("WAL Write Mode can only be used on partitioned tables");
                    }
                    walSetting = WAL_ENABLED;
                    tok = optTok(lexer);
                } else if (isBypassKeyword(tok)) {
                    tok = optTok(lexer);
                    if (tok != null && isWalKeyword(tok)) {
                        walSetting = WAL_DISABLED;
                        tok = optTok(lexer);
                    } else {
                        throw SqlException.position(tok == null ? lexer.getPosition() : lexer.lastTokenPosition())
                                .put(" invalid syntax, should be BYPASS WAL but was BYPASS ")
                                .put(tok != null ? tok : "");
                    }
                }
            }

            // FORMAT can also appear after WAL: ... PARTITION BY DAY WAL FORMAT PARQUET ...
            if (tok != null && isFormatKeyword(tok)) {
                if (formatSeen) {
                    throw SqlException.$(lexer.lastTokenPosition(), "duplicate FORMAT clause");
                }
                tok = parseCreateTableFormat(lexer, builder);
                formatSeen = true;
            }
        }

        // EXPIRE ROWS is only supported on materialized views (see CREATE MATERIALIZED VIEW); base tables use
        // TTL + storage policies for retention. Checked here (outside the PARTITION BY block) so the specific
        // message also fires for an un-partitioned CREATE TABLE / CTAS, where that block is skipped and EXPIRE
        // would otherwise fall through to a generic "unexpected token".
        if (tok != null && isExpireKeyword(tok)) {
            throw SqlException.$(lexer.lastTokenPosition(), "EXPIRE ROWS is only supported on materialized views");
        }
        final boolean isWalEnabled = configuration.isWalSupported()
                && PartitionBy.isPartitioned(builder.getPartitionByFromExpr())
                && ((walSetting == WAL_NOT_SET && configuration.getWalEnabledDefault()) || walSetting == WAL_ENABLED);
        builder.setWalEnabled(isWalEnabled);

        int maxUncommittedRows = configuration.getMaxUncommittedRows();
        long o3MaxLag = configuration.getO3MaxLag();

        if (tok != null && isWithKeyword(tok)) {
            ExpressionNode expr;
            while ((expr = expr(lexer, (IQueryModel) null, sqlParserCallback)) != null) {
                if (Chars.equals(expr.token, '=')) {
                    if (isMaxUncommittedRowsKeyword(expr.lhs.token)) {
                        try {
                            maxUncommittedRows = Numbers.parseInt(expr.rhs.token);
                        } catch (NumericException e) {
                            throw SqlException.position(lexer.getPosition())
                                    .put(" could not parse maxUncommittedRows value \"").put(expr.rhs.token).put('"');
                        }
                    } else if (isO3MaxLagKeyword(expr.lhs.token)) {
                        o3MaxLag = SqlUtil.expectMicros(expr.rhs.token, lexer.getPosition());
                    } else {
                        throw SqlException.position(lexer.getPosition()).put(" unrecognized ")
                                .put(expr.lhs.token).put(" after WITH");
                    }
                    tok = optTok(lexer);
                    if (tok != null && Chars.equals(tok, ',')) {
                        CharSequence peek = optTok(lexer);
                        if (peek != null && isInKeyword(peek)) { // in volume
                            tok = peek;
                            break;
                        }
                        lexer.unparseLast();
                        continue;
                    }
                    break;
                }
                throw SqlException.position(lexer.getPosition()).put(" expected parameter after WITH");
            }
        }
        builder.setMaxUncommittedRows(maxUncommittedRows);
        builder.setO3MaxLag(o3MaxLag);

        if (tok != null && isInKeyword(tok)) {
            parseInVolume(lexer, builder);
            tok = optTok(lexer);
        }

        if (tok != null && (isDedupKeyword(tok) || isDeduplicateKeyword(tok))) {
            if (!builder.isWalEnabled()) {
                throw SqlException.position(lexer.getPosition()).put("deduplication is possible only on WAL tables");
            }

            tok = optTok(lexer);
            if (tok != null && isUpsertKeyword(tok)) {
                builder.setDedupMode(TableUtils.DEDUP_MODE_UPSERT);
            } else if (tok != null && isSkipKeyword(tok)) {
                builder.setDedupMode(TableUtils.DEDUP_MODE_SKIP);
            } else {
                throw SqlException.position(lexer.lastTokenPosition()).put("expected 'upsert' or 'skip'");
            }

            tok = optTok(lexer);
            if (tok == null || !isKeysKeyword(tok)) {
                throw SqlException.position(lexer.lastTokenPosition()).put("expected 'keys'");
            }

            boolean timestampColumnFound = false;

            tok = optTok(lexer);
            if (tok != null && Chars.equals(tok, '(')) {
                tok = optTok(lexer);
                int columnListPos = lexer.lastTokenPosition();

                while (tok != null && !Chars.equals(tok, ')')) {
                    validateLiteral(lexer.lastTokenPosition(), tok);
                    final CharSequence columnName = unquote(tok);
                    CreateTableColumnModel model = getCreateTableColumnModel(columnName);
                    if (model == null) {
                        if (isDirectCreate) {
                            throw SqlException.position(lexer.lastTokenPosition())
                                    .put("deduplicate key column not found [column=").put(columnName).put(']');
                        }
                        model = newCreateTableColumnModel(columnName, lexer.lastTokenPosition());
                    } else if (model.isDedupKey() && isDirectCreate) {
                        throw SqlException.position(lexer.lastTokenPosition())
                                .put("duplicate dedup column [column=").put(columnName).put(']');
                    } else if (ColumnType.isArray(model.getColumnType())) {
                        throw SqlException.position(lexer.lastTokenPosition())
                                .put("dedup key columns cannot include ARRAY [column=")
                                .put(columnName).put(", type=")
                                .put(ColumnType.nameOf(model.getColumnType())).put(']');
                    }
                    model.setIsDedupKey();
                    int colIndex = builder.getColumnIndex(columnName);
                    if (colIndex == builder.getTimestampIndex()) {
                        timestampColumnFound = true;
                    }

                    tok = optTok(lexer);
                    if (tok != null && Chars.equals(tok, ',')) {
                        tok = optTok(lexer);
                    }
                }

                if (!timestampColumnFound && isDirectCreate) {
                    throw SqlException.position(columnListPos).put("deduplicate key list must include dedicated timestamp column");
                }

                tok = optTok(lexer);
            } else {
                throw SqlException.position(lexer.getPosition()).put("column list expected");
            }
        }

        // FORMAT can also appear after DEDUP: ... DEDUP UPSERT|SKIP KEYS(ts) FORMAT PARQUET
        if (tok != null && isFormatKeyword(tok)) {
            if (formatSeen) {
                throw SqlException.$(lexer.lastTokenPosition(), "duplicate FORMAT clause");
            }
            tok = parseCreateTableFormat(lexer, builder);
        }

        if (builder.getTableFormat() == TableUtils.TABLE_FORMAT_PARQUET && !isWalEnabled) {
            throw SqlException.$(builder.getTableFormatPosition(), "FORMAT PARQUET is only supported on WAL tables");
        }

        return parseCreateTableExt(lexer, executionContext, sqlParserCallback, tok, builder);
    }

    private void parseCreateTableAsSelect(GenericLexer lexer, SqlParserCallback sqlParserCallback) throws SqlException {
        expectTok(lexer, '(');
        final int startOfSelect = lexer.getPosition();
        // Parse SELECT for the sake of basic SQL validation.
        // It'll be compiled and optimized later, at the execution phase.
        IQueryModel selectModel;
        createTableMode = true;
        try {
            selectModel = parseDml(lexer, startOfSelect, sqlParserCallback);
        } finally {
            createTableMode = false;
        }
        final int endOfSelect = lexer.getPosition() - 1;
        final String selectText = Chars.toString(lexer.getContent(), startOfSelect, endOfSelect);
        createTableOperationBuilder.setSelectText(selectText, startOfSelect);
        createTableOperationBuilder.setSelectModel(selectModel); // transient model, for toSink() purposes only
        expectTok(lexer, ')');
    }

    private void parseCreateTableCastDef(GenericLexer lexer) throws SqlException {
        if (createTableOperationBuilder.getSelectText() == null) {
            throw SqlException.$(lexer.lastTokenPosition(), "cast is only supported in 'create table as ...' context");
        }
        expectTok(lexer, '(');
        final ExpressionNode columnName = expectLiteral(lexer);

        CreateTableColumnModel model = ensureCreateTableColumnModel(columnName.token, columnName.position);
        if (model.getColumnType() != ColumnType.UNDEFINED) {
            throw SqlException.$(lexer.lastTokenPosition(), "duplicate cast");
        }
        expectTok(lexer, "as");

        final ExpressionNode columnType = expectLiteral(lexer);
        final int type = toColumnType(lexer, columnType.token);
        model.setCastType(type, columnType.position);

        if (ColumnType.isSymbol(type)) {
            CharSequence tok = tok(lexer, "'capacity', 'nocache', 'cache' or ')'");

            int symbolCapacity;
            int capacityPosition;
            if (isCapacityKeyword(tok)) {
                capacityPosition = lexer.getPosition();
                symbolCapacity = parseSymbolCapacity(lexer);
                tok = tok(lexer, "'nocache', 'cache' or ')'");
            } else {
                capacityPosition = 0;
                symbolCapacity = configuration.getDefaultSymbolCapacity();
            }
            model.setSymbolCapacity(symbolCapacity);

            final boolean isCached;
            if (isNoCacheKeyword(tok)) {
                isCached = false;
            } else if (isCacheKeyword(tok)) {
                isCached = true;
            } else {
                isCached = configuration.getDefaultSymbolCacheFlag();
                lexer.unparseLast();
            }
            model.setSymbolCacheFlag(isCached);

            if (isCached) {
                TableUtils.validateSymbolCapacityCached(true, symbolCapacity, capacityPosition);
            }
        }
        expectTok(lexer, ')');
    }

    // Parses the column definitions of CREATE TABLE, or the column list of CREATE MATERIALIZED VIEW, which takes no
    // PARQUET settings: no view column can carry them.
    private void parseCreateTableColumns(GenericLexer lexer, boolean isMatViewColumnList) throws SqlException {
        while (true) {
            CharSequence tok = notTermTok(lexer);
            assertNameIsQuotedOrNotAKeyword(tok, lexer.lastTokenPosition());
            final CharSequence columnName = GenericLexer.immutableOf(unquote(tok));
            final int columnPosition = lexer.lastTokenPosition();
            final CharSequence typeTok = notTermTok(lexer);
            final int columnTypePosition = lexer.lastTokenPosition();
            final int columnType = toColumnType(lexer, typeTok);

            if (!TableUtils.isValidColumnName(columnName, configuration.getMaxFileNameLength())) {
                throw SqlException.$(columnPosition, " new column name contains invalid characters");
            }

            CreateTableColumnModel model = newCreateTableColumnModel(columnName, columnPosition);
            model.setColumnType(columnType);
            model.setColumnTypePos(columnTypePosition);
            model.setSymbolCapacity(configuration.getDefaultSymbolCapacity());

            if (ColumnType.isSymbol(columnType)) {
                tok = tok(lexer, "'capacity', 'nocache', 'cache', 'index' or ')'");

                int symbolCapacity;
                if (isCapacityKeyword(tok)) {
                    // when capacity is not set explicitly, it will default via configuration
                    model.setSymbolCapacity(symbolCapacity = parseSymbolCapacity(lexer));
                    tok = tok(lexer, "'nocache', 'cache', 'index' or ')'");
                } else {
                    symbolCapacity = -1;
                }

                final boolean cacheFlag;
                if (isNoCacheKeyword(tok)) {
                    cacheFlag = false;
                } else if (isCacheKeyword(tok)) {
                    cacheFlag = true;
                } else {
                    cacheFlag = configuration.getDefaultSymbolCacheFlag();
                    lexer.unparseLast();
                }
                model.setSymbolCacheFlag(cacheFlag);
                if (cacheFlag && symbolCapacity != -1) {
                    TableUtils.validateSymbolCapacityCached(true, symbolCapacity, lexer.lastTokenPosition());
                }
                tok = parseCreateTableInlineIndexDef(lexer, model);
            } else {
                tok = null;
            }

            if (tok == null) {
                // check for dodgy array syntax
                CharSequence tempTok = optTok(lexer);
                if (tempTok != null && Chars.equals(tempTok, ']')) {
                    throw SqlException.position(columnPosition).put(columnName).put(" has an unmatched `]` - were you trying to define an array?");
                } else {
                    lexer.unparseLast();
                }
                tok = tok(lexer, "',' or ')'");
            }

            if (isParquetKeyword(tok)) {
                if (isMatViewColumnList) {
                    throw SqlException.$(lexer.lastTokenPosition(), "PARQUET column settings are not supported on materialized views");
                }
                tok = parseCreateTableParquetProperties(lexer, model);
            }

            // ignore `PRECISION`
            if (isPrecisionKeyword(tok)) {
                tok = tok(lexer, "'NOT' or 'NULL' or ',' or ')'");
            }

            // ignore `NULL` and `NOT NULL`
            if (isNotKeyword(tok)) {
                tok = tok(lexer, "'NULL'");
            }

            if (isNullKeyword(tok)) {
                tok = tok(lexer, "','");
            }

            if (Chars.equals(tok, ')')) {
                break;
            }

            if (!Chars.equals(tok, ',')) {
                throw err(lexer, tok, "',' or ')' expected");
            }
        }
    }

    private CharSequence parseCreateTableFormat(GenericLexer lexer, CreateTableOperationBuilderImpl builder) throws SqlException {
        final int formatPos = lexer.getPosition();
        final CharSequence tok = tok(lexer, "'parquet' or 'native'");
        final int format;
        if (isParquetKeyword(tok)) {
            format = TableUtils.TABLE_FORMAT_PARQUET;
        } else if (isNativeKeyword(tok)) {
            format = TableUtils.TABLE_FORMAT_NATIVE;
        } else {
            throw SqlException.$(lexer.lastTokenPosition(), "'parquet' or 'native' expected");
        }
        builder.setTableFormat(format);
        builder.setTableFormatPosition(formatPos);
        return optTok(lexer);
    }

    private void parseCreateTableIndexDef(GenericLexer lexer, boolean isDirectCreate) throws SqlException {
        expectTok(lexer, '(');
        final ExpressionNode columnName = expectLiteral(lexer);
        final int columnNamePosition = lexer.lastTokenPosition();

        CreateTableColumnModel model = getCreateTableColumnModel(columnName.token);
        if (model == null) {
            if (isDirectCreate) {
                throw SqlException.invalidColumn(columnNamePosition, columnName.token);
            }
            model = newCreateTableColumnModel(columnName.token, columnName.position);
        } else if (model.isIndexed()) {
            throw SqlException.$(columnNamePosition, "duplicate index clause");
        }
        if (isDirectCreate && model.getColumnType() != ColumnType.SYMBOL) {
            throw SqlException
                    .position(columnNamePosition)
                    .put("indexes are supported only for SYMBOL columns [columnName=").put(columnName.token)
                    .put(", columnType=").put(ColumnType.nameOf(model.getColumnType()))
                    .put(']');
        }

        // Parse optional index type and/or capacity: INDEX(col TYPE POSTING) or INDEX(col CAPACITY n)
        byte indexType = configuration.getDefaultSymbolIndexType();
        boolean typeExplicit = false;
        int indexValueBlockSize = configuration.getIndexValueBlockSize();
        CharSequence tok = tok(lexer, "'type', 'capacity' or ')'");
        if (isTypeKeyword(tok)) {
            typeExplicit = true;
            tok = tok(lexer, "index type name");
            int typePosition = lexer.lastTokenPosition();
            indexType = IndexType.valueOf(tok);
            if (indexType == IndexType.NONE) {
                throw SqlException.position(typePosition).put("unknown index type: ").put(tok);
            }
            if (indexType == IndexType.POSTING) {
                tok = tok(lexer, "'delta', 'ef' or ')'");
                if (SqlKeywords.isDeltaKeyword(tok)) {
                    indexType = IndexType.POSTING_DELTA;
                } else if (SqlKeywords.isEfKeyword(tok)) {
                    indexType = IndexType.POSTING_EF;
                } else {
                    lexer.unparseLast();
                }
            }
            tok = tok(lexer, IndexType.isPosting(indexType) ? "')'" : "'capacity' or ')'");
        }
        if (isCapacityKeyword(tok)) {
            if (!typeExplicit) {
                indexType = IndexType.BITMAP;
            } else if (indexType != IndexType.BITMAP) {
                throw SqlException.position(lexer.lastTokenPosition())
                        .put("CAPACITY is only supported for BITMAP index type");
            }
            int errorPosition = lexer.getPosition();
            indexValueBlockSize = expectInt(lexer);
            TableUtils.validateIndexValueBlockSize(errorPosition, indexValueBlockSize);
            indexValueBlockSize = Numbers.ceilPow2(indexValueBlockSize);
        } else {
            lexer.unparseLast();
        }
        model.setIndexType(indexType, columnNamePosition, indexValueBlockSize);
        expectTok(lexer, ')');
    }

    private CharSequence parseCreateTableInlineIndexDef(GenericLexer lexer, CreateTableColumnModel model) throws SqlException {
        CharSequence tok = tok(lexer, "')', 'index' or 'parquet'");

        if (isFieldTerm(tok) || isParquetKeyword(tok)) {
            model.setIndexType(IndexType.NONE, -1, configuration.getIndexValueBlockSize());
            return tok;
        }

        expectTok(lexer, tok, "index");
        int indexColumnPosition = lexer.lastTokenPosition();

        if (isFieldTerm(tok = tok(lexer, ") | , expected")) || isParquetKeyword(tok)) {
            model.setIndexType(configuration.getDefaultSymbolIndexType(), indexColumnPosition, configuration.getIndexValueBlockSize());
            return tok;
        }

        // Parse optional index type: INDEX TYPE POSTING
        byte indexType = configuration.getDefaultSymbolIndexType();
        boolean typeExplicit = false;
        if (isTypeKeyword(tok)) {
            typeExplicit = true;
            tok = tok(lexer, "index type name");
            int typePosition = lexer.lastTokenPosition();
            indexType = IndexType.valueOf(tok);
            if (indexType == IndexType.NONE) {
                throw SqlException.position(typePosition).put("unknown index type: ").put(tok);
            }
            if (indexType == IndexType.POSTING) {
                tok = tok(lexer, ") | , expected");
                if (SqlKeywords.isDeltaKeyword(tok)) {
                    indexType = IndexType.POSTING_DELTA;
                } else if (SqlKeywords.isEfKeyword(tok)) {
                    indexType = IndexType.POSTING_EF;
                } else {
                    lexer.unparseLast();
                }
            }
            tok = tok(lexer, ") | , expected");
            if (isFieldTerm(tok) || isParquetKeyword(tok)) {
                model.setIndexType(indexType, indexColumnPosition, configuration.getIndexValueBlockSize());
                return tok;
            }
        }

        if (SqlKeywords.isIncludeKeyword(tok)) {
            if (!typeExplicit) {
                indexType = IndexType.POSTING;
            } else if (!IndexType.isPosting(indexType)) {
                throw SqlException.position(lexer.lastTokenPosition())
                        .put("INCLUDE is only supported for POSTING index type");
            }
            expectTok(lexer, '(');
            tok = tok(lexer, "column name");
            if (Chars.equals(tok, ')')) {
                throw SqlException.$(lexer.lastTokenPosition(), "at least one column name expected in INCLUDE");
            }
            do {
                model.addCoveringColumnName(GenericLexer.immutableOf(unquote(tok)), lexer.lastTokenPosition());
                tok = tok(lexer, "',' or ')'");
                if (Chars.equals(tok, ',')) {
                    tok = tok(lexer, "column name");
                }
            } while (!Chars.equals(tok, ')'));
            model.setIndexType(indexType, indexColumnPosition, configuration.getIndexValueBlockSize());
            tok = optTok(lexer);
            if (tok == null || isFieldTerm(tok) || isParquetKeyword(tok)) {
                return tok;
            }
        }

        expectTok(lexer, tok, "capacity");
        if (!typeExplicit) {
            indexType = IndexType.BITMAP;
        } else if (indexType != IndexType.BITMAP) {
            throw SqlException.position(lexer.lastTokenPosition())
                    .put("CAPACITY is only supported for BITMAP index type");
        }

        int errorPosition = lexer.getPosition();
        int indexValueBlockSize = expectInt(lexer);
        TableUtils.validateIndexValueBlockSize(errorPosition, indexValueBlockSize);
        model.setIndexType(indexType, indexColumnPosition, Numbers.ceilPow2(indexValueBlockSize));
        return null;
    }

    private void parseCreateTableLikeTable(GenericLexer lexer) throws SqlException {
        // todo: validate keyword usage
        CharSequence tok = tok(lexer, "table name");
        tok = sansPublicSchema(tok, lexer);
        createTableOperationBuilder.setLikeTableNameExpr(
                nextLiteral(
                        assertNoDotsAndSlashes(
                                unquote(tok),
                                lexer.lastTokenPosition()
                        ),
                        lexer.lastTokenPosition()
                )
        );
        tok = tok(lexer, ")");
        if (!Chars.equals(tok, ')')) {
            throw errUnexpected(lexer, tok);
        }
    }

    private CharSequence parseCreateTableParquetProperties(GenericLexer lexer, CreateTableColumnModel model) throws SqlException {
        model.setParquetEncodingConfig(SqlUtil.parseParquetConfig(lexer, model.getColumnType()));
        return tok(lexer, "',' or ')'");
    }

    private ExpressionNode parseCreateTablePartition(GenericLexer lexer, CharSequence tok) throws SqlException {
        if (tok != null && isPartitionKeyword(tok)) {
            expectTok(lexer, "by");
            return expectPartitionByLiteral(lexer);
        }
        return null;
    }

    private ExecutionModel parseCreateView(
            GenericLexer lexer,
            SqlExecutionContext executionContext,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        final CreateViewOperationBuilderImpl vOpBuilder = createViewOperationBuilder;
        final CreateTableOperationBuilderImpl tableOpBuilder = vOpBuilder.getCreateTableOperationBuilder();
        vOpBuilder.clear(); // clears tableOpBuilder too
        tableOpBuilder.setDefaultSymbolCapacity(configuration.getDefaultSymbolCapacity());
        tableOpBuilder.setMaxUncommittedRows(configuration.getMaxUncommittedRows());
        tableOpBuilder.setWalEnabled(true); // view is always WAL

        CharSequence tok = tok(lexer, "view name or 'if'");
        if (isIfKeyword(tok)) {
            if (isNotKeyword(tok(lexer, "'not'")) && isExistsKeyword(tok(lexer, "'exists'"))) {
                tableOpBuilder.setIgnoreIfExists(true);
                tok = tok(lexer, "view name");
            } else {
                throw SqlException.$(lexer.lastTokenPosition(), "'if not exists' expected");
            }
        }
        tok = sansPublicSchema(tok, lexer);
        assertNameIsQuotedOrNotAKeyword(tok, lexer.lastTokenPosition());
        tableOpBuilder.setTableNameExpr(nextLiteral(
                assertNoDotsAndSlashes(unquote(tok), lexer.lastTokenPosition()), lexer.lastTokenPosition()
        ));

        tok = tok(lexer, "'as'");
        if (!isAsKeyword(tok)) {
            throw SqlException.position(lexer.lastTokenPosition()).put("'as' expected");
        }

        int startOfQuery = lexer.getPosition();
        tok = tok(lexer, "'(' or 'with' or 'select'");
        boolean enclosedInParentheses = Chars.equals(tok, '(');
        if (enclosedInParentheses) {
            startOfQuery = lexer.getPosition();
            tok = tok(lexer, "'with' or 'select'");
        }

        // Parse SELECT for the sake of basic SQL validation.
        // It'll be compiled and optimized later, at the execution phase.
        if (isWithKeyword(tok)) {
            parseWithClauses(lexer, topLevelWithModel, sqlParserCallback, null);
            // CTEs require SELECT to be specified
            expectTok(lexer, "select");
        }
        lexer.unparseLast();
        final IQueryModel queryModel;
        try {
            createViewMode = true;
            queryModel = parseDml(lexer, lexer.getPosition(), sqlParserCallback);
        } finally {
            createViewMode = false;
        }
        final int endOfQuery = enclosedInParentheses ? lexer.getPosition() - 1 : lexer.getPosition();

        final String viewSql = Chars.toString(lexer.getContent(), startOfQuery, endOfQuery);
        tableOpBuilder.setSelectText(viewSql, startOfQuery);
        tableOpBuilder.setSelectModel(queryModel); // transient model, for toSink() purposes only

        SqlUtil.collectTableAndColumnReferences(cairoEngine, queryModel, vOpBuilder.getDependencies());

        if (enclosedInParentheses) {
            expectTok(lexer, ')');
        } else {
            // We expect nothing more when there are no parentheses.
            tok = optTok(lexer);
            if (tok != null && !Chars.equals(tok, ';')) {
                throw SqlException.unexpectedToken(lexer.lastTokenPosition(), tok);
            }
            return vOpBuilder;
        }

        tok = optTok(lexer);
        return parseCreateViewExt(lexer, executionContext, sqlParserCallback, tok, vOpBuilder);
    }

    /**
     * Parses a DECLARE block into the model.
     *
     * @param isTopLevel       whether the block opens a statement or a view body, rather than a
     *                         sub-query, a CTE or a set operation branch. Only such a block may mark a
     *                         variable {@code AUDITED}: a read of an audited view records the variables
     *                         of its body's top-level block and no others, so a marking anywhere else
     *                         would parse and never be recorded.
     * @param isQueryVariables whether the block holds the variables a client declared outside the
     *                         statement's text, see {@link #parseQueryVariables}. No statement
     *                         follows them, so the block refuses a token that opens no assignment,
     *                         see {@link #errUnexpectedInVariables}, and either marker where it
     *                         reads it: {@code OVERRIDABLE} lets a view's caller set the view's
     *                         variable, and the client's variables are the caller's values, which
     *                         nothing overrides, and {@code AUDITED} would parse and never be
     *                         recorded, as anywhere but in the top-level block of a view body.
     */
    private void parseDeclare(
            GenericLexer lexer,
            IQueryModel model,
            SqlParserCallback sqlParserCallback,
            boolean isTopLevel,
            boolean isQueryVariables
    ) throws SqlException {
        int contentLength = lexer.getContent().length();
        // Whether a declaration was read last, which only a comma or the query may follow, or the
        // end of the client's variables. A comma anywhere else separates nothing.
        boolean isCommaExpected = false;
        while (lexer.getPosition() < contentLength) {
            int pos = lexer.getPosition();

            CharSequence tok = optTok(lexer);

            if (tok == null) {
                break;
            }

            if (tok.charAt(0) == ',') {
                if (!isCommaExpected) {
                    throw SqlException.$(lexer.lastTokenPosition(), "missing declaration");
                }
                isCommaExpected = false;
                continue;
            }

            // The client's variables refuse DECLARE in their own terms, see
            // errUnexpectedInVariables(), once the loop hands it back below as a token that opens
            // no assignment.
            if (isDeclareKeyword(tok) && !isQueryVariables) {
                throw errUnexpected(lexer, tok, "Multiple DECLARE statements are not allowed. Use single DECLARE block: DECLARE @a := 1, @b := 1, @c := 1");
            }

            // The markers are also plain words, and the query may begin where a declaration can:
            // a table named `audited` or `overridable` read in the implicit SELECT * FROM form.
            // Unless a declaration follows them, the words go back to the lexer for the query.
            if ((isOverridableKeyword(tok) || isAuditedKeyword(tok))
                    && !isMarkedDeclarationAhead(lexer.getContent(), lexer.lastTokenPosition() + tok.length())) {
                lexer.unparseLast();
                break;
            }

            // A variable or a marker opens a declaration, which has to be separated from the one
            // before it. The error points at the token where the comma is missing.
            if (isCommaExpected && (tok.charAt(0) == '@' || isOverridableKeyword(tok) || isAuditedKeyword(tok))) {
                throw SqlException.$(lexer.lastTokenPosition(), "',' expected");
            }

            // OVERRIDABLE and AUDITED are independent and may appear in either order. They answer
            // different questions: whether a caller may set the variable, and whether a read of an
            // audited view records what it resolved to. A variable can carry either, both or neither
            // - a non-overridable default such as `now() - 1h` still resolves differently on every
            // execution, and auditing it is the only way to know what a read covered.
            boolean isAudited = false;
            boolean isOverridable = false;
            while (tok != null && (isOverridableKeyword(tok) || isAuditedKeyword(tok))) {
                final boolean isAuditedMarker = isAuditedKeyword(tok);
                if (isQueryVariables) {
                    throw SqlException.$(lexer.lastTokenPosition(), isAuditedMarker ? "variables cannot be AUDITED" : "variables cannot be OVERRIDABLE");
                }
                if (isAuditedMarker && !isTopLevel) {
                    throw SqlException.$(lexer.lastTokenPosition(), "AUDITED is only allowed in the top-level DECLARE block");
                }
                if (isAuditedMarker && isAudited) {
                    throw SqlException.$(lexer.lastTokenPosition(), "duplicate AUDITED");
                }
                if (!isAuditedMarker && isOverridable) {
                    throw SqlException.$(lexer.lastTokenPosition(), "duplicate OVERRIDABLE");
                }
                isAudited |= isAuditedMarker;
                isOverridable |= !isAuditedMarker;
                pos = lexer.getPosition();
                tok = optTok(lexer);
            }
            if ((isAudited || isOverridable) && (tok == null || tok.charAt(0) != '@')) {
                // The error points at the token in the variable's place, or at the ')' that ends a
                // sub-query there. `pos` lies just past the marker, on whitespace or in a comment.
                throw SqlException.$(lexer.lastTokenPosition(), "variable name expected after ")
                        .put(isAudited && isOverridable ? "OVERRIDABLE/AUDITED" : (isAudited ? "AUDITED" : "OVERRIDABLE"));
            }

            if (isSelectKeyword(tok) || !(tok.charAt(0) == '@')) {
                lexer.unparseLast();
                break;
            }

            final int variablePosition = lexer.lastTokenPosition();
            CharacterStoreEntry cse = characterStore.newEntry();
            cse.put(tok);
            tok = cse.toImmutable();

            CharSequence expectWalrus = optTok(lexer);

            if (expectWalrus == null || !Chars.equals(expectWalrus, ":=")) {
                throw errUnexpected(lexer, expectWalrus, "expected variable assignment operator `:=`");
            }

            // A parenthesised right-hand side is ambiguous: `(1 + 2)` is a scalar, `(1, 2)` is a
            // value list for IN. Only a comma at the top level of the brackets makes it a list, so
            // look ahead for one before committing to either parse.
            final boolean isValueListRhs = isValueListAhead(lexer.getContent(), lexer.getPosition());

            final ExpressionNode expr;
            final int valueQueriesLo = declaredValueQueryModels.size();
            // The value sets the variables of the views it reads for itself. It sets them for the views around the
            // declaration only when a read takes the value, as a CTE definition does, see flagDeclaredValueRead().
            final int enclosingDeferredViewReadFrameLo = deferredViewReadFrameLo;
            final boolean isEnclosingDeferredViewReadOverridden = isDeferredViewReadOverridden;
            final boolean isValueViewReadOverridden;
            deferredViewReadFrameLo = viewReadOverrides.size();
            isDeferredViewReadOverridden = false;
            declaredValueDepth++;
            try {
                if (isValueListRhs) {
                    // The nodes take the positions expr() gives a scalar declaration's nodes: the
                    // `:=` token, which a refused override reports, and the variable. `pos` is the
                    // raw offset the previous token left behind, which may lie on whitespace, in a
                    // comment or on the variable. isValueListAhead() only scans the text, so the
                    // last token is still `:=`.
                    expr = expressionNodePool.next().of(ExpressionNode.OPERATION, ":=", 0, lexer.lastTokenPosition());
                    expr.paramCount = 2;
                    expr.lhs = expressionNodePool.next().of(ExpressionNode.LITERAL, tok, 0, variablePosition);
                    expr.rhs = parseValueList(lexer, model, sqlParserCallback);
                } else {
                    // expr() parses the declaration again, from the variable on. A comment glued to
                    // DECLARE or a marker, as in `DECLARE--c`, leaves `pos` inside the comment: the
                    // lexer holds the comment's opener as its next token and has already moved past
                    // it, so a parse from `pos` would read the comment's text as code. `pos` would
                    // lie past the variable only if the previous value's parse had read the variable
                    // and handed it back, which happens at a missing comma, and the comma check
                    // above refuses that. A parse from `pos` would find no variable on the left of
                    // `:=`, and the declaration would fail.
                    lexer.goToPosition(Math.max(pos, variablePosition));

                    expr = expr(lexer, model, sqlParserCallback, model.getDecls(), tok);

                    if (expr == null) {
                        throw errUnexpected(lexer, tok, "declaration was empty or could not be parsed");
                    }

                    if (model.getDecls().size() == 0) {
                        // expr() leaves the value unchecked while the block declares nothing,
                        // which holds for the block's first declaration. The visitor checks it as
                        // the last step of expr() checks a later declaration's value; with nothing
                        // declared it replaces nothing. It reads the text the value was parsed
                        // from, see RewriteDeclaredVariablesInExpressionVisitor.ofFirstDeclaration().
                        recursiveReplace(expr, rewriteDeclaredVariablesInExpressionVisitor.ofFirstDeclaration(model.getDecls(), tok, lexer.getContent()));
                    }

                    // A malformed value can leave another operand on the left of `:=`: the sub-query
                    // in `@x := (SELECT 1) = (2, 3)`, which has no token, or the self-reference in
                    // `@x := @x = (2, 3)`, which has the variable's token at another position. A
                    // parse from past the variable can leave no operand there at all.
                    if (expr.lhs == null || !Chars.equalsIgnoreCaseNc(tok, expr.lhs.token) || expr.lhs.position != variablePosition) {
                        throw errUnexpected(lexer, tok, "unexpected bind expression");
                    }
                }
                isValueViewReadOverridden = isDeferredViewReadOverridden;
            } finally {
                declaredValueDepth--;
                deferredViewReadFrameLo = enclosingDeferredViewReadFrameLo;
                isDeferredViewReadOverridden = isEnclosingDeferredViewReadOverridden;
            }

            addDeclaredQueries(expr.rhs, lexer.getContent(), valueQueriesLo);
            // release the value's models, keeping the ones of the value around it below the offset
            declaredValueQueryModels.set(valueQueriesLo, declaredValueQueryModels.size(), null);
            declaredValueQueryModels.setPos(valueQueriesLo);
            declaredValueQueryDigits.setPos(valueQueriesLo);
            model.getDecls().put(tok, expr);
            if (isValueViewReadOverridden) {
                viewReadOverridingDecls.add(expr);
            }
            if (isAudited) {
                model.getAuditedDecls().add(tok);
            }
            if (isOverridable) {
                model.getOverridableDecls().add(tok);
            }
            isCommaExpected = true;
        }

        // A statement reads the token the block leaves. The client's variables leave none: neither
        // one the loop hands back, nor one that the last value's parse reads and hands back at the
        // end of the text, as in `@a := 1 SELECT`.
        if (isQueryVariables) {
            final CharSequence tok = optTok(lexer);
            if (tok != null) {
                throw errUnexpectedInVariables(lexer, tok, isCommaExpected);
            }
        }
    }

    /**
     * Parses a copy of a sub-query in a declared value, for a read of its variable that cannot
     * take the model the declaration parsed.
     * <p>
     * One model cannot serve two reads: the optimiser and the code generator rewrite a model in
     * place for the one place it is read from, and whatever else reads it sees those rewrites. So
     * the first read takes the parsed model and every later one parses its own copy, as
     * {@link #parseWith} does for each later reference to a CTE.
     * <p>
     * The copy resolves variables as the declaration did. It parses from the declaration's own
     * text rather than from the text at the read, which differs when a caller's value for a view's
     * variable is read in the view body. It parses with the declarations the parsed model saw,
     * rather than with the ones in scope at the read, and resolves table names against the WITH
     * clauses in scope at the declaration, so a caller's value read in a view body reads the
     * caller's CTEs, and a view's own value never does.
     * <p>
     * It also parses inside the views the declaration sat in, rather than the ones the read sits
     * in. A caller's value for a view's variable is read inside that view, and its sub-query may
     * read that same view, which is no cycle: the declaration's parse expanded the view outside
     * itself, with the view's own value. A reference to a view the declaration sat in, or to one
     * the copy's parse is already expanding, remains a circular reference.
     * <p>
     * The copy also generates the column names the declaration's parse did. {@link #digit} numbers
     * the names of unaliased constants and counts through the whole statement, so the copy starts
     * from the digit the declaration's parse began with: a copy that went on counting from where
     * the read sits named its columns differently, and a reference to a generated name read
     * another column, or none. The digit the read found comes back when the copy's parse returns,
     * because a read moves the digit no further than the first read does, which takes the parsed
     * model and parses nothing.
     * <p>
     * The CTEs and the views the copy reads keep their names as well. The declaration's parse may
     * have taken the model a CTE's definition parsed, where the copy parses the CTE's text. But
     * every parse of a CTE's text names its columns as the definition did, see {@link #parseWith},
     * and every expansion of a view names the body's columns from a digit of 1 and moves the digit
     * it found on as far as the body's parse moved it from 1, see
     * {@link #compileViewQuery(IQueryModel, TableToken, int)}.
     * <p>
     * A statement parses at most {@link #MAX_DECLARED_QUERY_COPIES} copies. Each copy parses
     * query models of its own, which stay in the compiler's pool until {@link #clear()}, and the
     * reads multiply through sub-queries that read one another: a sub-query that reads the one
     * before it twice, ten levels deep, made over 2,000 copies out of 700 characters. The parser
     * refuses the copy that would pass the budget before it parses anything, at the sub-query it
     * would copy, which names what the statement reads too often. The read that crosses the
     * budget would name less: it often sits in the text of another declaration, parsed again for
     * a copy of that one, and a read in an expression keeps no position, because the sub-query
     * has replaced the variable there by the time the read copies it. A sub-query declared in the
     * body of a view is the exception: its position is one in that body's text, which means
     * nothing in the statement's, so the error points at the statement's read of the outermost
     * view the parser is expanding instead. Every copy also checks the statement's parse budget,
     * see {@link #checkParseBudget}, which takes the sub-query's position and points at that read
     * of the outermost view whenever the parser is expanding one.
     */
    private IQueryModel parseDeclaredQuery(ExpressionNode query, SqlParserCallback sqlParserCallback) throws SqlException {
        final int index = declaredQueries.indexOf(query);
        assert index > -1 : "addDeclaredQueries() records every sub-query in a declared value";
        if (++declaredQueryCopyCount > MAX_DECLARED_QUERY_COPIES) {
            // A sub-query declared in the body of a view has a position in that body's text,
            // which means nothing in the statement's, so the error points at the statement's
            // read of the outermost view the parser is expanding instead, as checkParseBudget()
            // does. A sub-query the statement declared keeps its position, even when the body
            // of a view reads it.
            throw SqlException.$(declaredQueryViewDepths.getQuick(index) > 0 ? viewReferencePosition : query.position, "declared sub-queries are read too many times [max=")
                    .put(MAX_DECLARED_QUERY_COPIES).put(']');
        }
        checkParseBudget(query.position);
        final GenericLexer queryLexer = borrowViewLexer(declaredQuerySources.getQuick(index), query.position);
        // parseAsSubQuery() switches subQueryMode off when it returns. The read sits mid-statement,
        // possibly inside a sub-query that still needs the flag to accept its closing ')', so this
        // method restores the flag the read found, as the first read, which parses nothing, keeps it.
        final boolean isSubQueryMode = subQueryMode;
        // A variable is in scope only inside the views it was declared in, so the views the read
        // sits in start with those. This parks the ones expanded since, innermost first, and
        // puts them back however the parse ends.
        final int viewDepth = declaredQueryViewDepths.getQuick(index);
        assert viewDepth <= viewsBeingCompiled.size() : "a declared variable is read only inside the views it was declared in";
        final int parkedLo = parkedViewsBeingCompiled.size();
        while (viewsBeingCompiled.size() > viewDepth) {
            parkedViewsBeingCompiled.add(viewsBeingCompiled.popLast());
        }
        // The copy numbers its generated column names as the declaration's parse did, and the
        // digit the read found comes back however the parse ends.
        final int readDigit = digit;
        digit = declaredQueryDigits.getQuick(index);
        // A sub-query the statement declared reads views as the statement does, wherever a view reads
        // the copy: the copy is text of the statement, so the values it reads reach none of the views it
        // sits in, and a view it reads takes the copy's declarations where it reads the view, see
        // viewReadDecls. The views the read sits in come back however the parse ends. A sub-query a view
        // declared is text of that view, whose values reach the view.
        final boolean isStatementQuery = viewDepth == 0;
        final int readViewReadFrameLo = viewReadFrameLo;
        if (isStatementQuery) {
            viewReadFrameLo = viewReadDecls.size();
        }
        try {
            return parseAsSubQuery(queryLexer, declaredQueryWithClauses.getQuick(index), false, sqlParserCallback, declaredQueryModels.getQuick(index).getDecls(), false);
        } finally {
            viewReadFrameLo = readViewReadFrameLo;
            digit = readDigit;
            idleViewLexers.add(queryLexer);
            subQueryMode = isSubQueryMode;
            while (parkedViewsBeingCompiled.size() > parkedLo) {
                viewsBeingCompiled.add(parkedViewsBeingCompiled.popLast());
            }
        }
    }

    private IQueryModel parseDml(
            GenericLexer lexer,
            int modelPosition,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        return parseDml(lexer, null, modelPosition, true, sqlParserCallback, null, false, true);
    }

    /**
     * @param withClauses            the WITH clauses in scope where the query sits, which it
     *                               inherits
     * @param useTopLevelWithClauses whether the query is the root of a statement, which reads the
     *                               statement's top-level WITH. Every other query inherits the
     *                               top-level CTEs it may read through {@code withClauses}, and the
     *                               root of a view body reads no WITH of the statement at all.
     * @param isTopLevel             whether the query opens a statement or a view body. Only its
     *                               first set operation branch then carries the top-level DECLARE
     *                               block, as {@link #parseDeclare} describes.
     */
    private IQueryModel parseDml(
            GenericLexer lexer,
            @Nullable LowerCaseCharSequenceObjHashMap<WithClauseModel> withClauses,
            int modelPosition,
            boolean useTopLevelWithClauses,
            SqlParserCallback sqlParserCallback,
            @Nullable LowerCaseCharSequenceObjHashMap<ExpressionNode> decls,
            boolean overrideDeclare,
            boolean isTopLevel
    ) throws SqlException {
        IQueryModel model = null;
        IQueryModel prevModel = null;

        while (true) {
            LowerCaseCharSequenceObjHashMap<WithClauseModel> parentWithClauses = prevModel != null ? prevModel.getWithClauses() : withClauses;
            LowerCaseCharSequenceObjHashMap<WithClauseModel> topWithClauses = useTopLevelWithClauses && model == null ? topLevelWithModel : null;
            // Propagate DECLARE variables from previous UNION branch, similar to how WITH clauses are propagated
            LowerCaseCharSequenceObjHashMap<ExpressionNode> parentDecls = prevModel != null ? prevModel.getDecls() : decls;

            // parseDml0() sets the scope to the WITH clauses of the branch it parses
            final LowerCaseCharSequenceObjHashMap<WithClauseModel> withScopeBefore = withScope;
            final IQueryModel unionModel;
            try {
                unionModel = parseDml0(
                        lexer,
                        parentWithClauses,
                        topWithClauses,
                        modelPosition,
                        sqlParserCallback,
                        parentDecls,
                        overrideDeclare,
                        isTopLevel && prevModel == null
                );
            } finally {
                withScope = withScopeBefore;
            }
            if (prevModel == null) {
                model = unionModel;
                prevModel = model;
            } else {
                prevModel.setUnionModel(unionModel);
                prevModel = unionModel;
            }

            CharSequence tok = optTok(lexer);
            if (tok == null || Chars.equals(tok, ';') || setOperations.excludes(tok)) {
                lexer.unparseLast();
                return model;
            }

            if (prevModel.getNestedModel() != null) {
                if (prevModel.getNestedModel().getOrderByPosition() > 0) {
                    throw SqlException.$(prevModel.getNestedModel().getOrderByPosition(), "unexpected token 'order'");
                }
                if (prevModel.getNestedModel().getLimitPosition() > 0) {
                    throw SqlException.$(prevModel.getNestedModel().getLimitPosition(), "unexpected token 'limit'");
                }
                if (prevModel.getNestedModel().getSubsamplePosition() > 0) {
                    throw SqlException.$(prevModel.getNestedModel().getSubsamplePosition(), "unexpected token 'subsample'");
                }
            }

            if (isUnionKeyword(tok)) {
                tok = tok(lexer, "all or select");
                if (isAllKeyword(tok)) {
                    prevModel.setSetOperationType(IQueryModel.SET_OPERATION_UNION_ALL);
                    modelPosition = lexer.getPosition();
                } else {
                    prevModel.setSetOperationType(IQueryModel.SET_OPERATION_UNION);
                    if (isDistinctKeyword(tok)) {
                        // union distinct is equal to just union, we only consume to 'distinct' token and we are good
                        modelPosition = lexer.getPosition();
                    } else {
                        lexer.unparseLast();
                        modelPosition = lexer.lastTokenPosition();
                    }
                }
            }

            if (isExceptKeyword(tok)) {
                tok = tok(lexer, "all or select");
                if (isAllKeyword(tok)) {
                    prevModel.setSetOperationType(IQueryModel.SET_OPERATION_EXCEPT_ALL);
                    modelPosition = lexer.getPosition();
                } else {
                    prevModel.setSetOperationType(IQueryModel.SET_OPERATION_EXCEPT);
                    lexer.unparseLast();
                    modelPosition = lexer.lastTokenPosition();
                }
            }

            if (isIntersectKeyword(tok)) {
                tok = tok(lexer, "all or select");
                if (isAllKeyword(tok)) {
                    prevModel.setSetOperationType(IQueryModel.SET_OPERATION_INTERSECT_ALL);
                    modelPosition = lexer.getPosition();
                } else {
                    prevModel.setSetOperationType(IQueryModel.SET_OPERATION_INTERSECT);
                    lexer.unparseLast();
                    modelPosition = lexer.lastTokenPosition();
                }
            }

            // check for decls
            if (prevModel.getDecls() != null && prevModel.getDecls().size() > 0 && decls == null) {
                decls = prevModel.getDecls();
            }
        }
    }

    @NotNull
    private IQueryModel parseDml0(
            GenericLexer lexer,
            @Nullable LowerCaseCharSequenceObjHashMap<WithClauseModel> parentWithClauses,
            @Nullable LowerCaseCharSequenceObjHashMap<WithClauseModel> topWithClauses,
            int modelPosition,
            SqlParserCallback sqlParserCallback,
            @Nullable LowerCaseCharSequenceObjHashMap<ExpressionNode> decls,
            boolean overrideDeclare,
            boolean isTopLevel
    ) throws SqlException {
        CharSequence tok;
        final IQueryModel model;
        if (isTopLevel && queryVariablesModel != null && decls == queryVariablesModel.getDecls()) {
            // The root of the statement that reads the client's variables is the model they were
            // parsed into, as if a DECLARE block opened the statement: the model holds what that
            // parse left in it, the sub-queries of the values among it, see parseQueryVariables().
            model = queryVariablesModel;
            queryVariablesModel = null;
        } else {
            model = queryModelPool.next();
        }
        model.setModelPosition(modelPosition);

        if (parentWithClauses != null) {
            model.getWithClauses().putAll(parentWithClauses);
        }
        // A sub-query in a declared value sees the WITH clauses the query inherits, and every
        // other one, parsed after the WITH below, sees the query's own as well. parseDml()
        // restores the scope once this returns.
        withScope = model.getWithClauses();

        tok = tok(lexer, "'select', 'with', 'declare' or table name expected");

        // [declare]
        // Over the client's variables, the statement's own block reads them as its earlier
        // declarations, and a declaration of the same name replaces one.
        if (isDeclareKeyword(tok)) {
            parseDeclare(lexer, model, sqlParserCallback, isTopLevel, false);
            tok = tok(lexer, "'select', 'with', or table name expected");
        }

        // Merge external declares with the query's own declares.
        // When there is a naming conflict, overrideDeclare controls the behavior:
        //   - true: external declares override the query's own declares
        //   - false: query's own declares take precedence over the external ones
        // Currently set to true at view boundaries only, allowing callers to parameterize views.
        // The client's variables are already the root's own.
        if (decls != model.getDecls()) {
            model.copyDeclsFrom(decls, overrideDeclare);
        }

        // [with]
        if (isWithKeyword(tok)) {
            parseWithClauses(lexer, model.getWithClauses(), sqlParserCallback, model.getDecls());
            tok = tok(lexer, "'select' or table name expected");
        } else if (topWithClauses != null) {
            model.getWithClauses().putAll(topWithClauses);
        }

        // [select]
        if (isSelectKeyword(tok)) {
            parseSelectClause(lexer, model, sqlParserCallback);

            tok = optTok(lexer);

            if (tok != null && setOperations.contains(tok)) {
                tok = null;
            }

            if (tok == null || Chars.equals(tok, ';') || Chars.equals(tok, ')')) { // token can also be ';' on query boundary
                IQueryModel nestedModel = queryModelPool.next();
                nestedModel.setModelPosition(modelPosition);
                ExpressionNode tableNameExpr = expressionNodePool.next().of(ExpressionNode.FUNCTION, "long_sequence", 0, lexer.lastTokenPosition());
                tableNameExpr.paramCount = 1;
                tableNameExpr.rhs = ONE;
                nestedModel.setTableNameExpr(tableNameExpr);
                model.setSelectModelType(IQueryModel.SELECT_MODEL_VIRTUAL);
                model.setNestedModel(nestedModel);
                lexer.unparseLast();
                return model;
            }
        } else if (isShowKeyword(tok)) {
            model.setSelectModelType(IQueryModel.SELECT_MODEL_SHOW);
            int showKind = -1;
            tok = SqlUtil.fetchNext(lexer);
            if (tok != null) {
                // show tables
                // show columns from tab
                // show partitions from tab
                // show transaction isolation level
                // show transaction_isolation
                // show max_identifier_length
                // show standard_conforming_strings
                // show search_path
                // show datestyle
                // show time zone
                // show create table tab
                // show create materialized view mv
                // show create view v
                if (isTablesKeyword(tok)) {
                    showKind = IQueryModel.SHOW_TABLES;
                } else if (isColumnsKeyword(tok)) {
                    parseFromTable(lexer, model);
                    showKind = IQueryModel.SHOW_COLUMNS;
                } else if (isPartitionsKeyword(tok)) {
                    parseFromTable(lexer, model);
                    showKind = IQueryModel.SHOW_PARTITIONS;
                } else if (isTransactionKeyword(tok)) {
                    showKind = IQueryModel.SHOW_TRANSACTION;
                    validateShowTransactions(lexer);
                } else if (isTransactionIsolation(tok)) {
                    showKind = IQueryModel.SHOW_TRANSACTION_ISOLATION_LEVEL;
                } else if (isDefaultTransactionReadOnly(tok)) {
                    showKind = IQueryModel.SHOW_DEFAULT_TRANSACTION_READ_ONLY;
                } else if (isMaxIdentifierLength(tok)) {
                    showKind = IQueryModel.SHOW_MAX_IDENTIFIER_LENGTH;
                } else if (isStandardConformingStrings(tok)) {
                    showKind = IQueryModel.SHOW_STANDARD_CONFORMING_STRINGS;
                } else if (isSearchPath(tok)) {
                    showKind = IQueryModel.SHOW_SEARCH_PATH;
                } else if (isDateStyleKeyword(tok)) {
                    showKind = IQueryModel.SHOW_DATE_STYLE;
                } else if (isTimeKeyword(tok)) {
                    tok = SqlUtil.fetchNext(lexer);
                    if (tok != null && isZoneKeyword(tok)) {
                        showKind = IQueryModel.SHOW_TIME_ZONE;
                    }
                } else if (isParametersKeyword(tok)) {
                    showKind = IQueryModel.SHOW_PARAMETERS;
                } else if (isServerVersionKeyword(tok)) {
                    showKind = IQueryModel.SHOW_SERVER_VERSION;
                } else if (isServerVersionNumKeyword(tok)) {
                    showKind = IQueryModel.SHOW_SERVER_VERSION_NUM;
                } else if (isCreateKeyword(tok)) {
                    tok = SqlUtil.fetchNext(lexer);
                    if (tok != null && isTableKeyword(tok)) {
                        parseTableName(lexer, model);
                        showKind = IQueryModel.SHOW_CREATE_TABLE;
                    } else if (tok != null && isMaterializedKeyword(tok)) {
                        expectTok(lexer, "view");
                        parseTableName(lexer, model);
                        showKind = IQueryModel.SHOW_CREATE_MAT_VIEW;
                    } else if (tok != null && isLiveKeyword(tok)) {
                        expectTok(lexer, "view");
                        parseTableName(lexer, model);
                        showKind = IQueryModel.SHOW_CREATE_LIVE_VIEW;
                    } else if (tok != null && isViewKeyword(tok)) {
                        parseTableName(lexer, model);
                        showKind = IQueryModel.SHOW_CREATE_VIEW;
                    } else if (tok != null && isDatabaseKeyword(tok)) {
                        showKind = IQueryModel.SHOW_CREATE_DATABASE;
                        model.setShowCreateDatabaseInclude(parseShowCreateDatabaseInclude(lexer));
                    } else {
                        throw SqlException.position(lexer.lastTokenPosition()).put("expected 'TABLE' or 'VIEW' or 'MATERIALIZED VIEW' or 'LIVE VIEW' or 'DATABASE'");
                    }
                } else {
                    showKind = sqlParserCallback.parseShowSql(lexer, model, tok, expressionNodePool);
                }
            }

            if (showKind == -1) {
                throw SqlException.position(lexer.getPosition()).put("expected ")
                        .put("'TABLES', 'COLUMNS FROM <tab>', 'PARTITIONS FROM <tab>', ")
                        .put("'TRANSACTION ISOLATION LEVEL', 'transaction_isolation', ")
                        .put("'max_identifier_length', 'standard_conforming_strings', ")
                        .put("'parameters', 'server_version', 'server_version_num', ")
                        .put("'search_path', 'datestyle', or 'time zone'");
            } else {
                model.setShowKind(showKind);
            }
        } else {
            // The implied SELECT * reads the table named here.
            final int starPosition = lexer.lastTokenPosition();
            lexer.unparseLast();
            SqlUtil.addSelectStar(
                    model,
                    queryColumnPool,
                    expressionNodePool,
                    starPosition
            );
        }

        if (model.getSelectModelType() != IQueryModel.SELECT_MODEL_SHOW) {
            IQueryModel nestedModel = queryModelPool.next();
            nestedModel.setModelPosition(modelPosition);

            nestedModel = parseFromClause(lexer, nestedModel, model, sqlParserCallback);
            if (nestedModel.getLimitHi() != null || nestedModel.getLimitLo() != null) {
                model.setLimit(nestedModel.getLimitLo(), nestedModel.getLimitHi());
                nestedModel.setLimit(null, null);
            }
            model.setSelectModelType(IQueryModel.SELECT_MODEL_CHOOSE);
            model.setNestedModel(nestedModel);
            final ExpressionNode n = nestedModel.getAlias();
            if (n != null) {
                model.setAlias(n);
            }
        }
        return model;
    }

    private IQueryModel parseDmlUpdate(
            GenericLexer lexer,
            SqlParserCallback sqlParserCallback,
            @Nullable LowerCaseCharSequenceObjHashMap<ExpressionNode> decls
    ) throws SqlException {
        // Update IQueryModel structure is
        // IQueryModel with SET column expressions (updateQueryModel)
        // |-- nested IQueryModel of select-virtual or select-choose of data selected for update (fromModel)
        //     |-- nested IQueryModel with selected data (nestedModel)
        //         |-- join QueryModels to represent FROM clause
        CharSequence tok;
        final int modelPosition = lexer.getPosition();

        IQueryModel updateQueryModel = queryModelPool.next();
        updateQueryModel.setModelType(ExecutionModel.UPDATE);
        updateQueryModel.setModelPosition(modelPosition);
        IQueryModel fromModel = queryModelPool.next();
        fromModel.setModelPosition(modelPosition);
        updateQueryModel.setIsUpdate(true);
        fromModel.setIsUpdate(true);
        tok = tok(lexer, "UPDATE, WITH or table name expected");

        // [update]
        if (isUpdateKeyword(tok)) {
            // parse SET statements into updateQueryModel and rhs of SETs into fromModel to select
            parseUpdateClause(lexer, updateQueryModel, fromModel, sqlParserCallback);

            // create nestedModel IQueryModel to source rowids for the update
            IQueryModel nestedModel = queryModelPool.next();
            nestedModel.setTableNameExpr(fromModel.getTableNameExpr());
            nestedModel.setAlias(updateQueryModel.getAlias());
            nestedModel.setIsUpdate(true);

            // nest nestedModel inside fromModel
            fromModel.setTableNameExpr(null);
            fromModel.setNestedModel(nestedModel);

            // Add WITH clauses if they exist into fromModel
            fromModel.getWithClauses().putAll(topLevelWithModel);

            tok = optTok(lexer);

            // [from]
            if (tok != null && isFromKeyword(tok)) {
                tok = ","; // FROM in Postgres UPDATE statement means cross join
                int joinType;
                int i = 0;
                while (tok != null && (joinType = joinStartSet.get(tok)) != -1) {
                    if (i++ == 1) {
                        throw SqlException.$(lexer.lastTokenPosition(), "JOIN is not supported on UPDATE statement");
                    }
                    // expect multiple [[inner | outer | cross] join]
                    nestedModel.addJoinModel(parseJoin(lexer, fromModel, tok, joinType, topLevelWithModel, sqlParserCallback, decls));
                    tok = optTok(lexer);
                }
            } else if (tok != null && isSemicolon(tok)) {
                tok = null;
            } else if (tok != null && !isWhereKeyword(tok)) {
                throw SqlException.$(lexer.lastTokenPosition(), "FROM, WHERE or EOF expected");
            }

            // [where]
            if (tok != null && isWhereKeyword(tok)) {
                ExpressionNode expr = expr(lexer, fromModel, sqlParserCallback, decls);
                if (expr != null) {
                    nestedModel.setWhereClause(expr);
                } else {
                    throw SqlException.$((lexer.lastTokenPosition()), "empty where clause");
                }
            } else if (tok != null && !isSemicolon(tok)) {
                throw errUnexpected(lexer, tok);
            }

            // No row-expiry read filter is applied to an UPDATE target: the read filter is
            // materialized-view-only (isMatView()), and a materialized view cannot be the target of an
            // UPDATE (rejected downstream with "cannot modify materialized view"). Plain tables never carry
            // an expiry policy (rejected at CREATE/ALTER), so there is nothing to AND into the WHERE here.
            updateQueryModel.setNestedModel(fromModel);
        }
        return updateQueryModel;
    }

    // doesn't allow copy, rename
    private ExecutionModel parseExplain(
            GenericLexer lexer,
            SqlExecutionContext executionContext,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        final CharSequence tok = tok(lexer, "'create', 'format', 'insert', 'update', 'select' or 'with'");

        // the client's variables reach the statements parse0() lets read them, see there
        if (isSelectKeyword(tok)) {
            return parseSelect(lexer, sqlParserCallback, parseQueryVariables(lexer, executionContext, sqlParserCallback));
        }

        if (isCreateKeyword(tok)) {
            return parseCreate(lexer, executionContext, sqlParserCallback);
        }

        if (isUpdateKeyword(tok)) {
            return parseUpdate(lexer, sqlParserCallback, null);
        }

        if (isInsertKeyword(tok)) {
            return parseInsert(lexer, sqlParserCallback, null, executionContext);
        }

        if (isWithKeyword(tok)) {
            return parseWith(lexer, executionContext, sqlParserCallback);
        }

        if (io.questdb.griffin.SqlKeywords.isAnalyzeKeyword(tok)
                && isExplainAnalyzeStatementAhead(lexer, lexer.lastTokenPosition() + tok.length(), false)) {
            throw SqlException.$(lexer.lastTokenPosition(), "EXPLAIN ANALYZE needs the batch query engine; disable cairo.sql.legacy.planner.enabled");
        }

        if (isDropKeyword(tok) || isAlterKeyword(tok) || isRefreshKeyword(tok)) {
            throw SqlException.position(lexer.lastTokenPosition()).put(
                    "'create', 'format', 'insert', 'update', 'select' or 'with'"
            ).put(" expected");
        }

        return parseSelect(lexer, sqlParserCallback, parseQueryVariables(lexer, executionContext, sqlParserCallback));
    }

    private int parseExplainOptions(GenericLexer lexer, CharSequence prevTok) throws SqlException {
        int parenthesisPos = lexer.getPosition();
        CharSequence explainTok = GenericLexer.immutableOf(prevTok);
        CharSequence tok = tok(lexer, "'create', 'insert', 'update', 'select', 'with' or '('");
        if (Chars.equals(tok, '(')) {
            tok = tok(lexer, "'format'");
            if (io.questdb.griffin.SqlKeywords.isAnalyzeKeyword(tok)) {
                if (isExplainAnalyzeStatementAhead(lexer, lexer.lastTokenPosition() + tok.length(), true)) {
                    throw SqlException.$(lexer.lastTokenPosition(), "EXPLAIN ANALYZE needs the batch query engine; disable cairo.sql.legacy.planner.enabled");
                }
                lexer.backTo(parenthesisPos, explainTok);
                return ExplainModel.FORMAT_TEXT;
            }
            if (isFormatKeyword(tok)) {
                tok = tok(lexer, "'text' or 'json'");
                if (isTextKeyword(tok) || isJsonKeyword(tok)) {
                    int format = isJsonKeyword(tok) ? ExplainModel.FORMAT_JSON : ExplainModel.FORMAT_TEXT;
                    tok = tok(lexer, "')'");
                    if (Chars.equals(tok, ',')) {
                        tok = tok(lexer, "explain option");
                        if (io.questdb.griffin.SqlKeywords.isAnalyzeKeyword(tok)) {
                            throw SqlException.$(lexer.lastTokenPosition(), "EXPLAIN ANALYZE needs the batch query engine; disable cairo.sql.legacy.planner.enabled");
                        }
                        throw SqlException.$((lexer.lastTokenPosition()), "unexpected explain option found");
                    }
                    if (!Chars.equals(tok, ')')) {
                        throw SqlException.$((lexer.lastTokenPosition()), "unexpected explain option found");
                    }
                    return format;
                } else {
                    throw SqlException.$((lexer.lastTokenPosition()), "unexpected explain format found");
                }
            } else {
                lexer.backTo(parenthesisPos, explainTok);
                return ExplainModel.FORMAT_TEXT;
            }
        } else {
            lexer.unparseLast();
            return ExplainModel.FORMAT_TEXT;
        }
    }

    private boolean isExplainAnalyzeStatementAhead(GenericLexer lexer, int from, boolean isParenthesized) throws SqlException {
        if (getVisibleTableTokenIfExists("analyze") == null) {
            return true;
        }
        final GenericLexer lookahead = borrowLookaheadLexer(lexer.getContent(), from);
        try {
            if (isParenthesized) {
                final CharSequence afterAnalyze = SqlUtil.fetchNext(lookahead);
                if (afterAnalyze == null || !Chars.equals(afterAnalyze, ')')) {
                    return true;
                }
            }
            final CharSequence next = SqlUtil.fetchNext(lookahead);
            return next != null && (isSelectKeyword(next)
                    || isWithKeyword(next)
                    || isCreateKeyword(next)
                    || isInsertKeyword(next)
                    || isUpdateKeyword(next)
                    || isDropKeyword(next)
                    || isAlterKeyword(next)
                    || isRefreshKeyword(next)
                    || Chars.equals(next, '(')
                    || isDeclareKeyword(next) && isMarkedDeclarationAhead(lexer.getContent(), lookahead.lastTokenPosition() + next.length()));
        } finally {
            viewLexers.release(lookahead);
        }
    }

    private IQueryModel parseFromClause(GenericLexer lexer, IQueryModel model, IQueryModel masterModel, SqlParserCallback sqlParserCallback) throws SqlException {
        CharSequence tok = expectTableNameOrSubQuery(lexer);

        // copy decls down
        model.copyDeclsFrom(masterModel, false);

        // standalone UNNEST: FROM UNNEST(...)
        if (isUnnestKeyword(tok)) {
            // synthesize long_sequence(1) as the base model
            ExpressionNode longSeq = expressionNodePool.next().of(ExpressionNode.FUNCTION, "long_sequence", 0, 0);
            longSeq.paramCount = 1;
            longSeq.rhs = ONE;
            model.setTableNameExpr(longSeq);

            IQueryModel unnestModel = parseUnnest(lexer, model, model.getDecls(), sqlParserCallback);
            unnestModel.setStandaloneUnnest(true);
            model.addJoinModel(unnestModel);

            tok = optTok(lexer);
        } else {
            ExpressionNode variableExpr;
            ExpressionNode declaredQuery = null;

            // check for variable as subquery
            if (tok.charAt(0) == '@'
                    && (variableExpr = model.getDecls().get(tok)) != null
                    && variableExpr.rhs != null
                    && variableExpr.rhs.type == ExpressionNode.QUERY) {
                declaredQuery = variableExpr.rhs;
            }

            final TableToken tt = cairoEngine.getTableTokenIfExists(unquote(tok));
            if (isExpandableView(tt)) {
                compileViewQuery(model, tt, lexer.lastTokenPosition());
                tok = setModelAliasAndTimestamp(lexer, model);
                // expect "(" in case of sub-query
            } else if (Chars.equals(tok, '(') || declaredQuery != null) {
                if (declaredQuery != null) {
                    // the sub-query the statement declared takes the place of a table a view reads
                    flagDeclaredValueRead(tok, model.getDecls().get(tok));
                }
                IQueryModel proposedNested = declaredQuery != null
                        ? takeDeclaredQuery(declaredQuery, sqlParserCallback)
                        : parseAsSubQueryAndExpectClosingBrace(lexer, masterModel.getWithClauses(), false, sqlParserCallback, model.getDecls());

                tok = optTok(lexer);

                // do not collapse aliased sub-queries or those that have timestamp()
                // select * from (table) x
                if (tok == null || (tableAliasStop.contains(tok) && !isTimestampKeyword(tok))) {
                    final IQueryModel target = proposedNested.getNestedModel();
                    // when * is artificial, there is no union, there is no "where" clause inside sub-query,
                    // e.g. there was no "select * from" we should collapse sub-query to a regular table
                    if (
                            proposedNested.isArtificialStar()
                                    && proposedNested.getUnionModel() == null
                                    && target.getWhereClause() == null
                                    && target.getOrderBy().size() == 0
                                    && target.getLatestBy().size() == 0
                                    && target.getNestedModel() == null
                                    && target.getSampleBy() == null
                                    && target.getGroupBy().size() == 0
                                    // GROUPING SETS (()) has no GROUP BY key, so the shorthand
                                    // "(t GROUP BY GROUPING SETS (()))" must keep its sub-query too
                                    && !target.hasGroupingSets()
                                    // SUBSAMPLE lives on the sub-query model; collapsing would discard it
                                    // silently, so the shorthand "(t SUBSAMPLE ...)" must keep its sub-query
                                    && target.getSubsample() == null
                                    && proposedNested.getSubsample() == null
                                    && proposedNested.getLimitLo() == null
                                    && proposedNested.getLimitHi() == null
                                    && target.getPivotForColumns().size() == 0
                    ) {
                        model.setTableNameExpr(target.getTableNameExpr());
                        model.setAlias(target.getAlias());
                        model.setTimestamp(target.getTimestamp());

                        int n = target.getJoinModels().size();
                        for (int i = 1; i < n; i++) {
                            model.addJoinModel(target.getJoinModels().getQuick(i));
                        }
                        proposedNested = null;
                    } else {
                        lexer.unparseLast();
                    }
                } else {
                    lexer.unparseLast();
                }

                if (proposedNested != null) {
                    model.setNestedModel(proposedNested);
                    model.setNestedModelIsSubQuery(true);
                    tok = setModelAliasAndTimestamp(lexer, model);
                }
            } else {
                lexer.unparseLast();
                parseSelectFrom(lexer, model, masterModel.getWithClauses(), sqlParserCallback);
                tok = setModelAliasAndTimestamp(lexer, model);

                // expect [latest by] (deprecated syntax)
                if (tok != null && isLatestKeyword(tok)) {
                    parseLatestBy(lexer, model);
                    tok = optTok(lexer);
                }
            }
        }

        // expect multiple [[inner | outer | cross] join]
        int joinType;
        boolean hasWindowJoin = false;
        boolean hasHorizonJoin = false;
        while (tok != null && (joinType = joinStartSet.get(tok)) != -1) {
            // Check if this is a WINDOW clause (named window definitions) rather than WINDOW JOIN
            // WINDOW clause pattern: WINDOW name AS (...)
            // WINDOW JOIN pattern: WINDOW JOIN table ON ... or WINDOW table ON ...
            if (isWindowKeyword(tok)) {
                // Save lexer state before lookahead
                int windowLastPos = lexer.lastTokenPosition();
                CharSequence windowTok = tok;

                // Lookahead: read two tokens after WINDOW to distinguish
                // WINDOW clause (WINDOW name AS ...) from WINDOW JOIN (WINDOW JOIN table ON ...).
                // We always check both tokens because join keywords like "join", "cross",
                // "left" etc. could theoretically be quoted window names.
                CharSequence nextTok = SqlUtil.fetchNext(lexer);
                boolean isWindowClause = false;
                if (nextTok != null) {
                    if (isAsKeyword(nextTok)) {
                        // WINDOW AS (...) - missing window name
                        lexer.backTo(windowLastPos, windowTok);
                        tok = optTok(lexer);
                        break;
                    }
                    CharSequence afterName = SqlUtil.fetchNext(lexer);
                    if (afterName != null && isAsKeyword(afterName)) {
                        isWindowClause = true;
                    }
                }

                // Restore lexer to start of "window" token so it can be re-read
                lexer.backTo(windowLastPos, windowTok);

                if (isWindowClause) {
                    // Break out of join loop - WINDOW clause will be parsed after the loop
                    // Re-read "window" so tok is valid for WINDOW clause parsing
                    tok = optTok(lexer);
                    break;
                }
                // WINDOW JOIN - re-read "window" so tok is valid for parseJoin
                tok = optTok(lexer);
            }
            if (hasWindowJoin && joinType != IQueryModel.JOIN_WINDOW) {
                throw SqlException.$((lexer.lastTokenPosition()), "no other join types allowed after window join");
            }
            if (hasHorizonJoin && joinType != IQueryModel.JOIN_HORIZON) {
                throw SqlException.$((lexer.lastTokenPosition()), "only horizon joins can follow a horizon join");
            }
            if (joinType == IQueryModel.JOIN_HORIZON && !hasHorizonJoin && model.getJoinModels().size() > 1) {
                throw SqlException.$((lexer.lastTokenPosition()), "horizon join cannot be combined with other joins");
            }
            hasWindowJoin = joinType == IQueryModel.JOIN_WINDOW;
            hasHorizonJoin = joinType == IQueryModel.JOIN_HORIZON;
            model.addJoinModel(parseJoin(lexer, model, tok, joinType, masterModel.getWithClauses(), sqlParserCallback, model.getDecls()));
            tok = optTok(lexer);
        }

        // expect [where]

        if (tok != null && isWhereKeyword(tok)) {
            if (model.getLatestByType() == IQueryModel.LATEST_BY_NEW) {
                throw SqlException.$((lexer.lastTokenPosition()), "unexpected where clause after 'latest on'");
            }
            ExpressionNode expr = expr(lexer, model, sqlParserCallback, model.getDecls());
            if (expr != null) {
                model.setWhereClause(expr);
                tok = optTok(lexer);
            } else {
                throw SqlException.$((lexer.lastTokenPosition()), "empty where clause");
            }
        }

        // expect [latest by] (new syntax)

        if (tok != null && isLatestKeyword(tok)) {
            if (model.getLatestByType() == IQueryModel.LATEST_BY_DEPRECATED) {
                throw SqlException.$((lexer.lastTokenPosition()), "mix of new and deprecated 'latest by' syntax");
            }
            expectTok(lexer, "on");
            parseLatestByNew(lexer, model);
            tok = optTok(lexer);
        }

        // expect [pivot]
        // PIVOT operates on the result of a full subquery.
        // Syntax: SELECT ... FROM <subquery> WHERE <condition> PIVOT (agg FOR col IN (...))
        // The pivot transformation wraps the current model as a nested subquery.
        boolean hasPivot = false;
        if (tok != null && isPivotKeyword(tok)) {
            try {
                pivotMode = true;
                IQueryModel pivotModel = queryModelPool.next();
                pivotModel.setModelPosition(lexer.lastTokenPosition());
                pivotModel.setNestedModel(model);
                tok = parsePivot(lexer, pivotModel, sqlParserCallback);
                hasPivot = true;
                model = pivotModel;
            } finally {
                pivotMode = false;
            }
        }

        // expect [sample by]
        if (tok != null && isSampleKeyword(tok)) {
            if (hasPivot) {
                IQueryModel parentModel = queryModelPool.next();
                parentModel.setNestedModel(model);
                model = parentModel;
            }
            expectBy(lexer);
            expectSample(lexer, model, sqlParserCallback);
            tok = optTok(lexer);

            // support SAMPLE BY 1h ROLLUP(symbol, side)
            if (tok != null && (isRollupKeyword(tok) || isCubeKeyword(tok))) {
                QueryModel qm = (QueryModel) model;
                int kwPos = lexer.lastTokenPosition();
                guardAgainstLatestOnWithGroupingSets(qm, kwPos);
                boolean isRollup = isRollupKeyword(tok);
                ObjList<ExpressionNode> columnList = parseParenthesizedColumnList(lexer, qm, sqlParserCallback);
                if (columnList.size() == 0) {
                    throw SqlException.$(kwPos, (isRollup ? "ROLLUP" : "CUBE") + " requires at least one column");
                }
                ensureColumnReferences(columnList);
                checkMixedQualification(columnList);
                if (!isRollup && columnList.size() > 15) {
                    throw SqlException.$(kwPos, "CUBE supports at most 15 columns");
                }
                int startIdx = model.getGroupBy().size();
                for (int i = 0, n = columnList.size(); i < n; i++) {
                    model.addGroupBy(columnList.getQuick(i));
                }
                int maxSets = configuration.getSqlMaxGroupingSets();
                if (isRollup) {
                    expandRollup(qm, startIdx, columnList.size(), kwPos, maxSets);
                } else {
                    expandCube(qm, startIdx, columnList.size(), kwPos, maxSets);
                }
                tok = optTok(lexer);
            } else if (tok != null && isGroupingKeyword(tok)) {
                guardAgainstLatestOnWithGroupingSets((QueryModel) model, lexer.lastTokenPosition());
                CharSequence next = tok(lexer, "'SETS'");
                if (!isSetsKeyword(next)) {
                    throw SqlException.$(lexer.lastTokenPosition(), "expected SETS after GROUPING");
                }
                parseExplicitGroupingSets(lexer, (QueryModel) model, sqlParserCallback);
                tok = optTok(lexer);
            }

            ExpressionNode fromNode = null, toNode = null;
            // support `SAMPLE BY 5m FROM foo TO bah`
            if (tok != null && isFromKeyword(tok)) {
                fromNode = expr(lexer, model, sqlParserCallback, model.getDecls());
                if (fromNode == null) {
                    throw SqlException.$(lexer.lastTokenPosition(), "'timestamp' expression expected");
                }
                tok = optTok(lexer);
            }

            if (tok != null && isToKeyword(tok)) {
                toNode = expr(lexer, model, sqlParserCallback, model.getDecls());
                if (toNode == null) {
                    throw SqlException.$(lexer.lastTokenPosition(), "'timestamp' expression expected");
                }
                tok = optTok(lexer);
            }

            model.setSampleByFromTo(fromNode, toNode);

            if (tok != null && isFillKeyword(tok)) {
                expectTok(lexer, '(');
                do {
                    final ExpressionNode fillNode = expr(lexer, model, sqlParserCallback, model.getDecls());
                    if (fillNode == null) {
                        throw SqlException.$(lexer.lastTokenPosition(), "'none', 'prev', 'mid', 'null' or number expected");
                    }
                    // The optimiser and the code generator read a fill value by its token, which
                    // a sub-query, written in place or declared, does not have.
                    if (fillNode.type == ExpressionNode.QUERY) {
                        throw SqlException.$(fillNode.position, "query is not allowed here");
                    }
                    model.addSampleByFill(fillNode);
                    tok = tokIncludingLocalBrace(lexer, "',' or ')'");
                    if (Chars.equals(tok, ')')) {
                        break;
                    }
                    expectTok(tok, lexer.lastTokenPosition(), ',');
                } while (true);

                tok = optTok(lexer);
            }

            if (tok != null && isAlignKeyword(tok)) {
                expectTo(lexer);

                tok = tok(lexer, "'calendar' or 'first observation'");

                if (isCalendarKeyword(tok)) {
                    tok = optTok(lexer);
                    if (tok == null) {
                        model.setSampleByTimezoneName(null);
                        model.setSampleByOffset(ZERO_OFFSET);
                    } else if (isTimeKeyword(tok)) {
                        expectZone(lexer);
                        model.setSampleByTimezoneName(expectExpr(lexer, sqlParserCallback, model.getDecls()));
                        tok = optTok(lexer);
                        if (tok != null && isWithKeyword(tok)) {
                            tok = parseWithOffset(lexer, model, sqlParserCallback);
                        } else {
                            model.setSampleByOffset(ZERO_OFFSET);
                        }
                    } else if (isWithKeyword(tok)) {
                        tok = parseWithOffset(lexer, model, sqlParserCallback);
                    } else {
                        model.setSampleByTimezoneName(null);
                        model.setSampleByOffset(ZERO_OFFSET);
                    }
                } else if (isFirstKeyword(tok)) {
                    expectObservation(lexer);

                    if (model.getSampleByTo() != null || model.getSampleByFrom() != null) {
                        throw SqlException.$(lexer.getPosition(), "ALIGN TO FIRST OBSERVATION is incompatible with FROM-TO");
                    }

                    model.setSampleByTimezoneName(null);
                    model.setSampleByOffset(null);
                    tok = optTok(lexer);
                } else {
                    throw SqlException.$(lexer.lastTokenPosition(), "'calendar' or 'first observation' expected");
                }
            } else {
                // Set offset according to default config
                if (configuration.getSampleByDefaultAlignmentCalendar()) {
                    model.setSampleByOffset(ZERO_OFFSET);
                } else {
                    model.setSampleByOffset(null);
                }
            }
        }

        // expect [group by]

        if (tok != null && isGroupKeyword(tok)) {
            final int groupByPosition = lexer.lastTokenPosition();
            if (hasPivot) {
                IQueryModel parentModel = queryModelPool.next();
                parentModel.setNestedModel(model);
                model = parentModel;
            }
            expectBy(lexer);
            model.setGroupByPosition(groupByPosition);
            tok = parseGroupByColumns(lexer, (QueryModel) model, sqlParserCallback);
        }

        // expect [window]
        // WINDOW clause for named window definitions: WINDOW w AS (PARTITION BY ... ORDER BY ...)
        // SQL standard places WINDOW between HAVING/GROUP BY and ORDER BY.
        if (tok != null && isWindowKeyword(tok)) {
            do {
                // Parse window name
                tok = SqlUtil.fetchNext(lexer);
                if (tok == null) {
                    throw SqlException.$(lexer.lastTokenPosition(), "window name expected after 'window'");
                }
                if (isAsKeyword(tok)) {
                    throw SqlException.$(lexer.lastTokenPosition(), "window name expected after 'window'");
                }
                validateIdentifier(lexer, tok);
                SqlKeywords.assertNameIsQuotedOrNotAKeyword(tok, lexer.lastTokenPosition());

                // Intern the window name immediately before any more lexer operations
                // (the lexer reuses its buffer, so tok would be overwritten)
                CharacterStoreEntry cse = characterStore.newEntry();
                cse.put(GenericLexer.unquote(tok));
                CharSequence windowName = cse.toImmutable();
                int windowNamePos = lexer.lastTokenPosition();

                // Check for duplicate window name in the outer (master) model
                if (masterModel.getNamedWindows().keyIndex(windowName) < 0) {
                    throw SqlException.$(windowNamePos, "duplicate window name");
                }

                // Expect AS
                tok = SqlUtil.fetchNext(lexer);
                if (tok == null || !isAsKeyword(tok)) {
                    throw SqlException.$(lexer.lastTokenPosition(), "'as' expected after window name");
                }

                // Expect '('
                tok = SqlUtil.fetchNext(lexer);
                if (tok == null || tok.charAt(0) != '(') {
                    throw SqlException.$(lexer.lastTokenPosition(), "'(' expected after 'as'");
                }

                // Create WindowExpression and parse the specification
                WindowExpression windowSpec = windowExpressionPool.next();
                windowSpec.clear();
                expressionParser.parseWindowSpec(lexer, windowSpec, sqlParserCallback, model.getDecls());
                rewriteWindowExpression(windowSpec);

                // Validate base window reference (window inheritance):
                // the base must be defined earlier in the same WINDOW clause (no forward references)
                if (windowSpec.hasBaseWindow()) {
                    CharSequence baseName = windowSpec.getBaseWindowName();
                    if (masterModel.getNamedWindows().keyIndex(baseName) > -1) {
                        throw SqlException.$(windowSpec.getBaseWindowNamePosition(), "window '")
                                .put(baseName).put("' is not defined");
                    }
                }

                // Store named window in the outer (master) model where the SELECT columns are defined,
                // not the FROM model. The window functions in SELECT reference these named windows.
                masterModel.getNamedWindows().put(windowName, windowSpec);

                tok = optTok(lexer);
            } while (tok != null && Chars.equals(tok, ','));
        }

        // Validate that all named window references in SELECT columns are defined.
        // Fail fast here rather than waiting for the optimizer.
        validateNamedWindowReferences(masterModel);

        // expect [subsample]
        // Syntax: SUBSAMPLE methodName(arg1, arg2, ...)
        // Parsed manually because the method name is not a registered SQL function.
        if (tok != null && isSubsampleKeyword(tok)) {
            int subsamplePos = lexer.lastTokenPosition();
            tok = tok(lexer, "subsample method name");
            int methodPos = lexer.lastTokenPosition();
            if (!Character.isLetter(tok.charAt(0))) {
                // punctuation or a quoted string is never a method name; report the name as missing
                throw SqlException.$(methodPos, "subsample method name expected");
            }
            CharSequence methodName = GenericLexer.immutableOf(tok);

            tok = optTok(lexer);
            if (tok == null || !Chars.equals(tok, '(')) {
                throw SqlException.$(tok == null ? lexer.getPosition() : lexer.lastTokenPosition(), "'(' expected after subsample method name");
            }

            // Build a FUNCTION ExpressionNode: methodName(arg1, arg2, ...)
            ExpressionNode methodNode = expressionNodePool.next().of(
                    ExpressionNode.FUNCTION,
                    methodName,
                    0,
                    methodPos
            );

            int argCount = 0;
            final boolean isSubQueryMode = subQueryMode;
            subQueryMode = false; // Prevent expr() from consuming ')' as subquery close
            try {
                while (true) {
                    final int argStart = lexer.lastTokenPosition();
                    ExpressionNode argExpr = expr(lexer, model, sqlParserCallback, model.getDecls());
                    if (argExpr == null) {
                        // when the input ends here expr() read nothing, so point at the end of the statement
                        // instead of at the '(' or ',' that precedes the missing argument
                        final int pos = lexer.lastTokenPosition() == argStart ? lexer.getPosition() : lexer.lastTokenPosition();
                        throw SqlException.$(pos, "expression expected");
                    }
                    methodNode.args.add(argExpr);
                    argCount++;

                    tok = tok(lexer, "',' or ')'");
                    if (Chars.equals(tok, ')')) {
                        break;
                    }
                    if (!Chars.equals(tok, ',')) {
                        throw SqlException.$(lexer.lastTokenPosition(), "',' or ')' expected");
                    }
                }
            } finally {
                subQueryMode = isSubQueryMode;
            }
            methodNode.paramCount = argCount;
            model.setSubsample(methodNode, subsamplePos);
            tok = optTok(lexer);
        }

        // expect [order by]

        if (tok != null && isOrderKeyword(tok)) {
            model.setOrderByPosition(lexer.lastTokenPosition());
            expectBy(lexer);
            do {
                tokIncludingLocalBrace(lexer, "literal");
                lexer.unparseLast();

                ExpressionNode n = expr(lexer, model, sqlParserCallback, model.getDecls());
                if (n == null || (n.type == ExpressionNode.QUERY || n.type == ExpressionNode.SET_OPERATION)) {
                    throw SqlException.$(lexer.lastTokenPosition(), "literal or expression expected");
                }

                // token can sometimes be null, like during parsing of CASE clause
                if ((n.type == ExpressionNode.CONSTANT && Chars.equals("''", n.token))
                        || (n.type == ExpressionNode.LITERAL && (n.token == null || n.token.isEmpty()))) {
                    throw SqlException.$(lexer.lastTokenPosition(), "non-empty literal or expression expected");
                }

                tok = optTok(lexer);

                int direction;
                if (tok != null && isDescKeyword(tok)) {
                    direction = IQueryModel.ORDER_DIRECTION_DESCENDING;
                    tok = optTok(lexer);
                } else {
                    direction = IQueryModel.ORDER_DIRECTION_ASCENDING;
                    if (tok != null && isAscKeyword(tok)) {
                        tok = optTok(lexer);
                    }
                }

                // NULLS is not a reserved word: only its place after the term and direction makes it the keyword
                if (tok != null && isNullsWord(tok)) {
                    // Not optTok(): in a sub-query it hides the closing bracket, which the lexer has already read
                    // ahead, and the error must point at that bracket.
                    tok = SqlUtil.fetchNext(lexer);
                    if (tok != null && isFirstKeyword(tok)) {
                        direction |= OrderDirection.NULLS_FIRST;
                    } else if (tok != null && isLastKeyword(tok)) {
                        direction |= OrderDirection.NULLS_LAST;
                    } else {
                        final int position = tok == null ? lexer.getPosition() : lexer.lastTokenPosition();
                        throw SqlException.$(position, "'first' or 'last' expected");
                    }
                    tok = optTok(lexer);
                }
                model.addOrderBy(n, direction);

                if (model.getOrderBy().size() >= MAX_ORDER_BY_COLUMNS) {
                    throw err(lexer, tok, "Too many columns");
                }
            } while (tok != null && Chars.equals(tok, ','));
        }

        // expect [limit]
        if (tok != null && isLimitKeyword(tok)) {
            model.setLimitPosition(lexer.lastTokenPosition());
            ExpressionNode lo = expr(lexer, model, sqlParserCallback, model.getDecls());
            ExpressionNode hi = null;

            tok = optTok(lexer);
            if (tok != null && Chars.equals(tok, ',')) {
                hi = expr(lexer, model, sqlParserCallback, model.getDecls());
                // expr() pushed back the token that ended the upper bound; read it so the
                // clause-order check below sees the first unconsumed token
                tok = optTok(lexer);
            }
            lexer.unparseLast();
            // questdb accepts open-ended limits like 'LIMIT 5,' and 'LIMIT ,5'.
            // so reject only when neither side of the LIMIT clause parsed.
            if (lo == null && hi == null) {
                throw SqlException.$(lexer.lastTokenPosition(), "limit expression expected");
            }
            model.setLimit(lo, hi);
        } else {
            lexer.unparseLast();
        }
        assertSubsampleClauseOrder(lexer, model, tok);
        return model;
    }

    /**
     * Names the required clause order when a SUBSAMPLE clause sits where the SELECT grammar cannot accept
     * it, instead of the generic "unexpected token" the compiler reports for trailing input. {@code tok} is
     * the first token the SELECT parser did not consume; it has already been pushed back into the lexer.
     */
    private static void assertSubsampleClauseOrder(GenericLexer lexer, IQueryModel model, CharSequence tok) throws SqlException {
        if (tok == null) {
            return;
        }
        if (isSubsampleKeyword(tok)) {
            if (model.getSubsample() != null) {
                throw SqlException.$(lexer.lastTokenPosition(), "duplicate SUBSAMPLE clause");
            }
            throw SqlException.$(lexer.lastTokenPosition(), "SUBSAMPLE must be placed before ORDER BY and LIMIT");
        }
        if (model.getSubsample() != null
                && (isWhereKeyword(tok) || isLatestKeyword(tok) || isSampleKeyword(tok) || isGroupKeyword(tok) || isWindowKeyword(tok))) {
            throw SqlException.unexpectedToken(
                    lexer.lastTokenPosition(),
                    tok,
                    "SUBSAMPLE must be placed after the WHERE, LATEST ON, SAMPLE BY, GROUP BY and WINDOW clauses"
            );
        }
    }

    private void parseFromTable(GenericLexer lexer, IQueryModel model) throws SqlException {
        CharSequence tok;
        tok = SqlUtil.fetchNext(lexer);
        if (tok == null || !isFromKeyword(tok)) {
            throw SqlException.position(lexer.lastTokenPosition()).put("expected 'from'");
        }
        parseTableName(lexer, model);
    }

    private void parseHints(GenericLexer lexer, IQueryModel model) {
        CharSequence hintToken;
        boolean parsingParams = false;
        CharSequence hintKey = null;
        CharacterStoreEntry hintValuesEntry = null;
        boolean error = false;
        while ((hintToken = SqlUtil.fetchNextHintToken(lexer)) != null) {
            if (error) {
                // if in error state, just consume the rest of hints, but ignore them
                // since in error state we cannot reliably parse them
                continue;
            }

            if (Chars.equals(hintToken, '(')) {
                if (parsingParams) {
                    // hints cannot be nested
                    error = true;
                    continue;
                }
                if (hintKey == null) {
                    // missing key
                    error = true;
                    continue;
                }
                parsingParams = true;
                continue;
            }

            if (Chars.equals(hintToken, ')')) {
                if (!parsingParams) {
                    // unexpected closing parenthesis
                    error = true;
                    continue;
                }
                if (hintValuesEntry == null) {
                    // store last parameter-less hint, e.g. KEY()
                    model.addHint(hintKey, null);
                } else {
                    // ok, there are some parameters
                    model.addHint(hintKey, hintValuesEntry.toImmutable());
                    hintValuesEntry = null;
                }
                hintKey = null;
                parsingParams = false;
                continue;
            }

            if (parsingParams) {
                if (hintValuesEntry == null) {
                    // store first parameter
                    hintValuesEntry = characterStore.newEntry();
                } else {
                    hintValuesEntry.put(SqlHints.HINTS_PARAMS_DELIMITER);
                }
                hintValuesEntry.put(GenericLexer.unquote(hintToken));
                continue;
            }

            if (hintKey != null) {
                // store previous parameter-less hint
                model.addHint(hintKey, null);
            }
            CharacterStoreEntry entry = characterStore.newEntry();
            entry.put(hintToken);
            hintKey = entry.toImmutable();
        }
        if (!error && !parsingParams && hintKey != null) {
            // store the last parameter-less hint
            // why only when not parsingParams? dangling parsingParams indicates a syntax error and in this case
            // we don't want to store the hint
            model.addHint(hintKey, null);
        }
    }

    private void parseInVolume(GenericLexer lexer, CreateTableOperationBuilderImpl tableOpBuilder) throws SqlException {
        int volumeKwPos = lexer.getPosition();
        expectTok(lexer, "volume");
        CharSequence tok = tok(lexer, "path for volume");
        if (Os.isWindows()) {
            throw SqlException.position(volumeKwPos).put("'in volume' is not supported on Windows");
        }
        tableOpBuilder.setVolumeAlias(GenericLexer.unquote(tok), lexer.lastTokenPosition());
    }

    /**
     * Parses GROUP BY columns, handling ROLLUP, CUBE, and GROUPING SETS syntax.
     * Returns the next unconsumed token (or null).
     *
     * <p>Supported forms:
     * <ul>
     *   <li>{@code GROUP BY a, b} - plain GROUP BY (no grouping sets)</li>
     *   <li>{@code GROUP BY ROLLUP(a, b)} - desugared to GROUPING SETS ((a,b), (a), ())</li>
     *   <li>{@code GROUP BY CUBE(a, b)} - desugared to GROUPING SETS ((a,b), (a), (b), ())</li>
     *   <li>{@code GROUP BY GROUPING SETS ((a,b), (a), ())} - explicit grouping sets</li>
     *   <li>{@code GROUP BY a, ROLLUP(b, c)} - composite: plain cols added to every set</li>
     * </ul>
     */
    private CharSequence parseGroupByColumns(
            GenericLexer lexer,
            QueryModel model,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        CharSequence tok = tokIncludingLocalBrace(lexer, "literal");

        // Check for grouping syntax only when its required following token is present.
        boolean isRollup = isRollupKeyword(tok);
        boolean isCube = isCubeKeyword(tok);
        boolean isGrouping = isGroupingKeyword(tok);
        int firstTokenPosition = lexer.lastTokenPosition();
        boolean firstTokenLookedAhead = (isRollup || isCube || isGrouping);
        if ((isRollup || isCube) && hasGroupingSyntaxLookahead(lexer, tok, firstTokenPosition, "(")) {
            int kwPos = firstTokenPosition;
            guardAgainstLatestOnWithGroupingSets(model, kwPos);
            ObjList<ExpressionNode> columns = parseParenthesizedColumnList(lexer, model, sqlParserCallback);
            if (columns.size() == 0) {
                throw SqlException.$(kwPos, isRollup ? "ROLLUP requires at least one column" : "CUBE requires at least one column");
            }
            ensureColumnReferences(columns);
            checkMixedQualification(columns);
            if (!isRollup && columns.size() > 15) {
                throw SqlException.$(kwPos, "CUBE supports at most 15 columns");
            }
            for (int i = 0, n = columns.size(); i < n; i++) {
                model.addGroupBy(columns.getQuick(i));
            }
            int maxSets = configuration.getSqlMaxGroupingSets();
            if (isRollup) {
                expandRollup(model, 0, columns.size(), kwPos, maxSets);
            } else {
                expandCube(model, 0, columns.size(), kwPos, maxSets);
            }
            return optTokAfterGroupingSets(lexer);
        }

        if (isGrouping && hasGroupingSyntaxLookahead(lexer, tok, firstTokenPosition, "SETS")) {
            int kwPos = firstTokenPosition;
            guardAgainstLatestOnWithGroupingSets(model, kwPos);
            tok = optTok(lexer);
            // hasGroupingSyntaxLookahead() has already matched SETS.
            assert tok != null && isSetsKeyword(tok);
            parseExplicitGroupingSets(lexer, model, sqlParserCallback);
            return optTokAfterGroupingSets(lexer);
        }

        // Plain GROUP BY parsing - may contain ROLLUP/CUBE after plain columns (composite)
        if (!firstTokenLookedAhead) {
            lexer.unparseLast();
        }
        ObjList<ExpressionNode> plainColumns = new ObjList<>();
        boolean firstPlainTokenLookedAhead = firstTokenLookedAhead;
        do {
            if (!firstPlainTokenLookedAhead) {
                tok = tokIncludingLocalBrace(lexer, "literal");
            }
            // Check whether the current token starts composite grouping syntax.
            boolean isCompositeRollup = isRollupKeyword(tok);
            boolean isCompositeCube = isCubeKeyword(tok);
            boolean isGroupingCandidate = isGroupingKeyword(tok);
            int kwPos = lexer.lastTokenPosition();
            boolean isFirstPlainToken = firstPlainTokenLookedAhead;
            firstPlainTokenLookedAhead = false;
            boolean compositeLookedAhead = false;
            if (!isFirstPlainToken && isGroupingCandidate) {
                compositeLookedAhead = true;
                if (hasGroupingSyntaxLookahead(lexer, tok, kwPos, "SETS")) {
                    throw SqlException.$(kwPos, "GROUPING SETS must be the only GROUP BY item, list the other keys in each set");
                }
            }
            if (!isFirstPlainToken && (isCompositeRollup || isCompositeCube)) {
                compositeLookedAhead = true;
                if (hasGroupingSyntaxLookahead(lexer, tok, kwPos, "(")) {
                    guardAgainstLatestOnWithGroupingSets(model, kwPos);
                    boolean isRollupSyntax = isCompositeRollup;
                    int plainCount = plainColumns.size();
                    for (int i = 0; i < plainCount; i++) {
                        model.addGroupBy(plainColumns.getQuick(i));
                    }
                    ObjList<ExpressionNode> rollupCols = parseParenthesizedColumnList(lexer, model, sqlParserCallback);
                    if (rollupCols.size() == 0) {
                        throw SqlException.$(kwPos, isRollupSyntax ? "ROLLUP requires at least one column" : "CUBE requires at least one column");
                    }
                    ensureColumnReferences(rollupCols);
                    if (!isRollupSyntax && rollupCols.size() > 15) {
                        throw SqlException.$(kwPos, "CUBE supports at most 15 columns");
                    }
                    int rollupStart = plainCount;
                    for (int i = 0, n = rollupCols.size(); i < n; i++) {
                        model.addGroupBy(rollupCols.getQuick(i));
                    }
                    // Check all columns (plain + rollup) for mixed qualification
                    checkMixedQualification(model.getGroupBy());
                    int maxSets = configuration.getSqlMaxGroupingSets();
                    if (isRollupSyntax) {
                        expandRollupComposite(model, plainCount, rollupStart, rollupCols.size(), kwPos, maxSets);
                    } else {
                        expandCubeComposite(model, plainCount, rollupStart, rollupCols.size(), kwPos, maxSets);
                    }
                    return optTokAfterGroupingSets(lexer);
                }
            }

            ExpressionNode n;
            boolean isTokenAlreadyRewound = (isFirstPlainToken && firstTokenLookedAhead) || compositeLookedAhead;
            if (!isTokenAlreadyRewound) {
                if (isGroupingCandidate) {
                    lexer.backTo(kwPos, tok);
                } else {
                    lexer.unparseLast();
                }
            }
            n = expr(lexer, model, sqlParserCallback, model.getDecls());
            if (n == null || (n.type != ExpressionNode.LITERAL && n.type != ExpressionNode.CONSTANT && n.type != ExpressionNode.FUNCTION && n.type != ExpressionNode.OPERATION)) {
                throw SqlException.$(n == null ? lexer.lastTokenPosition() : n.position, "literal expected");
            }
            plainColumns.add(n);

            tok = optTok(lexer);
        } while (tok != null && Chars.equals(tok, ','));

        // Plain GROUP BY - no ROLLUP/CUBE/GROUPING SETS
        for (int i = 0, n = plainColumns.size(); i < n; i++) {
            model.addGroupBy(plainColumns.getQuick(i));
        }
        return tok;
    }

    private boolean hasGroupingSyntaxLookahead(GenericLexer lexer, CharSequence token, int tokenPosition, CharSequence expected) throws SqlException {
        final CharSequence nextToken = SqlUtil.fetchNext(lexer);
        final boolean matches = nextToken != null && Chars.equalsIgnoreCase(nextToken, expected);
        if (matches) {
            lexer.unparseLast();
        } else {
            lexer.backTo(tokenPosition, token);
        }
        return matches;
    }

    /**
     * Parses explicit GROUPING SETS ((a, b), (a), ()).
     * The outer parentheses and inner sets with their parentheses.
     * <p>
     * Like ROLLUP/CUBE, explicit GROUPING SETS only accept column
     * references - expressions are rejected to avoid ambiguity in
     * set membership resolution.
     */
    private void parseExplicitGroupingSets(
            GenericLexer lexer,
            QueryModel model,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        expectTok(lexer, '(');
        // Track column name to index mapping for deduplication.
        // Dedup uses raw token text; mixing qualified (t.a) and unqualified
        // (a) references to the same column is rejected below.
        LowerCaseCharSequenceIntHashMap columnIndex = new LowerCaseCharSequenceIntHashMap();

        do {
            // As in PostgreSQL, the list holds at least one set and no trailing comma. Unlike
            // PostgreSQL, every element is parenthesized: (a), not a. The empty set is "()".
            // Use tokIncludingLocalBrace to avoid subQueryMode swallowing ')'
            CharSequence tok = tokIncludingLocalBrace(lexer, "'('");
            expectTok(tok, lexer.lastTokenPosition(), '(');

            IntList setIndices = new IntList();
            // Use tokIncludingLocalBrace to avoid subQueryMode swallowing ')'
            tok = tokIncludingLocalBrace(lexer, "column or ')'");
            if (!Chars.equals(tok, ')')) {
                // Non-empty set
                lexer.unparseLast();
                do {
                    ExpressionNode n = expr(lexer, model, sqlParserCallback, model.getDecls());
                    if (n == null || n.type != ExpressionNode.LITERAL) {
                        throw n == null
                                ? SqlException.$(lexer.lastTokenPosition(), "column reference expected")
                                : SqlException.$(n.position, GroupByUtils.EXPRESSION_GROUPING_KEY_MESSAGE);
                    }

                    // Detect mixed qualified/unqualified references to the
                    // same column (e.g., both "a" and "t.a"). The dedup map
                    // uses raw token text, so these would create separate
                    // entries and produce incorrect grouping sets.
                    for (int ci = 0, cn = columnIndex.size(); ci < cn; ci++) {
                        CharSequence existing = columnIndex.keys().getQuick(ci);
                        if (existing != null && isSameColumnMixedQualification(n.token, existing)) {
                            throw SqlException.$(n.position, "mixing qualified and unqualified references to the same column");
                        }
                    }
                    int idx = columnIndex.keyIndex(n.token);
                    if (idx >= 0) {
                        int pos = model.getGroupBy().size();
                        model.addGroupBy(n);
                        columnIndex.putAt(idx, n.token, pos);
                        setIndices.add(pos);
                    } else {
                        setIndices.add(columnIndex.valueAt(idx));
                    }

                    // Use tokIncludingLocalBrace to avoid subQueryMode swallowing ')'
                    tok = tokIncludingLocalBrace(lexer, "',' or ')'");
                    if (Chars.equals(tok, ')')) {
                        break;
                    }
                    expectTok(tok, lexer.lastTokenPosition(), ',');
                } while (true);
            }
            model.addGroupingSet(setIndices);
            int maxSets = configuration.getSqlMaxGroupingSets();
            if (model.getGroupingSets().size() > maxSets) {
                throw SqlException.$(lexer.lastTokenPosition(), "too many grouping sets (maximum " + maxSets + ")");
            }

            // Use tokIncludingLocalBrace to avoid subQueryMode swallowing ')'
            tok = tokIncludingLocalBrace(lexer, "',' or ')'");
            if (Chars.equals(tok, ')')) {
                break;
            }
            expectTok(tok, lexer.lastTokenPosition(), ',');
        } while (true);
    }

    /**
     * @param decls            the declarations in scope, those of the WITH clause that heads the
     *                         INSERT
     * @param variablesContext the context of a statement the INSERT opens, whose variables, see
     *                         {@link #parseQueryVariables}, its query reads; null when a WITH
     *                         clause heads the INSERT, which has parsed them unless VALUES lists
     *                         the rows, see {@link #parseWith}. VALUES does not read them.
     */
    private ExecutionModel parseInsert(
            GenericLexer lexer,
            SqlParserCallback sqlParserCallback,
            @Nullable LowerCaseCharSequenceObjHashMap<ExpressionNode> decls,
            @Nullable SqlExecutionContext variablesContext
    ) throws SqlException {
        final InsertModel model = insertModelPool.next();
        CharSequence tok = tok(lexer, "atomic or into or batch");
        model.setBatchSize(configuration.getInsertModelBatchSize());
        boolean atomicSpecified = false;

        if (isAtomicKeyword(tok)) {
            atomicSpecified = true;
            model.setBatchSize(-1);
            tok = tok(lexer, "into");
        }

        if (isBatchKeyword(tok)) {
            long val = expectLong(lexer);
            if (val > 0) {
                model.setBatchSize(val);
            } else {
                throw SqlException.$(lexer.lastTokenPosition(), "batch size must be positive integer");
            }

            tok = tok(lexer, "into or o3MaxLag");
            if (isO3MaxLagKeyword(tok)) {
                int pos = lexer.getPosition();
                model.setO3MaxLag(SqlUtil.expectMicros(tok(lexer, "lag value"), pos));
                tok = tok(lexer, "into");
            }
        }

        if (!isIntoKeyword(tok)) {
            throw SqlException.$(lexer.lastTokenPosition(), "'into' expected");
        }

        tok = tok(lexer, "table name");
        tok = sansPublicSchema(tok, lexer);
        assertNameIsQuotedOrNotAKeyword(tok, lexer.lastTokenPosition());
        model.setTableName(nextLiteral(assertNoDotsAndSlashes(unquote(tok), lexer.lastTokenPosition()), lexer.lastTokenPosition()));

        tok = tok(lexer, "'(' or 'select'");

        if (Chars.equals(tok, '(')) {
            do {
                tok = tok(lexer, "column");
                if (Chars.equals(tok, ')')) {
                    throw err(lexer, tok, "missing column name");
                }

                assertNameIsQuotedOrNotAKeyword(tok, lexer.lastTokenPosition());
                model.addColumn(unquote(tok), lexer.lastTokenPosition());
            } while (Chars.equals((tok = tok(lexer, "','")), ','));

            expectTok(tok, lexer.lastTokenPosition(), ')');
            tok = optTok(lexer);
        }

        if (tok == null) {
            throw SqlException.$(lexer.getPosition(), "'select' or 'values' expected");
        }

        if (isSelectKeyword(tok)) {
            model.setSelectKeywordPosition(lexer.lastTokenPosition());
            lexer.unparseLast();
            final LowerCaseCharSequenceObjHashMap<ExpressionNode> queryDecls = variablesContext != null
                    ? parseQueryVariables(lexer, variablesContext, sqlParserCallback)
                    : decls;
            final IQueryModel queryModel = parseDml(lexer, null, lexer.lastTokenPosition(), true, sqlParserCallback, queryDecls, false, true);
            model.setQueryModel(queryModel);
            tok = optTok(lexer);
            // no more tokens or ';' should indicate end of statement
            if (tok == null || Chars.equals(tok, ';')) {
                return model;
            }
            throw errUnexpected(lexer, tok);
        }

        // if not INSERT INTO SELECT, make it atomic (select returns early)
        model.setBatchSize(-1);

        // if they used atomic or batch keywords, then throw an error
        if (atomicSpecified) {
            throw SqlException.$(lexer.lastTokenPosition(), "'atomic' keyword can only be used in INSERT INTO SELECT statements.");
        }

        if (isValuesKeyword(tok)) {
            do {
                expectTok(lexer, '(');
                ObjList<ExpressionNode> rowValues = new ObjList<>();
                do {
                    rowValues.add(expectExpr(lexer, sqlParserCallback));
                } while (Chars.equals((tok = tok(lexer, "','")), ','));
                expectTok(tok, lexer.lastTokenPosition(), ')');
                model.addRowTupleValues(rowValues);
                model.addEndOfRowTupleValuesPosition(lexer.lastTokenPosition());
                tok = optTok(lexer);
                // no more tokens or ';' should indicate end of statement
                if (tok == null || Chars.equals(tok, ';')) {
                    return model;
                }
                expectTok(tok, lexer.lastTokenPosition(), ',');
            } while (true);
        }

        throw err(lexer, tok, "'select' or 'values' expected");
    }

    private IQueryModel parseJoin(
            GenericLexer lexer,
            IQueryModel model,
            CharSequence tok,
            int joinType,
            LowerCaseCharSequenceObjHashMap<WithClauseModel> parent,
            SqlParserCallback sqlParserCallback,
            @Nullable LowerCaseCharSequenceObjHashMap<ExpressionNode> decls
    ) throws SqlException {
        int errorPos = lexer.lastTokenPosition();

        if (isNotJoinKeyword(tok) && !Chars.equals(tok, ',')) {
            // not already a join?
            // was it "left", "right", "full" or window?
            if (isLeftKeyword(tok)) {
                tok = tok(lexer, "join");
                joinType = IQueryModel.JOIN_LEFT_OUTER;
                if (isOuterKeyword(tok)) {
                    tok = tok(lexer, "join");
                }
            } else if (isRightKeyword(tok)) {
                tok = tok(lexer, "join");
                joinType = IQueryModel.JOIN_RIGHT_OUTER;
                if (isOuterKeyword(tok)) {
                    tok = tok(lexer, "join");
                }
            } else if (isFullKeyword(tok)) {
                tok = tok(lexer, "join");
                joinType = IQueryModel.JOIN_FULL_OUTER;
                if (isOuterKeyword(tok)) {
                    tok = tok(lexer, "join");
                }
            } else if (isWindowKeyword(tok)) {
                tok = tok(lexer, "join");
                joinType = IQueryModel.JOIN_WINDOW;
            } else if (isHorizonKeyword(tok)) {
                tok = tok(lexer, "join");
                joinType = IQueryModel.JOIN_HORIZON;
            } else if (isLateralKeyword(tok)) {
                joinType = IQueryModel.JOIN_LATERAL_CROSS;
            } else {
                tok = tok(lexer, "join");
            }
            if (joinType != IQueryModel.JOIN_LATERAL_CROSS && isNotJoinKeyword(tok)) {
                throw SqlException.position(errorPos).put("'join' expected");
            }
        }

        tok = expectTableNameOrSubQuery(lexer);

        // UNNEST in comma position: FROM t, UNNEST(...)
        if (isUnnestKeyword(tok) && joinType == QueryModel.JOIN_CROSS) {
            return parseUnnest(lexer, model, decls, sqlParserCallback);
        }

        if (isLateralKeyword(tok) && joinType != IQueryModel.JOIN_LATERAL_CROSS) {
            joinType = switch (joinType) {
                case IQueryModel.JOIN_LEFT_OUTER -> IQueryModel.JOIN_LATERAL_LEFT;
                case IQueryModel.JOIN_INNER -> IQueryModel.JOIN_LATERAL_INNER;
                case IQueryModel.JOIN_CROSS -> IQueryModel.JOIN_LATERAL_CROSS;
                default -> throw SqlException.position(lexer.lastTokenPosition())
                        .put("LATERAL is only supported with INNER, LEFT, or CROSS joins");
            };
            tok = expectTableNameOrSubQuery(lexer);
        }

        if (IQueryModel.isLateralJoin(joinType) && !Chars.equals(tok, '(')) {
            throw SqlException.position(lexer.lastTokenPosition()).put("LATERAL requires a subquery");
        }

        QueryModel joinModel = queryModelPool.next();
        joinModel.copyDeclsFrom(decls, false);
        joinModel.setJoinType(joinType);
        joinModel.setJoinKeywordPosition(errorPos);

        final TableToken tt = cairoEngine.getTableTokenIfExists(unquote(tok));
        if (isExpandableView(tt)) {
            compileViewQuery(joinModel, tt, lexer.lastTokenPosition());
        } else if (Chars.equals(tok, '(')) {
            joinModel.setNestedModel(parseAsSubQueryAndExpectClosingBrace(lexer, parent, false, sqlParserCallback, decls));
        } else {
            lexer.unparseLast();
            parseSelectFrom(lexer, joinModel, parent, sqlParserCallback);
        }

        tok = setModelAliasAndGetOptTok(lexer, joinModel);

        if ((joinType == IQueryModel.JOIN_CROSS || joinType == IQueryModel.JOIN_LATERAL_CROSS) && tok != null && isOnKeyword(tok)) {
            throw SqlException.$(lexer.lastTokenPosition(), "Cross joins cannot have join clauses");
        }

        boolean onClauseObserved = false;
        switch (joinType) {
            case IQueryModel.JOIN_ASOF:
            case IQueryModel.JOIN_LT:
            case IQueryModel.JOIN_SPLICE:
            case IQueryModel.JOIN_WINDOW:
            case IQueryModel.JOIN_HORIZON:
            case IQueryModel.JOIN_LATERAL_INNER:
            case IQueryModel.JOIN_LATERAL_LEFT:
                if (tok == null || !isOnKeyword(tok)) {
                    lexer.unparseLast();
                    break;
                }
                // intentional fall through
            case IQueryModel.JOIN_INNER:
            case IQueryModel.JOIN_LEFT_OUTER:
            case IQueryModel.JOIN_RIGHT_OUTER:
            case IQueryModel.JOIN_FULL_OUTER:
                expectTok(lexer, tok, "on");
                onClauseObserved = true;
                // A join nested in a lambda sub-query (e.g. "x IN (SELECT ... JOIN ... ON ...)")
                // leaves the outer operand on the shared arg stack; raise the floor so the drain
                // cannot consume it, and reject unsupported ON-clause sub-queries at any depth.
                expressionTreeBuilder.pushArgStackBottom();
                try {
                    expressionParser.parseExpr(lexer, expressionTreeBuilder, sqlParserCallback, decls);
                    ExpressionNode expr;
                    switch (expressionTreeBuilder.size()) {
                        case 0:
                            throw SqlException.$(lexer.lastTokenPosition(), "Expression expected");
                        case 1:
                            expr = expressionTreeBuilder.poll();
                            assert expr != null;
                            // Expand declared variables (and other known rewrites) up front, before the
                            // literal/criteria dispatch. A variable bound to a bare column then behaves
                            // exactly like an inline shorthand join column; one bound to a sub-query or
                            // expression flows into the criteria branch below, where the sub-query reject
                            // fires. So the declared form matches its inline expansion in every ON-clause
                            // position -- shorthand column and criteria alike -- not just operator forms.
                            expr = rewriteKnownStatements(expr, decls, null);
                            if (expr.type == ExpressionNode.LITERAL) {
                                do {
                                    joinModel.addJoinColumn(expr);
                                } while ((expr = expressionTreeBuilder.poll()) != null);
                            } else {
                                traversalAlgo.traverse(expr, rejectJoinSubQueryRef);
                                joinModel.setJoinCriteria(expr);
                            }
                            break;
                        default:
                            // "join on (a,b,c)", a list of shorthand join columns. Declared variables
                            // expand here too: one bound to a column joins like the inline column, while
                            // one bound to a sub-query is rejected (sub-queries are unsupported in ON
                            // clauses), matching the inline forms instead of leaking a raw "@q" literal.
                            while ((expr = expressionTreeBuilder.poll()) != null) {
                                expr = rewriteKnownStatements(expr, decls, null);
                                if (expr.type == ExpressionNode.QUERY) {
                                    throw SqlException.$(expr.position, "query is not allowed here");
                                }
                                if (expr.type != ExpressionNode.LITERAL) {
                                    throw SqlException.$(lexer.lastTokenPosition(), "Column name expected");
                                }
                                joinModel.addJoinColumn(expr);
                            }
                            break;
                    }
                } catch (SqlException e) {
                    expressionTreeBuilder.reset();
                    throw e;
                } finally {
                    expressionTreeBuilder.popArgStackBottom();
                }
                break;
            default:
                lexer.unparseLast();
                break;
        }

        tok = optTok(lexer);
        if (joinType == IQueryModel.JOIN_WINDOW) {
            expectTok(lexer, tok, "range");
            tok = optTok(lexer);
            expectTok(lexer, tok, "between");
            tok = tok(lexer, "'unbounded', 'current' or expression");
            WindowJoinContext context = joinModel.getWindowJoinContext();

            // lo
            if (isUnboundedPreceding(lexer, tok)) {
                context.setLoKind(WindowJoinContext.PRECEDING, lexer.lastTokenPosition());
            } else if (isCurrentRow(lexer, tok)) {
                context.setLoKind(WindowJoinContext.CURRENT, lexer.lastTokenPosition());
            } else if (isPrecedingKeyword(tok)) {
                throw SqlException.$(lexer.lastTokenPosition(), "integer expression expected");
            } else {
                int pos = lexer.lastTokenPosition();
                lexer.unparseLast();
                context.setLoExpr(expectExpr(lexer, sqlParserCallback, model.getDecls()), pos);
                char timeUnit = parseTimeUnit(lexer);
                if (timeUnit != 0) {
                    context.setLoExprTimeUnit(timeUnit);
                }

                tok = tok(lexer, "'preceding' or 'following'");
                if (isPrecedingKeyword(tok)) {
                    context.setLoKind(WindowJoinContext.PRECEDING, lexer.lastTokenPosition());
                } else if (isFollowingKeyword(tok)) {
                    context.setLoKind(WindowJoinContext.FOLLOWING, lexer.lastTokenPosition());
                } else {
                    throw SqlException.$(lexer.lastTokenPosition(), "'preceding' or 'following' expected");
                }
            }

            tok = optTok(lexer);
            expectTok(lexer, tok, "and");
            tok = tok(lexer, "'unbounded', 'current' or expression");
            // hi
            if (isUnboundedKeyword(tok)) {
                tok = tok(lexer, "'following'");
                if (isFollowingKeyword(tok)) {
                    context.setHiKind(WindowJoinContext.FOLLOWING, lexer.lastTokenPosition());
                } else {
                    throw SqlException.$(lexer.lastTokenPosition(), "'following' expected");
                }
            } else if (isCurrentRow(lexer, tok)) {
                context.setHiKind(WindowJoinContext.CURRENT, lexer.lastTokenPosition());
            } else if (isPrecedingKeyword(tok) || isFollowingKeyword(tok)) {
                throw SqlException.$(lexer.lastTokenPosition(), "integer expression expected");
            } else {
                int pos = lexer.lastTokenPosition();
                lexer.unparseLast();
                context.setHiExpr(expectExpr(lexer, sqlParserCallback, model.getDecls()), pos);
                char timeUnit = parseTimeUnit(lexer);
                if (timeUnit != 0) {
                    context.setHiExprTimeUnit(timeUnit);
                }

                tok = tok(lexer, "'preceding'  'following'");
                if (isPrecedingKeyword(tok)) {
                    if (context.getLoKind() == WindowJoinContext.CURRENT) {
                        throw SqlException.$(lexer.lastTokenPosition(), "start row is CURRENT, end row must not be PRECEDING");
                    }
                    if (context.getLoKind() == WindowJoinContext.FOLLOWING) {
                        throw SqlException.$(lexer.lastTokenPosition(), "start row is FOLLOWING, end row must not be PRECEDING");
                    }
                    context.setHiKind(WindowJoinContext.PRECEDING, lexer.lastTokenPosition());
                } else if (isFollowingKeyword(tok)) {
                    context.setHiKind(WindowJoinContext.FOLLOWING, lexer.lastTokenPosition());
                } else {
                    throw SqlException.$(lexer.lastTokenPosition(), "'preceding' or 'following' expected");
                }
            }

            tok = optTok(lexer);
            if (tok != null) {
                if (isIncludePrevailing(lexer, tok)) {
                    context.setIncludePrevailing(true);
                } else if (isExcludePrevailing(lexer, tok)) {
                    context.setIncludePrevailing(false);
                } else {
                    lexer.unparseLast();
                }
            } else {
                lexer.unparseLast();
            }
            return joinModel;
        }

        if (joinType == IQueryModel.JOIN_HORIZON) {
            HorizonJoinContext context = joinModel.getHorizonJoinContext();

            // RANGE/LIST clause is optional for non-last HORIZON JOINs in a multi-join chain.
            // If the next token is not range/list, this is a non-last HORIZON JOIN — return as-is.
            if (tok == null || (!isRangeKeyword(tok) && !isListKeyword(tok))) {
                lexer.unparseLast();
                return joinModel;
            }

            if (isRangeKeyword(tok)) {
                // RANGE FROM <interval> TO <interval> STEP <interval> AS <alias>
                context.setMode(HorizonJoinContext.MODE_RANGE);

                expectTok(lexer, "from");
                ExpressionNode fromExpr = expectIntervalLiteral(lexer);
                context.setRangeFrom(fromExpr, fromExpr.position);

                tok = tok(lexer, "'to'");
                expectTok(lexer, tok, "to");
                ExpressionNode toExpr = expectIntervalLiteral(lexer);
                context.setRangeTo(toExpr);

                tok = tok(lexer, "'step'");
                expectTok(lexer, tok, "step");
                ExpressionNode stepExpr = expectIntervalLiteral(lexer);
                context.setRangeStep(stepExpr, stepExpr.position);
            } else if (isListKeyword(tok)) {
                // LIST (<expr>, <expr>, ...) AS <alias>
                context.setMode(HorizonJoinContext.MODE_LIST);

                tok = tok(lexer, "'('");
                expectTok(lexer, tok, "(");

                // Parse list of offset expressions
                // Use tokIncludingLocalBrace to avoid subQueryMode swallowing ')'
                tok = tokIncludingLocalBrace(lexer, "expression");
                if (Chars.equals(tok, ')')) {
                    throw SqlException.$(lexer.lastTokenPosition(), "at least one offset expression expected");
                }
                lexer.unparseLast();

                while (true) {
                    ExpressionNode offsetExpr = expectIntervalLiteral(lexer);
                    context.addListOffset(offsetExpr);

                    tok = tokIncludingLocalBrace(lexer, "',' or ')'");
                    if (Chars.equals(tok, ')')) {
                        break;
                    }
                    if (!Chars.equals(tok, ',')) {
                        throw SqlException.$(lexer.lastTokenPosition(), "',' or ')' expected");
                    }
                }
            }

            // Expect AS <alias>
            tok = tok(lexer, "'as'");
            expectTok(lexer, tok, "as");
            tok = tok(lexer, "alias");
            int aliasPos = lexer.lastTokenPosition();
            ExpressionNode aliasNode = literal(tok, aliasPos);
            context.setAlias(aliasNode, aliasPos);

            // Create synthetic offset model for the horizon pseudo-table
            // This model represents the virtual table with offset/timestamp columns
            IQueryModel syntheticOffsetModel = queryModelPool.next();
            syntheticOffsetModel.setJoinType(IQueryModel.JOIN_CROSS);
            syntheticOffsetModel.setAlias(aliasNode);

            // Move HorizonJoinContext to the synthetic model
            // The synthetic model holds the range/list configuration
            HorizonJoinContext syntheticContext = syntheticOffsetModel.getHorizonJoinContext();
            syntheticContext.copyFrom(context);
            context.clear();

            // Add offset and timestamp columns to the synthetic model
            ExpressionNode offsetNode = expressionNodePool.next().of(ExpressionNode.LITERAL, "offset", 0, aliasPos);
            syntheticOffsetModel.addField(queryColumnPool.next().of("offset", offsetNode));

            ExpressionNode timestampNode = expressionNodePool.next().of(ExpressionNode.LITERAL, "timestamp", 0, aliasPos);
            syntheticOffsetModel.addField(queryColumnPool.next().of("timestamp", timestampNode));

            // Add synthetic model to parent's join models before the HORIZON JOIN model
            model.addJoinModel(syntheticOffsetModel);

            return joinModel;
        }

        if (tok == null || !SqlKeywords.isToleranceKeyword(tok)) {
            lexer.unparseLast();
            return joinModel;
        }
        if (joinType != IQueryModel.JOIN_ASOF && joinType != IQueryModel.JOIN_LT) {
            throw SqlException.$(lexer.lastTokenPosition(), "TOLERANCE is only supported for ASOF and LT joins");
        }

        final ExpressionNode n = expr(lexer, null, sqlParserCallback, decls);
        if (n == null) {
            throw SqlException.$(lexer.lastTokenPosition(), "ASOF JOIN TOLERANCE period expected");
        }
        if (n.type == ExpressionNode.OPERATION && n.token != null && Chars.equals(n.token, "-")) {
            throw SqlException.$(lexer.lastTokenPosition(), "ASOF JOIN TOLERANCE must be positive");
        }
        if (n.type != ExpressionNode.CONSTANT) {
            throw SqlException.$(lexer.lastTokenPosition(), "ASOF JOIN TOLERANCE must be a constant");
        }
        joinModel.setAsOfJoinTolerance(n);

        if (!onClauseObserved) {
            // no join clauses yet
            tok = optTok(lexer);
            if (tok != null && SqlKeywords.isOnKeyword(tok)) {
                throw SqlException.$(lexer.lastTokenPosition(), "'ON' clause must precede 'TOLERANCE' clause. " +
                        "Hint: put the ON condition right after the JOIN, then add TOLERANCE, " +
                        "e.g. … ASOF JOIN t2 ON t1.ts = t2.ts TOLERANCE 1h");
            }
            lexer.unparseLast();
        }
        return joinModel;
    }

    private void parseLatestBy(GenericLexer lexer, IQueryModel model) throws SqlException {
        CharSequence tok = optTok(lexer);
        if (tok != null) {
            if (isByKeyword(tok)) {
                parseLatestByDeprecated(lexer, model);
                return;
            }
            if (isOnKeyword(tok)) {
                parseLatestByNew(lexer, model);
                return;
            }
        }
        throw SqlException.$((lexer.lastTokenPosition()), "'on' or 'by' expected");
    }

    private void parseLatestByDeprecated(GenericLexer lexer, IQueryModel model) throws SqlException {
        // 'latest by' is already parsed at this point

        CharSequence tok;
        do {
            model.addLatestBy(expectLiteral(lexer, model.getDecls()));
            tok = SqlUtil.fetchNext(lexer);
        } while (Chars.equalsNc(tok, ','));

        model.setLatestByType(IQueryModel.LATEST_BY_DEPRECATED);

        if (tok != null) {
            lexer.unparseLast();
        }
    }

    private void parseLatestByNew(GenericLexer lexer, IQueryModel model) throws SqlException {
        // 'latest on' is already parsed at this point

        // <timestamp>
        final ExpressionNode timestamp = expectLiteral(lexer, model.getDecls());
        model.setTimestamp(timestamp);
        // 'partition by'
        expectTok(lexer, "partition");
        expectTok(lexer, "by");
        // <columns>
        CharSequence tok;
        do {
            model.addLatestBy(expectLiteral(lexer, model.getDecls()));
            tok = SqlUtil.fetchNext(lexer);
        } while (Chars.equalsNc(tok, ','));

        model.setLatestByType(IQueryModel.LATEST_BY_NEW);

        if (tok != null) {
            lexer.unparseLast();
        }
    }

    // Parses the AS block that CREATE MATERIALIZED VIEW and ALTER MATERIALIZED VIEW ... AS share, the lexer standing
    // after AS: the SELECT, in parentheses or not, which may read no view with a row-expiry policy. Leaves where the
    // SQL text starts and ends in matViewQueryLo and matViewQueryHi, and whether parentheses enclose it in
    // isMatViewQueryEnclosed; the caller reads the closing parenthesis.
    private IQueryModel parseMatViewQuery(
            GenericLexer lexer,
            SqlExecutionContext executionContext,
            SqlParserCallback sqlParserCallback,
            CharSequence matViewName
    ) throws SqlException {
        int startOfQuery = lexer.getPosition();
        CharSequence tok = tok(lexer, "'(' or 'with' or 'select'");
        final boolean enclosedInParentheses = Chars.equals(tok, '(');
        if (enclosedInParentheses) {
            startOfQuery = lexer.getPosition();
            tok = tok(lexer, "'with' or 'select'");
        }

        final ExpiryReadPolicy previousExpiryReadPolicy = executionContext.getExpiryReadPolicy();
        final CharSequence previousMaterializingViewName = executionContext.getExpiryMaterializingViewName();
        final IQueryModel queryModel;
        executionContext.setExpiryReadPolicy(ExpiryReadPolicy.REJECT, matViewName);
        // Only the parse of a materialized view's SQL records the select items, which is a query, not a CREATE or an
        // ALTER. The errors of validateMatViewQuery() and of the naming check of a column list quote the select item
        // that needs an alias.
        assert !isRecordingColumnExprEnds;
        isRecordingColumnExprEnds = true;
        try {
            if (isWithKeyword(tok)) {
                parseWithClauses(lexer, topLevelWithModel, sqlParserCallback, null);
                // CTEs require SELECT to be specified
                expectTok(lexer, "select");
            }
            lexer.unparseLast();
            queryModel = parseDml(lexer, lexer.getPosition(), sqlParserCallback);
        } finally {
            isRecordingColumnExprEnds = false;
            executionContext.setExpiryReadPolicy(previousExpiryReadPolicy, previousMaterializingViewName);
        }
        matViewQueryLo = startOfQuery;
        matViewQueryHi = enclosedInParentheses ? lexer.getPosition() - 1 : lexer.getPosition();
        isMatViewQueryEnclosed = enclosedInParentheses;
        return queryModel;
    }

    /**
     * Parses a parenthesized comma-separated list of column expressions: (a, b, c).
     * Used by ROLLUP and CUBE parsing.
     */
    private ObjList<ExpressionNode> parseParenthesizedColumnList(
            GenericLexer lexer,
            QueryModel model,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        expectTok(lexer, '(');
        ObjList<ExpressionNode> columns = new ObjList<>();
        // Use tokIncludingLocalBrace to avoid subQueryMode swallowing ')'
        CharSequence tok = tokIncludingLocalBrace(lexer, "column or ')'");
        if (Chars.equals(tok, ')')) {
            return columns;
        }
        lexer.unparseLast();
        do {
            ExpressionNode n = expr(lexer, model, sqlParserCallback, model.getDecls());
            if (n == null || (n.type != ExpressionNode.LITERAL && n.type != ExpressionNode.CONSTANT && n.type != ExpressionNode.FUNCTION && n.type != ExpressionNode.OPERATION)) {
                throw SqlException.$(n == null ? lexer.lastTokenPosition() : n.position, "literal expected");
            }
            columns.add(n);
            // Use tokIncludingLocalBrace to avoid subQueryMode swallowing ')'
            tok = tokIncludingLocalBrace(lexer, "',' or ')'");
            if (Chars.equals(tok, ')')) {
                break;
            }
            expectTok(tok, lexer.lastTokenPosition(), ',');
        } while (true);
        return columns;
    }

    /**
     * Parses PIVOT clause with the following syntax:
     * <pre>
     * PIVOT (
     *     agg_func(col) [AS alias], ...
     *     FOR pivot_col IN (val1 [AS alias1], val2 [AS alias2], ... | subquery)
     *     [FOR pivot_col2 IN (...)]
     *     [GROUP BY col1, col2, ...] ) [alias]
     * </pre>
     * <p>
     * <b>Note:</b> ELSE clause is not supported in PIVOT FOR columns. Two-phase aggregates (e.g., avg requires
     * sum + count in phase 1) cannot be correctly rewritten for ELSE values. Inserting
     * appropriate expressions during the first aggregation phase is complex and would
     * significantly impact performance. This aligns with mainstream databases which also
     * do not support ELSE in PIVOT. For such requirements, user can use subqueries instead.
     */
    private CharSequence parsePivot(GenericLexer lexer, IQueryModel model, SqlParserCallback sqlParserCallback) throws SqlException {
        CharSequence tok;
        expectTok(lexer, '(');

        // Parse aggregate functions.
        FunctionFactoryCache functionFactoryCache = cairoEngine.getFunctionFactoryCache();
        pivotAliasMap.clear();
        do {
            model.addPivotGroupByColumn(parsePivotAggregateColumn(lexer, model, functionFactoryCache, sqlParserCallback));
            tok = optTok(lexer);
        } while (tok != null && isNotForKeyword(tok) && isComma(tok));

        ObjList<QueryColumn> pivotGroupByCols = model.getPivotGroupByColumns();
        boolean hasNoAlias = false;
        for (int i = 0, n = pivotGroupByCols.size(); i < n; i++) {
            QueryColumn qc = pivotGroupByCols.getQuick(i);
            if (qc.getAlias() == null) {
                hasNoAlias = true;
                CharacterStoreEntry entry = characterStore.newEntry();
                qc.getAst().toSink(entry);
                CharSequence alias = SqlUtil.createExprColumnAlias(
                        characterStore,
                        entry.toImmutable(),
                        pivotAliasMap,
                        aliasSequenceMap,
                        configuration.getColumnAliasGeneratedMaxSize(),
                        true
                );
                pivotAliasMap.add(alias);
                qc.setAlias(alias, qc.getAst().position);
            }
        }
        model.setPivotGroupByColumnHasNoAlias(hasNoAlias && pivotGroupByCols.size() == 1);

        if (tok == null || isNotForKeyword(tok)) {
            throw SqlException.$(lexer.lastTokenPosition(), "expected FOR");
        }

        // Parse FOR expressions (e.g., FOR region IN ('East', 'West') ELSE 'Other')
        // We parse "col IN (values)" separately (not as standard IN expression) because
        // PIVOT supports per-value aliases (e.g., 'value' AS alias) which regular IN doesn't.
        while (true) {
            ExpressionNode inColumnExpr;
            try {
                // Stop at top-level IN operator to handle values list with alias support
                expressionParser.setStopOnTopINOperator(true);
                inColumnExpr = expr(lexer, model, sqlParserCallback);
            } finally {
                expressionParser.setStopOnTopINOperator(false);
            }
            if (inColumnExpr == null) {
                throw SqlException.$(lexer.lastTokenPosition(), "expected IN expression");
            }
            if (hasGroupByFunc(sqlNodeStack, functionFactoryCache, inColumnExpr)) {
                throw SqlException.$(inColumnExpr.position, "aggregate functions are not supported in PIVOT FOR expressions");
            }

            expectTok(lexer, "in");
            expectTok(lexer, '(');
            tok = tok(lexer, "'select' or constant");
            lexer.unparseLast();
            boolean isSubquery = isSelectKeyword(tok);
            final PivotForColumn pivotForColumn = pivotQueryColumnPool.next().of(inColumnExpr, !isSubquery);
            model.addPivotForColumn(pivotForColumn);

            if (isSubquery) { // IN list from subquery
                final int firstViewAuditRead = viewAuditTrace.size();
                ExpressionNode expr = expr(lexer, model, sqlParserCallback);
                if (expr == null) {
                    throw SqlException.$(lexer.lastTokenPosition(), "missing subquery");
                }
                recordPivotSubQueryViewAudits(expr.queryModel, firstViewAuditRead);
                pivotForColumn.setSelectSubqueryExpr(expr);
                expectTok(lexer, ')');
            } else {
                tempCharSequenceSet.clear();
                pivotAliasMap.clear();
                aliasSequenceMap.clear();
                do {
                    ExpressionNode expr = expr(lexer, model, sqlParserCallback);
                    if (expr == null) {
                        throw SqlException.$(lexer.lastTokenPosition(), "missing constant");
                    }
                    CharacterStoreEntry entry = characterStore.newEntry();
                    expr.toSink(entry);
                    CharSequence exprName = entry.toImmutable();
                    final int index = tempCharSequenceSet.keyIndex(exprName);
                    if (index < 0) {
                        throw SqlException.$(expr.position, "duplicate value in PIVOT IN list: ").put(exprName);
                    }
                    tempCharSequenceSet.addAtWithBorrowed(index, exprName);

                    CharSequence nextTok = tok(lexer, "',' or ')'");
                    CharSequence alias;
                    if (isNotForKeyword(nextTok) && columnAliasStop.excludes(nextTok)) {
                        assertNotDot(lexer, nextTok);
                        if (isAsKeyword(nextTok)) {
                            nextTok = tok(lexer, "alias");
                            SqlKeywords.assertNameIsQuotedOrNotAKeyword(nextTok, lexer.lastTokenPosition());
                            CharSequence aliasTok = GenericLexer.immutableOf(nextTok);
                            validateIdentifier(lexer, aliasTok);
                            alias = unquote(aliasTok);
                        } else {
                            validateIdentifier(lexer, nextTok);
                            SqlKeywords.assertNameIsQuotedOrNotAKeyword(nextTok, lexer.lastTokenPosition());
                            alias = GenericLexer.immutableOf(unquote(nextTok));
                        }
                        if (!pivotAliasMap.add(alias)) {
                            throw SqlException.$(lexer.lastTokenPosition(), "duplicate alias in PIVOT IN list: ").put(alias);
                        }
                    } else {
                        lexer.unparseLast();
                        alias = SqlUtil.createExprColumnAlias(
                                characterStore,
                                unquote(exprName),
                                pivotAliasMap,
                                aliasSequenceMap,
                                configuration.getColumnAliasGeneratedMaxSize(),
                                true
                        );
                        pivotAliasMap.add(alias);
                    }

                    pivotForColumn.addValue(expr, alias);
                    tok = tok(lexer, "constant list");
                } while (isComma(tok));

                if (!isRightParen(tok)) {
                    throw SqlException.position(lexer.lastTokenPosition()).put("')' expected");
                }
            }

            tok = optTok(lexer);
            if (tok == null) {
                throw SqlException.$(lexer.lastTokenPosition(), "')' expected");
            }
            if (pivotForStop.contains(tok)) {
                break;
            } else {
                lexer.unparseLast();
            }
        }

        // Parse optional GROUP BY clause
        if (isGroupKeyword(tok)) {
            expectBy(lexer);
            do {
                tokIncludingLocalBrace(lexer, "literal");
                lexer.unparseLast();
                ExpressionNode groupByExpr = expr(lexer, model, sqlParserCallback, model.getDecls());

                if (groupByExpr == null) {
                    throw SqlException.$(lexer.lastTokenPosition(), "group by expression expected");
                }

                switch (groupByExpr.type) {
                    case ExpressionNode.LITERAL:
                    case ExpressionNode.CONSTANT:
                    case ExpressionNode.FUNCTION:
                    case ExpressionNode.OPERATION:
                        break;
                    default:
                        throw SqlException.$(lexer.lastTokenPosition(), "group by expression expected");
                }

                model.addGroupBy(groupByExpr);
                tok = optTok(lexer);
            } while (tok != null && !isRightParen(tok) && isComma(tok));
        }

        if (tok == null) {
            throw SqlException.$(lexer.lastTokenPosition(), "missing ')'");
        }

        if (!isRightParen(tok)) {
            throw SqlException.$(lexer.lastTokenPosition(), "')' expected");
        }
        tok = setModelAliasAndGetOptTok(lexer, model);

        return tok;
    }

    private QueryColumn parsePivotAggregateColumn(GenericLexer lexer, IQueryModel model, FunctionFactoryCache functionFactoryCache, SqlParserCallback sqlParserCallback) throws SqlException {
        ExpressionNode expr = expr(lexer, model, sqlParserCallback);
        if (expr == null) {
            throw SqlException.$(lexer.lastTokenPosition(), "missing aggregate function expression");
        }
        if (!hasGroupByFunc(sqlNodeStack, functionFactoryCache, expr)) {
            throw SqlException.$(expr.position, "expected aggregate function [col=").put(expr).put(']');
        }
        CharSequence tok = tok(lexer, "'FOR' or ',' or ')'");
        QueryColumn col = queryColumnPool.next().of(null, expr);

        if (isNotForKeyword(tok) && columnAliasStop.excludes(tok)) {
            CharSequence alias;
            assertNotDot(lexer, tok);
            if (isAsKeyword(tok)) {
                tok = tok(lexer, "alias");
                SqlKeywords.assertNameIsQuotedOrNotAKeyword(tok, lexer.lastTokenPosition());
                CharSequence aliasTok = GenericLexer.immutableOf(tok);
                validateIdentifier(lexer, aliasTok);
                alias = unquote(aliasTok);
            } else {
                validateIdentifier(lexer, tok);
                SqlKeywords.assertNameIsQuotedOrNotAKeyword(tok, lexer.lastTokenPosition());
                alias = GenericLexer.immutableOf(unquote(tok));
            }
            col.setAlias(alias, lexer.lastTokenPosition());
        } else {
            lexer.unparseLast();
        }
        return col;
    }

    /**
     * Parses the variables the client declared for the statement outside its text, see
     * {@link SqlExecutionContext#getQueryVariables()}: the assignments of a DECLARE block that
     * opens the statement. Returns null when the client declared none. Only a statement that
     * reads them calls this, once it knows it reads them, see parse0().
     * <p>
     * The assignments are parsed from a text of their own, which holds them at
     * {@link #QUERY_VARIABLES_POSITION}, see {@link QueryVariablesText}. So everything parsed
     * from them takes a position at or past it, and so does an error in a value, which the code
     * generator may report long after this parse: the caller tells an error in the variables
     * apart by its position alone, whichever text the statement reads, see
     * {@link SqlExecutionContext#getQueryVariables()}. The text outlives this parse, as the
     * statement's does: a sub-query in a value is parsed again from it for each read past the
     * first, see {@link #parseDeclaredQuery}.
     */
    private @Nullable LowerCaseCharSequenceObjHashMap<ExpressionNode> parseQueryVariables(
            GenericLexer lexer,
            SqlExecutionContext executionContext,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        queryVariablesModel = null;
        if (!hasQueryVariables(lexer, executionContext)) {
            return null;
        }
        final CharSequence variables = executionContext.getQueryVariables();
        if (variables.length() > Integer.MAX_VALUE - QUERY_VARIABLES_POSITION) {
            // past the last position an int holds; far longer than a URL parameter can be
            throw SqlException.$(QUERY_VARIABLES_POSITION, "variables are too long [max=")
                    .put(Integer.MAX_VALUE - QUERY_VARIABLES_POSITION).put(']');
        }
        queryVariablesText.of(variables);
        // The tokens of the model this parses are windows over the lexer's text, so the lexer stays
        // with the statement until clear(), as one that reads a view body does. It comes from the
        // same pool: a lexer of its own would sit in every compiler, though only a statement sent
        // with variables reads them.
        final GenericLexer variablesLexer = viewLexers.next();
        variablesLexer.of(queryVariablesText, QUERY_VARIABLES_POSITION, queryVariablesText.length());

        if (optTok(variablesLexer) == null) {
            // blank, or only comments
            return null;
        }
        // parseDeclare() reads each variable from the lexer's position, which a token handed
        // back would leave past it: start the lexer over instead
        variablesLexer.of(queryVariablesText, QUERY_VARIABLES_POSITION, queryVariablesText.length());
        // The statement parses the variables once, as it does its own text, so they count towards
        // its parse budget, see checkParseBudget(). Their position does not: the blanks ahead of
        // them are no text.
        statementTextLength = Math.max(statementTextLength, lexer.getContent().length() + variables.length());

        // The model becomes the root of the statement that reads the variables, see parseDml0(),
        // so it keeps everything this parse leaves in it, as the root keeps what the DECLARE block
        // that opens a statement leaves: the sub-queries of the values among it, which the
        // optimiser reaches through the root.
        final IQueryModel model = queryModelPool.next();
        // a sub-query in a value resolves table names against tables only, as one in a DECLARE
        // block that opens a statement does
        final LowerCaseCharSequenceObjHashMap<WithClauseModel> withScopeBefore = withScope;
        withScope = model.getWithClauses();
        try {
            // The client's block, not a top-level one. It refuses whatever is not an assignment,
            // the markers included, and leaves no token behind, see parseDeclare().
            parseDeclare(variablesLexer, model, sqlParserCallback, false, true);
        } finally {
            withScope = withScopeBefore;
        }

        queryVariablesModel = model;
        return model.getDecls();
    }

    private ExecutionModel parseRenameStatement(GenericLexer lexer) throws SqlException {
        expectTok(lexer, "table");
        RenameTableModel model = renameTableModelPool.next();

        CharSequence tok = tok(lexer, "from table name");
        tok = sansPublicSchema(tok, lexer);
        assertNameIsQuotedOrNotAKeyword(tok, lexer.lastTokenPosition());

        model.setFrom(nextLiteral(unquote(tok), lexer.lastTokenPosition()));

        tok = tok(lexer, "to");
        if (Chars.equals(tok, '(')) {
            throw SqlException.$(lexer.lastTokenPosition(), "function call is not allowed here");
        }
        lexer.unparseLast();

        expectTok(lexer, "to");

        tok = tok(lexer, "to table name");
        tok = sansPublicSchema(tok, lexer);
        assertNameIsQuotedOrNotAKeyword(tok, lexer.lastTokenPosition());
        model.setTo(nextLiteral(unquote(tok), lexer.lastTokenPosition()));

        tok = optTok(lexer);

        if (tok != null && Chars.equals(tok, '(')) {
            throw SqlException.$(lexer.lastTokenPosition(), "function call is not allowed here");
        }

        if (tok != null && !Chars.equals(tok, ';')) {
            throw SqlException.$(lexer.lastTokenPosition(), "debris?");
        }

        return model;
    }

    private ExecutionModel parseSelect(
            GenericLexer lexer,
            SqlParserCallback sqlParserCallback,
            @Nullable LowerCaseCharSequenceObjHashMap<ExpressionNode> decls
    ) throws SqlException {
        lexer.unparseLast();
        final IQueryModel model = parseDml(lexer, null, lexer.lastTokenPosition(), true, sqlParserCallback, decls, false, true);
        final CharSequence tok = optTok(lexer);
        if (tok == null || Chars.equals(tok, ';')) {
            // Views and their audits are attached in parse(), which covers every statement that
            // reads a view.
            return model;
        }
        if (Chars.equals(tok, ":=")) {
            throw errUnexpected(lexer, tok, "perhaps `DECLARE` was misspelled?");
        }
        throw errUnexpected(lexer, tok);
    }

    private void parseSelectClause(GenericLexer lexer, IQueryModel model, SqlParserCallback sqlParserCallback) throws SqlException {
        int pos = lexer.getPosition();
        CharSequence tok = SqlUtil.fetchNext(lexer, true);
        if (tok == null || (subQueryMode && Chars.equals(tok, ')'))) {
            throw SqlException.position(pos).put("[distinct] column expected");
        }

        if (Chars.equals(tok, "/*+")) {
            parseHints(lexer, model);
            tok = tok(lexer, "[distinct] column");
        }

        ExpressionNode expr;
        if (isDistinctKeyword(tok)) {
            model.setDistinct(true);
        } else {
            lexer.unparseLast();
        }

        // A column expression can contain a sub-query, e.g. SELECT a, b IN (SELECT c FROM t2) FROM t,
        // whose select clause re-enters this method while this clause's columns are still accumulating.
        // Each clause owns only the accumulated columns from this offset onwards, so a nested clause
        // can neither flush the enclosing clause's columns into its own model nor discard them.
        final int accumulatedColumnsLo = accumulatedColumns.size();
        try {
            boolean hasFrom = false;
            while (true) {
                tok = tok(lexer, "column");
                // where the column's expression starts
                final int exprLo = lexer.lastTokenPosition();
                if (Chars.equals(tok, '*')) {
                    expr = nextLiteral(GenericLexer.immutableOf(tok), lexer.lastTokenPosition());
                } else {
                    // cut off some obvious errors
                    if (isFromKeyword(tok)) {
                        if (accumulatedColumns.size() == accumulatedColumnsLo) {
                            throw SqlException.$(lexer.lastTokenPosition(), "column expression expected");
                        }
                        hasFrom = true;
                        lexer.unparseLast();
                        break;
                    }

                    if (isSelectKeyword(tok)) {
                        throw SqlException.$(lexer.getPosition(), "reserved name");
                    }

                    if (isUnexpectedRightParenInTopLevelSelect(tok)) {
                        throw SqlException.$(lexer.lastTokenPosition(), "unexpected token [)]");
                    }

                    lexer.unparseLast();
                    expr = expr(lexer, model, sqlParserCallback, model.getDecls());

                    if (expr == null) {
                        throw SqlException.$(lexer.lastTokenPosition(), "missing expression");
                    }

                    if (Chars.endsWith(expr.token, '.') && expr.type == ExpressionNode.LITERAL) {
                        throw SqlException.$(expr.position + expr.token.length(), "'*' or column name expected");
                    }
                }

                tok = optTok(lexer);

                QueryColumn col;
                final int colPosition = lexer.lastTokenPosition();
                final int exprEndLimit = tok != null ? colPosition : lexer.getPosition();

                // ExpressionParser now handles window functions (func(...) OVER (...)) as part of
                // expression parsing. When windowContext is set, the OVER clause has already been
                // consumed from the lexer and we can use the parsed WindowColumn directly.
                if (expr.windowExpression != null) {
                    // ExpressionParser already parsed the window function with its OVER clause
                    col = expr.windowExpression;
                } else {
                    // Regular expression (non-window function)
                    if (expr.type == ExpressionNode.QUERY) {
                        throw SqlException.$(expr.position, "query is not expected, did you mean column?");
                    }
                    col = queryColumnPool.next().of(null, expr);
                }

                final CharSequence alias;
                final int aliasPosition;
                if (tok != null && columnAliasStop.excludes(tok)) {
                    assertNotDot(lexer, tok);
                    if (isAsKeyword(tok)) {
                        tok = tok(lexer, "alias");
                        assertNameIsQuotedOrNotAKeyword(tok, lexer.lastTokenPosition());
                        CharSequence aliasTok = GenericLexer.immutableOf(tok);
                        validateIdentifier(lexer, aliasTok);
                        boolean unquoting = Chars.indexOf(aliasTok, '.') == -1;
                        alias = unquoting ? unquote(aliasTok) : aliasTok;
                    } else {
                        validateIdentifier(lexer, tok);
                        assertNameIsQuotedOrNotAKeyword(tok, lexer.lastTokenPosition());
                        boolean unquoting = Chars.indexOf(tok, '.') == -1;
                        alias = GenericLexer.immutableOf(unquoting ? unquote(tok) : tok);
                    }
                    aliasPosition = lexer.lastTokenPosition();

                    if (col.getAst().isWildcard()) {
                        throw err(lexer, null, "wildcard cannot have alias");
                    }

                    tok = optTok(lexer);
                } else {
                    alias = null;
                    aliasPosition = QueryColumn.SYNTHESIZED_ALIAS_POSITION;
                }

                // correlated sub-queries do not have expr.token values (they are null)
                if (expr.type == ExpressionNode.QUERY) {
                    expr.token = alias;
                }

                if (alias != null) {
                    if (alias.isEmpty()) {
                        throw err(lexer, null, "column alias cannot be a blank string");
                    }
                    col.setAlias(alias, aliasPosition);
                }
                if (isRecordingColumnExprEnds) {
                    // The expression ends before the token that follows it, or at the end of input
                    // when no token follows (e.g., an unparenthesized set-operation branch without FROM).
                    col.setExprStartPosition(exprLo);
                    col.setExprEndPosition(findTokensEnd(lexer.getContent(), exprLo, exprEndLimit));
                }

                accumulatedColumns.add(col);
                accumulatedColumnPositions.add(colPosition);

                if (tok == null || Chars.equals(tok, ';')) {
                    lexer.unparseLast();
                    break;
                }

                if (Chars.equals(tok, ')')) {
                    if (isUnexpectedRightParenInTopLevelSelect(tok)) {
                        // it's an unbalanced ')' in top-level SELECT
                        throw SqlException.$(lexer.lastTokenPosition(), "unexpected token [)]");
                    } else {
                        // it's a balanced: ')'
                        lexer.unparseLast();
                        break;
                    }
                }

                if (isFromKeyword(tok)) {
                    hasFrom = true;
                    lexer.unparseLast();
                    break;
                }

                if (setOperations.contains(tok)) {
                    lexer.unparseLast();
                    break;
                }

                if (!Chars.equals(tok, ',')) {
                    if (isIgnoreWord(tok) || isRespectWord(tok)) {
                        throw err(lexer, tok, "',', 'nulls' or 'from' expected");
                    }
                    throw err(lexer, tok, "',', 'from' or 'over' expected");
                }
            }

            // Register explicit aliases only now rather than while parsing them: a nested clause
            // clears aliasMap when it completes and would drop the aliases that precede it.
            for (int i = accumulatedColumnsLo, n = accumulatedColumns.size(); i < n; i++) {
                final CharSequence alias = accumulatedColumns.getQuick(i).getAlias();
                if (alias != null) {
                    aliasMap.add(alias);
                }
            }
            for (int i = accumulatedColumnsLo, n = accumulatedColumns.size(); i < n; i++) {
                QueryColumn qc = accumulatedColumns.getQuick(i);
                if (qc.getAlias() == null) {
                    generateColumnAlias(lexer, qc, hasFrom);
                }
                model.addBottomUpColumn(accumulatedColumnPositions.getQuick(i), qc, false);
            }
        } finally {
            // release this clause's columns, keeping the enclosing clause's ones below the offset
            accumulatedColumns.set(accumulatedColumnsLo, accumulatedColumns.size(), null);
            accumulatedColumns.setPos(accumulatedColumnsLo);
            accumulatedColumnPositions.setPos(accumulatedColumnsLo);
            aliasMap.clear();
            aliasSequenceMap.clear();
        }
    }

    private void parseSelectFrom(
            GenericLexer lexer,
            IQueryModel model,
            LowerCaseCharSequenceObjHashMap<WithClauseModel> masterModel,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        // The callers have put back the table name for expr() to read, so this is where the
        // reference sits. expr.position is not: a name read from a declared variable carries the
        // position of the variable's value, which every reference through that variable shares.
        final int referencePosition = lexer.lastTokenPosition();
        ExpressionNode expr = expr(lexer, model, sqlParserCallback, model.getDecls());
        if (expr == null) {
            throw SqlException.position(lexer.lastTokenPosition()).put("table name expected");
        }

        // subquery is expected to be handled outside
        if (expr.type != ExpressionNode.LITERAL && expr.type != ExpressionNode.CONSTANT && expr.type != ExpressionNode.FUNCTION) {
            throw SqlException.$(expr.position, "function, literal or constant is expected");
        }

        // check if it's a decl
        if (model.getDecls().contains(expr.token)) {
            if (expr.type == ExpressionNode.LITERAL) {
                // replace it if so
                final ExpressionNode decl = model.getDecls().get(expr.token);
                flagDeclaredValueRead(expr.token, decl);
                expr = decl.rhs;
            } else {
                throw SqlException.$(lexer.lastTokenPosition(), "expected literal table name or subquery");
            }
        }

        CharSequence tableName = expr.token;
        switch (expr.type) {
            case ExpressionNode.LITERAL:
            case ExpressionNode.CONSTANT:
                final WithClauseModel withClause = masterModel.get(tableName);
                if (withClause != null) {
                    IQueryModel cteModel = parseWith(lexer, withClause, sqlParserCallback, referencePosition);
                    cteModel.setIsCteModel(true);
                    model.setNestedModel(cteModel);
                    model.setAlias(literal(tableName, expr.position));
                } else {
                    int dot = Chars.indexOfLastUnquoted(tableName, '.');
                    if (dot == -1) {
                        model.setTableNameExpr(literal(tableName, expr.position));
                    } else {
                        if (isPublicKeyword(tableName, 0, dot)) {
                            if (dot + 1 == tableName.length()) {
                                throw SqlException.$(expr.position, "table name expected");
                            }

                            BufferWindowCharSequence fs = (BufferWindowCharSequence) tableName;
                            fs.shiftLo(dot + 1);
                            model.setTableNameExpr(literal(tableName, expr.position + dot + 1));
                        } else {
                            model.setTableNameExpr(literal(tableName, expr.position));
                        }
                    }
                }
                break;
            case ExpressionNode.FUNCTION:
                model.setTableNameExpr(expr);
                break;
            default:
                throw SqlException.$(expr.position, "function, literal or constant is expected");
        }

        // Read-time row-expiry filter (approach A): if this resolved to a plain table (not a CTE,
        // not a table-function) that carries an EXPIRE ROWS policy, transparently rewrite the
        // reference into a nested "SELECT * FROM t WHERE <keep-filter>" so expired rows are hidden
        // from every read. This is the single chokepoint for plain-table resolution: both the FROM
        // branch (parseFromClause) and the JOIN branch funnel through parseSelectFrom, and the inner
        // tables of sub-queries/CTE bodies recurse back here too. The CTE *reference* case set a
        // nested model above (tableNameExpr stays null), so it is naturally skipped. A reference
        // spelled with the no-rowid marker resolves to the same table, see expiryLookupName().
        final ExpressionNode resolvedTableNameExpr = model.getTableNameExpr();
        if (resolvedTableNameExpr != null && isParsingOwnExpiryPredicateText()) {
            rejectExpiryPredicateForeignRead(resolvedTableNameExpr);
        }
        if (resolvedTableNameExpr == null || resolvedTableNameExpr.type != ExpressionNode.LITERAL) {
            return;
        }
        if (cairoEngine.getMetadataCache().mayHaveExpiryPolicy()) {
            // Normalise to the unquoted name so the recursion guard matches regardless of quoting:
            // the outer reference may be "from t" while the synthetic inner is "from \"t\"".
            final CharSequence unquotedName = expiryLookupName(resolvedTableNameExpr.token);
            // Guard against the synthetic inner "SELECT * FROM t" re-expanding (infinite recursion).
            if (!expiringTablesBeingExpanded.contains(unquotedName)) {
                final TableToken tt = cairoEngine.getTableTokenIfExists(unquotedName);
                final String predicate;
                if (tt != null && !tt.isView()) {
                    final ExpiryReadPolicy expiryReadPolicy = getExpiryReadPolicyFor(tt);
                    if (expiryReadPolicy != ExpiryReadPolicy.RAW
                            && cairoEngine.getMetadataCache().mayTableHaveExpiryPolicy(tt)
                            && (predicate = lookupExpiryPredicate(tt, expiryReadPolicy)) != null) {
                        if (expiryReadPolicy == ExpiryReadPolicy.REJECT) {
                            final CharSequence dependentName = expiryFilterExecutionContext.getExpiryMaterializingViewName();
                            assert dependentName != null;
                            throw SqlException.materializationExpiryConflict(
                                    resolvedTableNameExpr.position,
                                    dependentName,
                                    tt.getTableName()
                            );
                        }
                        final CharSequence designatedTimestampColumn = expiryTimestampColumnName;
                        final int position = resolvedTableNameExpr.position;
                        model.setTableNameExpr(null);
                        model.setExpiryViewNameExpr(literal(tt.getTableName(), position));
                        model.setExpiryStructuralPolicy(RowExpiryUtil.isStructuralPolicy(predicate));
                        // The set stores references, not copies, and unquote() of a quoted token yields a
                        // view over the (transient) lexer buffer; store a stable String, like
                        // viewsBeingCompiled does, so the key survives the nested parse.
                        final String guardKey = Chars.toString(unquotedName);
                        expiringTablesBeingExpanded.add(guardKey);
                        try {
                            expandExpiringTable(model, guardKey, predicate, designatedTimestampColumn, position, sqlParserCallback);
                        } finally {
                            expiringTablesBeingExpanded.remove(guardKey);
                        }
                    }
                }
            }
        }
    }

    // The read-filter decision for one resolved table: the context's per-table refinement when a
    // context is present (the mat-view refresh context keeps the filter on every table except the
    // base), the parse-global flag otherwise.
    private ExpiryReadPolicy getExpiryReadPolicyFor(TableToken tableToken) {
        return expiryFilterExecutionContext == null
                ? rowExpiryReadPolicy
                : expiryFilterExecutionContext.getExpiryReadPolicy(tableToken);
    }

    private int parseSymbolCapacity(GenericLexer lexer) throws SqlException {
        final int errorPosition = lexer.getPosition();
        final int symbolCapacity = expectInt(lexer);
        TableUtils.validateSymbolCapacity(errorPosition, symbolCapacity);
        return Numbers.ceilPow2(symbolCapacity);
    }

    private void parseTableName(GenericLexer lexer, IQueryModel model) throws SqlException {
        CharSequence tok = tok(lexer, "expected a table name");
        tok = sansPublicSchema(tok, lexer);
        final CharSequence tableName = assertNoDotsAndSlashes(unquote(tok), lexer.lastTokenPosition());
        ExpressionNode tableNameExpr = expressionNodePool.next().of(ExpressionNode.LITERAL, tableName, 0, lexer.lastTokenPosition());
        tableNameExpr = rewriteDeclaredVariables(tableNameExpr, model.getDecls(), null);
        model.setTableNameExpr(tableNameExpr);
    }

    private char parseTimeUnit(GenericLexer lexer) throws SqlException {
        CharSequence tok = tok(lexer, "'preceding' or time unit");
        char unit = 0;
        if (isNanosecondsKeyword(tok) || isNanosecondKeyword(tok)) {
            unit = WindowExpression.TIME_UNIT_NANOSECOND;
        } else if (isMicrosecondKeyword(tok) || isMicrosecondsKeyword(tok)) {
            unit = WindowExpression.TIME_UNIT_MICROSECOND;
        } else if (isMillisecondKeyword(tok) || isMillisecondsKeyword(tok)) {
            unit = WindowExpression.TIME_UNIT_MILLISECOND;
        } else if (isSecondKeyword(tok) || isSecondsKeyword(tok)) {
            unit = WindowExpression.TIME_UNIT_SECOND;
        } else if (isMinuteKeyword(tok) || isMinutesKeyword(tok)) {
            unit = WindowExpression.TIME_UNIT_MINUTE;
        } else if (isHourKeyword(tok) || isHoursKeyword(tok)) {
            unit = WindowExpression.TIME_UNIT_HOUR;
        } else if (isDayKeyword(tok) || isDaysKeyword(tok)) {
            unit = WindowExpression.TIME_UNIT_DAY;
        }
        if (unit == 0) {
            lexer.unparseLast();
        }
        return unit;
    }

    private ExpressionNode parseTimestamp(GenericLexer lexer, CharSequence tok) throws SqlException {
        if (tok != null && isTimestampKeyword(tok)) {
            expectTok(lexer, '(');
            final ExpressionNode result = expectLiteral(lexer);
            tokIncludingLocalBrace(lexer, "')'");
            return result;
        }
        return null;
    }

    private IQueryModel parseUnnest(
            GenericLexer lexer,
            IQueryModel parent,
            @Nullable LowerCaseCharSequenceObjHashMap<ExpressionNode> decls,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        // Temporarily disable subQueryMode so that optTok() does not swallow
        // the ')' tokens that belong to UNNEST's own parentheses.
        boolean savedSubQueryMode = subQueryMode;
        subQueryMode = false;
        try {
            return parseUnnest0(lexer, parent, decls, sqlParserCallback);
        } finally {
            subQueryMode = savedSubQueryMode;
        }
    }

    private IQueryModel parseUnnest0(
            GenericLexer lexer,
            IQueryModel parent,
            @Nullable LowerCaseCharSequenceObjHashMap<ExpressionNode> decls,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        QueryModel unnestModel = queryModelPool.next();
        unnestModel.copyDeclsFrom(decls, false);
        unnestModel.setJoinType(QueryModel.JOIN_UNNEST);
        unnestModel.setJoinKeywordPosition(lexer.lastTokenPosition());

        expectTok(lexer, '(');
        // parse comma-separated expressions, each optionally followed by
        // COLUMNS(name TYPE, ...) for JSON UNNEST sources
        do {
            ExpressionNode expression = expr(lexer, parent, sqlParserCallback, decls);
            if (expression == null) {
                throw SqlException.$(lexer.lastTokenPosition(), "expression expected");
            }
            unnestModel.getUnnestExpressions().add(expression);
            CharSequence tok = tok(lexer, "'COLUMNS', ',' or ')'");
            if (isColumnsKeyword(tok)) {
                expectTok(lexer, '(');
                ObjList<CharSequence> colNames = new ObjList<>();
                IntList colTypes = new IntList();
                do {
                    CharSequence colNameTok = tok(lexer, "column name");
                    assertNameIsQuotedOrNotAKeyword(colNameTok, lexer.lastTokenPosition());
                    // A dotted name keeps its dots as content, not a table.column separator (matches
                    // the SELECT-alias convention). Normalize to the protective DOUBLE-quote form
                    // regardless of the user's quote style: only double quotes are recognized
                    // downstream (Chars.indexOfLastUnquoted / SqlUtil.isQuoteProtectedAlias handle '"'
                    // only), so a retained single quote or backtick would leave the dot to mis-split
                    // into a spurious table.column reference and fail to resolve at compile time.
                    final CharSequence unquotedColName = unquote(colNameTok);
                    final CharSequence colName;
                    if (Chars.indexOf(unquotedColName, '.') == -1) {
                        colName = GenericLexer.immutableOf(unquotedColName);
                    } else {
                        // A dotted name is re-wrapped in double quotes to keep its dots as content; an
                        // embedded double quote would break that quote parity (isQuoteProtectedAlias and
                        // Chars.indexOfLastUnquoted toggle on '"'), leaking a malformed name or, for a JSON
                        // COLUMNS key, silently matching nothing. Reject it cleanly instead.
                        if (Chars.indexOf(unquotedColName, '"') != -1) {
                            throw SqlException.$(lexer.lastTokenPosition(), "dotted UNNEST column name cannot contain a double quote");
                        }
                        final CharacterStoreEntry colNameEntry = characterStore.newEntry();
                        colNameEntry.put('"').put(unquotedColName).put('"');
                        colName = colNameEntry.toImmutable();
                    }
                    CharSequence typeName = tok(lexer, "column type");
                    int type = ColumnType.typeOf(typeName);
                    if (type == -1) {
                        throw SqlException
                                .$(lexer.lastTokenPosition(), "unknown type: ")
                                .put(typeName);
                    }
                    if (!isJsonUnnestSupportedType(type)) {
                        throw SqlException
                                .$(lexer.lastTokenPosition(),
                                        "unsupported type for JSON UNNEST: ")
                                .put(typeName);
                    }
                    colNames.add(colName);
                    colTypes.add(type);
                    tok = tok(lexer, "',' or ')'");
                    if (Chars.equals(tok, ')')) {
                        break;
                    }
                    if (!Chars.equals(tok, ',')) {
                        throw SqlException
                                .$(lexer.lastTokenPosition(),
                                        "',' or ')' expected");
                    }
                } while (true);
                unnestModel.getUnnestJsonColumnNames().add(colNames);
                unnestModel.getUnnestJsonColumnTypes().add(colTypes);
                tok = tok(lexer, "',' or ')'");
            } else {
                // array source - null marker
                unnestModel.getUnnestJsonColumnNames().add(null);
                unnestModel.getUnnestJsonColumnTypes().add(null);
            }
            if (Chars.equals(tok, ')')) {
                break;
            }
            if (!Chars.equals(tok, ',')) {
                throw SqlException.$(lexer.lastTokenPosition(), "',' or ')' expected");
            }
        } while (true);

        // optional WITH ORDINALITY
        CharSequence tok = optTok(lexer);
        if (tok != null && isWithKeyword(tok)) {
            tok = tok(lexer, "'ordinality'");
            if (!isOrdinalityKeyword(tok)) {
                throw SqlException.$(lexer.lastTokenPosition(), "'ordinality' expected");
            }
            unnestModel.setUnnestOrdinality(true);
            tok = optTok(lexer);
        }

        // optional AS alias
        if (tok != null && isAsKeyword(tok)) {
            tok = tok(lexer, "alias");
            unnestModel.setAlias(literal(lexer, tok));
            tok = optTok(lexer);
        } else if (tok != null && tableAliasStop.excludes(tok) && !Chars.equals(tok, '(')) {
            unnestModel.setAlias(literal(lexer, tok));
            tok = optTok(lexer);
        }

        // optional column aliases: (col1, col2, ...)
        int firstExcessAliasPos = -1;
        if (tok != null && Chars.equals(tok, '(')) {
            int maxAliases = unnestModel.getUnnestOutputColumnCount()
                    + (unnestModel.isUnnestOrdinality() ? 1 : 0);
            do {
                tok = tok(lexer, "column alias");
                int aliasPos = lexer.lastTokenPosition();
                assertNameIsQuotedOrNotAKeyword(tok, aliasPos);
                // A dotted alias keeps its dots as content (see the COLUMNS field-name note above):
                // normalize any quote style to the protective double-quote form so downstream lookups
                // treat the dots as content instead of a table.column separator.
                final CharSequence unquotedAlias = unquote(tok);
                final CharSequence aliasName;
                if (Chars.indexOf(unquotedAlias, '.') == -1) {
                    aliasName = GenericLexer.immutableOf(unquotedAlias);
                } else {
                    // see the COLUMNS field-name note: an embedded double quote breaks the protective
                    // re-wrap, so reject a dotted alias that carries one rather than leak a malformed name.
                    if (Chars.indexOf(unquotedAlias, '"') != -1) {
                        throw SqlException.$(aliasPos, "dotted UNNEST column alias cannot contain a double quote");
                    }
                    final CharacterStoreEntry aliasEntry = characterStore.newEntry();
                    aliasEntry.put('"').put(unquotedAlias).put('"');
                    aliasName = aliasEntry.toImmutable();
                }
                unnestModel.getUnnestColumnAliases().add(aliasName);
                if (firstExcessAliasPos == -1
                        && unnestModel.getUnnestColumnAliases().size() > maxAliases) {
                    firstExcessAliasPos = aliasPos;
                }
                tok = tok(lexer, "',' or ')'");
                if (Chars.equals(tok, ')')) {
                    break;
                }
                if (!Chars.equals(tok, ',')) {
                    throw SqlException.$(lexer.lastTokenPosition(), "',' or ')' expected");
                }
            } while (true);
        } else if (tok != null) {
            lexer.unparseLast();
        }

        if (firstExcessAliasPos != -1) {
            throw SqlException.$(
                    firstExcessAliasPos,
                    "too many column aliases for UNNEST"
            );
        }

        return unnestModel;
    }

    private ExecutionModel parseUpdate(
            GenericLexer lexer,
            SqlParserCallback sqlParserCallback,
            @Nullable LowerCaseCharSequenceObjHashMap<ExpressionNode> decls
    ) throws SqlException {
        lexer.unparseLast();
        final IQueryModel model = parseDmlUpdate(lexer, sqlParserCallback, decls);
        final CharSequence tok = optTok(lexer);
        if (tok == null || Chars.equals(tok, ';')) {
            return model;
        }
        throw errUnexpected(lexer, tok);
    }

    private void parseUpdateClause(
            GenericLexer lexer,
            IQueryModel updateQueryModel,
            IQueryModel fromModel,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        CharSequence tok = tok(lexer, "table name or alias");
        tok = sansPublicSchema(tok, lexer);
        assertNameIsQuotedOrNotAKeyword(tok, lexer.lastTokenPosition());
        CharSequence tableName = GenericLexer.immutableOf(unquote(tok));
        ExpressionNode tableNameExpr = ExpressionNode.FACTORY.newInstance().of(ExpressionNode.LITERAL, tableName, 0, 0);
        updateQueryModel.setTableNameExpr(tableNameExpr);
        fromModel.setTableNameExpr(tableNameExpr);

        tok = tok(lexer, "AS, SET or table alias expected");
        if (isAsKeyword(tok)) {
            tok = tok(lexer, "table alias expected");
            if (isSetKeyword(tok)) {
                throw SqlException.$(lexer.lastTokenPosition(), "table alias expected");
            }
        }

        if (!isAsKeyword(tok) && !isSetKeyword(tok)) {
            // This is table alias
            CharSequence tableAlias = GenericLexer.immutableOf(tok);
            assertNameIsQuotedOrNotAKeyword(tok, lexer.lastTokenPosition());
            ExpressionNode tableAliasExpr = ExpressionNode.FACTORY.newInstance().of(ExpressionNode.LITERAL, tableAlias, 0, 0);
            updateQueryModel.setAlias(tableAliasExpr);
            tok = tok(lexer, "SET expected");
        }

        if (!isSetKeyword(tok)) {
            throw SqlException.$(lexer.lastTokenPosition(), "SET expected");
        }

        while (true) {
            // Column
            tok = tok(lexer, "column name");
            CharSequence col = GenericLexer.immutableOf(unquote(tok));
            int colPosition = lexer.lastTokenPosition();

            expectTok(lexer, "=");

            // Value expression
            ExpressionNode expr = expr(lexer, (IQueryModel) null, sqlParserCallback);
            ExpressionNode setColumnExpression = expressionNodePool.next().of(ExpressionNode.LITERAL, col, 0, colPosition);
            updateQueryModel.getUpdateExpressions().add(setColumnExpression);

            QueryColumn valueColumn = queryColumnPool.next().of(col, expr);
            fromModel.addBottomUpColumn(colPosition, valueColumn, false, "in SET clause");

            tok = optTok(lexer);
            if (tok == null) {
                break;
            }

            if (tok.length() != 1 || tok.charAt(0) != ',') {
                lexer.unparseLast();
                break;
            }
        }
    }

    /**
     * Parses a {@code (a, b, c)} value list into a {@link ExpressionNode#VALUE_LIST} marker.
     * <p>
     * Elements are parsed one at a time: the expression parser stops at a comma that is not inside
     * brackets, and the opening bracket is consumed here rather than by it, so each element ends at
     * its own separator. Elements are stored in reverse source order, the convention every
     * multi-argument node uses, which lets {@link #spliceValueLists} copy them straight across.
     */
    private ExpressionNode parseValueList(
            GenericLexer lexer,
            IQueryModel model,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        expectTok(lexer, '(');
        // Taken after the bracket is read, so that a misused list is reported at the bracket
        // rather than at the whitespace in front of it - getPosition() before the read is the
        // raw offset the last token left behind, which is wherever `:=` ended.
        final int listPos = lexer.lastTokenPosition();
        // Members are appended in source order and reversed at the end, so the list is built in
        // place. A shared scratch list could not be used here: an element may hold a subquery
        // carrying its own DECLARE, which re-enters this method while this list is still open.
        final ExpressionNode list = expressionNodePool.next().of(ExpressionNode.VALUE_LIST, "()", 0, listPos);
        boolean isFirstElement = true;
        while (true) {
            // A bracketed element that holds its own separator is a nested list, and refusing it is
            // the point: the expression parser reads `('b','c')` as a parenthesised scalar and
            // evaluates it to its last member, so `('a', ('b','c'))` would quietly become
            // `('a','c')`. Discarding members without saying so is what a declared list exists to
            // stop doing, and the variable spelling of the same mistake - `@b := (@a, 'z')` - is
            // already refused. The same lookahead that decided this was a list decides it for the
            // element, so the two agree by construction. `(1+2)` has no separator and stays a
            // parenthesised scalar, as it does anywhere else.
            //
            // Where the element starts differs between the first member and the rest: nothing is
            // unparsed after the opening bracket, so getPosition() is the read offset there, while
            // every later member has had its first token read and pushed back, which leaves
            // getPosition() past it and lastTokenPosition() on it.
            final CharSequence content = lexer.getContent();
            final int elementStart = isFirstElement
                    ? nextTokenPosition(content, lexer.getPosition())
                    : lexer.lastTokenPosition();
            if (isValueListAhead(content, elementStart)) {
                throw SqlException.$(elementStart, "nested lists are not supported, list members have to be values");
            }
            isFirstElement = false;
            // expr() returns the last operand the element's parse builds and leaves any other on
            // the tree builder's stack. Such an operand is one nothing in the element consumed: the
            // sub-query in `$1 (SELECT 1)`, or the `1` in `1 = (2, 3)`, where `=` takes both
            // members of the bracketed pair. Dropping it would change the list without a word.
            // The operand left over can be the marker a searched CASE takes as its first operand,
            // when a bracketed pair in a branch supplies the CASE one operand too many. The marker
            // has no text and no position, so the error points at the member instead.
            final int operandCountLo = expressionTreeBuilder.size();
            final ExpressionNode element = expr(lexer, model, sqlParserCallback, model.getDecls(), null);
            if (expressionTreeBuilder.size() > operandCountLo) {
                final ExpressionNode dangling = expressionTreeBuilder.poll();
                throw SqlException.$(dangling.position > -1 ? dangling.position : elementStart, "dangling expression");
            }
            if (element == null) {
                throw SqlException.$(lexer.lastTokenPosition(), "value expected in list");
            }
            if (model.getDecls().size() == 0) {
                // expr() leaves the member unchecked while the block declares nothing, which holds
                // for a list in the block's first declaration. The visitor checks it as a later
                // declaration's member is checked; with nothing declared it replaces nothing.
                recursiveReplace(element, rewriteDeclaredVariablesInExpressionVisitor.ofFirstDeclaration(model.getDecls(), null, content));
            }
            list.args.add(element);
            // The list's own closing bracket has to be read through the local-brace helper: while a
            // view body is being expanded the parser is in subquery mode, where the plain token
            // read reports ')' as end of input because it belongs to the enclosing subquery. That
            // makes the difference between a list in a view and the same list typed as a query.
            final CharSequence sep = tokIncludingLocalBrace(lexer, "',' or ')'");
            if (Chars.equals(sep, ')')) {
                break;
            }
            if (!Chars.equals(sep, ',')) {
                throw SqlException.position(lexer.lastTokenPosition()).put("',' or ')' expected in list, but was '").put(sep).put('\'');
            }
            // A trailing comma closes the list, which is the only way to write a list of one:
            // `('a')` is indistinguishable from a parenthesised scalar, and reads as one. IN accepts
            // either, but an audited parameter renders a list as a JSON array and a scalar as a
            // value, so a report needs a way to keep the shape stable across a one-member read.
            final CharSequence next = tokIncludingLocalBrace(lexer, "value or ')'");
            if (Chars.equals(next, ')')) {
                break;
            }
            lexer.unparseLast();
        }
        // Reverse in place to the order every multi-argument node uses, which lets spliceIn copy
        // the members straight across. paramCount stays 0 - see ExpressionNode.VALUE_LIST.
        for (int i = 0, j = list.args.size() - 1; i < j; i++, j--) {
            final ExpressionNode swap = list.args.getQuick(i);
            list.args.setQuick(i, list.args.getQuick(j));
            list.args.setQuick(j, swap);
        }
        return list;
    }

    @NotNull
    private ExecutionModel parseWith(
            GenericLexer lexer,
            SqlExecutionContext executionContext,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        // The WAL applies an UPDATE by parsing its text again, without the client's variables,
        // and an INSERT of the rows VALUES lists reads no query, so neither statement, nor its
        // CTEs, reads them, see parse0(). The scan for them runs only when there are variables
        // to skip, from just past WITH, the token the lexer read last.
        final LowerCaseCharSequenceObjHashMap<ExpressionNode> decls =
                hasQueryVariables(lexer, executionContext)
                        && !isIgnoringVariablesAfterWith(lexer.getContent(), lexer.lastTokenPosition() + "with".length())
                        ? parseQueryVariables(lexer, executionContext, sqlParserCallback)
                        : null;
        parseWithClauses(lexer, topLevelWithModel, sqlParserCallback, decls);
        CharSequence tok = tok(lexer, "'select', 'update' or name expected");
        if (isSelectKeyword(tok)) {
            return parseSelect(lexer, sqlParserCallback, decls);
        }

        if (isUpdateKeyword(tok)) {
            return parseUpdate(lexer, sqlParserCallback, decls);
        }

        if (isInsertKeyword(tok)) {
            return parseInsert(lexer, sqlParserCallback, decls, null);
        }

        throw SqlException.$(lexer.lastTokenPosition(), "'select' | 'update' | 'insert' expected");
    }

    /**
     * Returns the model a reference to a CTE reads the CTE through: the model the definition
     * parsed if no other reference has taken it, and otherwise one this parses from the CTE's
     * text.
     * <p>
     * A later reference parses the text with the declarations the definition parsed with, not
     * with the ones in scope at the reference, so every reference reads the variables, and the
     * views' overridable variables, as the model the first one took does.
     * <p>
     * A later reference also parses the text from the {@link #digit} the definition's parse began
     * with, so it names the CTE's unaliased constants as the definition did, and the digit it
     * found comes back when that parse returns, because taking a model moves no digit. Every
     * reference thus reads the same names and leaves the digit where it was. A text that holds a
     * reference then names its own columns the same on every parse, whether the reference takes
     * the model there or parses the CTE again: the body of another CTE that a later reference
     * parses again, or a declared sub-query that a later read copies, see
     * {@link #parseDeclaredQuery}.
     * <p>
     * A copy parses a copy of every CTE its text reads, because the definition's parse of that
     * text took their models. So CTEs that read the one before them twice double the copies with
     * every level: 120 at six levels, over 2,000 at ten and over two million at twenty, each with
     * query models, expression nodes and query columns of its own in pools that never shrink while
     * the compiler lives, and with the aliases of its columns in the compiler's character store,
     * which does not shrink either. Every copy first checks the statement's parse budget, see
     * {@link #checkParseBudget}, at the reference that would make it, which names the CTE.
     *
     * @param referencePosition where the reference sits in the text {@code lexer} reads
     */
    private IQueryModel parseWith(
            GenericLexer lexer,
            WithClauseModel wcm,
            SqlParserCallback sqlParserCallback,
            int referencePosition
    ) throws SqlException {
        IQueryModel m = wcm.popModel();
        if (m != null) {
            if (wcm.isViewReadOverridden()) {
                flagViewReads();
            }
            // The definition parsed before whatever this reference sits in began, so its reads
            // are counted here, as the reads of the copy a later reference parses are.
            final int index = viewAuditWithModels.indexOf(m);
            if (index > -1) {
                viewAuditTrace.addAll(viewAuditTrace, viewAuditWithReads.getQuick(2 * index), viewAuditWithReads.getQuick(2 * index + 1));
            }
            return m;
        }

        checkParseBudget(referencePosition);
        // parseWithClauses() records every definition
        final int withIndex = withModels.indexOf(wcm);
        // Ahead of the try, so that the finally pops the frame this pushes and no other.
        lexer.stash();
        final int readDigit = digit;
        digit = withDigits.getQuick(withIndex);
        try {
            lexer.goToPosition(wcm.getPosition());
            // The definition parsed once already, so its syntax holds, but the parse can still
            // throw: a declared sub-query in it can pass MAX_DECLARED_QUERY_COPIES, and a copy
            // of anything it reads the statement's parse budget.
            m = parseAsSubQueryAndExpectClosingBrace(lexer, wcm.getWithClauses(), false, sqlParserCallback, withDecls.getQuick(withIndex));
        } finally {
            digit = readDigit;
            // The statement's lexer outlives the statement, and neither GenericLexer.of() nor the
            // compiler's clear() drops what stash() pushed. So a parse that throws pops its frame
            // here, as one that returns does.
            lexer.unstash();
        }
        return m;
    }

    private void parseWithClauses(
            GenericLexer lexer,
            LowerCaseCharSequenceObjHashMap<WithClauseModel> model,
            SqlParserCallback sqlParserCallback,
            @Nullable LowerCaseCharSequenceObjHashMap<ExpressionNode> decls
    ) throws SqlException {
        // Every CTE this WITH defines sits in withModels at this index or later; a CTE that model
        // inherits from an enclosing query sits before it. This WITH can reuse the name of an
        // inherited CTE, and shadows that CTE in the rest of the query, but it cannot define the
        // same name twice.
        final int firstWithModel = withModels.size();
        do {
            ExpressionNode name = expectLiteral(lexer);
            if (name.token.isEmpty()) {
                throw SqlException.$(name.position, "empty common table expression name");
            }

            final WithClauseModel boundCte = model.get(name.token);
            if (boundCte != null && withModels.indexOf(boundCte) >= firstWithModel) {
                throw SqlException.$(name.position, "duplicate name");
            }

            expectTok(lexer, "as");
            expectTok(lexer, '(');
            int lo = lexer.lastTokenPosition();
            WithClauseModel wcm = withClauseModelPool.next();
            final int definitionDigit = digit;
            final int firstViewAuditRead = viewAuditTrace.size();
            final int enclosingDeferredViewReadFrameLo = deferredViewReadFrameLo;
            final boolean isEnclosingDeferredViewReadOverridden = isDeferredViewReadOverridden;
            final IQueryModel definitionModel;
            final boolean isDefinitionViewReadOverridden;
            deferredViewReadFrameLo = viewReadOverrides.size();
            isDeferredViewReadOverridden = false;
            try {
                definitionModel = parseAsSubQueryAndExpectClosingBrace(lexer, model, false, sqlParserCallback, decls);
                isDefinitionViewReadOverridden = isDeferredViewReadOverridden;
            } finally {
                deferredViewReadFrameLo = enclosingDeferredViewReadFrameLo;
                isDeferredViewReadOverridden = isEnclosingDeferredViewReadOverridden;
            }
            if (viewAuditTrace.size() > firstViewAuditRead) {
                // for the reference that takes this model, see parseWith()
                viewAuditWithModels.add(definitionModel);
                viewAuditWithReads.add(firstViewAuditRead);
                viewAuditWithReads.add(viewAuditTrace.size());
            }
            // The definition's parse saw these CTEs. The rest of this WITH can change the CTE a
            // name binds to, so every later parse of the body reads a copy.
            LowerCaseCharSequenceObjHashMap<WithClauseModel> visibleCtes = null;
            if (model.size() > 0) {
                visibleCtes = withClausesCopyPool.next();
                visibleCtes.putAll(model);
            }
            wcm.of(lo + 1, visibleCtes, definitionModel, isDefinitionViewReadOverridden);
            // For every later reference, see parseWith(). The declarations stay as the definition's
            // parse saw them: they belong to the query that holds this WITH, whose DECLARE block
            // comes ahead of the WITH. A statement's top-level WITH has only the variables a client
            // declared for the statement outside its text, if any, see parseQueryVariables().
            withDecls.add(decls);
            withDigits.add(definitionDigit);
            withModels.add(wcm);
            model.put(name.token, wcm);

            CharSequence tok = optTok(lexer);
            if (tok == null || !Chars.equals(tok, ',')) {
                lexer.unparseLast();
                break;
            }
        } while (true);
    }

    private CharSequence parseWithOffset(GenericLexer lexer, IQueryModel model, SqlParserCallback sqlParserCallback) throws SqlException {
        CharSequence tok;
        expectOffset(lexer);
        ExpressionNode offsetExpr = expectExpr(lexer, sqlParserCallback, model.getDecls());
        // Normalize explicit zero offsets ('00:00', '+00:00', '-00:00') to the canonical
        // ZERO_OFFSET singleton so that identity checks against ZERO_OFFSET work consistently in the optimizer.
        model.setSampleByOffset(isZeroOffsetToken(offsetExpr.token) ? ZERO_OFFSET : offsetExpr);
        tok = optTok(lexer);
        return tok;
    }

    /**
     * Gives an expression that reads declared variables a model of its own for each sub-query their
     * values hold: the first read of a sub-query takes the model its declaration parsed, and every
     * later read parses a copy (see {@link #parseDeclaredQuery}), which this registers as an
     * expression model of {@code model}, as the expression parser registers a sub-query written in
     * place.
     * <p>
     * An expression without a model sits in a clause that has no place for a sub-query. The
     * expression parser refuses a sub-query written in such a clause, and this refuses a declared
     * one on every read, the first included, which would otherwise hand the clause a sub-query it
     * cannot run.
     */
    private ExpressionNode readDeclaredQueries(
            ExpressionNode node,
            @Nullable IQueryModel model,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        if (node == null) {
            return null;
        }
        if (node.type == ExpressionNode.QUERY) {
            if (!declaredQueries.contains(node)) {
                // written in place
                return node;
            }
            if (model == null) {
                throw SqlException.$(node.position, "query is not allowed here");
            }
            if (!takenDeclaredQueries.contains(node)) {
                takenDeclaredQueries.add(node);
                return node;
            }
            final ExpressionNode copy = expressionNodePool.next().of(ExpressionNode.QUERY, null, 0, node.position);
            copy.queryModel = parseDeclaredQuery(node, sqlParserCallback);
            model.addExpressionModel(copy);
            return copy;
        }
        node.lhs = readDeclaredQueries(node.lhs, model, sqlParserCallback);
        node.rhs = readDeclaredQueries(node.rhs, model, sqlParserCallback);
        for (int i = 0, n = node.args.size(); i < n; i++) {
            node.args.setQuick(i, readDeclaredQueries(node.args.getQuick(i), model, sqlParserCallback));
        }
        // recursiveReplace() substitutes variables inside window clauses too, so reads sit there as
        // well. Uncounted, a window read shared the declaration's model, and a FROM read that took
        // the model left the window's sub-query without one. The writes below reach no other read:
        // a read of a variable whose value holds a window has a copy of that window of its own
        // (ExpressionNode.deepCloneSharingQueries()).
        final WindowExpression wc = node.windowExpression;
        if (wc != null) {
            final ObjList<ExpressionNode> partitionBy = wc.getPartitionBy();
            for (int i = 0, n = partitionBy.size(); i < n; i++) {
                partitionBy.setQuick(i, readDeclaredQueries(partitionBy.getQuick(i), model, sqlParserCallback));
            }
            final ObjList<ExpressionNode> orderBy = wc.getOrderBy();
            for (int i = 0, n = orderBy.size(); i < n; i++) {
                orderBy.setQuick(i, readDeclaredQueries(orderBy.getQuick(i), model, sqlParserCallback));
            }
            final ExpressionNode loExpr = wc.getRowsLoExpr();
            if (loExpr != null) {
                wc.setRowsLoExpr(readDeclaredQueries(loExpr, model, sqlParserCallback), wc.getRowsLoExprPos());
            }
            final ExpressionNode hiExpr = wc.getRowsHiExpr();
            if (hiExpr != null) {
                wc.setRowsHiExpr(readDeclaredQueries(hiExpr, model, sqlParserCallback), wc.getRowsHiExprPos());
            }
        }
        return node;
    }

    /**
     * Hands a {@code PIVOT ... FOR ... IN (SELECT ...)} sub-query the audits of the audited views
     * its own plan reads.
     * <p>
     * The optimiser generates that plan and opens its cursor while the statement compiles, because
     * the rows it returns name the columns the PIVOT produces. A statement that is prepared and
     * never executed, or one that fails later in its compile, has read those views by then, and
     * the statement's own plan, which carries every audit of the statement, never opens a cursor
     * to record them. So the model the sub-query's plan is generated from carries the audits of
     * what that plan reads.
     * <p>
     * Those are the reads {@link #viewAuditTrace} gained while the sub-query parsed, less the ones
     * an audited view shadows. A sub-query that reads no audited view gets none: it does not take
     * the audits of the statement around it, or a statement that is only prepared would record
     * reads it never made. The statement keeps every audit it had, these included: the names of
     * the columns its plan returns are rows the sub-query read.
     * <p>
     * A sub-query in the body of an audited view is also a read of that view, whose audit does not
     * exist until its body is parsed, see {@link #recordViewAuditOnPivotSubQueries}.
     */
    private void recordPivotSubQueryViewAudits(@Nullable IQueryModel subQueryModel, int firstViewAuditRead) {
        if (subQueryModel == null) {
            return;
        }
        final ObjList<ViewAuditModel> viewAudits = subQueryModel.getViewAudits();
        for (int i = firstViewAuditRead, n = viewAuditTrace.size(); i < n; i++) {
            final ViewAuditModel viewAudit = viewAuditTrace.getQuick(i);
            // The trace holds a read twice when the sub-query both defines a CTE and reads it.
            if (recordedViewAudits.contains(viewAudit) && !viewAudits.contains(viewAudit)) {
                viewAudits.add(viewAudit);
            }
        }
        if (auditedViewDepth > 0) {
            pivotSubQueryModelsInAuditedView.add(subQueryModel);
        }
    }

    // The text of the statement counts towards its parse budget once, whichever of the methods
    // that start a parse comes to it, see checkParseBudget().
    private void recordStatementTextLength(GenericLexer lexer) {
        final CharSequence text = lexer.getContent();
        if (text != null && text.length() > statementTextLength) {
            statementTextLength = text.length();
        }
    }

    /**
     * Snapshots what an audited view was read with, at one reference site.
     * <p>
     * Only the view's own AUDITED variables are recorded, read off the view's model rather than the
     * caller's, so a caller cannot add, drop or rename an audited parameter by declaring one of
     * its own.
     */
    private void recordViewAudit(TableToken viewToken, IQueryModel viewModel) {
        final ViewAuditModel viewAudit = viewAuditModelPool.next();
        viewAudit.of(viewToken.getTableName(), viewToken.getTableId());
        final LowerCaseCharSequenceHashSet auditedDecls = viewModel.getAuditedDecls();
        final LowerCaseCharSequenceHashSet overridableDecls = viewModel.getOverridableDecls();
        final LowerCaseCharSequenceObjHashMap<ExpressionNode> decls = viewModel.getDecls();
        for (int i = 0, n = auditedDecls.getKeyCount(); i < n; i++) {
            final CharSequence name = auditedDecls.getKey(i);
            if (name == null) {
                continue;
            }
            if (overridableDecls.contains(name)) {
                viewAudit.addOverridableParamName(name);
            }
            final ExpressionNode decl = decls.get(name);
            if (decl != null) {
                // decls hold the whole `@name := value` assignment; the value is its right side.
                // Every reference to the variable reads a copy of it
                // (RewriteDeclaredVariablesInExpressionVisitor), so the optimiser rewrites the
                // copy rather than this node. The copy shares only the value's sub-query nodes,
                // which do not keep their model as declared, see ViewAuditModel.
                viewAudit.addParam(name, decl.rhs);
            }
        }
        viewAudit.sortParams();
        recordedViewAudits.add(viewAudit);
        viewAuditTrace.add(viewAudit);
    }

    /**
     * Adds the audit of the audited view whose body the parser has just expanded, the last one
     * recorded, to the PIVOT IN sub-queries parsed inside that body.
     * <p>
     * The principal asked for the view, and the rows such a sub-query reads while the statement
     * compiles are part of how the view is built: they name the columns the view returns. So the
     * sub-query's plan records the view, with the parameters the view audits, as the statement's
     * plan does when it runs. Every audited view around the sub-query adds its own audit this way.
     * <p>
     * The outermost one then drops, from each sub-query, the reads it shadows, which are the ones
     * {@link #shadowCoveredViewAudits} has just dropped from the statement. Its own row covers
     * them in the sub-query's plan as it does in the statement's.
     *
     * @param firstInnerPivotSubQuery the index of the first sub-query parsed inside the view
     */
    private void recordViewAuditOnPivotSubQueries(int firstInnerPivotSubQuery, boolean isOutermost) {
        final ViewAuditModel viewAudit = recordedViewAudits.getLast();
        for (int i = firstInnerPivotSubQuery, n = pivotSubQueryModelsInAuditedView.size(); i < n; i++) {
            final ObjList<ViewAuditModel> viewAudits = pivotSubQueryModelsInAuditedView.getQuick(i).getViewAudits();
            viewAudits.add(viewAudit);
            if (isOutermost) {
                int kept = 0;
                for (int j = 0, m = viewAudits.size(); j < m; j++) {
                    final ViewAuditModel innerViewAudit = viewAudits.getQuick(j);
                    if (recordedViewAudits.contains(innerViewAudit)) {
                        viewAudits.setQuick(kept++, innerViewAudit);
                    }
                }
                viewAudits.setPos(kept);
            }
        }
        if (isOutermost) {
            pivotSubQueryModelsInAuditedView.clear();
        }
    }

    // A sub-query of a window WHEN policy reads only the view the policy is set on. Nothing records what
    // else it reads, so DROP, RENAME or a column change on any other table, view or table function's
    // source would go through, and every read of the view would then fail compiling the stored policy.
    // A SQL view would also close a cycle: its reads would expand the policy, which expands the SQL
    // view again.
    private void rejectExpiryPredicateForeignRead(ExpressionNode tableNameExpr) throws SqlException {
        if (tableNameExpr.type == ExpressionNode.LITERAL
                && expiryPredicateTarget != null
                && expiryPredicateTarget.equals(cairoEngine.getTableTokenIfExists(expiryLookupName(tableNameExpr.token)))) {
            return;
        }
        throw expiryPredicateForeignRead(tableNameExpr.position);
    }

    // Join ON-clause sub-queries are unsupported and rejected during expression parsing, but
    // declared variables are literals at parse time and only expand to their definition later, in
    // rewriteKnownStatements. A variable bound to a sub-query (e.g. "@q := (SELECT ...)" used as
    // "ON x IN @q") would therefore slip past the parse-time block and compile to surprising
    // cross-join semantics. parseJoin now expands declared variables before dispatching the ON
    // clause, then uses this visitor to walk the rewritten criteria and reject any sub-query node;
    // the shorthand column branches reject expanded QUERY nodes directly. So a declared sub-query
    // errors the same as the literal one at every nesting depth and in every ON-clause position --
    // criteria, single-column shorthand, and multi-column lists alike.
    private void rejectJoinSubQuery(ExpressionNode node) throws SqlException {
        if (node.type == ExpressionNode.QUERY) {
            throw SqlException.$(node.position, "query is not allowed here");
        }
    }

    private void rewriteCase(ExpressionNode node) {
        if (node.type == ExpressionNode.FUNCTION && isCaseKeyword(node.token)) {
            tempExprNodes.clear();
            ExpressionNode literal = null;
            ExpressionNode elseExpr;
            boolean convertToSwitch = true;
            final int paramCount = node.paramCount;

            final int lim;
            if ((paramCount & 1) == 0) {
                elseExpr = node.args.getQuick(0);
                lim = 0;
            } else {
                elseExpr = null;
                lim = -1;
            }

            // args are in inverted order, hence last list item is the first arg
            ExpressionNode first = node.args.getQuick(paramCount - 1);
            if (first.token != null) {
                // simple case of 'case' :) e.g.
                // case x
                //   when 1 then 'A'
                //   ...
                node.token = "switch";
                return;
            }
            int thenRemainder = elseExpr == null ? 0 : 1;
            for (int i = paramCount - 2; i > lim; i--) {
                if ((i & 1) == thenRemainder) {
                    // this is "then" clause, copy it as is
                    tempExprNodes.add(node.args.getQuick(i));
                    continue;
                }
                ExpressionNode where = node.args.getQuick(i);
                if (where.type == ExpressionNode.OPERATION && where.token.charAt(0) == '=') {
                    ExpressionNode thisConstant;
                    ExpressionNode thisLiteral;
                    if (where.lhs.type == ExpressionNode.CONSTANT && where.rhs.type == ExpressionNode.LITERAL) {
                        thisConstant = where.lhs;
                        thisLiteral = where.rhs;
                    } else if (where.lhs.type == ExpressionNode.LITERAL && where.rhs.type == ExpressionNode.CONSTANT) {
                        thisConstant = where.rhs;
                        thisLiteral = where.lhs;
                    } else {
                        convertToSwitch = false;
                        // not supported
                        break;
                    }

                    if (literal == null) {
                        literal = thisLiteral;
                        tempExprNodes.add(thisConstant);
                    } else if (Chars.equals(literal.token, thisLiteral.token)) {
                        tempExprNodes.add(thisConstant);
                    } else {
                        convertToSwitch = false;
                        // not supported
                        break;
                    }
                } else {
                    convertToSwitch = false;
                    // not supported
                    break;
                }
            }

            if (convertToSwitch) {
                int n = tempExprNodes.size();
                node.token = "switch";
                node.args.clear();
                // else expression may not have been provided,
                // in which case it needs to be synthesized
                if (elseExpr == null) {
                    elseExpr = SqlUtil.nextConstant(expressionNodePool, "null", node.position);
                }
                node.args.add(elseExpr);
                for (int i = n - 1; i > -1; i--) {
                    node.args.add(tempExprNodes.getQuick(i));
                }
                node.args.add(literal);
                node.paramCount = n + 2;
            } else {
                // remove the 'null' marker arg
                node.args.remove(paramCount - 1);
                node.paramCount = paramCount - 1;

                // 2 args 'case', e.g. case when x>0 then 1
                if (node.paramCount < 3) {
                    node.rhs = node.args.get(0);
                    node.lhs = node.args.get(1);
                    node.args.clear();
                }
            }
        }
    }

    private void rewriteConcat(ExpressionNode node) {
        if (node.type == ExpressionNode.OPERATION && isConcatOperator(node.token)) {
            node.type = ExpressionNode.FUNCTION;
            node.token = CONCAT_FUNC_NAME;
            addConcatArgs(node.args, node.rhs);
            addConcatArgs(node.args, node.lhs);
            node.paramCount = node.args.size();
            if (node.paramCount > 2) {
                node.rhs = null;
                node.lhs = null;
            } else {
                // Both operands of '||' contribute at least one argument, so paramCount is 2 here.
                // Move the folded arguments back into rhs/lhs, which is where the rest of the
                // compiler looks for them below three, and drop the now stale args list. Without
                // this, folding a single-argument CONCAT would leave rhs pointing at the nested
                // call while args held the flattened pair.
                node.rhs = node.args.getQuick(0);
                node.lhs = node.args.getQuick(1);
                node.args.clear();
            }
        }
    }

    /**
     * Rewrites count(*) expressions to count().
     *
     * @param node expression node, provided by tree walking algo
     */
    private void rewriteCount(ExpressionNode node) {
        if (node.type == ExpressionNode.FUNCTION && isCountKeyword(node.token)) {
            if (node.paramCount == 1) {
                // special case, typically something like
                // case value else expression end
                // this can be simplified to "expression" only

                ExpressionNode that = node.rhs;
                if (Chars.equalsNc(that.token, '*')) {
                    if (that.rhs == null && node.lhs == null) {
                        that.paramCount = 0;
                        node.rhs = null;
                        node.paramCount = 0;
                    }
                }
            }
        }
    }

    private void rewriteCountAndWindowExpressions(ExpressionNode node) throws SqlException {
        if (node.windowExpression != null) {
            rewriteWindowExpression(node.windowExpression);
        }
        rewriteCount(node);
    }

    private ExpressionNode rewriteDeclaredVariables(
            ExpressionNode expr,
            @Nullable LowerCaseCharSequenceObjHashMap<ExpressionNode> decls,
            @Nullable CharSequence exprTargetVariableName
    ) throws SqlException {
        if (decls == null || decls.size() == 0) { // short circuit null case
            return expr;
        }
        final ExpressionNode rewritten = recursiveReplace(
                expr,
                rewriteDeclaredVariablesInExpressionVisitor.of(decls, exprTargetVariableName)
        );
        // A scalar declaration's own right-hand side may be a bare list: that is how one declared
        // variable aliases another, `@b := @a`. parseValueList() builds a declared list itself and
        // parses its members strictly. Everywhere else a list only means something to IN, so
        // validate there.
        final boolean isStrict = exprTargetVariableName == null;
        spliceValueLists(rewritten, isStrict);
        if (isStrict) {
            // Nothing above the root will check it.
            rejectValueList(rewritten);
        }
        return rewritten;
    }

    /**
     * Rewrites the following:
     * <p>
     * select json_extract(json,path)::varchar -> select json_extract(json,path)
     * select json_extract(json,path)::double -> select json_extract(json,path,double)
     * select json_extract(json,path)::uuid -> select json_extract(json,path)::uuid
     * <p>
     * Notes:
     * - varchar cast is rewritten in a special way, e.g. removed
     * - subset of types is handled more efficiently in the 3-arg function
     * - the remaining type casts are not rewritten, e.g. left as is
     */
    private void rewriteJsonExtractCast(ExpressionNode node) {
        if (node.type == ExpressionNode.FUNCTION && isCastKeyword(node.token)) {
            if (node.lhs != null
                    && node.lhs.type == ExpressionNode.FUNCTION
                    && node.lhs.paramCount == 2
                    && node.lhs.token != null
                    && isJsonExtract(node.lhs.token)) {
                // rewrite cast such as
                // json_extract(json,path)::type -> json_extract(json,path,type)
                // the ::type is already rewritten as
                // cast(json_extract(json,path) as type)

                // we remove the outer cast and let json_extract() do the cast
                ExpressionNode jsonExtractNode = node.lhs;
                // check if the type is a valid symbol
                ExpressionNode typeNode = node.rhs;
                if (typeNode != null) {
                    int castType = ColumnType.typeOf(typeNode.token);
                    if (castType == ColumnType.VARCHAR) {
                        // redundant cast to varchar, just remove it
                        node.token = jsonExtractNode.token;
                        node.paramCount = jsonExtractNode.paramCount;
                        node.type = jsonExtractNode.type;
                        node.position = jsonExtractNode.position;
                        node.lhs = jsonExtractNode.lhs;
                        node.rhs = jsonExtractNode.rhs;
                        node.args.clear();
                    } else if (JsonExtractTypedFunctionFactory.isIntrusivelyOptimized(castType)) {
                        node.token = jsonExtractNode.token;
                        node.paramCount = 3;
                        node.type = jsonExtractNode.type;
                        node.position = jsonExtractNode.position;
                        node.lhs = null;
                        node.rhs = null;
                        node.args.clear();

                        // args are added in reverse order

                        // type integer
                        CharacterStoreEntry characterStoreEntry = characterStore.newEntry();
                        characterStoreEntry.put(castType);
                        node.args.add(
                                expressionNodePool.next().of(
                                        ExpressionNode.CONSTANT,
                                        characterStoreEntry.toImmutable(),
                                        typeNode.precedence,
                                        typeNode.position
                                )
                        );
                        node.args.add(jsonExtractNode.rhs);
                        node.args.add(jsonExtractNode.lhs);
                    }
                }
            }
        }
    }

    private ExpressionNode rewriteKnownStatements(
            ExpressionNode parent,
            @Nullable LowerCaseCharSequenceObjHashMap<ExpressionNode> decls,
            @Nullable CharSequence exprTargetVariableName
    ) throws SqlException {
        traversalAlgo.traverse(parent, rewriteCountAndWindowExpressionsRef);
        traversalAlgo.traverse(parent, rewriteCaseRef);
        traversalAlgo.traverse(parent, rewriteConcatRef);
        traversalAlgo.traverse(parent, rewritePgCastRef);
        traversalAlgo.traverse(parent, rewriteJsonExtractCastRef);
        traversalAlgo.traverse(parent, rewritePgNumericRef);
        return rewriteDeclaredVariables(parent, decls, exprTargetVariableName);
    }

    private void rewritePgCast(ExpressionNode node) throws SqlException {
        if (node.type == ExpressionNode.OPERATION && isColonColon(node.token)) {
            // The right-hand side names a type, and everything downstream reads it by its token,
            // which a sub-query does not have.
            if (node.rhs.type == ExpressionNode.QUERY) {
                throw SqlException.$(node.rhs.position, "query is not allowed here");
            }
            node.token = "cast";
            node.type = ExpressionNode.FUNCTION;
            node.rhs.type = ExpressionNode.CONSTANT;
            // In PG x::float casts x to "double precision" type
            // also, we have to rewrite postgres types such as "float8" to our native "double" type
            // All of the above also applies to array types: "float8[]" -> "double[]"
            // or "double precision[][]" -> "double[][]"

            if (rewritePgCast0(node.rhs, "float", ColumnType.DOUBLE)) {
                return;
            }
            if (rewritePgCast0(node.rhs, "float8", ColumnType.DOUBLE)) {
                return;
            }
            if (rewritePgCast0(node.rhs, "float4", ColumnType.FLOAT)) {
                return;
            }
            if (rewritePgCast0(node.rhs, "int4", ColumnType.INT)) {
                return;
            }
            if (rewritePgCast0(node.rhs, "int8", ColumnType.LONG)) {
                return;
            }
            if (rewritePgCast0(node.rhs, "int2", ColumnType.SHORT)) {
                return;
            }
            rewritePgCast0(node.rhs, "double precision", ColumnType.DOUBLE);
        }
    }

    private boolean rewritePgCast0(ExpressionNode typeNode, String srcTypePrefix, short type) {
        CharSequence token = typeNode.token;
        if (!Chars.startsWithLowerCase(token, srcTypePrefix)) {
            return false;
        }

        int len = token.length();
        int prefixLen = srcTypePrefix.length();
        int rem = len - prefixLen;

        if (rem == 0) {
            // full match. e.g. replacing 'float8' with 'double'
            typeNode.token = ColumnType.nameOf(type);
            return true;
        }

        // src has a suffix. it could be an array suffix. consider 'float8[][]' -> 'double[][]'
        if (rem % 2 == 0) {
            // suffix must be even, since square brackets come in pairs
            int dims = rem / 2;
            String suffix = ColumnType.ARRAY_DIM_SUFFIX[dims];
            if (Chars.endsWith(token, suffix)) {
                typeNode.token = ColumnType.nameOf(ColumnType.encodeArrayType(type, dims));
                return true;
            }
        }
        return false;
    }

    /**
     * Rewrites the following:
     * <p>
     * select '123.456'::numeric::decimal(p, s) -> select '123.456'::decimal(p, s)
     */
    private void rewritePgNumeric(ExpressionNode node) {
        if (node.type != ExpressionNode.FUNCTION || !isCastKeyword(node.token)) {
            return;
        }

        ExpressionNode innerCastNode = node.lhs;
        if (innerCastNode == null || innerCastNode.type != ExpressionNode.FUNCTION || !isCastKeyword(innerCastNode.token)) {
            return;
        }

        ExpressionNode innerTypeNode = innerCastNode.rhs;
        if (innerTypeNode == null || innerTypeNode.type != ExpressionNode.CONSTANT || !isNumericKeyword(innerTypeNode.token)) {
            return;
        }

        ExpressionNode typeNode = node.rhs;
        if (typeNode == null || typeNode.type != ExpressionNode.CONSTANT || typeNode.token.length() < 7 || !startsWithDecimalKeyword(typeNode.token)) {
            return;
        }

        // At this point, we know that the expression is compatible with our rewrite.
        node.lhs = innerCastNode.lhs;
    }

    private void rewriteWindowExpression(WindowExpression windowExpression) throws SqlException {
        final ObjList<ExpressionNode> partitionBy = windowExpression.getPartitionBy();
        for (int i = 0, n = partitionBy.size(); i < n; i++) {
            rewriteWindowSubExpression(partitionBy.getQuick(i));
        }
        final ObjList<ExpressionNode> orderBy = windowExpression.getOrderBy();
        for (int i = 0, n = orderBy.size(); i < n; i++) {
            rewriteWindowSubExpression(orderBy.getQuick(i));
        }
        rewriteWindowSubExpression(windowExpression.getRowsLoExpr());
        rewriteWindowSubExpression(windowExpression.getRowsHiExpr());
    }

    private void rewriteWindowSubExpression(ExpressionNode node) throws SqlException {
        if (node == null) {
            return;
        }
        traversalAlgo.traverse(node, rewriteCountAndWindowExpressionsRef);
        traversalAlgo.traverse(node, rewriteCaseRef);
        traversalAlgo.traverse(node, rewriteConcatRef);
        traversalAlgo.traverse(node, rewritePgCastRef);
        traversalAlgo.traverse(node, rewriteJsonExtractCastRef);
        traversalAlgo.traverse(node, rewritePgNumericRef);
    }

    @NotNull
    private CharSequence sansPublicSchema(@NotNull CharSequence tok, GenericLexer lexer) throws SqlException {
        int lo = 0;
        int hi = tok.length();
        if (Chars.isQuoted(tok)) {
            lo = 1;
            hi--;
        }
        if (!isPublicKeyword(tok, lo, hi)) {
            return tok;
        }

        CharSequence savedTok = GenericLexer.immutableOf(tok);
        tok = optTok(lexer);
        if (tok == null) {
            return savedTok;
        }
        if (!Chars.equals(tok, '.')) {
            lexer.unparseLast();
            return savedTok;
        }

        tok = tok(lexer, "table name");
        return tok;
    }

    private CharSequence setModelAliasAndGetOptTok(GenericLexer lexer, IQueryModel joinModel) throws SqlException {
        CharSequence tok = optTok(lexer);
        if (tok != null && tableAliasStop.excludes(tok)) {
            if (isAsKeyword(tok)) {
                tok = tok(lexer, "alias");
            }
            if (tok.isEmpty() || isEmptyAlias(tok)) {
                throw SqlException.position(lexer.lastTokenPosition()).put("Empty table alias");
            }
            assertNameIsQuotedOrNotAKeyword(tok, lexer.lastTokenPosition());
            joinModel.setAlias(literal(lexer, tok));
            tok = optTok(lexer);
        }
        return tok;
    }

    private CharSequence setModelAliasAndTimestamp(GenericLexer lexer, IQueryModel model) throws SqlException {
        CharSequence tok;
        tok = setModelAliasAndGetOptTok(lexer, model);

        // expect [timestamp(column)]
        ExpressionNode timestamp = parseTimestamp(lexer, tok);
        if (timestamp != null) {
            model.setTimestamp(timestamp);
            model.setExplicitTimestamp(true);
            tok = optTok(lexer);
        }
        return tok;
    }

    private int toColumnType(GenericLexer lexer, @NotNull CharSequence tok) throws SqlException {
        int typePosition = lexer.lastTokenPosition();
        if (Chars.equalsNc(tok, '[')) {
            // '[' is a wierd type name, it could be that someone is either:
            // 1. array dereferencing [x]
            // 2. inverting array definition, []type
            // 3. left out array definition (type), e.g. just []
            // 4. dangling [, e.g. there is no closing ]

            // we can be brave here, we will error out already, [ is not a type regardless of what we find
            tok = optTok(lexer);
            if (tok == null) {
                throw SqlException.position(typePosition).put("dangling '[' where column type is expected");
            }

            if (Chars.equals(tok, ']')) {
                // we have []
                // lets see if there is a type
                tok = optTok(lexer);
                if (tok == null) {
                    throw SqlException.position(typePosition).put("did you mean 'double[]'?");
                }
                if (!Chars.equals(tok, ')') && !Chars.equals(tok, ',') && !Chars.equals(tok, '(')) {
                    throw SqlException.position(typePosition).put("did you mean '").put(tok).put("[]'?");
                }
            }
            throw SqlException.position(typePosition).put("column type is expected here");
        }
        final int columnType = SqlUtil.toPersistedType(tok, typePosition);
        final int typeTagPosition = lexer.lastTokenPosition();

        // ignore precision keyword for DOUBLE column: 'double precision' is the same type as 'double'
        if (ColumnType.tagOf(columnType) == ColumnType.DOUBLE) {
            CharSequence next = optTok(lexer);
            if (next != null && !isPrecisionKeyword(next)) {
                lexer.unparseLast();
            }
        }

        int nDims = SqlUtil.parseArrayDimensionality(lexer, columnType, typeTagPosition);
        if (nDims > 0) {
            if (!ColumnType.isSupportedArrayElementType(columnType)) {
                throw SqlException.position(typePosition)
                        .put("unsupported array element type [type=")
                        .put(ColumnType.nameOf(columnType))
                        .put(']');
            }
            if (nDims > ColumnType.ARRAY_NDIMS_LIMIT) {
                throw SqlException.position(typePosition)
                        .put("too many array dimensions [nDims=").put(nDims)
                        .put(", maxNDims=").put(ColumnType.ARRAY_NDIMS_LIMIT)
                        .put(']');
            }
            return ColumnType.encodeArrayType(ColumnType.tagOf(columnType), nDims);
        }

        final short typeTag = ColumnType.tagOf(columnType);
        if (typeTag == ColumnType.GEOHASH) {
            expectTok(lexer, '(');
            final int bits = GeoHashUtil.parseGeoHashBits(lexer.lastTokenPosition(), 0, expectLiteral(lexer).token);
            expectTok(lexer, ')');
            return ColumnType.getGeoHashTypeWithBits(bits);
        } else if (typeTag == ColumnType.DECIMAL) {
            return parseDecimalColumnType(lexer);
        }
        return columnType;
    }

    private int parseShowCreateDatabaseInclude(GenericLexer lexer) throws SqlException {
        // fetchNext() returns a subquery-closing ')' so unparseLast() can restore it for the outer parser.
        CharSequence tok = SqlUtil.fetchNext(lexer);
        if (tok == null) {
            return ShowCreateDatabaseRecordCursorFactory.INCLUDE_ALL;
        }
        final boolean exclude;
        if (isIncludeKeyword(tok)) {
            exclude = false;
        } else if (isExcludeKeyword(tok)) {
            exclude = true;
        } else {
            // no INCLUDE/EXCLUDE clause; leave the token for the trailing-token check
            lexer.unparseLast();
            return ShowCreateDatabaseRecordCursorFactory.INCLUDE_ALL;
        }
        tok = tok(lexer, "'ALL' or '('");
        if (isAllKeyword(tok)) {
            return exclude ? 0 : ShowCreateDatabaseRecordCursorFactory.INCLUDE_ALL;
        }
        if (!Chars.equals(tok, '(')) {
            throw SqlException.position(lexer.lastTokenPosition()).put("'ALL' or '(' expected");
        }
        int mask = 0;
        do {
            tok = tok(lexer, "category");
            mask |= showCreateDatabaseCategory(lexer, tok);
            // Read the list's local ')' without treating it as the enclosing subquery terminator.
            tok = tokIncludingLocalBrace(lexer, "',' or ')'");
        } while (Chars.equals(tok, ','));
        if (!Chars.equals(tok, ')')) {
            throw SqlException.position(lexer.lastTokenPosition()).put("',' or ')' expected");
        }
        return exclude ? (ShowCreateDatabaseRecordCursorFactory.INCLUDE_ALL & ~mask) : mask;
    }

    /**
     * Drops the reads recorded at {@code firstInnerAudit} and after it that the row of the audited
     * view around them covers. See {@link #compileAuditedViewQuery}.
     */
    private void shadowCoveredViewAudits(int firstInnerAudit, LowerCaseCharSequenceHashSet outerAuditedDecls) {
        int kept = firstInnerAudit;
        for (int i = firstInnerAudit, n = recordedViewAudits.size(); i < n; i++) {
            final ViewAuditModel viewAudit = recordedViewAudits.getQuick(i);
            if (!viewAudit.isCoveredBy(outerAuditedDecls)) {
                recordedViewAudits.setQuick(kept++, viewAudit);
            }
        }
        recordedViewAudits.setPos(kept);
    }

    private int showCreateDatabaseCategory(GenericLexer lexer, CharSequence tok) throws SqlException {
        if (Chars.equalsIgnoreCase(tok, "tables")) {
            return ShowCreateDatabaseRecordCursorFactory.INCLUDE_TABLES;
        }
        if (Chars.equalsIgnoreCase(tok, "views")) {
            return ShowCreateDatabaseRecordCursorFactory.INCLUDE_VIEWS;
        }
        if (Chars.equalsIgnoreCase(tok, "materialized_views")) {
            return ShowCreateDatabaseRecordCursorFactory.INCLUDE_MATERIALIZED_VIEWS;
        }
        if (Chars.equalsIgnoreCase(tok, "live_views")) {
            return ShowCreateDatabaseRecordCursorFactory.INCLUDE_LIVE_VIEWS;
        }
        if (Chars.equalsIgnoreCase(tok, "users")) {
            return ShowCreateDatabaseRecordCursorFactory.INCLUDE_USERS;
        }
        if (Chars.equalsIgnoreCase(tok, "groups")) {
            return ShowCreateDatabaseRecordCursorFactory.INCLUDE_GROUPS;
        }
        if (Chars.equalsIgnoreCase(tok, "service_accounts")) {
            return ShowCreateDatabaseRecordCursorFactory.INCLUDE_SERVICE_ACCOUNTS;
        }
        if (Chars.equalsIgnoreCase(tok, "permissions")) {
            return ShowCreateDatabaseRecordCursorFactory.INCLUDE_PERMISSIONS;
        }
        if (Chars.equalsIgnoreCase(tok, "schema")) {
            return ShowCreateDatabaseRecordCursorFactory.INCLUDE_SCHEMA;
        }
        if (Chars.equalsIgnoreCase(tok, "acl")) {
            return ShowCreateDatabaseRecordCursorFactory.INCLUDE_ACL;
        }
        if (isAllKeyword(tok)) {
            return ShowCreateDatabaseRecordCursorFactory.INCLUDE_ALL;
        }
        throw SqlException.position(lexer.lastTokenPosition()).put("unexpected category [category=").put(tok)
                .put("], expected one of TABLES, VIEWS, MATERIALIZED_VIEWS, LIVE_VIEWS, USERS, GROUPS, SERVICE_ACCOUNTS, PERMISSIONS, SCHEMA, ACL, ALL");
    }

    /**
     * Expands any {@link ExpressionNode#VALUE_LIST} arguments of an {@code IN} node in place.
     * <p>
     * {@code IN} keeps its arguments in reverse source order with the tested value last, and a value
     * list holds its elements in that same order, so expansion is a straight copy. The leftmost
     * argument is the value being tested rather than a list member, so it is carried across
     * untouched.
     */
    private void spliceIn(ExpressionNode node) {
        final int n = node.paramCount;
        if (n < 2) {
            return;
        }
        boolean hasValueList = false;
        for (int i = 0; i < n - 1; i++) {
            final ExpressionNode arg = n == 2 ? (i == 0 ? node.rhs : node.lhs) : node.args.getQuick(i);
            if (arg != null && arg.type == ExpressionNode.VALUE_LIST) {
                hasValueList = true;
                break;
            }
        }
        if (!hasValueList) {
            return;
        }
        // Reused rather than allocated per splice: spliceValueLists finishes a child subtree, this
        // call included, before it starts the parent's, and nothing here re-enters the parser.
        final ObjList<ExpressionNode> spliced = splicedArgs;
        spliced.clear();
        for (int i = 0; i < n; i++) {
            final ExpressionNode arg = n == 2 ? (i == 0 ? node.rhs : node.lhs) : node.args.getQuick(i);
            if (i < n - 1 && arg != null && arg.type == ExpressionNode.VALUE_LIST) {
                for (int j = 0, m = arg.args.size(); j < m; j++) {
                    spliced.add(arg.args.getQuick(j));
                }
            } else {
                spliced.add(arg);
            }
        }
        node.args.clear();
        // Without brackets the parser builds IN as a binary operator - SET_OPERATION carrying
        // lhs/rhs - while a written-out `IN (...)` is a FUNCTION. Expanding one into the other
        // means adopting that type as well, whatever the member count: downstream, the JIT filter
        // compiler routes on it, so a node left as SET_OPERATION silently drops off the JIT path
        // while still returning the right rows. That is why the type is set on both branches, and
        // why the equivalence is asserted on the plan and not only on the rows.
        node.type = ExpressionNode.FUNCTION;
        if (spliced.size() == 2) {
            // A one-member list leaves IN with a single value to test against, which is the binary
            // shape `IN (a)` is parsed as: lhs and rhs, no args. Handing it the multi-argument
            // shape instead leaves lhs null for everything downstream that reads it.
            node.rhs = spliced.getQuick(0);
            node.lhs = spliced.getQuick(1);
            node.paramCount = 2;
        } else {
            // The operator shape reads lhs/rhs, which expansion past two arguments empties.
            node.args.addAll(spliced);
            node.paramCount = spliced.size();
            node.lhs = null;
            node.rhs = null;
        }
    }

    /**
     * Splices declared value lists into the {@code IN} that references them, and rejects them
     * anywhere else.
     * <p>
     * By the time this runs, {@code recursiveReplace} has swapped each {@code @var} literal for its
     * declared right-hand side, so a list variable shows up as a {@link ExpressionNode#VALUE_LIST}
     * child of the {@code IN} node. Splicing its elements into that node's argument list produces
     * exactly the shape the parser builds for a written-out {@code IN (a, b, c)}, so every existing
     * IN overload - SYMBOL, STRING, CHAR, LONG, TIMESTAMP interval - applies unchanged, and each
     * element keeps its own type. That is what makes this work for bind variables of any type
     * without a typed-array literal to hold them.
     *
     * @param isStrict when set, a list left in any position other than an {@code IN} argument is
     *                 an error; cleared while parsing a declare's own right-hand side
     */
    private void spliceValueLists(ExpressionNode node, boolean isStrict) throws SqlException {
        if (node == null) {
            return;
        }
        switch (node.paramCount) {
            case 0:
                break;
            case 1:
                spliceValueLists(node.rhs, isStrict);
                break;
            case 2:
                spliceValueLists(node.lhs, isStrict);
                spliceValueLists(node.rhs, isStrict);
                break;
            default:
                for (int i = 0, n = node.paramCount; i < n; i++) {
                    spliceValueLists(node.args.getQuick(i), isStrict);
                }
                break;
        }
        // Window clauses have to be walked here for the same reason recursiveReplace walks them:
        // a declared variable is substituted inside PARTITION BY, ORDER BY and the frame bounds, so
        // a list reaches them too. Missing them left an IN inside a window partition unspliced -
        // the marker survived into function resolution and surfaced as `unknown function name: ()()`
        // rather than either working or being refused.
        if (node.windowExpression != null) {
            final WindowExpression wc = node.windowExpression;
            final ObjList<ExpressionNode> partitionBy = wc.getPartitionBy();
            for (int i = 0, n = partitionBy.size(); i < n; i++) {
                spliceValueLists(partitionBy.getQuick(i), isStrict);
                if (isStrict) {
                    rejectValueList(partitionBy.getQuick(i));
                }
            }
            final ObjList<ExpressionNode> orderBy = wc.getOrderBy();
            for (int i = 0, n = orderBy.size(); i < n; i++) {
                spliceValueLists(orderBy.getQuick(i), isStrict);
                if (isStrict) {
                    rejectValueList(orderBy.getQuick(i));
                }
            }
            final ExpressionNode loExpr = wc.getRowsLoExpr();
            if (loExpr != null) {
                spliceValueLists(loExpr, isStrict);
                if (isStrict) {
                    rejectValueList(loExpr);
                }
            }
            final ExpressionNode hiExpr = wc.getRowsHiExpr();
            if (hiExpr != null) {
                spliceValueLists(hiExpr, isStrict);
                if (isStrict) {
                    rejectValueList(hiExpr);
                }
            }
        }
        if (node.token != null && SqlKeywords.isInKeyword(node.token)) {
            spliceIn(node);
        }
        if (isStrict) {
            switch (node.paramCount) {
                case 0:
                    break;
                case 1:
                    rejectValueList(node.rhs);
                    break;
                case 2:
                    rejectValueList(node.lhs);
                    rejectValueList(node.rhs);
                    break;
                default:
                    for (int i = 0, n = node.paramCount; i < n; i++) {
                        rejectValueList(node.args.getQuick(i));
                    }
                    break;
            }
        }
    }

    /**
     * Returns the model a {@code FROM @var} reads a declared sub-query through: the model the
     * declaration parsed if no other read has taken it, and a copy of it otherwise.
     * <p>
     * Taking the model also clears the sub-query node's reference to it. Parsing the declaration
     * registered the node as an expression model of the declaring model, and the optimiser rewrites
     * every expression model as a standalone query. That rewrite returns a new model, which only the
     * node points at, and leaves the model it was given without its {@code ORDER BY}: a
     * {@code FROM} still reading that model returned the rows unsorted, with the {@code LIMIT}
     * applied, so a top-N read returned the wrong rows. The optimiser, the code generator and every
     * other walker of the list skip a node without a model, as they do a sub-query the optimiser has
     * turned into a join.
     */
    private IQueryModel takeDeclaredQuery(ExpressionNode query, SqlParserCallback sqlParserCallback) throws SqlException {
        if (takenDeclaredQueries.contains(query)) {
            return parseDeclaredQuery(query, sqlParserCallback);
        }
        takenDeclaredQueries.add(query);
        final IQueryModel model = query.queryModel;
        query.queryModel = null;
        return model;
    }

    private @NotNull CharSequence tok(GenericLexer lexer, String expectedList) throws SqlException {
        final int pos = lexer.getPosition();
        CharSequence tok = optTok(lexer);
        if (tok == null) {
            throw SqlException.position(pos).put(expectedList).put(" expected");
        }
        return tok;
    }

    private @NotNull CharSequence tokIncludingLocalBrace(GenericLexer lexer, String expectedList) throws SqlException {
        final int pos = lexer.getPosition();
        final CharSequence tok = SqlUtil.fetchNext(lexer);
        if (tok == null) {
            throw SqlException.position(pos).put(expectedList).put(" expected");
        }
        return tok;
    }

    /**
     * Checks the rules of a materialized view's SQL that its parse can tell, the explicit column names among them.
     * In every select model of the SQL's own text, a column without an explicit alias must be a wildcard or a plain
     * column reference that keeps the name of its column: a computed column, such as a function call, an
     * expression or a constant, needs an alias, and so does a plain column reference whose name another column of
     * its select list took. Generated names change with the server version and the
     * {@code cairo.sql.column.alias.*} settings, while refresh maps the SQL's columns to the view's columns by
     * name. The walk covers nested, join and union models; sub-queries inside expressions produce no view
     * column. The models of a regular view that the SQL reads keep the check that predates the rules, which
     * rejects only a generated name that is not a valid column name, and only where the model reads the base
     * table: the user cannot change the view's text in the SQL. isExplicitNameRequired false applies that older
     * check to every model. statementText is the text of the statement the parse read the SQL from, whose select
     * items the errors quote, see {@link #matViewAliasRequired(QueryColumn, CharSequence)}, or null when the errors
     * name the columns' generated names.
     */
    private void validateMatViewQuery(
            IQueryModel model,
            String baseTableName,
            boolean isExplicitNameRequired,
            @Nullable CharSequence statementText
    ) throws SqlException {
        for (IQueryModel m = model; m != null; m = m.getNestedModel()) {
            if (m.getViewNameExpr() != null) {
                // this model and the ones below it are a regular view's text, where the recorded select items lie
                isExplicitNameRequired = false;
                statementText = null;
            }
            tableNames.clear();
            tableNamePositions.clear();
            SqlUtil.collectAllTableNames(m, tableNames, null);
            final boolean baseTableQueried = tableNames.contains(baseTableName);
            final int queriedTableCount = tableNames.size();
            if (m.hasGroupingSets()) {
                // A SAMPLE BY grouping sets clause has no GROUP keyword, so the error points at
                // its first key instead, or at the SAMPLE BY interval when the only set is ().
                final int position;
                if (m.getGroupByPosition() > 0) {
                    position = m.getGroupByPosition();
                } else if (m.getGroupBy().size() > 0) {
                    position = m.getGroupBy().getQuick(0).position;
                } else {
                    position = m.getSampleBy().position;
                }
                throw SqlException.position(position)
                        .put("ROLLUP, CUBE and GROUPING SETS are not supported for materialized views");
            }
            if (!baseTableQueried && isExplicitNameRequired) {
                final ObjList<QueryColumn> columns = m.getColumns();
                for (int i = 0, n = columns.size(); i < n; i++) {
                    final QueryColumn column = columns.getQuick(i);
                    if (column.getAliasPosition() == QueryColumn.SYNTHESIZED_ALIAS_POSITION && isMatViewAliasRequired(column, true)) {
                        throw matViewAliasRequired(column, statementText);
                    }
                }
            }
            if (baseTableQueried) {
                if (m.getSampleBy() != null && m.getSampleByOffset() == null) {
                    throw SqlException.position(m.getSampleBy().position + m.getSampleBy().token.length() + 1)
                            .put("ALIGN TO FIRST OBSERVATION on base table is not supported for materialized views: ").put(baseTableName);
                }

                if ((m.getSampleByFrom() != null || m.getSampleByTo() != null)) {
                    final int position = m.getSampleByFrom() != null ? m.getSampleByFrom().position : m.getSampleByTo().position;
                    throw SqlException.position(position)
                            .put("FROM-TO on base table is not supported for materialized views: ").put(baseTableName);
                }

                final ObjList<ExpressionNode> sampleByFill = m.getSampleByFill();
                if (sampleByFill != null && sampleByFill.size() > 0) {
                    throw SqlException.position(sampleByFill.get(0).position)
                            .put("FILL on base table is not supported for materialized views: ").put(baseTableName);
                }

                // LIMIT is a global, order-dependent row cap. Incremental refresh re-evaluates the
                // defining query per changed timestamp slice, so the cap would apply to each slice
                // and the view contents would diverge from re-running the defining query.
                final ExpressionNode limitLo = m.getLimitLo();
                final ExpressionNode limitHi = m.getLimitHi();
                if (limitLo != null || limitHi != null) {
                    // The LIMIT keyword position is not propagated when a limit is hoisted between
                    // models (see parseSelectClause), so anchor the error at the limit value node.
                    throw SqlException.position(limitLo != null ? limitLo.position : limitHi.position)
                            .put("LIMIT on base table is not supported for materialized views: ").put(baseTableName);
                }

                if (m.getSubsample() != null) {
                    // SUBSAMPLE selects rows from the whole query result. Incremental refresh evaluates
                    // the query once per refresh interval, so it cannot reproduce that selection.
                    throw SqlException.position(m.getSubsamplePosition())
                            .put("SUBSAMPLE on base table is not supported for materialized views: ").put(baseTableName);
                }

                ObjList<QueryColumn> columns = m.getColumns();
                int windowFuncPosition = -1;
                for (int i = 0, n = columns.size(); i < n; i++) {
                    QueryColumn column = columns.getQuick(i);
                    // A window function can hide anywhere in the column's expression tree, e.g.
                    // row_number() OVER (...) + 1 or (row_number() OVER (...))::long, where the
                    // top-level QueryColumn is a plain column rather than a WindowExpression. Walk
                    // the whole tree so nested windows are caught too.
                    if (windowFuncPosition < 0) {
                        windowFuncPosition = windowFunctionPosition(column.getAst());
                    }

                    if (column.getAliasPosition() == QueryColumn.SYNTHESIZED_ALIAS_POSITION) {
                        if (isMatViewAliasRequired(column, isExplicitNameRequired)) {
                            throw matViewAliasRequired(column, statementText);
                        }
                    } else if (!column.getAst().isWildcard() && !TableUtils.isValidColumnName(column.getName(), configuration.getMaxFileNameLength())) {
                        // the user cannot alias a wildcard, but the parse names the wildcard of a query it writes
                        // in the user's stead, such as that of a bare table name, *
                        throw SqlException
                                .position(column.getAliasPosition())
                                .put("column alias '").put(column.getName()).put("' contains unsupported characters");
                    }
                }

                if (windowFuncPosition > -1) {
                    throw SqlException.position(windowFuncPosition)
                            .put("window function on base table is not supported for materialized views: ").put(baseTableName);
                }
            }

            final ObjList<IQueryModel> joinModels = m.getJoinModels();
            for (int i = 0, n = joinModels.size(); i < n; i++) {
                final IQueryModel joinModel = joinModels.getQuick(i);
                if (joinModel == m) {
                    continue;
                }
                validateMatViewQuery(joinModel, baseTableName, isExplicitNameRequired, statementText);
            }

            final IQueryModel unionModel = m.getUnionModel();
            if (unionModel != null) {
                // allow self-UNION on base table, but disallow UNION on base table with any other tables
                if (baseTableQueried && queriedTableCount > 1) {
                    throw SqlException.position(m.getUnionModel().getModelPosition())
                            .put("union on base table is not supported for materialized views: ").put(baseTableName);
                }
                validateMatViewQuery(unionModel, baseTableName, isExplicitNameRequired, statementText);
            }
        }
    }

    private void validateNamedWindowReferences(IQueryModel model) throws SqlException {
        LowerCaseCharSequenceObjHashMap<WindowExpression> namedWindows = model.getNamedWindows();
        ObjList<QueryColumn> columns = model.getBottomUpColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            QueryColumn qc = columns.getQuick(i);
            if (qc.isWindowExpression()) {
                WindowExpression wc = (WindowExpression) qc;
                if (wc.isNamedWindowReference() && namedWindows.keyIndex(wc.getWindowName()) > -1) {
                    throw SqlException.$(wc.getWindowNamePosition(), "window '").put(wc.getWindowName()).put("' is not defined");
                }
            }
            // Check nested expression trees for all columns, not just window expressions,
            // to catch cases like: row_number() OVER w + 1 (where top-level column is +)
            validateNamedWindowReferencesInExpr(qc.getAst(), namedWindows);
        }
    }

    private void validateNamedWindowReferencesInExpr(ExpressionNode node, LowerCaseCharSequenceObjHashMap<WindowExpression> namedWindows) throws SqlException {
        if (node == null) {
            return;
        }
        if (node.windowExpression != null && node.windowExpression.isNamedWindowReference()) {
            CharSequence name = node.windowExpression.getWindowName();
            if (namedWindows.keyIndex(name) > -1) {
                throw SqlException.$(node.windowExpression.getWindowNamePosition(), "window '").put(name).put("' is not defined");
            }
        }
        if (node.paramCount < 3) {
            validateNamedWindowReferencesInExpr(node.lhs, namedWindows);
            validateNamedWindowReferencesInExpr(node.rhs, namedWindows);
        } else {
            for (int i = 0, n = node.paramCount; i < n; i++) {
                validateNamedWindowReferencesInExpr(node.args.getQuick(i), namedWindows);
            }
        }
    }

    private void validateWindowExpiryPredicate(
            CharSequence sql,
            int lo,
            int hi,
            @Nullable TableToken target,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        final GenericLexer probe = viewLexers.next();
        probe.of(sql, lo, hi);
        final boolean isParsingExpiryPredicateBefore = isParsingExpiryPredicate;
        final TableToken expiryPredicateTargetBefore = expiryPredicateTarget;
        isParsingExpiryPredicate = true;
        expiryPredicateTarget = target;
        try {
            // Parse without binding or folding: even an unused branch must not persist a parameter.
            // A model lets subqueries parse normally; expr() also checks their nested expressions, and
            // parseSelectFrom() and compileViewQuery() check what they read.
            expr(probe, queryModelPool.next(), sqlParserCallback != null ? sqlParserCallback : viewSqlParserCallback);
        } finally {
            isParsingExpiryPredicate = isParsingExpiryPredicateBefore;
            expiryPredicateTarget = expiryPredicateTargetBefore;
        }
    }

    // Returns the source position of the first window function found anywhere in the expression
    // tree, or -1 if there is none. A window function can sit below an operator or cast (e.g.
    // row_number() OVER (...) + 1), so the whole tree is walked, not just the root.
    private int windowFunctionPosition(ExpressionNode node) {
        if (node == null) {
            return -1;
        }
        if (node.windowExpression != null) {
            return node.position;
        }
        if (node.paramCount < 3) {
            final int lhsPosition = windowFunctionPosition(node.lhs);
            if (lhsPosition > -1) {
                return lhsPosition;
            }
            return windowFunctionPosition(node.rhs);
        }
        for (int i = 0, n = node.paramCount; i < n; i++) {
            final int position = windowFunctionPosition(node.args.getQuick(i));
            if (position > -1) {
                return position;
            }
        }
        return -1;
    }

    static boolean isMatViewExplicitNamesCheckSkipped() {
        return isMatViewExplicitNamesCheckSkipped;
    }

    // True when the parser named the column after the column it references: the name of a plain column reference
    // without its table prefix, and without the suffix that tells a duplicate name apart. A column name longer than
    // the default cairo.sql.column.alias.generated.max.size does not count, whatever the current setting: the
    // default rules name such a reference after the column name cut to that size, and the setting can change
    // between the view's CREATE and a refresh. That keeps the answer steady only across settings at or above the
    // default: alias is the name the parse gave under the current settings, so a setting below a referenced
    // name's length cuts that name, and the reference does not count either. Changing the setting across that
    // length switches the view's copy between by-name and positional, see isNamingItsColumns().
    static boolean isNamedAfterReferencedColumn(CharSequence alias, CharSequence token) {
        final int lo = Chars.indexOfLastUnquoted(token, '.') + 1;
        return token.length() - lo <= PropServerConfiguration.COLUMN_ALIAS_GENERATED_MAX_SIZE_DEFAULT
                && Chars.equals(alias, 0, alias.length(), token, lo, token.length());
    }

    static void validateIdentifier(GenericLexer lexer, CharSequence tok) throws SqlException {
        if (tok == null || tok.isEmpty()) {
            throw SqlException.position(lexer.lastTokenPosition()).put("non-empty identifier expected");
        }

        if (Chars.isQuoted(tok)) {
            if (tok.length() == 2) {
                throw SqlException.position(lexer.lastTokenPosition()).put("non-empty identifier expected");
            }
            return;
        }

        char c = tok.charAt(0);

        if (!(Character.isLetter(c) || c == '_')) {
            throw SqlException.position(lexer.lastTokenPosition()).put("identifier should start with a letter or '_'");
        }

        for (int i = 1, n = tok.length(); i < n; i++) {
            c = tok.charAt(i);
            if (!(Character.isLetter(c) ||
                    Character.isDigit(c) ||
                    c == '_' ||
                    c == '$')) {
                throw SqlException.position(lexer.lastTokenPosition()).put("identifier can contain letters, digits, '_' or '$'");
            }
        }
    }

    /**
     * Refuses a bind variable written in the SELECT that CREATE LIVE VIEW stores, at its token: the view's
     * refreshes and restarts compile that text with nothing bound, so the value bound at CREATE could never
     * be reproduced. The expression parser calls this for every bind variable it parses. The body of a view
     * the SELECT reads is not the SELECT's text: another statement wrote it, and the compile may drop its
     * variables (an OVERRIDABLE default the reader overrides, a column the reader does not read), so it is
     * left to the rules that judge the compiled plan. parseDeclaredQuery() takes the views off
     * viewsBeingCompiled while it parses a copy of a sub-query the statement declared, so such a copy
     * counts as the statement's text.
     */
    void checkLiveViewSelectBindVariable(ExpressionNode node) throws SqlException {
        if (isLiveViewSelectParse && viewsBeingCompiled.size() == 0) {
            throw SqlException.nonDeterministicColumn(node.position, node.token, "live view");
        }
    }

    void clear() {
        declaredQueries.clear();
        declaredQueryDigits.clear();
        declaredQueryModels.clear();
        declaredQuerySources.clear();
        declaredQueryViewDepths.clear();
        declaredQueryWithClauses.clear();
        withClausesCopyPool.clear();
        declaredValueQueryDigits.clear();
        declaredValueQueryModels.clear();
        declaredValueDepth = 0;
        declaredQueryCopyCount = 0;
        declaredVariableNodeCount = 0;
        statementTextLength = 0;
        takenDeclaredQueries.clear();
        withDecls.clear();
        withDigits.clear();
        withModels.clear();
        queryModelPool.clear();
        queryColumnPool.clear();
        expressionNodePool.clear();
        windowExpressionPool.clear();
        createViewOperationBuilder.clear();
        createMatViewOperationBuilder.clear();
        createTableOperationBuilder.clear();
        createTableColumnModelPool.clear();
        renameTableModelPool.clear();
        withClauseModelPool.clear();
        compileViewModelPool.clear();
        subQueryMode = false;
        createTableMode = false;
        copyMode = false;
        createViewMode = false;
        viewSqlModel = null;
        characterStore.clear();
        insertModelPool.clear();
        pivotQueryColumnPool.clear();
        expressionParser.clear();
        expressionTreeBuilder.reset();
        copyModelPool.clear();
        topLevelWithModel.clear();
        withScope = topLevelWithModel;
        explainModelPool.clear();
        idleViewLexers.clear();
        viewLexers.clear();
        queryVariablesModel = null;
        digit = 1;
        traversalAlgo.clear();
        tempCharSequenceSet.clear();
        aliasMap.clear();
        aliasSequenceMap.clear();
        pivotAliasMap.clear();
        clearRecordedViews();
        // Hygiene: parse() always re-derives these from the execution context, but reset them here too so a
        // reused parser never carries a stale row-expiry gate/timestamp between compilations.
        rowExpiryReadPolicy = ExpiryReadPolicy.FILTER;
        expiryFilterExecutionContext = null;
        expiryPolicyTable = null;
        expiryTimestampColumnName = null;
        pendingExpiryReadVersions.clear();
        securityContext = null;
        isRecordingColumnExprEnds = false;
    }

    ExpressionNode expr(
            GenericLexer lexer,
            IQueryModel model,
            SqlParserCallback sqlParserCallback,
            @Nullable LowerCaseCharSequenceObjHashMap<ExpressionNode> decls,
            @Nullable CharSequence exprTargetVariableName
    ) throws SqlException {
        try {
            expressionTreeBuilder.pushModel(model);
            expressionParser.parseExpr(lexer, expressionTreeBuilder, sqlParserCallback, decls);
            final ExpressionNode node = expressionTreeBuilder.poll();
            if (isParsingExpiryPredicate) {
                // Includes function arguments, window keys, ordering expressions and frame bounds.
                recursiveReplace(node, SqlParser::rejectExpiryBindVariable);
            }
            final ExpressionNode expr = rewriteKnownStatements(node, decls, exprTargetVariableName);
            // A declaration's value is not a read of the variables it builds on; the reads of it are.
            return exprTargetVariableName == null && declaredQueries.size() > 0
                    ? readDeclaredQueries(expr, model, sqlParserCallback)
                    : expr;
        } catch (SqlException e) {
            expressionTreeBuilder.reset();
            throw e;
        } finally {
            expressionTreeBuilder.popModel();
        }
    }

    ExpressionNode expr(GenericLexer lexer, IQueryModel model, SqlParserCallback sqlParserCallback, @Nullable LowerCaseCharSequenceObjHashMap<ExpressionNode> decls) throws SqlException {
        return expr(lexer, model, sqlParserCallback, decls, null);
    }

    ExpressionNode expr(GenericLexer lexer, IQueryModel model, SqlParserCallback sqlParserCallback) throws SqlException {
        return expr(lexer, model, sqlParserCallback, null, null);
    }

    // test only
    @TestOnly
    void expr(GenericLexer lexer, ExpressionParserListener listener, SqlParserCallback sqlParserCallback) throws SqlException {
        expressionParser.parseExpr(lexer, listener, sqlParserCallback, null);
    }

    IntLongHashMap getPendingExpiryReadVersions() {
        return pendingExpiryReadVersions;
    }

    /**
     * Returns the view body {@link #parseViewSql} last parsed, positioned in the statement it was
     * parsed from.
     */
    IQueryModel getViewSqlModel() {
        return viewSqlModel;
    }

    ExecutionModel parse(GenericLexer lexer, SqlExecutionContext executionContext, SqlParserCallback sqlParserCallback) throws SqlException {
        recordStatementTextLength(lexer);
        // CairoEngine.createLiveView compiles the SELECT a live view stores in the caller's context, with the
        // live view compile and the determinism guard armed. The caller's bind values are visible there, but
        // every refresh and restart compiles the same text with nothing bound.
        isLiveViewSelectParse = executionContext.isLiveViewCompile()
                && !executionContext.isLiveViewRefresh()
                && !executionContext.allowNonDeterministicFunctions();
        final ExecutionModel model;
        try {
            model = parse0(lexer, executionContext, sqlParserCallback);
        } finally {
            isLiveViewSelectParse = false;
        }
        attachViewReads(model);
        if (executionContext.isViewSqlCompile() && model.getModelType() == ExecutionModel.QUERY) {
            // The optimiser renames and wraps models, so only the parser's output shows the names the SQL wrote.
            executionContext.setViewSqlGeneratedColumnNames(!isNamingItsColumns((IQueryModel) model));
        }
        return model;
    }

    /**
     * Parses a sub-query of the query being parsed. A DECLARE block that opens it is not a
     * top-level one, as {@link #parseDeclare} describes.
     */
    IQueryModel parseAsSubQuery(
            GenericLexer lexer,
            @Nullable LowerCaseCharSequenceObjHashMap<WithClauseModel> withClauses,
            boolean useTopLevelWithClauses,
            SqlParserCallback sqlParserCallback,
            LowerCaseCharSequenceObjHashMap<ExpressionNode> decls,
            boolean overrideDeclare
    ) throws SqlException {
        return parseAsSubQuery(lexer, withClauses, useTopLevelWithClauses, sqlParserCallback, decls, overrideDeclare, false);
    }

    /**
     * Parses a sub-query in an expression. It resolves a table name as a FROM clause at its
     * position does: against the WITH clauses of the query it sits in, which hold the ones of the
     * queries around it, and then against tables. Inside a view body, those are the body's own.
     */
    IQueryModel parseExpressionSubQuery(
            GenericLexer lexer,
            SqlParserCallback sqlParserCallback,
            LowerCaseCharSequenceObjHashMap<ExpressionNode> decls
    ) throws SqlException {
        return parseAsSubQuery(lexer, withScope, false, sqlParserCallback, decls, false, false);
    }

    String parseViewSql(GenericLexer lexer, SqlParserCallback sqlParserCallback) throws SqlException {
        return parseViewSql(lexer, sqlParserCallback, null, null);
    }

    /**
     * Parses a view body. For {@code CREATE OR REPLACE VIEW} over an existing view, the caller
     * passes that view's token, and the callback takes any clauses after a bracketed body, as
     * {@code CREATE VIEW} does, so the statement that created the view can run again.
     */
    String parseViewSql(
            GenericLexer lexer,
            SqlParserCallback sqlParserCallback,
            @Nullable SqlExecutionContext executionContext,
            @Nullable TableToken replacedViewToken
    ) throws SqlException {
        recordStatementTextLength(lexer);
        int startOfQuery = lexer.getPosition();
        CharSequence tok = tok(lexer, "'(' or 'with' or 'select'");
        boolean enclosedInParentheses = Chars.equals(tok, '(');
        if (enclosedInParentheses) {
            startOfQuery = lexer.getPosition();
            tok = tok(lexer, "'with' or 'select'");
        }

        // Parse SELECT for the sake of basic SQL validation.
        // It'll be compiled and optimized later, at the execution phase.
        if (isWithKeyword(tok)) {
            parseWithClauses(lexer, topLevelWithModel, sqlParserCallback, null);
            // CTEs require SELECT to be specified
            expectTok(lexer, "select");
        }
        lexer.unparseLast();
        viewSqlModel = parseAsSubQuery(lexer, null, true, sqlParserCallback, null, false, true);
        final int endOfQuery = enclosedInParentheses ? lexer.getPosition() - 1 : lexer.getPosition();

        final String viewSql = Chars.toString(lexer.getContent(), startOfQuery, endOfQuery);

        if (enclosedInParentheses) {
            expectTok(lexer, ')');
        }
        tok = optTok(lexer);
        if (tok != null && Chars.equals(tok, ';')) {
            tok = null;
        }
        if (enclosedInParentheses && replacedViewToken != null) {
            sqlParserCallback.parseReplaceViewExt(lexer, executionContext, replacedViewToken, tok);
        } else if (tok != null) {
            throw SqlException.unexpectedToken(lexer.lastTokenPosition(), tok);
        }
        return viewSql;
    }

    /**
     * Arms or disarms the live-view-only ANCHOR clause for the next expression parse.
     * {@link #parse} stamps it per statement; a caller that parses a bare expression
     * without going through {@code parse} stamps it here rather than inheriting the
     * previous statement's value.
     */
    void setAnchorAllowed(boolean anchorAllowed) {
        expressionParser.setAnchorAllowed(anchorAllowed);
    }

    /**
     * Makes the parse record, on each column of a select list, where the column's expression ends in the text,
     * see {@link QueryColumn#getExprEndPosition()}, until called again with false. {@link #clear()} turns it off.
     * It costs a second read of each column's text, so only callers that edit the text around the columns turn
     * it on.
     */
    void setRecordingColumnExprEnds(boolean isRecordingColumnExprEnds) {
        this.isRecordingColumnExprEnds = isRecordingColumnExprEnds;
    }

    /**
     * Checks the parsed SQL of a materialized view under the rules of CREATE MATERIALIZED VIEW that the parse can
     * tell, the explicit column names among them, whatever {@link #setMatViewExplicitNamesCheckSkipped(boolean)}
     * says, as a CREATE that replays the SQL would.
     */
    void validateMatViewSql(IQueryModel model, String baseTableName) throws SqlException {
        validateMatViewQuery(model, baseTableName, true, null);
    }

    /**
     * Parses the rest of {@code ALTER MATERIALIZED VIEW v [WITH BASE b] AS (<select>)}, the lexer standing after AS,
     * and checks the new SQL under the rules of CREATE MATERIALIZED VIEW that the parse can tell, the explicit column
     * names among them, with the AS block helper that CREATE uses. The SQL must read the given base table: the view's
     * current one, or the one WITH BASE names. Unlike CREATE, the statement never infers a base table from the SQL,
     * so that a mistyped table name fails instead of moving the view.
     *
     * @param baseTableName         the base table of the new definition
     * @param baseTableNamePosition the position of the name after WITH BASE, or -1 without WITH BASE
     * @return the SQL text and what the statement checks against the view's definition, valid until the next call
     */
    AlterMatViewQuery parseAlterMatViewQuery(
            GenericLexer lexer,
            SqlExecutionContext executionContext,
            SqlParserCallback sqlParserCallback,
            CharSequence matViewName,
            String baseTableName,
            int baseTableNamePosition
    ) throws SqlException {
        final IQueryModel queryModel = parseMatViewQuery(lexer, executionContext, sqlParserCallback, matViewName);
        final AlterMatViewQuery result = alterMatViewQuery;
        result.clear();
        result.sql = Chars.toString(lexer.getContent(), matViewQueryLo, matViewQueryHi);
        result.sqlPosition = matViewQueryLo;

        tableNames.clear();
        tableNamePositions.clear();
        SqlUtil.collectAllTableNames(queryModel, tableNames, tableNamePositions);
        if (!tableNames.contains(baseTableName)) {
            if (baseTableNamePosition > -1) {
                throw SqlException.position(baseTableNamePosition)
                        .put("base table is not referenced in materialized view query: ").put(baseTableName);
            }
            // A regular view took the base table's name, and the parse expanded the SQL's reads of it into the tables it
            // reads. WITH BASE refuses such a view before the parse, see SqlCompilerImpl.alterMatViewAs().
            if (recordedViews.get(baseTableName) != null) {
                final int viewPosition = findExpandedViewPosition(queryModel, baseTableName);
                throw SqlException.position(viewPosition > -1 ? viewPosition : matViewQueryLo)
                        .put("base table should be a physical table, cannot be a view: ").put(baseTableName);
            }
            throw SqlException.position(matViewQueryLo)
                    .put("materialized view query does not read its base table, name the new base table with WITH BASE [baseTable=")
                    .put(baseTableName).put(']');
        }
        validateMatViewQuery(queryModel, baseTableName, true, lexer.getContent());

        result.baseTableReferencePosition = SqlUtil.findTableNamePosition(queryModel, baseTableName);
        // collectAllTableNames() above found the table on the same walk, with the same comparison
        assert result.baseTableReferencePosition > -1;
        result.timeZone = getMatViewSampleBy(queryModel, true);
        result.timeZoneOffset = getMatViewSampleBy(queryModel, false);
        result.timeZonePosition = getMatViewSampleByPosition(queryModel, true, matViewQueryLo);
        result.timeZoneOffsetPosition = getMatViewSampleByPosition(queryModel, false, matViewQueryLo);
        collectMatViewColumnPositions(queryModel, result.columnPositions);

        if (isMatViewQueryEnclosed) {
            expectTok(lexer, ')');
        }
        return result;
    }

    /**
     * The new SQL of {@code ALTER MATERIALIZED VIEW ... AS}, as {@link #parseAlterMatViewQuery} parsed it: its text and
     * position in the statement, where it first references the base table, its SAMPLE BY time zone and offset, which
     * the view's must equal, with their positions, the SQL's when it has none, and where each named column of its
     * outermost SELECT starts, keyed by the column's name.
     */
    public static final class AlterMatViewQuery {
        public final LowerCaseCharSequenceIntHashMap columnPositions = new LowerCaseCharSequenceIntHashMap();
        public int baseTableReferencePosition;
        public String sql;
        public int sqlPosition;
        public @Nullable String timeZone;
        public @Nullable String timeZoneOffset;
        public int timeZoneOffsetPosition;
        public int timeZonePosition;

        // The position of the named column in the statement, or the position of the SQL when the SELECT does not name it.
        public int getColumnPosition(CharSequence columnName) {
            final int index = columnPositions.keyIndex(columnName);
            return index < 0 ? columnPositions.valueAt(index) : sqlPosition;
        }

        private void clear() {
            columnPositions.clear();
            baseTableReferencePosition = 0;
            sql = null;
            sqlPosition = 0;
            timeZone = null;
            timeZoneOffset = null;
            timeZoneOffsetPosition = 0;
            timeZonePosition = 0;
        }
    }

    /**
     * Result of {@link #captureKeepColumnList}: the normalized PARTITION BY column list and trailing boundary.
     */
    private static final class ColumnListCapture {
        String csv;
        boolean foundCleanup;
        CharSequence nextTok;
        int startPos;
    }

    /**
     * Result of {@link #parseExpireRowsClause(GenericLexer, boolean, TableToken)}: the captured raw predicate
     * text, the cleanup interval in microseconds, and the next unconsumed token (the boundary
     * keyword for the CREATE TABLE caller; null/';' for the ALTER caller).
     */
    public static final class ExpireRowsClause {
        public final long cleanupIntervalMicros;
        public final CharSequence nextTok;
        public final String predicate;
        public final int predicatePos;

        public ExpireRowsClause(String predicate, int predicatePos, long cleanupIntervalMicros, CharSequence nextTok) {
            this.predicate = predicate;
            this.predicatePos = predicatePos;
            this.cleanupIntervalMicros = cleanupIntervalMicros;
            this.nextTok = nextTok;
        }
    }

    public interface ReplacingVisitor {
        ExpressionNode visit(ExpressionNode node) throws SqlException;
    }

    private class RewriteDeclaredVariablesInExpressionVisitor implements ReplacingVisitor {
        public LowerCaseCharSequenceObjHashMap<ExpressionNode> decls;
        public CharSequence exprTargetVariableName;
        public boolean hasAtChar;
        // The text a block's first declaration was parsed from, while the visitor checks that
        // declaration, and null otherwise.
        private CharSequence firstDeclarationSource;

        @Override
        public ExpressionNode visit(ExpressionNode node) throws SqlException {
            if (node.token == null) {
                return node;
            }

            // A quoted empty name, "" or ``, reaches here as an empty token.
            if ((hasAtChar = Chars.startsWith(node.token, '@')) && exprTargetVariableName != null && (Chars.equalsIgnoreCase(node.token, exprTargetVariableName))) {
                return node;
            }

            if (node.token != null && node.type == ExpressionNode.LITERAL && decls.contains(node.token)) {
                // Each reference gets its own copy, because the optimiser rewrites expressions in
                // place: over a shared node, folding `NOT @flag` into `@flag := (a = b)` turns it
                // into `a != b` for every other reference to the variable too. The copy has
                // windows of its own as well, but shares the value's sub-queries, which
                // readDeclaredQueries() sorts out once the whole expression is rewritten.
                // References in later declarations copy too, so declarations that each read the
                // one before twice double the copies with every level, in a pool that keeps them
                // until clear(). The parser refuses the reference whose copy would take the
                // statement past its budget, before copying anything.
                final ExpressionNode decl = decls.get(node.token);
                flagDeclaredValueRead(node.token, decl);
                final ExpressionNode value = decl.rhs;
                final int countedLo = declaredVariableNodeCount;
                countDeclaredValueNodes(value);
                if (declaredVariableNodeCount > MAX_DECLARED_VARIABLE_NODES) {
                    // A reference in the body of a view has a position in that body's text,
                    // which means nothing in the statement's, so the error points at the
                    // statement's read of the outermost view the parser is expanding instead,
                    // as checkParseBudget() does. parseDeclaredQuery() takes the views off
                    // viewsBeingCompiled while it parses a copy of a sub-query the statement
                    // declared, so a reference in the statement's own text keeps its position,
                    // even when the body of a view reads that sub-query.
                    throw SqlException.$(viewsBeingCompiled.size() > 0 ? viewReferencePosition : node.position, "declared variables expand to too many expression nodes [max=")
                            .put(MAX_DECLARED_VARIABLE_NODES).put(']');
                }
                final int takenLo = expressionNodePool.getPos() + windowExpressionPool.getPos();
                final ExpressionNode copy = ExpressionNode.deepCloneSharingQueries(expressionNodePool, windowExpressionPool, value);
                assert expressionNodePool.getPos() + windowExpressionPool.getPos() - takenLo <= declaredVariableNodeCount - countedLo
                        : "countDeclaredValueNodes() counts less than the copy takes";
                return copy;
            } else if (hasAtChar) {
                final int position = node.position;
                if (firstDeclarationSource != null
                        && position > -1
                        && position < firstDeclarationSource.length()
                        && Chars.isQuote(firstDeclarationSource.charAt(position))) {
                    // A quoted name, such as "@c", stays a column for the compiler to resolve.
                    return node;
                }
                throw SqlException.$(position, "tried to use undeclared variable `" + node.token + '`');
            }

            return node;
        }

        ReplacingVisitor of(
                @NotNull LowerCaseCharSequenceObjHashMap<ExpressionNode> decls,
                @Nullable CharSequence exprTargetVariableName
        ) {
            this.decls = decls;
            this.exprTargetVariableName = exprTargetVariableName;
            this.firstDeclarationSource = null;
            return this;
        }

        /**
         * Sets the visitor to check a block's first declaration. {@link SqlParser#rewriteDeclaredVariables}
         * skips that declaration, since nothing is declared yet, so the parser checks it apart.
         * <p>
         * The check leaves a quoted name to the compiler as a column: {@code @col := "@c"} reads
         * the column {@code @c}. The expression parser drops the quotes, so the visitor tells
         * {@code "@c"} from the variable {@code @c} by the source character at the name's
         * position, which is a quote for the former. The source is the content of the lexer that
         * parsed the declaration, which the positions of its nodes refer to: the statement, a
         * view's body, or the text a copy of a declared sub-query or a CTE parsed again reads.
         * Later declarations and the query still read a quoted name that starts with {@code @}
         * as a variable.
         */
        ReplacingVisitor ofFirstDeclaration(
                @NotNull LowerCaseCharSequenceObjHashMap<ExpressionNode> decls,
                @Nullable CharSequence exprTargetVariableName,
                @NotNull CharSequence source
        ) {
            of(decls, exprTargetVariableName);
            this.firstDeclarationSource = source;
            return this;
        }
    }

    static {
        tableAliasStop.add("where");
        tableAliasStop.add("latest");
        tableAliasStop.add("join");
        tableAliasStop.add("inner");
        tableAliasStop.add("left");
        tableAliasStop.add("outer");
        tableAliasStop.add("asof");
        tableAliasStop.add("splice");
        tableAliasStop.add("lt");
        tableAliasStop.add("cross");
        tableAliasStop.add("sample");
        tableAliasStop.add("order");
        tableAliasStop.add("on");
        tableAliasStop.add("timestamp");
        tableAliasStop.add("limit");
        tableAliasStop.add(",");
        tableAliasStop.add(")");
        tableAliasStop.add(";");
        tableAliasStop.add("union");
        tableAliasStop.add("group");
        tableAliasStop.add("except");
        tableAliasStop.add("intersect");
        tableAliasStop.add("from");
        tableAliasStop.add("pivot");
        tableAliasStop.add("tolerance");
        tableAliasStop.add("right");
        tableAliasStop.add("full");
        tableAliasStop.add("range");
        tableAliasStop.add("window");
        tableAliasStop.add("horizon");
        tableAliasStop.add("subsample");
        tableAliasStop.add("unnest");
        //
        columnAliasStop.add("from");
        columnAliasStop.add(",");
        columnAliasStop.add("over");
        columnAliasStop.add("union");
        columnAliasStop.add("except");
        columnAliasStop.add("intersect");
        columnAliasStop.add(")");
        columnAliasStop.add(";");
        columnAliasStop.add("FOR");
        //
        groupByStopSet.add("order");
        groupByStopSet.add(")");
        groupByStopSet.add(",");

        joinStartSet.put("left", IQueryModel.JOIN_INNER);
        joinStartSet.put("right", IQueryModel.JOIN_INNER);
        joinStartSet.put("full", IQueryModel.JOIN_INNER);
        joinStartSet.put("join", IQueryModel.JOIN_INNER);
        joinStartSet.put("inner", IQueryModel.JOIN_INNER);
        joinStartSet.put("left", IQueryModel.JOIN_LEFT_OUTER);
        joinStartSet.put("window", IQueryModel.JOIN_WINDOW);
        joinStartSet.put("right", IQueryModel.JOIN_RIGHT_OUTER);
        joinStartSet.put("full", IQueryModel.JOIN_FULL_OUTER);
        joinStartSet.put("cross", IQueryModel.JOIN_CROSS);
        joinStartSet.put("asof", IQueryModel.JOIN_ASOF);
        joinStartSet.put("splice", IQueryModel.JOIN_SPLICE);
        joinStartSet.put("lt", IQueryModel.JOIN_LT);
        joinStartSet.put("horizon", IQueryModel.JOIN_HORIZON);
        joinStartSet.put("lateral", IQueryModel.JOIN_LATERAL_CROSS);
        joinStartSet.put(",", IQueryModel.JOIN_CROSS);
        //
        setOperations.add("union");
        setOperations.add("except");
        setOperations.add("intersect");
        //
        pivotForStop.add("group");
        pivotForStop.add(";");
        pivotForStop.add(")");
        pivotForStop.add("order");
        pivotForStop.add("limit");
    }
}
